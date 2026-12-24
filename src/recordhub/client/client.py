"""``RecordClient``: typed request/reply access to one record type."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Generic
from uuid import UUID

from pydantic import BaseModel, TypeAdapter

from recordhub.core.channels import request_channel
from recordhub.core.protocol import ReplyEnvelope, RequestEnvelope
from recordhub.core.record import DataT, Record
from recordhub.core.record_type import RecordType
from recordhub.errors import (
    InvalidDataError,
    RecordHubError,
    UnknownOperationError,
    error_from_code,
)
from recordhub.transport.base import Transport

if TYPE_CHECKING:
    from recordhub.client.feed import Feed


class RecordClient(Generic[DataT]):
    """Talks to a ``RecordHubService`` about one record type.

    ``record_type`` is the same ``RecordType`` subclass the service uses; the
    client only reads its declarations (name, data model, key fields,
    operations), never its hooks.

    ``actor`` identifies who makes changes. It can be overridden per call, for
    example by a gateway acting for different users. It is taken on trust;
    restrict who can reach the hub with the hub's own authentication.

    The caller connects and closes the transport.
    """

    def __init__(
        self,
        transport: Transport,
        record_type: type[RecordType[DataT]],
        *,
        actor: str | None = None,
        prefix: str = "recordhub",
        timeout: float = 10.0,
    ) -> None:
        self.transport = transport
        self.record_type = record_type
        self.actor = actor
        self.prefix = prefix
        self.timeout = timeout
        self._record_adapter: TypeAdapter[Record[DataT]] = TypeAdapter(record_type.record_model())
        self._list_adapter: TypeAdapter[list[Record[DataT]]] = TypeAdapter(
            list[record_type.record_model()]  # type: ignore[arg-type,misc]
        )

    async def _request(
        self,
        operation: str,
        params: Mapping[str, Any],
        *,
        actor: str | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        if idempotency_key is not None and not 0 < len(idempotency_key) <= 255:
            raise InvalidDataError("an idempotency key must be 1 to 255 characters")
        envelope = RequestEnvelope(
            actor=actor or self.actor, params=dict(params), idempotency_key=idempotency_key
        )
        channel = request_channel(self.prefix, self.record_type.name, operation)
        raw = await self.transport.request(
            channel, envelope.model_dump_json().encode(), timeout=self.timeout
        )
        reply = ReplyEnvelope.model_validate_json(raw)
        if not reply.ok:
            if reply.error is None:
                raise RecordHubError("service returned an error without details")
            raise error_from_code(reply.error.code, reply.error.message)
        return reply.result

    def _require_actor(self, actor: str | None) -> str:
        actor = actor or self.actor
        if not actor:
            raise InvalidDataError("changes need an actor: pass actor= here or to the client")
        return actor

    @staticmethod
    def _id_and_version(
        record: Record[DataT] | UUID, expected_version: int | None
    ) -> tuple[UUID, int | None]:
        if isinstance(record, Record):
            return record.id, record.version
        return record, expected_version

    def _dump(self, data: DataT | Mapping[str, Any]) -> dict[str, Any]:
        return self.record_type.coerce_data(data).model_dump(mode="json")

    # ------------------------------------------------------------------ reads

    async def get(self, record_id: UUID) -> Record[DataT]:
        result = await self._request("get", {"id": str(record_id)})
        return self._record_adapter.validate_python(result)

    async def history(self, record_id: UUID) -> list[Record[DataT]]:
        """Every version of the record, oldest first."""
        result = await self._request("history", {"id": str(record_id)})
        return self._list_adapter.validate_python(result)

    async def query(self, *, include_deleted: bool = False, **keys: str) -> list[Record[DataT]]:
        """Latest versions whose key fields equal ``keys``. Omitted key fields match anything."""
        self.record_type.key_pattern(keys)
        result = await self._request(
            "query",
            {"keys": {k: str(v) for k, v in keys.items()}, "include_deleted": include_deleted},
        )
        return self._list_adapter.validate_python(result)

    # ------------------------------------------------------------------ writes

    async def create(
        self,
        data: DataT | Mapping[str, Any],
        *,
        actor: str | None = None,
        idempotency_key: str | None = None,
    ) -> Record[DataT]:
        """Create a record.

        Every write takes an optional ``idempotency_key``: make one per logical
        request (a UUID, or an id from your own domain) and send the same key on
        every retry. A retry then returns the first attempt's result instead of
        applying the change again. See the README, "Idempotent retries".
        """
        result = await self._request(
            "create",
            {"data": self._dump(data)},
            actor=self._require_actor(actor),
            idempotency_key=idempotency_key,
        )
        return self._record_adapter.validate_python(result)

    async def update(
        self,
        record: Record[DataT] | UUID,
        data: DataT | Mapping[str, Any],
        *,
        expected_version: int | None = None,
        actor: str | None = None,
        idempotency_key: str | None = None,
    ) -> Record[DataT]:
        """Store new data. Fails with ``ConflictError`` if someone changed the record first.

        Pass the ``Record`` you read to use its id and version, or an id plus
        ``expected_version``. With ``idempotency_key``, a retry returns the first
        attempt's result instead of a ``ConflictError``.
        """
        record_id, version = self._id_and_version(record, expected_version)
        if version is None:
            raise InvalidDataError("update needs expected_version (or pass the Record you read)")
        result = await self._request(
            "update",
            {"id": str(record_id), "expected_version": version, "data": self._dump(data)},
            actor=self._require_actor(actor),
            idempotency_key=idempotency_key,
        )
        return self._record_adapter.validate_python(result)

    async def delete(
        self,
        record: Record[DataT] | UUID,
        *,
        expected_version: int | None = None,
        actor: str | None = None,
        idempotency_key: str | None = None,
    ) -> Record[DataT]:
        """Mark the record deleted. Passing a ``Record`` also checks its version."""
        record_id, version = self._id_and_version(record, expected_version)
        result = await self._request(
            "delete",
            {"id": str(record_id), "expected_version": version},
            actor=self._require_actor(actor),
            idempotency_key=idempotency_key,
        )
        return self._record_adapter.validate_python(result)

    async def call(
        self,
        operation: str,
        params: BaseModel | Mapping[str, Any],
        *,
        actor: str | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        """Run a custom operation. The result is parsed with the operation's ``result`` type."""
        spec = self.record_type.operations.get(operation)
        if spec is None:
            raise UnknownOperationError(f"{self.record_type.name} has no operation {operation!r}")
        model = params if isinstance(params, spec.params) else spec.params.model_validate(params)
        result = await self._request(
            operation,
            model.model_dump(mode="json"),
            actor=self._require_actor(actor),
            idempotency_key=idempotency_key,
        )
        if spec.result is None:
            return result
        return TypeAdapter(spec.result).validate_python(result)

    # ------------------------------------------------------------------ live feed

    def watch(
        self,
        keys: Mapping[str, str] | None = None,
        /,
        *,
        include_deleted: bool = False,
        **key_values: str,
    ) -> Feed[DataT]:
        """A live view of the records whose key fields equal the given values.

        Give the key values as keywords, as a mapping, or both (a field given in both raises
        ``ValueError``). Key fields left out match any value. Use it as an async context
        manager, then iterate it for change events::

            async with client.watch(region="emea") as feed:     # or watch({"region": "emea"})
                print(len(feed.records))      # the snapshot
                async for event in feed:      # changes from then on
                    ...

        A feed is single-use: open it once (or use ``async with``). Opening it
        again, or after ``close()``, raises ``RuntimeError``; call ``watch()``
        for a new one.
        """
        from recordhub.client.feed import Feed

        merged = dict(keys or {})
        for name, value in key_values.items():
            if name in merged:
                raise ValueError(f"key field {name!r} given twice")
            merged[name] = value
        return Feed(self, merged, include_deleted=include_deleted)

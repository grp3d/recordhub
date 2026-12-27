"""The record engine: runs operations against storage and hooks, independent of any hub.

Every change event is written to the storage's outbox in the same transaction as
the change. A ``RecordHubService`` relay publishes it from there, so changes made
by using an engine directly (for example a batch job) are published too, once a
service serving that record type is running.

``RecordHubService`` wraps an engine and connects it to a transport.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, TypeVar
from uuid import UUID, uuid4

from pydantic import BaseModel, TypeAdapter
from pydantic_core import to_jsonable_python

from recordhub.core.context import HookContext, RecordTypeRef
from recordhub.core.record import ChangeEvent, ChangeType, Record, RecordData, Status
from recordhub.core.record_type import RecordType
from recordhub.errors import (
    ConflictError,
    IdempotencyKeyReusedError,
    InvalidDataError,
    MessageTooLargeError,
    NotFoundError,
    RecordHubError,
    RejectedError,
    UnknownOperationError,
)
from recordhub.storage.base import IdempotencyEntry, OutboxEntry, Storage, StorageTransaction

log = logging.getLogger("recordhub.engine")

T = TypeVar("T")

MAX_HOOK_DEPTH = 16


MAX_IDEMPOTENCY_KEY_LENGTH = 255


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class _Idempotency:
    """What ``run`` needs to make one request idempotent."""

    record_type: str
    key: str
    fingerprint: str
    operation: str
    replay: Callable[[Any], Any]
    """Turns a stored outcome back into the type a fresh call returns."""


def _fingerprint(record_type: str, operation: str, actor: str, params: Mapping[str, Any]) -> str:
    """Hash of everything in a request apart from its key."""
    canonical = json.dumps(
        to_jsonable_python(
            {"record_type": record_type, "operation": operation, "actor": actor, "params": params}
        ),
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


class RecordEngine:
    def __init__(
        self,
        storage: Storage,
        record_types: Iterable[RecordType[Any] | type[RecordType[Any]]],
        *,
        idempotency_retention: timedelta = timedelta(hours=24),
    ) -> None:
        self.storage = storage
        self.idempotency_retention = idempotency_retention
        """How long a stored idempotency key protects retries."""
        self.outbox_written: Callable[[], None] | None = None
        """Called after a commit that wrote outbox entries (the service's relay nudge)."""
        self.max_event_size: int | None = None
        """Refuse a change whose event is larger than this many bytes (the hub's limit).

        ``RecordHubService`` sets it from its transport when it starts; ``None``
        means no limit is known and nothing is refused for size.
        """
        self._types: dict[str, RecordType[Any]] = {}
        for item in record_types:
            instance = item() if isinstance(item, type) else item
            if not isinstance(instance, RecordType):
                raise TypeError(f"{item!r} is not a RecordType")
            if instance.name in self._types:
                raise ValueError(f"record type {instance.name!r} registered twice")
            self._types[instance.name] = instance
        tables = [rt.table for rt in self._types.values()]
        if len(set(tables)) != len(tables):
            raise ValueError("two record types use the same table")

    @property
    def record_types(self) -> list[RecordType[Any]]:
        return list(self._types.values())

    def resolve(self, ref: RecordTypeRef) -> RecordType[Any]:
        name = ref if isinstance(ref, str) else ref.name
        try:
            return self._types[name]
        except KeyError:
            raise NotFoundError(f"record type {name!r} is not registered") from None

    # ------------------------------------------------------------------ units of work

    async def run(
        self,
        actor: str,
        operation: str,
        work: Callable[[HookContext], Awaitable[T]],
        *,
        idempotency: _Idempotency | None = None,
    ) -> T:
        """Run ``work`` in one transaction; its change events go to the outbox with it.

        With ``idempotency``, a request whose key is already stored returns the
        stored outcome instead of running again (see ``_Idempotency``).
        """
        if not actor:
            raise InvalidDataError("an actor is required for changes")
        lock = (idempotency.record_type, idempotency.key) if idempotency else None
        async with self.storage.transaction(idempotency_lock=lock) as tx:
            if idempotency is not None:
                stored = await tx.get_idempotency(idempotency.record_type, idempotency.key)
                if stored is not None and stored.created_at >= _now() - self.idempotency_retention:
                    if stored.fingerprint != idempotency.fingerprint:
                        raise IdempotencyKeyReusedError(
                            f"idempotency key {idempotency.key!r} was already used "
                            "for a different request"
                        )
                    result: T = idempotency.replay(stored.outcome)
                    return result
            unit = UnitOfWork(self, tx, actor, operation)
            result = await work(unit)
            if idempotency is not None:
                await tx.put_idempotency(
                    IdempotencyEntry(
                        record_type=idempotency.record_type,
                        key=idempotency.key,
                        fingerprint=idempotency.fingerprint,
                        operation=idempotency.operation,
                        outcome=to_jsonable_python(result),
                        created_at=_now(),
                    )
                )
        await self._after_commit(unit.events)
        return result

    def _idempotency(
        self,
        record_type: RecordType[Any],
        operation: str,
        actor: str,
        key: str | None,
        params: Mapping[str, Any],
        replay: Callable[[Any], Any],
    ) -> _Idempotency | None:
        if key is None:
            return None
        if not 0 < len(key) <= MAX_IDEMPOTENCY_KEY_LENGTH:
            raise InvalidDataError(
                f"an idempotency key must be 1 to {MAX_IDEMPOTENCY_KEY_LENGTH} characters"
            )
        return _Idempotency(
            record_type=record_type.name,
            key=key,
            fingerprint=_fingerprint(record_type.name, operation, actor, params),
            operation=operation,
            replay=replay,
        )

    @staticmethod
    def _replay_record(record_type: RecordType[Any]) -> Callable[[Any], Any]:
        return record_type.record_model().model_validate

    async def _after_commit(self, events: list[tuple[RecordType[Any], ChangeEvent[Any]]]) -> None:
        if events and self.outbox_written is not None:
            self.outbox_written()
        for record_type, event in events:
            try:
                await record_type.on_committed(event)
            except Exception:
                log.exception("%s.on_committed failed", type(record_type).__name__)

    # ------------------------------------------------------------------ client-facing operations

    async def create(
        self,
        ref: RecordTypeRef,
        data: RecordData | Mapping[str, Any],
        *,
        actor: str,
        idempotency_key: str | None = None,
    ) -> Record[Any]:
        rt = self.resolve(ref)
        idem = None
        if idempotency_key is not None:
            params = {"data": rt.coerce_data(data).model_dump(mode="json")}
            idem = self._idempotency(
                rt, "create", actor, idempotency_key, params, self._replay_record(rt)
            )
        return await self.run(actor, "create", lambda ctx: ctx.create(rt, data), idempotency=idem)

    async def update(
        self,
        ref: RecordTypeRef,
        record_id: UUID,
        data: RecordData | Mapping[str, Any],
        *,
        expected_version: int,
        actor: str,
        idempotency_key: str | None = None,
    ) -> Record[Any]:
        """A client update: only allowed while the status is in ``editable_statuses``."""
        rt = self.resolve(ref)

        async def work(ctx: HookContext) -> Record[Any]:
            assert isinstance(ctx, UnitOfWork)
            return await ctx.update_record(
                rt, record_id, data, expected_version=expected_version, client=True
            )

        idem = None
        if idempotency_key is not None:
            params = {
                "id": str(record_id),
                "expected_version": expected_version,
                "data": rt.coerce_data(data).model_dump(mode="json"),
            }
            idem = self._idempotency(
                rt, "update", actor, idempotency_key, params, self._replay_record(rt)
            )
        return await self.run(actor, "update", work, idempotency=idem)

    async def delete(
        self,
        ref: RecordTypeRef,
        record_id: UUID,
        *,
        expected_version: int | None = None,
        actor: str,
        idempotency_key: str | None = None,
    ) -> Record[Any]:
        rt = self.resolve(ref)
        idem = None
        if idempotency_key is not None:
            params = {"id": str(record_id), "expected_version": expected_version}
            idem = self._idempotency(
                rt, "delete", actor, idempotency_key, params, self._replay_record(rt)
            )
        return await self.run(
            actor,
            "delete",
            lambda ctx: ctx.delete(rt, record_id, expected_version=expected_version),
            idempotency=idem,
        )

    async def get(self, ref: RecordTypeRef, record_id: UUID) -> Record[Any]:
        record_type = self.resolve(ref)
        async with self.storage.transaction() as tx:
            record = await tx.get(type(record_type), record_id)
        if record is None:
            raise NotFoundError(f"{record_type.name} {record_id} not found")
        return record

    async def history(self, ref: RecordTypeRef, record_id: UUID) -> list[Record[Any]]:
        record_type = self.resolve(ref)
        async with self.storage.transaction() as tx:
            versions = await tx.history(type(record_type), record_id)
        if not versions:
            raise NotFoundError(f"{record_type.name} {record_id} not found")
        return versions

    async def query(
        self,
        ref: RecordTypeRef,
        keys: Mapping[str, str] | None = None,
        *,
        include_deleted: bool = False,
    ) -> list[Record[Any]]:
        record_type = self.resolve(ref)
        pattern = record_type.key_pattern(keys)
        async with self.storage.transaction() as tx:
            return await tx.query(type(record_type), pattern, include_deleted=include_deleted)

    async def call(
        self,
        ref: RecordTypeRef,
        operation: str,
        params: BaseModel | Mapping[str, Any],
        *,
        actor: str,
        idempotency_key: str | None = None,
    ) -> Any:
        """Run a custom operation declared with ``@operation``."""
        record_type = self.resolve(ref)
        spec = record_type.operations.get(operation)
        if spec is None:
            raise UnknownOperationError(f"{record_type.name} has no operation {operation!r}")
        if not isinstance(params, spec.params):
            params = spec.params.model_validate(
                params.model_dump() if isinstance(params, BaseModel) else params
            )
        method = getattr(record_type, spec.method_name)
        idem = None
        if idempotency_key is not None:
            result_type = spec.result if spec.result is not None else Any
            idem = self._idempotency(
                record_type,
                operation,
                actor,
                idempotency_key,
                params.model_dump(mode="json"),
                TypeAdapter(result_type).validate_python,
            )
        return await self.run(actor, operation, lambda ctx: method(params, ctx), idempotency=idem)


class UnitOfWork(HookContext):
    """``HookContext`` implementation bound to one storage transaction."""

    def __init__(
        self, engine: RecordEngine, tx: StorageTransaction, actor: str, operation: str
    ) -> None:
        self.actor = actor
        self.operation = operation
        self.events: list[tuple[RecordType[Any], ChangeEvent[Any]]] = []
        self._engine = engine
        self._tx = tx
        self._depth = 0

    @contextmanager
    def _nested(self) -> Iterator[None]:
        if self._depth >= MAX_HOOK_DEPTH:
            raise RecordHubError(
                f"hooks nested more than {MAX_HOOK_DEPTH} levels deep; check for a hook loop"
            )
        self._depth += 1
        try:
            yield
        finally:
            self._depth -= 1

    async def _emit(
        self,
        record_type: RecordType[Any],
        change: ChangeType,
        record: Record[Any],
        previous_keys: dict[str, str] | None = None,
    ) -> None:
        event = record_type.event_model()(change=change, record=record, previous_keys=previous_keys)
        payload = event.model_dump_json().encode()
        limit = self._engine.max_event_size
        if limit is not None and len(payload) > limit:
            raise MessageTooLargeError(
                f"change event of {len(payload)} bytes for {record_type.name} {record.id} "
                f"v{record.version} exceeds the hub's message size limit of {limit} bytes"
            )
        await self._tx.add_outbox(
            OutboxEntry(
                seq=None,
                record_type=record_type.name,
                record_id=record.id,
                version=record.version,
                keys=record_type.key_values(record.data),
                previous_keys=(
                    tuple(previous_keys[f] for f in record_type.key_fields)
                    if previous_keys is not None
                    else None
                ),
                payload=payload,
            )
        )
        self.events.append((record_type, event))

    @staticmethod
    def _check_status(record_type: RecordType[Any], status: str) -> None:
        if status not in record_type.statuses:
            raise InvalidDataError(
                f"{record_type.name}: unknown status {status!r}; "
                f"allowed: {sorted(record_type.statuses)}"
            )
        if status == Status.DELETED:
            raise InvalidDataError("use delete to mark a record deleted")

    # ------------------------------------------------------------------ reads

    async def get(
        self, record_type: RecordTypeRef, record_id: UUID, *, lock: bool = False
    ) -> Record[Any]:
        rt = self._engine.resolve(record_type)
        record = await self._tx.get(type(rt), record_id, for_update=lock)
        if record is None:
            raise NotFoundError(f"{rt.name} {record_id} not found")
        return record

    async def history(self, record_type: RecordTypeRef, record_id: UUID) -> list[Record[Any]]:
        rt = self._engine.resolve(record_type)
        versions = await self._tx.history(type(rt), record_id)
        if not versions:
            raise NotFoundError(f"{rt.name} {record_id} not found")
        return versions

    async def query(
        self,
        record_type: RecordTypeRef,
        keys: Mapping[str, str] | None = None,
        *,
        include_deleted: bool = False,
    ) -> list[Record[Any]]:
        rt = self._engine.resolve(record_type)
        return await self._tx.query(type(rt), rt.key_pattern(keys), include_deleted=include_deleted)

    # ------------------------------------------------------------------ writes

    async def create(
        self,
        record_type: RecordTypeRef,
        data: RecordData | Mapping[str, Any],
        *,
        status: str = Status.ACTIVE,
    ) -> Record[Any]:
        rt = self._engine.resolve(record_type)
        self._check_status(rt, status)
        with self._nested():
            value = rt.coerce_data(data)
            value = await rt.validate(value, self, None)
            rt.key_values(value)
            await rt.before_create(value, self)
            now = _now()
            record = rt.record_model()(
                record_type=rt.name,
                id=uuid4(),
                version=1,
                status=status,
                data=value,
                created_at=now,
                created_by=self.actor,
                updated_at=now,
                updated_by=self.actor,
                operation=self.operation,
            )
            await self._tx.insert(type(rt), record)
            await self._emit(rt, ChangeType.CREATED, record)
            await rt.after_create(record, self)
            return record

    async def update(
        self,
        record_type: RecordTypeRef,
        record_id: UUID,
        data: RecordData | Mapping[str, Any] | None = None,
        *,
        status: str | None = None,
        expected_version: int | None = None,
    ) -> Record[Any]:
        return await self.update_record(
            record_type, record_id, data, status=status, expected_version=expected_version
        )

    async def update_record(
        self,
        record_type: RecordTypeRef,
        record_id: UUID,
        data: RecordData | Mapping[str, Any] | None = None,
        *,
        status: str | None = None,
        expected_version: int | None = None,
        client: bool = False,
    ) -> Record[Any]:
        rt = self._engine.resolve(record_type)
        if data is None and status is None:
            raise InvalidDataError("update needs new data, a new status, or both")
        if status is not None:
            self._check_status(rt, status)
        with self._nested():
            current = await self._tx.get(type(rt), record_id, for_update=True)
            if current is None:
                raise NotFoundError(f"{rt.name} {record_id} not found")
            if expected_version is not None and current.version != expected_version:
                raise ConflictError(
                    f"{rt.name} {record_id} is at version {current.version}, "
                    f"expected {expected_version}"
                )
            if current.status == Status.DELETED:
                raise RejectedError(f"{rt.name} {record_id} is deleted and cannot change")
            if client and current.status not in rt.editable_statuses:
                raise RejectedError(
                    f"{rt.name} {record_id} cannot be updated while {current.status!r}"
                )

            if data is None:
                value = current.data
            else:
                value = await rt.validate(rt.coerce_data(data), self, current)
            old_keys = rt.key_values(current.data)
            new_keys = rt.key_values(value)
            keys_changed = old_keys != new_keys
            if keys_changed and not rt.key_fields_mutable:
                raise RejectedError(
                    f"{rt.name}: key fields {list(rt.key_fields)} cannot change on update"
                )
            await rt.before_update(current, value, self)
            record = current.model_copy(
                update={
                    "version": current.version + 1,
                    "status": status or current.status,
                    "data": value,
                    "updated_at": _now(),
                    "updated_by": self.actor,
                    "operation": self.operation,
                }
            )
            await self._tx.append(type(rt), record, expected_version=current.version)
            await self._emit(
                rt,
                ChangeType.UPDATED,
                record,
                previous_keys=rt.keys_dict(old_keys) if keys_changed else None,
            )
            await rt.after_update(current, record, self)
            return record

    async def delete(
        self,
        record_type: RecordTypeRef,
        record_id: UUID,
        *,
        expected_version: int | None = None,
    ) -> Record[Any]:
        rt = self._engine.resolve(record_type)
        with self._nested():
            current = await self._tx.get(type(rt), record_id, for_update=True)
            if current is None:
                raise NotFoundError(f"{rt.name} {record_id} not found")
            if expected_version is not None and current.version != expected_version:
                raise ConflictError(
                    f"{rt.name} {record_id} is at version {current.version}, "
                    f"expected {expected_version}"
                )
            if current.status == Status.DELETED:
                raise RejectedError(f"{rt.name} {record_id} is already deleted")
            await rt.before_delete(current, self)
            record = current.model_copy(
                update={
                    "version": current.version + 1,
                    "status": Status.DELETED.value,
                    "updated_at": _now(),
                    "updated_by": self.actor,
                    "operation": self.operation,
                }
            )
            await self._tx.append(type(rt), record, expected_version=current.version)
            await self._emit(rt, ChangeType.DELETED, record)
            await rt.after_delete(current, record, self)
            return record

"""``RecordHubService``: serves a set of record types over a transport."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
from collections.abc import Awaitable, Callable, Iterable
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from functools import partial
from types import TracebackType
from typing import Any, Self

from pydantic import ValidationError
from pydantic_core import to_jsonable_python

from recordhub.core.channels import request_channel
from recordhub.core.protocol import (
    BUILTIN_PARAMS,
    MUTATING_BUILTINS,
    CreateParams,
    DeleteParams,
    ErrorInfo,
    GetParams,
    HistoryParams,
    QueryParams,
    ReplyEnvelope,
    RequestEnvelope,
    UpdateParams,
)
from recordhub.core.record_type import RecordType
from recordhub.errors import (
    InvalidDataError,
    MessageTooLargeError,
    RecordHubError,
    UnknownOperationError,
)
from recordhub.service.engine import RecordEngine
from recordhub.service.relay import DroppedEventCallback, OutboxRelay
from recordhub.storage.base import Storage
from recordhub.transport.base import Transport

log = logging.getLogger("recordhub.service")


def _seconds(name: str, value: timedelta | float) -> float:
    """A positive, finite duration in seconds, from a ``timedelta`` or a number."""
    if isinstance(value, bool) or not isinstance(value, (int, float, timedelta)):
        raise ValueError(f"{name} must be a timedelta or a number of seconds, not {value!r}")
    seconds = value.total_seconds() if isinstance(value, timedelta) else float(value)
    if not (seconds > 0 and math.isfinite(seconds)):
        raise ValueError(f"{name} must be positive and finite, not {value!r}")
    return seconds


def _count(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a whole number of at least 1, not {value!r}")
    return value


class RecordHubService:
    """Serves the given record types: answers requests and publishes change events.

    Change events are written to the database's outbox with each change, and the
    service's relay publishes them: at least once, in version order per record.
    Subscribers may see an event twice; feeds discard versions they have seen.

    Run several instances against the same database and hub to scale out; each
    request is handled by one instance, and storage-level version checks keep
    concurrent changes safe. For each record type one instance at a time
    publishes, and another takes over if it stops.

    Writes may carry an idempotency key; a retry with the same key returns the
    first attempt's result. Keys are kept for ``idempotency_retention`` and then
    deleted by the service.

    Settings (all optional; the defaults suit most deployments). Durations are a
    ``timedelta`` or a number of seconds:

    * ``outbox_poll_interval`` (0.5 s): how often the relay checks the outbox
      when nothing nudges it, for example for changes made by another process.
    * ``outbox_claim_interval`` (2 s): how often an instance tries to take over
      publishing a record type another instance leads; bounds the takeover time
      when that instance stops.
    * ``outbox_batch_size`` (100): the most events the relay publishes per batch.
    * ``idempotency_retention`` (24 h): how long idempotency keys are kept.
    * ``idempotency_cleanup_interval`` (600 s): how often expired keys are deleted.

    Invalid values raise ``ValueError`` naming the setting. When it has started,
    the service logs one INFO line with its storage, hub and settings (no
    passwords; user names masked).

    By default the service opens and closes the storage and transport. Pass
    ``manage_connections=False`` if they are shared with other code that
    manages them.

    If ``start()`` fails or is cancelled part-way (also inside ``async with``),
    it releases everything it opened before the error propagates: its request
    handlers always, and the storage and transport only when it manages them.
    ``start()`` can then be called again.
    """

    def __init__(
        self,
        *,
        storage: Storage,
        transport: Transport,
        record_types: Iterable[RecordType[Any] | type[RecordType[Any]]],
        prefix: str = "recordhub",
        manage_connections: bool = True,
        idempotency_retention: timedelta | float = timedelta(hours=24),
        outbox_poll_interval: timedelta | float = OutboxRelay.POLL_INTERVAL,
        outbox_claim_interval: timedelta | float = OutboxRelay.CLAIM_INTERVAL,
        outbox_batch_size: int = 100,
        idempotency_cleanup_interval: timedelta | float = 600.0,
        on_event_dropped: DroppedEventCallback | None = None,
    ) -> None:
        if not prefix:
            raise ValueError("prefix must not be empty")
        retention = _seconds("idempotency_retention", idempotency_retention)
        self._settings = {
            "outbox_poll_interval": _seconds("outbox_poll_interval", outbox_poll_interval),
            "outbox_claim_interval": _seconds("outbox_claim_interval", outbox_claim_interval),
            "outbox_batch_size": _count("outbox_batch_size", outbox_batch_size),
            "idempotency_cleanup_interval": _seconds(
                "idempotency_cleanup_interval", idempotency_cleanup_interval
            ),
            "idempotency_retention": retention,
        }
        self.prefix = prefix
        self.transport = transport
        self.engine = RecordEngine(
            storage, record_types, idempotency_retention=timedelta(seconds=retention)
        )
        self.relay = OutboxRelay(
            storage,
            transport,
            prefix,
            {rt.name: rt for rt in self.engine.record_types},
            poll_interval=self._settings["outbox_poll_interval"],
            claim_interval=self._settings["outbox_claim_interval"],
            batch_size=int(self._settings["outbox_batch_size"]),
            on_dropped=on_event_dropped,
        )
        self.engine.outbox_written = self.relay.nudge
        self._manage = manage_connections
        self._exit_stack: AsyncExitStack | None = None
        self._started = False
        self._cleanup_interval = self._settings["idempotency_cleanup_interval"]
        self._purge_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._started:
            return
        storage = self.engine.storage
        async with AsyncExitStack() as stack:
            if self._manage:
                await storage.open()
                stack.push_async_callback(_release, storage.close, "storage")
            await storage.register([type(rt) for rt in self.engine.record_types])
            if self._manage:
                await self.transport.connect()
                stack.push_async_callback(_release, self.transport.close, "transport")
            # Changes whose event the hub would refuse are refused before they are saved.
            self.engine.max_event_size = self.transport.max_message_size
            stack.callback(setattr, self.engine, "max_event_size", None)
            for rt in self.engine.record_types:
                for op in [*BUILTIN_PARAMS, *rt.operations]:
                    channel = request_channel(self.prefix, rt.name, op)
                    sub = await self.transport.serve(channel, partial(self._handle, rt, op))
                    stack.push_async_callback(_release, sub.cancel, "request handler")
            await self.relay.start()
            stack.push_async_callback(_release, self.relay.stop, "outbox relay")
            self._purge_task = asyncio.create_task(
                self._purge_forever(), name="recordhub idempotency cleanup"
            )
            stack.push_async_callback(_release, self._stop_purge, "idempotency cleanup")
            # Everything opened: keep it for stop() instead of unwinding now.
            self._exit_stack = stack.pop_all()
        self._started = True
        log.info("recordhub service started: %s", self._summary())

    def _summary(self) -> str:
        settings = " ".join(
            f"{name}={value}" if name == "outbox_batch_size" else f"{name}={value:g}s"
            for name, value in self._settings.items()
        )
        return (
            f"storage=({self.engine.storage.describe()}) hub=({self.transport.describe()}) "
            f"prefix={self.prefix} "
            f"record_types={','.join(rt.name for rt in self.engine.record_types)} {settings}"
        )

    # ------------------------------------------------------------------ idempotency cleanup

    async def _purge_expired_keys(self) -> int:
        cutoff = datetime.now(UTC) - self.engine.idempotency_retention
        return await self.engine.storage.purge_idempotency(cutoff)

    async def _purge_forever(self) -> None:
        while True:
            await asyncio.sleep(self._cleanup_interval)
            try:
                removed = await self._purge_expired_keys()
                if removed:
                    log.debug("removed %d expired idempotency keys", removed)
            except Exception:
                log.exception("idempotency key cleanup failed; will retry")

    async def _stop_purge(self) -> None:
        task, self._purge_task = self._purge_task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def stop(self) -> None:
        stack, self._exit_stack = self._exit_stack, None
        self._started = False
        if stack is not None:
            await stack.aclose()

    async def serve_forever(self) -> None:
        """Start, then run until cancelled."""
        await self.start()
        try:
            await asyncio.Event().wait()
        finally:
            await self.stop()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.stop()

    # ------------------------------------------------------------------ requests

    async def _handle(self, record_type: RecordType[Any], operation: str, payload: bytes) -> bytes:
        try:
            request = RequestEnvelope.model_validate_json(payload)
            result = await self._dispatch(record_type, operation, request)
            reply = ReplyEnvelope(ok=True, result=to_jsonable_python(result))
        except RecordHubError as e:
            reply = ReplyEnvelope(ok=False, error=ErrorInfo(code=e.code, message=str(e)))
        except ValidationError as e:
            reply = ReplyEnvelope(
                ok=False, error=ErrorInfo(code=InvalidDataError.code, message=str(e))
            )
        except Exception:
            log.exception("%s.%s failed", record_type.name, operation)
            reply = ReplyEnvelope(
                ok=False, error=ErrorInfo(code=RecordHubError.code, message="internal error")
            )
        encoded = reply.model_dump_json().encode()
        limit = self.transport.max_message_size
        if limit is not None and len(encoded) > limit:
            log.warning(
                "%s.%s: reply of %d bytes exceeds the hub's limit of %d bytes; sending an error",
                record_type.name,
                operation,
                len(encoded),
                limit,
            )
            message = (
                f"reply of {len(encoded)} bytes exceeds the hub's message size limit of "
                f"{limit} bytes"
            )
            error = ErrorInfo(code=MessageTooLargeError.code, message=message)
            encoded = ReplyEnvelope(ok=False, error=error).model_dump_json().encode()
        return encoded

    async def _dispatch(self, rt: RecordType[Any], operation: str, request: RequestEnvelope) -> Any:
        engine = self.engine
        mutating = operation in MUTATING_BUILTINS or operation in rt.operations
        actor = request.actor or ""
        if mutating and not actor:
            raise InvalidDataError(f"{operation} requires an actor")

        match operation:
            case "create":
                create = CreateParams.model_validate(request.params)
                return await engine.create(
                    rt, create.data, actor=actor, idempotency_key=request.idempotency_key
                )
            case "get":
                get = GetParams.model_validate(request.params)
                return await engine.get(rt, get.id)
            case "history":
                hist = HistoryParams.model_validate(request.params)
                return await engine.history(rt, hist.id)
            case "query":
                query = QueryParams.model_validate(request.params)
                return await engine.query(rt, query.keys, include_deleted=query.include_deleted)
            case "update":
                update = UpdateParams.model_validate(request.params)
                return await engine.update(
                    rt,
                    update.id,
                    update.data,
                    expected_version=update.expected_version,
                    actor=actor,
                    idempotency_key=request.idempotency_key,
                )
            case "delete":
                delete = DeleteParams.model_validate(request.params)
                return await engine.delete(
                    rt,
                    delete.id,
                    expected_version=delete.expected_version,
                    actor=actor,
                    idempotency_key=request.idempotency_key,
                )
        if operation in rt.operations:
            return await engine.call(
                rt, operation, request.params, actor=actor, idempotency_key=request.idempotency_key
            )
        raise UnknownOperationError(f"{rt.name} has no operation {operation!r}")


async def _release(close: Callable[[], Awaitable[None]], what: str) -> None:
    """Run one cleanup step; log its failure instead of hiding the original error."""
    try:
        await close()
    except Exception:
        log.exception("error while releasing %s", what)

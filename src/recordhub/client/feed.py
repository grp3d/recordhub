"""``Feed``: a snapshot of matching records kept up to date by change events."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
from collections.abc import Mapping
from types import MappingProxyType, TracebackType
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Literal, Self
from uuid import UUID

from recordhub.core.channels import change_pattern
from recordhub.core.record import ChangeEvent, ChangeType, DataT, Record, Status
from recordhub.errors import NotFoundError
from recordhub.transport.base import Subscription

if TYPE_CHECKING:
    from recordhub.client.client import RecordClient

log = logging.getLogger("recordhub.feed")

_CLOSED = object()

FeedState = Literal["new", "open", "closed"]


class Feed(Generic[DataT]):
    """Live view of the records matching a key filter.

    On entry it subscribes to change events *first*, then loads the snapshot,
    so nothing that happens in between is missed. Events are applied as you
    iterate:

    * an event older than or equal to what the feed already holds is skipped,
      so duplicates and out-of-order deliveries are harmless;
    * a record that stops matching (it was deleted, or its key fields moved)
      is removed from ``records`` and its event is still yielded;
    * events for records that never matched are skipped.

    When the transport reconnects, the feed reloads the snapshot in the
    background and yields synthetic events for whatever changed while it was
    disconnected. If the service isn't reachable yet, it keeps retrying with
    backoff (first retry within half a second, capped at 30 seconds), logging
    each failure, until the reload succeeds or the feed is closed. Call
    ``resync()`` for a single reload on demand.

    A feed is single-use: open it once (or use ``async with``); after
    ``close()``, create a new one with ``client.watch()``.

    ``records`` reflects the events yielded so far.
    """

    # Recovery backoff, in seconds. Private: tests shorten them.
    _RETRY_INITIAL: ClassVar[float] = 0.5
    _RETRY_MAX: ClassVar[float] = 30.0

    def __init__(
        self,
        client: RecordClient[DataT],
        keys: Mapping[str, str],
        *,
        include_deleted: bool = False,
    ) -> None:
        self._client = client
        self._record_type = client.record_type
        self._keys = {k: str(v) for k, v in keys.items()}
        self._pattern = self._record_type.key_pattern(self._keys)
        self._include_deleted = include_deleted
        self._event_model = self._record_type.event_model()
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self._records: dict[UUID, Record[DataT]] = {}
        self._versions: dict[UUID, int] = {}
        self._subscription: Subscription | None = None
        self._state: FeedState = "new"
        self._recovery_task: asyncio.Task[None] | None = None
        self._resync_needed = False

    @property
    def records(self) -> Mapping[UUID, Record[DataT]]:
        return MappingProxyType(self._records)

    def matches(self, record: Record[DataT]) -> bool:
        if not self._include_deleted and record.status == Status.DELETED:
            return False
        return self._record_type.matches(self._pattern, record.data)

    # ------------------------------------------------------------------ lifecycle

    async def open(self) -> None:
        if self._state == "open":
            raise RuntimeError("feed is already open")
        if self._state == "closed":
            raise RuntimeError("feed is closed; create a new feed with client.watch()")
        transport = self._client.transport
        pattern = change_pattern(self._client.prefix, self._record_type.name, self._pattern)
        self._subscription = await transport.subscribe(pattern, self._on_message)
        try:
            snapshot = await self._client.query(include_deleted=self._include_deleted, **self._keys)
        except BaseException:
            await self._subscription.cancel()
            self._subscription = None
            raise
        for record in snapshot:
            self._records[record.id] = record
            self._versions[record.id] = record.version
        transport.add_reconnect_listener(self._on_reconnect)
        self._state = "open"

    async def close(self) -> None:
        if self._state != "open":
            return
        self._state = "closed"
        self._client.transport.remove_reconnect_listener(self._on_reconnect)
        task, self._recovery_task = self._recovery_task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self._subscription is not None:
            await self._subscription.cancel()
        self._queue.put_nowait(_CLOSED)

    async def __aenter__(self) -> Self:
        await self.open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    # ------------------------------------------------------------------ events

    async def _on_message(self, payload: bytes) -> None:
        try:
            event = self._event_model.model_validate_json(payload)
        except Exception:
            log.exception("dropping an undecodable change event")
            return
        self._queue.put_nowait(event)

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> ChangeEvent[DataT]:
        while True:
            item = await self._queue.get()
            if item is _CLOSED:
                raise StopAsyncIteration
            if self._apply(item):
                return item  # type: ignore[no-any-return]

    async def next(self, timeout: float | None = None) -> ChangeEvent[DataT]:
        """The next event, waiting at most ``timeout`` seconds (``TimeoutError`` after)."""
        return await asyncio.wait_for(self.__anext__(), timeout)

    def _apply(self, event: ChangeEvent[DataT]) -> bool:
        record = event.record
        if record.version <= self._versions.get(record.id, 0):
            return False
        self._versions[record.id] = record.version
        if self.matches(record):
            self._records[record.id] = record
            return True
        if record.id in self._records:
            del self._records[record.id]
            return True
        return False

    # ------------------------------------------------------------------ recovery

    async def _on_reconnect(self) -> None:
        """Reconnect listener: schedule a resync and return at once."""
        if self._state != "open":
            return
        self._resync_needed = True
        if self._recovery_task is None or self._recovery_task.done():
            self._recovery_task = asyncio.create_task(self._recover())

    @classmethod
    def _backoff_delay(cls, attempt: int) -> float:
        """Seconds to wait before retry ``attempt + 1``: capped exponential, equal jitter."""
        cap: float = min(cls._RETRY_MAX, cls._RETRY_INITIAL * 2.0**attempt)
        return cap / 2 + random.uniform(0, cap / 2)

    async def _recover(self) -> None:
        """Resync until it succeeds after the latest reconnect, or the feed closes."""
        attempt = 0
        while self._resync_needed and self._state == "open":
            self._resync_needed = False
            try:
                await self.resync()
                attempt = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._resync_needed = True
                delay = self._backoff_delay(attempt)
                log.warning(
                    "feed resync failed (attempt %d); retrying in %.2fs: %s",
                    attempt + 1,
                    delay,
                    exc,
                )
                attempt += 1
                await asyncio.sleep(delay)

    async def resync(self) -> None:
        """Reload the snapshot once and queue events for anything that changed meanwhile.

        Raises if the reload fails. Recovery after a reconnect retries automatically;
        call this only to force a reload.
        """
        if self._state != "open":
            return
        snapshot = await self._client.query(include_deleted=self._include_deleted, **self._keys)
        if self._state != "open":
            return  # closed while the snapshot was loading
        seen = set()
        for record in snapshot:
            seen.add(record.id)
            if record.version > self._versions.get(record.id, 0):
                self._queue.put_nowait(self._synthetic(record))
        for record_id in set(self._records) - seen:
            # Gone from the snapshot: deleted or moved to other key values.
            try:
                record = await self._client.get(record_id)
            except NotFoundError:
                continue
            if self._state != "open":
                return
            self._queue.put_nowait(self._synthetic(record))

    def _synthetic(self, record: Record[DataT]) -> ChangeEvent[DataT]:
        if record.status == Status.DELETED:
            change = ChangeType.DELETED
        elif record.id in self._records:
            change = ChangeType.UPDATED
        else:
            change = ChangeType.CREATED
        return self._event_model(change=change, record=record)

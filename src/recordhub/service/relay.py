"""The outbox relay: publishes committed change events from the storage's outbox.

Every service runs one. For each record type, exactly one relay at a time leads
publishing (``OutboxLease.claim``); the others keep trying, and take over when the
leader stops or loses its database connection. The leader reads its types'
entries in outbox order, publishes each to the record's key-value topic (and to
the old key values when the record moved), then deletes it.

Delivery is at least once: an entry published just before a failure is published
again. Feeds discard versions they have already seen.

* A transport failure stops the batch at that entry; the relay backs off and
  retries from there, so a record's versions keep their order.
* A message the hub refuses by size (``MessageTooLargeError``) can never be
  published; it is logged and dropped, so later events keep flowing. Each
  destination is tried on its own, and the drop is reported once to the
  ``on_dropped`` callback, if any. The record's version stays in the database,
  and feeds pick it up when they resync. (The service refuses changes whose event
  is over the hub's limit before saving them, so this happens only when the hub's
  real limit is lower than the one the transport reports.)
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import random
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from recordhub.core.channels import change_topic
from recordhub.core.record_type import RecordType
from recordhub.errors import MessageTooLargeError, RecordHubError, TransportError
from recordhub.storage.base import OutboxEntry, OutboxLease, Storage
from recordhub.transport.base import Transport

log = logging.getLogger("recordhub.relay")


@dataclass(frozen=True)
class DroppedEvent:
    """A change event the hub refused by size when it was published, so it was dropped."""

    record_type: str
    record_id: UUID
    version: int
    size: int
    """The event's size in bytes."""
    error: str
    """The hub's refusal."""


DroppedEventCallback = Callable[[DroppedEvent], Awaitable[None] | None]


class OutboxRelay:
    """Publishes outbox entries for the given record types through ``transport``."""

    RETRY_INITIAL = 0.5
    RETRY_MAX = 30.0
    POLL_INTERVAL = 0.5
    """Seconds between outbox checks when nothing nudges the relay."""
    CLAIM_INTERVAL = 2.0
    """Seconds between attempts to lead record types another relay leads."""

    def __init__(
        self,
        storage: Storage,
        transport: Transport,
        prefix: str,
        record_types: Mapping[str, RecordType[Any]],
        *,
        poll_interval: float = POLL_INTERVAL,
        claim_interval: float = CLAIM_INTERVAL,
        batch_size: int = 100,
        on_dropped: DroppedEventCallback | None = None,
    ) -> None:
        self._storage = storage
        self._transport = transport
        self._prefix = prefix
        self._types = frozenset(record_types)
        self._poll_interval = poll_interval
        self._claim_interval = claim_interval
        self._batch_size = batch_size
        self._on_dropped = on_dropped
        self._wake = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="recordhub outbox relay")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    def nudge(self) -> None:
        """New entries were committed: publish now instead of at the next poll."""
        self._wake.set()

    @classmethod
    def backoff_delay(cls, attempt: int) -> float:
        """Equal-jitter exponential backoff, as feeds use."""
        cap: float = min(cls.RETRY_MAX, cls.RETRY_INITIAL * 2.0**attempt)
        return cap / 2 + random.uniform(0, cap / 2)

    # ------------------------------------------------------------------ the loop

    async def _run(self) -> None:
        attempt = 0
        while True:
            try:
                async with self._storage.outbox_lease() as lease:
                    await self._lead(lease)
            except asyncio.CancelledError:
                raise
            except _Retry as retry:
                attempt = 0 if retry.progressed else attempt
                await self._backoff(attempt, retry.reason)
                attempt += 1
            except RecordHubError as exc:
                await self._backoff(attempt, f"outbox unavailable: {exc}")
                attempt += 1
            except Exception:
                log.exception("outbox relay failed; restarting")
                await self._backoff(attempt, "unexpected error")
                attempt += 1

    async def _backoff(self, attempt: int, reason: str) -> None:
        delay = self.backoff_delay(attempt)
        log.warning("outbox relay retrying in %.2fs: %s", delay, reason)
        await asyncio.sleep(delay)

    async def _lead(self, lease: OutboxLease) -> None:
        loop = asyncio.get_running_loop()
        led: frozenset[str] = frozenset()
        next_claim = 0.0
        progressed = False
        while True:
            if loop.time() >= next_claim:
                led = await lease.claim(self._types) & self._types
                next_claim = loop.time() + self._claim_interval
            self._wake.clear()
            entries = await lease.fetch(led, self._batch_size) if led else []
            done, failure = await self._publish(entries)
            if done:
                await lease.remove(done)
                progressed = True
            if failure is not None:
                raise _Retry(failure, progressed)
            progressed = False
            if len(entries) == self._batch_size:
                continue
            wait = self._poll_interval if led else max(0.0, next_claim - loop.time())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), wait)

    async def _publish(self, entries: list[OutboxEntry]) -> tuple[list[int], str | None]:
        """Publish in order. Return the seqs to remove, and why it stopped early, if it did."""
        done: list[int] = []
        for entry in entries:
            assert entry.seq is not None
            try:
                refused = await self._send(entry)
            except TransportError as exc:
                return done, f"publish failed: {exc}"
            if refused is not None:
                log.error(
                    "dropping %s %s v%d: event too large for the hub (%s)",
                    entry.record_type,
                    entry.record_id,
                    entry.version,
                    refused,
                )
                await self._report(entry, refused)
            done.append(entry.seq)
        return done, None

    async def _send(self, entry: OutboxEntry) -> MessageTooLargeError | None:
        """Publish to every destination; return the size refusal, if any destination refused."""
        topics = [change_topic(self._prefix, entry.record_type, entry.keys)]
        if entry.previous_keys is not None:
            # Subscribers of the old key values need to see the record leave.
            topics.append(change_topic(self._prefix, entry.record_type, entry.previous_keys))
        refused: MessageTooLargeError | None = None
        for topic in topics:
            try:
                await self._transport.publish(topic, entry.payload)
            except MessageTooLargeError as exc:
                refused = exc
        return refused

    async def _report(self, entry: OutboxEntry, error: MessageTooLargeError) -> None:
        if self._on_dropped is None:
            return
        report = DroppedEvent(
            record_type=entry.record_type,
            record_id=entry.record_id,
            version=entry.version,
            size=len(entry.payload),
            error=str(error),
        )
        try:
            result = self._on_dropped(report)
            if inspect.isawaitable(result):
                await result
        except Exception:
            log.exception("on_event_dropped callback failed")


class _Retry(Exception):
    def __init__(self, reason: str, progressed: bool) -> None:
        super().__init__(reason)
        self.reason = reason
        self.progressed = progressed

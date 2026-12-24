"""Feeds recover after a hub reconnect even when the service is not reachable yet.

In-memory only: the reconnect is simulated with ``MemoryBroker.simulate_reconnect``.
The live-broker version is in ``test_reconnect.py``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import UUID

import pytest

from recordhub import (
    ChangeEvent,
    ChangeType,
    Feed,
    NoResponderError,
    RecordClient,
    RecordEngine,
    RecordHubError,
    RecordHubService,
    StorageUnavailableError,
)
from recordhub.storage import MemoryStorage
from recordhub.transport import MemoryBroker, MemoryTransport
from tests.record_types import ItemData, ItemType


def item(quantity: int = 1, owner: str = "o1") -> ItemData:
    return ItemData(owner=owner, category="c1", quantity=quantity)


async def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.005)


async def no_more_events(feed: Feed[Any], within: float = 0.3) -> None:
    with pytest.raises(TimeoutError):
        await feed.next(timeout=within)


class Rig:
    """A service and a client on one in-memory hub, with a service that can be stopped."""

    def __init__(self) -> None:
        self.storage = MemoryStorage()
        self.broker = MemoryBroker()
        self.service: RecordHubService | None = None
        # Writes with no service running; ``forget_events`` then drops their
        # outbox entries, giving changes nobody ever hears about.
        self.engine = RecordEngine(self.storage, [ItemType()])
        self.transport = MemoryTransport(self.broker)
        self.client: RecordClient[ItemData] = RecordClient(
            self.transport, ItemType, actor="tester", timeout=1.0
        )

    async def start_service(self) -> None:
        self.service = RecordHubService(
            storage=self.storage,
            transport=MemoryTransport(self.broker),
            record_types=[ItemType()],
        )
        await self.service.start()

    async def forget_events(self) -> None:
        """Drop unpublished events, as if they had been lost before the outbox existed."""
        async with self.storage.outbox_lease() as lease:
            entries = await lease.fetch(["item"], 1000)
            await lease.remove([e.seq for e in entries if e.seq is not None])

    async def stop_service(self) -> None:
        assert self.service is not None
        await self.service.stop()
        self.service = None

    async def writer(self) -> RecordClient[ItemData]:
        transport = MemoryTransport(self.broker)
        await transport.connect()
        return RecordClient(transport, ItemType, actor="writer", timeout=1.0)

    def wrap_requests(
        self, wrapper: Callable[[Any, bytes, Callable[..., Awaitable[bytes]]], Awaitable[bytes]]
    ) -> None:
        original = self.transport.request

        async def request(channel: Any, payload: bytes, *, timeout: float) -> bytes:
            return await wrapper(
                channel, payload, lambda: original(channel, payload, timeout=timeout)
            )

        self.transport.request = request  # type: ignore[method-assign]


@pytest.fixture
async def rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Rig]:
    monkeypatch.setattr(Feed, "_RETRY_INITIAL", 0.01, raising=False)
    monkeypatch.setattr(Feed, "_RETRY_MAX", 0.05, raising=False)
    rig = Rig()
    await rig.transport.connect()
    await rig.start_service()
    try:
        yield rig
    finally:
        if rig.service is not None:
            await rig.stop_service()
        await rig.transport.close()


def recovery_done(feed: Feed[Any]) -> bool:
    task = getattr(feed, "_recovery_task", None)
    return task is None or task.done()


async def test_feed_recovers_after_failed_resync(rig: Rig) -> None:
    before = await rig.client.create(item(quantity=1))
    doomed = await rig.client.create(item(quantity=2))
    async with rig.client.watch() as feed:
        await rig.stop_service()
        await rig.broker.simulate_reconnect()

        # Changes made while the service is unreachable, and never published.
        created = await rig.engine.create("item", item(quantity=3), actor="tester")
        created_v2 = await rig.engine.update(
            "item", created.id, item(quantity=4), expected_version=1, actor="tester"
        )
        before_v2 = await rig.engine.update(
            "item", before.id, item(quantity=5), expected_version=1, actor="tester"
        )
        deleted = await rig.engine.delete("item", doomed.id, expected_version=1, actor="tester")
        await rig.forget_events()

        await rig.start_service()

        seen: dict[UUID, ChangeEvent[ItemData]] = {}
        async with asyncio.timeout(5):
            while len(seen) < 3:
                event = await feed.next()
                assert event.record.id not in seen, "each record's latest version once"
                seen[event.record.id] = event
        await no_more_events(feed)

    assert seen[created.id].record == created_v2
    assert seen[created.id].change == ChangeType.CREATED
    assert seen[before.id].record == before_v2
    assert seen[before.id].change == ChangeType.UPDATED
    assert seen[doomed.id].record == deleted
    assert seen[doomed.id].change == ChangeType.DELETED


async def test_close_stops_recovery(rig: Rig, caplog: pytest.LogCaptureFixture) -> None:
    calls = 0

    async def counting(channel: Any, payload: bytes, send: Callable[[], Awaitable[bytes]]) -> bytes:
        nonlocal calls
        calls += 1
        return await send()

    async with rig.client.watch() as feed:
        rig.wrap_requests(counting)
        await rig.stop_service()
        with caplog.at_level(logging.WARNING, logger="recordhub.feed"):
            await rig.broker.simulate_reconnect()
            await wait_until(lambda: calls >= 2)
        assert any("feed resync failed" in r.getMessage() for r in caplog.records)

        started = time.monotonic()
        await feed.close()
        assert time.monotonic() - started < 1.0
        stopped_at = calls
        await asyncio.sleep(0.2)
        assert calls == stopped_at
        assert recovery_done(feed)


async def _failing_queries(rig: Rig, error: type[RecordHubError]) -> None:
    """While queries fail, live events still flow; once they succeed, nothing repeats."""
    fail = True
    failures = 0

    async def maybe_fail(
        channel: Any, payload: bytes, send: Callable[[], Awaitable[bytes]]
    ) -> bytes:
        nonlocal failures
        if fail and channel[-1] == "query":
            failures += 1
            raise error("simulated")
        return await send()

    writer = await rig.writer()
    async with rig.client.watch() as feed:
        rig.wrap_requests(maybe_fail)
        await rig.broker.simulate_reconnect()
        await wait_until(lambda: failures >= 1)

        created = await writer.create(item(quantity=1))
        updated = await writer.update(created, item(quantity=2))
        first = await feed.next(timeout=5)
        second = await feed.next(timeout=5)
        assert (first.change, first.record) == (ChangeType.CREATED, created)
        assert (second.change, second.record) == (ChangeType.UPDATED, updated)
        assert not recovery_done(feed), "still retrying while queries fail"

        fail = False
        await wait_until(lambda: recovery_done(feed))
        await no_more_events(feed)
        assert feed.records == {created.id: updated}


async def test_live_events_flow_during_recovery(rig: Rig) -> None:
    await _failing_queries(rig, NoResponderError)


async def test_recovers_after_non_reachability_failure(rig: Rig) -> None:
    await _failing_queries(rig, StorageUnavailableError)


async def test_one_resync_at_a_time(rig: Rig) -> None:
    active = 0
    max_active = 0
    starts = 0
    starts_after_last_reconnect = 0
    last_reconnect_done = False

    async with rig.client.watch() as feed:
        original = feed.resync

        async def tracked() -> None:
            nonlocal active, max_active, starts, starts_after_last_reconnect
            active += 1
            starts += 1
            if last_reconnect_done:
                starts_after_last_reconnect += 1
            max_active = max(max_active, active)
            try:
                await asyncio.sleep(0.01)  # widen the window for overlap
                await original()
            finally:
                active -= 1

        feed.resync = tracked  # type: ignore[method-assign]
        await rig.stop_service()
        for _ in range(5):
            await rig.broker.simulate_reconnect()
        last_reconnect_done = True
        await rig.start_service()
        await wait_until(lambda: starts_after_last_reconnect >= 1 and recovery_done(feed))

    assert max_active == 1
    assert starts_after_last_reconnect >= 1


async def test_reconnect_after_recovery_resyncs_again(rig: Rig) -> None:
    async with rig.client.watch() as feed:
        original = feed.resync
        runs = 0

        async def counted() -> None:
            nonlocal runs
            runs += 1
            await original()

        feed.resync = counted  # type: ignore[method-assign]
        await rig.broker.simulate_reconnect()
        await wait_until(lambda: runs == 1 and recovery_done(feed))
        await rig.broker.simulate_reconnect()
        await wait_until(lambda: runs == 2 and recovery_done(feed))


def test_backoff_bounds() -> None:
    def samples(attempt: int) -> list[float]:
        return [Feed._backoff_delay(attempt) for _ in range(1000)]

    assert all(0.25 <= d <= 0.5 for d in samples(0))
    assert all(2.0 <= d <= 4.0 for d in samples(3))
    for attempt in (7, 10, 50):
        assert all(15.0 <= d <= 30.0 for d in samples(attempt))

"""Feeds stay exact across reconnects, however far behind the consumer is.

A feed may still hold events the application hasn't consumed when the hub reconnects.
Recovery must end with ``feed.records`` equal to the records that really match, with
the right change kinds, and a reconnect while the feed is opening must not go unnoticed.

Lost messages are simulated at the feed: ``drop`` discards the event for a given
record version when it arrives, whatever the transport. A reconnect is simulated by
calling the client transport's reconnect notification, the same path a real reconnect
takes. Tests using ``hub`` run on every backend combination.
"""

from __future__ import annotations

import asyncio
import contextlib
import random
import time
from collections.abc import Callable
from typing import Any
from uuid import UUID

import pytest

from recordhub import (
    ChangeEvent,
    ChangeType,
    Feed,
    NotFoundError,
    RecordClient,
    RecordHubService,
    RequestTimeoutError,
    Status,
)
from recordhub.storage import MemoryStorage
from recordhub.transport import MemoryBroker, MemoryTransport
from tests.conftest import Hub
from tests.record_types import ItemData, MovableType


def item(owner: str = "o1", category: str = "c1", quantity: int = 5) -> ItemData:
    return ItemData(owner=owner, category=category, quantity=quantity)


# ---------------------------------------------------------------------- helpers


class Drops:
    """Discards chosen record versions when they reach any feed."""

    def __init__(self) -> None:
        self.targets: set[tuple[UUID, int]] = set()
        self.dropped: set[tuple[UUID, int]] = set()

    def drop(self, record_id: UUID, version: int) -> None:
        """Lose the event for ``record_id`` at ``version``. Call before the write."""
        self.targets.add((record_id, version))

    async def wait(self, timeout: float = 5.0) -> None:
        """Wait until every targeted event has arrived and been discarded."""
        await wait_until(lambda: self.targets <= self.dropped, timeout)


@pytest.fixture
def drops(monkeypatch: pytest.MonkeyPatch) -> Drops:
    drops = Drops()
    original = Feed._on_message

    async def on_message(self: Feed[Any], payload: bytes) -> None:
        try:
            event = self._event_model.model_validate_json(payload)
        except Exception:
            await original(self, payload)
            return
        key = (event.record.id, event.record.version)
        if key in drops.targets:
            drops.dropped.add(key)
            return
        await original(self, payload)

    # Patched on the class, so it must happen before the feed subscribes.
    monkeypatch.setattr(Feed, "_on_message", on_message)
    return drops


async def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.005)


async def wait_queued(feed: Feed[Any], count: int) -> None:
    """Wait until ``count`` items are queued and not yet consumed."""
    await wait_until(lambda: feed._queue.qsize() >= count)


def recovery_idle(feed: Feed[Any]) -> bool:
    task = feed._recovery_task
    return task is None or task.done()


async def reconnect(client: RecordClient[Any], feed: Feed[Any]) -> None:
    """Fire the client's reconnect notification and wait for the feed's recovery."""
    await client.transport._notify_reconnected()
    await wait_until(lambda: recovery_idle(feed))


async def drain(feed: Feed[Any], quiet: float = 0.3) -> list[ChangeEvent[Any]]:
    """Consume events until none arrives for ``quiet`` seconds."""
    events: list[ChangeEvent[Any]] = []
    while True:
        try:
            events.append(await feed.next(timeout=quiet))
        except TimeoutError:
            return events


def changes(events: list[ChangeEvent[Any]], record_id: UUID) -> list[tuple[ChangeType, int]]:
    return [(e.change, e.record.version) for e in events if e.record.id == record_id]


async def clients(hub: Hub, record_type: type = MovableType) -> tuple[Any, Any]:
    return await hub.client(record_type), await hub.client(record_type, actor=None)


# ---------------------------------------------------------------------- lagging consumer


async def test_deleted_while_create_still_queued(hub: Hub, drops: Drops) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await wait_queued(feed, 1)  # its CREATED waits, unconsumed
        drops.drop(record.id, 2)
        await writer.delete(record)
        await drops.wait()

        before = dict(feed.records)
        await reconnect(reader, feed)
        assert dict(feed.records) == before  # the view changes only as events are consumed

        events = await drain(feed)
        assert record.id not in feed.records
        assert changes(events, record.id)[-1] == (ChangeType.DELETED, 2)


async def test_moved_out_while_create_still_queued(hub: Hub, drops: Drops) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await wait_queued(feed, 1)
        drops.drop(record.id, 2)
        await writer.update(record, item(owner="elsewhere"))
        await drops.wait()

        await reconnect(reader, feed)
        events = await drain(feed)
        assert record.id not in feed.records
        assert changes(events, record.id) == [(ChangeType.CREATED, 1), (ChangeType.UPDATED, 2)]


async def test_updated_while_create_still_queued(hub: Hub, drops: Drops) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await wait_queued(feed, 1)
        drops.drop(record.id, 2)
        updated = await writer.update(record, item(quantity=7))
        await drops.wait()

        await reconnect(reader, feed)
        events = await drain(feed)
        assert changes(events, record.id) == [(ChangeType.CREATED, 1), (ChangeType.UPDATED, 2)]
        assert feed.records == {record.id: updated}


async def test_recovery_when_caught_up_yields_nothing(hub: Hub) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await feed.next(timeout=5)
        await reconnect(reader, feed)
        assert await drain(feed) == []
        assert feed.records == {record.id: record}


async def test_deleted_while_disconnected_with_include_deleted(hub: Hub, drops: Drops) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1", include_deleted=True) as feed:
        record = await writer.create(item())
        await feed.next(timeout=5)
        drops.drop(record.id, 2)
        deleted = await writer.delete(record)
        await drops.wait()

        await reconnect(reader, feed)
        events = await drain(feed)
        assert changes(events, record.id) == [(ChangeType.DELETED, 2)]
        assert feed.records[record.id] == deleted
        assert feed.records[record.id].status == Status.DELETED


async def test_manual_resync_while_recovery_pending(hub: Hub, drops: Drops) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await feed.next(timeout=5)
        drops.drop(record.id, 2)
        await writer.update(record, item(quantity=7))
        await drops.wait()

        await reconnect(reader, feed)  # automatic recovery
        await feed.resync()  # and one by hand
        events = await drain(feed)
        assert changes(events, record.id) == [(ChangeType.UPDATED, 2)]


async def test_live_event_after_reload_is_not_overwritten(
    hub: Hub, drops: Drops, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await feed.next(timeout=5)
        drops.drop(record.id, 2)
        v2 = await writer.update(record, item(quantity=7))
        await drops.wait()

        original = reader.query
        newest: list[Any] = []

        async def query(**kwargs: Any) -> Any:
            snapshot = await original(**kwargs)  # holds version 2
            newest.append(await writer.update(v2, item(quantity=9)))  # version 3, live
            await wait_queued(feed, 1)
            return snapshot

        monkeypatch.setattr(reader, "query", query)
        await feed.resync()
        events = await drain(feed)
        assert changes(events, record.id) == [(ChangeType.UPDATED, 3)]
        assert feed.records == {record.id: newest[0]}


async def test_close_during_recovery(hub: Hub, drops: Drops) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        first = await writer.create(item())
        second = await writer.create(item())
        for _ in range(2):
            await feed.next(timeout=5)
        for record in (first, second):
            drops.drop(record.id, 2)
            await writer.update(record, item(quantity=7))
        await drops.wait()

        # (b) a recovery reached, with one synthetic event consumed and one still pending
        await reconnect(reader, feed)
        await feed.next(timeout=5)
    await asyncio.wait_for(_consume_all(feed), timeout=5)  # ends, no error
    assert recovery_idle(feed)

    # (a) a recovery queued but not reached when the feed closes
    async with reader.watch(owner="o1") as feed2:
        drops.drop(first.id, 3)
        await writer.update(await reader.get(first.id), item(quantity=8))
        await drops.wait()
        await reconnect(reader, feed2)
    await asyncio.wait_for(_consume_all(feed2), timeout=5)
    assert recovery_idle(feed2)


async def _consume_all(feed: Feed[Any]) -> None:
    async for _ in feed:
        pass


async def test_unfetchable_record_is_removed_without_event(
    hub: Hub, drops: Drops, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await feed.next(timeout=5)
        drops.drop(record.id, 2)
        await writer.update(record, item(owner="elsewhere"))  # leaves the snapshot
        await drops.wait()

        original = reader.get

        async def get(record_id: UUID) -> Any:
            if record_id == record.id:
                raise NotFoundError(f"{record_id} not found")
            return await original(record_id)

        monkeypatch.setattr(reader, "get", get)
        await reconnect(reader, feed)
        assert await drain(feed) == []
        assert record.id not in feed.records


async def test_timeout_around_marker_loses_nothing(hub: Hub, drops: Drops) -> None:
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        records = [await writer.create(item()) for _ in range(3)]
        for _ in records:
            await feed.next(timeout=5)
        for record in records:
            drops.drop(record.id, 2)
            await writer.update(record, item(quantity=7))
        await drops.wait()

        await reconnect(reader, feed)
        received: list[ChangeEvent[Any]] = []
        deadline = time.monotonic() + 5
        while len(received) < len(records) and time.monotonic() < deadline:
            try:
                received.append(await feed.next(timeout=0.0005))
            except TimeoutError:
                await asyncio.sleep(0)
        assert sorted((e.record.id, e.change, e.record.version) for e in received) == sorted(
            (r.id, ChangeType.UPDATED, 2) for r in records
        )
        assert await drain(feed) == []
        assert {r.id: r.version for r in feed.records.values()} == {r.id: 2 for r in records}


# ---------------------------------------------------------------------- overlapping recoveries


async def test_record_restored_by_earlier_recovery_then_deleted(hub: Hub, drops: Drops) -> None:
    """A second recovery must account for records an earlier, unread one will restore."""
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        record = await writer.create(item())
        await feed.next(timeout=5)
        moved = await writer.update(record, item(owner="elsewhere"))  # delivered, unread
        await wait_queued(feed, 1)
        drops.drop(record.id, 3)
        back = await writer.update(moved, item())  # lost
        await drops.wait()
        await reconnect(reader, feed)  # first recovery: restores the record, unread

        drops.drop(record.id, 4)
        await writer.delete(back)  # lost
        await drops.wait()
        left = await feed.next(timeout=5)  # the move away: the record leaves the view
        assert (left.record.id, left.record.version) == (record.id, 2)
        assert record.id not in feed.records

        await reconnect(reader, feed)  # second recovery, with the first still unread
        events = await drain(feed)
        assert record.id not in feed.records
        assert changes(events, record.id)[-1] == (ChangeType.DELETED, 4)


async def test_late_event_while_recovery_fetches(
    hub: Hub, drops: Drops, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An event that arrives while a recovery fetches records is accounted for too."""
    writer, reader = await clients(hub)
    async with reader.watch(owner="o1") as feed:
        gone = await writer.create(item())  # leaves the filter: the recovery fetches it
        await feed.next(timeout=5)
        drops.drop(gone.id, 2)
        await writer.update(gone, item(owner="elsewhere"))
        late = await writer.create(item(owner="elsewhere"))  # never matched so far
        drops.drop(late.id, 2)
        arrived = await writer.update(late, item())  # moves in; its event comes late
        drops.drop(late.id, 3)
        await writer.delete(arrived)  # lost
        await drops.wait()

        original = reader.get
        injected: list[bool] = []

        async def get(record_id: UUID) -> Any:
            if record_id == gone.id and not injected:
                injected.append(True)
                stale = feed._event_model(change=ChangeType.UPDATED, record=arrived)
                drops.targets.discard((late.id, 2))
                await feed._on_message(stale.model_dump_json().encode())
            return await original(record_id)

        monkeypatch.setattr(reader, "get", get)
        await reconnect(reader, feed)
        events = await drain(feed)
        assert injected
        assert late.id not in feed.records
        assert gone.id not in feed.records
        assert changes(events, late.id)[-1] == (ChangeType.DELETED, 3)


# ---------------------------------------------------------------------- reconnect while opening


def wrap_request(
    monkeypatch: pytest.MonkeyPatch,
    client: RecordClient[Any],
    around: Callable[[Callable[[], Any]], Any],
) -> None:
    """Route every request of ``client`` through ``around(call)``."""
    transport = client.transport
    original = transport.request

    async def request(channel: Any, payload: bytes, *, timeout: float) -> bytes:
        result: bytes = await around(lambda: original(channel, payload, timeout=timeout))
        return result

    monkeypatch.setattr(transport, "request", request)


async def test_reconnect_while_opening_triggers_recovery(
    hub: Hub, drops: Drops, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer, reader = await clients(hub)
    record = await writer.create(item())
    updated: list[Any] = []

    async def around(call: Callable[[], Any]) -> bytes:
        reply: bytes = await call()  # the snapshot, still holding version 1
        if updated:
            return reply  # only the opening request; later ones are the recovery's
        drops.drop(record.id, 2)
        updated.append(await writer.update(record, item(quantity=7)))
        await drops.wait()  # its event is lost
        await reader.transport._notify_reconnected()  # before open() returns
        return reply

    wrap_request(monkeypatch, reader, around)
    async with reader.watch(owner="o1") as feed:
        await wait_until(lambda: recovery_idle(feed))
        events = await drain(feed)
        assert changes(events, record.id) == [(ChangeType.UPDATED, 2)]
        assert feed.records == {record.id: updated[0]}


async def test_failed_open_after_reconnect_leaves_nothing(
    hub: Hub, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, reader = await clients(hub)

    async def around(call: Callable[[], Any]) -> bytes:
        await reader.transport._notify_reconnected()
        raise RequestTimeoutError("no reply")

    wrap_request(monkeypatch, reader, around)
    feed = reader.watch(owner="o1")
    with pytest.raises(RequestTimeoutError):
        await feed.open()
    assert feed._recovery_task is None
    assert feed._subscription is None
    assert feed._on_reconnect not in reader.transport._reconnect_listeners


async def test_open_without_reconnect_does_not_reload(
    hub: Hub, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, reader = await clients(hub)
    requests = 0

    async def around(call: Callable[[], Any]) -> bytes:
        nonlocal requests
        requests += 1
        reply: bytes = await call()
        return reply

    wrap_request(monkeypatch, reader, around)
    async with reader.watch(owner="o1") as feed:
        await asyncio.sleep(0.2)
        assert recovery_idle(feed)
    assert requests == 1


# ---------------------------------------------------------------------- randomized check

SEEDS = range(500)


async def settle(feed: Feed[Any]) -> None:
    """Consume until nothing is queued or pending and no recovery is running."""
    while True:
        if feed._queue.qsize() or feed._pending:
            with contextlib.suppress(TimeoutError):
                await feed.next(timeout=0.01)
        elif not recovery_idle(feed):
            await asyncio.sleep(0.001)
        else:
            return


async def run_sequence(seed: int, drops: Drops) -> None:
    rng = random.Random(seed)
    broker = MemoryBroker()
    service = RecordHubService(
        storage=MemoryStorage(), transport=MemoryTransport(broker), record_types=[MovableType]
    )
    async with service, MemoryTransport(broker) as transport:
        writer = RecordClient(transport, MovableType, actor="writer")
        reader = RecordClient(transport, MovableType, actor=None)
        live: dict[UUID, Any] = {}  # current version of every record not deleted
        for _ in range(rng.randint(0, 3)):
            record = await writer.create(item(owner=rng.choice("ab")))
            live[record.id] = record

        async with reader.watch(owner="a") as feed:
            for _ in range(rng.randint(5, 20)):
                action = rng.random()
                if action < 0.6 or not live:
                    target = rng.choice(list(live)) if live and rng.random() < 0.8 else None
                    if target is None:
                        record = await writer.create(item(owner=rng.choice("ab")))
                        live[record.id] = record
                        continue
                    current = live[target]
                    if rng.random() < 0.35:  # this change's event is lost
                        drops.drop(target, current.version + 1)
                    kind = rng.random()
                    if kind < 0.25:
                        await writer.delete(current)
                        del live[target]
                    elif kind < 0.6:
                        moved = "b" if current.data.owner == "a" else "a"
                        live[target] = await writer.update(current, item(owner=moved))
                    else:
                        quantity = rng.randint(0, 99)
                        live[target] = await writer.update(
                            current, item(owner=current.data.owner, quantity=quantity)
                        )
                elif action < 0.8:
                    for _ in range(rng.randint(0, feed._queue.qsize())):  # partial consumption
                        with contextlib.suppress(TimeoutError):
                            await feed.next(timeout=0.01)
                else:
                    await transport._notify_reconnected()  # recovery runs alongside
            # The final reload holds every committed write, so events still in flight
            # can only be older than it: they are skipped or dropped either way.
            await transport._notify_reconnected()
            await settle(feed)

            expected = {r.id: r for r in await writer.query(owner="a")}
            assert dict(feed.records) == expected, f"seed {seed}"


async def test_randomized_recovery_matches_storage(drops: Drops) -> None:
    started = time.monotonic()
    for seed in SEEDS:
        await run_sequence(seed, drops)
    assert time.monotonic() - started < 10, "randomized check too slow"

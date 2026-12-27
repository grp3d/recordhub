"""Messages too large for the hub.

Every hub limits the size of a message, and the limit applies to requests,
replies and change events alike. These tests check that:

* a write whose change event would exceed the limit is refused before anything
  is saved, so every saved version can be delivered and read back;
* a reply that would exceed the limit becomes a "message too large" error at
  once, instead of a timeout or a closed connection;
* an event still refused when published is dropped, logged and reported to the
  service's ``on_event_dropped`` callback, and later events keep flowing.

Limits are lowered on the service's transport (memory and RabbitMQ); NATS keeps
its server limit (``max_payload``, 1 MB by default), and the record sizes scale
with whatever limit applies.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Callable
from typing import Any
from uuid import UUID

import pytest

from recordhub import (
    ChangeEvent,
    ChangeType,
    DroppedEvent,
    Feed,
    IdempotencyKeyReusedError,
    MessageTooLargeError,
    Record,
    RecordClient,
    RecordEngine,
    RecordHubService,
)
from recordhub.storage import MemoryStorage
from recordhub.transport import MemoryBroker, MemoryTransport, Transport
from tests.conftest import Hub
from tests.record_types import ItemData, ItemType, MovableType, PadItem, PadParams

LIMIT = 20_000
"""The limit set on adjustable transports, in bytes."""


def item(note: str = "", owner: str = "o1") -> ItemData:
    return ItemData(owner=owner, category="c", quantity=1, note=note)


def set_limit(service: RecordHubService, limit: int | None = LIMIT) -> int:
    """Set the service's hub limit where the transport allows it; return the one in force.

    ``None`` removes the limit (memory only); the return value is then 0.
    """
    transport = service.transport
    kind = type(transport).__name__
    if kind == "NatsTransport":
        # The server decides; nothing to lower.
        actual = transport.max_message_size
        assert actual is not None
        service.engine.max_event_size = actual
        return actual
    if kind == "MemoryTransport":
        assert isinstance(transport, MemoryTransport)
        transport.max_payload = limit
    else:
        transport._max_message_size = limit  # type: ignore[attr-defined]
    service.engine.max_event_size = limit
    return limit or 0


async def pad(client: RecordClient[Any], *sizes: tuple[UUID, int], **kw: Any) -> Any:
    return await client.call(
        "pad", PadParams(items=[PadItem(id=i, size=s) for i, s in sizes]), **kw
    )


async def next_event(feed: Feed[Any], timeout: float = 2.0) -> ChangeEvent[Any] | None:
    try:
        return await feed.next(timeout=timeout)
    except TimeoutError:
        return None


async def events_until_quiet(feed: Feed[Any], quiet: float = 0.5) -> list[ChangeEvent[Any]]:
    events = []
    while (event := await next_event(feed, quiet)) is not None:
        events.append(event)
    return events


def leftovers(transport: Transport) -> tuple[int, int]:
    """Reconnect listeners and subscriptions still registered on a client transport."""
    subs = getattr(transport, "_subscriptions", ())
    return len(transport._reconnect_listeners), len(subs)


@contextlib.asynccontextmanager
async def memory_rig(
    service_limit: int | None, **service_kw: Any
) -> AsyncIterator[tuple[RecordHubService, RecordClient[ItemData]]]:
    """A memory service whose transport is limited and a client whose transport is not."""
    broker = MemoryBroker()
    service = RecordHubService(
        storage=MemoryStorage(),
        transport=MemoryTransport(broker, max_payload=service_limit),
        record_types=[ItemType()],
        **service_kw,
    )
    await service.start()
    transport = MemoryTransport(broker)
    await transport.connect()
    try:
        yield service, RecordClient(transport, ItemType, actor="tester", timeout=5.0)
    finally:
        await transport.close()
        await service.stop()


# ---------------------------------------------------------------------- refused at write time


async def test_oversized_change_is_refused_and_nothing_is_saved(hub: Hub) -> None:
    limit = set_limit(hub.service)
    client = await hub.client()
    async with client.watch(owner="o1") as feed:
        record = await client.create(item())
        assert (await next_event(feed)) is not None
        with pytest.raises(MessageTooLargeError) as caught:
            await pad(client, (record.id, limit + 1000))
        assert "exceeds" in str(caught.value) and str(limit) in str(caught.value)
        assert (await client.get(record.id)).version == 1
        small = await client.update(record, item(note="small"))
        events = await events_until_quiet(feed)
    assert [(e.change, e.record.version) for e in events] == [(ChangeType.UPDATED, 2)]
    assert events[0].record == small


async def test_refused_write_stores_no_idempotency_outcome(hub: Hub) -> None:
    limit = set_limit(hub.service)
    client = await hub.client()
    record = await client.create(item())
    for _ in range(2):  # the retry runs again rather than replaying a stored result
        with pytest.raises(MessageTooLargeError):
            await pad(client, (record.id, limit + 1000), idempotency_key="k1")
    # Had the refusal been stored, a different request with the key would be refused.
    (padded,) = await pad(client, (record.id, 10), idempotency_key="k1")
    assert padded.version == 2
    with pytest.raises(IdempotencyKeyReusedError):
        await pad(client, (record.id, 20), idempotency_key="k1")


async def test_refused_change_rolls_back_the_whole_operation(hub: Hub) -> None:
    limit = set_limit(hub.service)
    client = await hub.client()
    first = await client.create(item())
    second = await client.create(item())
    async with client.watch(owner="o1") as feed:
        with pytest.raises(MessageTooLargeError):
            await pad(client, (first.id, limit // 4), (second.id, limit + 1000))
        assert (await client.get(first.id)).version == 1
        assert (await client.get(second.id)).version == 1
        assert await events_until_quiet(feed) == []


async def test_create_update_and_delete_are_checked_by_the_service() -> None:
    async with memory_rig(LIMIT) as (_, client):
        with pytest.raises(MessageTooLargeError):
            await client.create(item(note="x" * LIMIT))
        assert await client.query(owner="o1") == []

        record = await client.create(item())
        with pytest.raises(MessageTooLargeError):
            await client.update(record, item(note="x" * LIMIT))
        assert (await client.get(record.id)).version == 1

        # Within the limit, all as before.
        updated = await client.update(record, item(note="fits"))
        deleted = await client.delete(updated)
        assert deleted.version == 3

    # A deletion carries the record's data: its event is one byte longer than the
    # creation's ("deleted" against "active"), so a limit of exactly the creation's
    # size accepts the creation and refuses the deletion.
    async with memory_rig(None) as (service, client):
        record = await client.create(item(note="x" * 5000))
        event = ItemType().event_model()(change=ChangeType.CREATED, record=record)
        size = len(event.model_dump_json().encode())
        set_limit(service, size)
        with pytest.raises(MessageTooLargeError):
            await client.delete(record)
        assert (await client.get(record.id)).status == "active"


async def test_no_check_when_the_limit_is_unknown() -> None:
    async with memory_rig(None) as (service, client):
        assert service.transport.max_message_size is None
        assert service.engine.max_event_size is None
        record = await client.create(item())
        (padded,) = await pad(client, (record.id, LIMIT * 5))
        assert len(padded.data.note) == LIMIT * 5

    engine = RecordEngine(MemoryStorage(), [ItemType()])
    assert engine.max_event_size is None
    created = await engine.create("item", item(note="x" * LIMIT * 5), actor="tester")
    assert created.version == 1


# ---------------------------------------------------------------------- replies


async def fill(client: RecordClient[Any], count: int, size: int) -> list[Record[Any]]:
    """``count`` records of about ``size`` bytes each, grown through ``pad``."""
    records = []
    for _ in range(count):
        record = await client.create(item())
        (padded,) = await pad(client, (record.id, size))
        records.append(padded)
    return records


async def test_oversized_reply_fails_at_once_and_the_service_keeps_working(hub: Hub) -> None:
    limit = set_limit(hub.service)
    client = await hub.client(timeout=10.0)
    records = await fill(client, 3, int(limit * 0.4))
    started = time.monotonic()
    with pytest.raises(MessageTooLargeError):
        await client.query(owner="o1")
    assert time.monotonic() - started < 1.0
    assert (await client.get(records[0].id)).id == records[0].id


async def test_feed_whose_initial_load_is_too_large_fails_to_open(hub: Hub) -> None:
    limit = set_limit(hub.service)
    client = await hub.client(timeout=10.0)
    await fill(client, 3, int(limit * 0.4))
    feed = client.watch(owner="o1")
    started = time.monotonic()
    with pytest.raises(MessageTooLargeError):
        await feed.open()
    assert time.monotonic() - started < 1.0
    assert leftovers(client.transport) == (0, 0)


async def test_oversized_history_fails(hub: Hub) -> None:
    limit = set_limit(hub.service)
    client = await hub.client(timeout=10.0)
    record = await client.create(item())
    for size in (int(limit * 0.4), int(limit * 0.4) + 1, int(limit * 0.4) + 2):
        await pad(client, (record.id, size))
    with pytest.raises(MessageTooLargeError):
        await client.history(record.id)


async def wait_for(condition: Callable[[], bool], timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not reached"
        await asyncio.sleep(0.05)


async def test_feed_reload_too_large_keeps_retrying_then_recovers(
    hub: Hub, caplog: pytest.LogCaptureFixture
) -> None:
    limit = set_limit(hub.service)
    client = await hub.client(timeout=10.0)
    async with client.watch(owner="o1") as feed:
        records = await fill(client, 3, int(limit * 0.4))
        await events_until_quiet(feed)
        with caplog.at_level(logging.WARNING, logger="recordhub.feed"):
            await client.transport._notify_reconnected()
            await wait_for(lambda: any("resync failed" in r.getMessage() for r in caplog.records))
        assert feed._recovery_task is not None and not feed._recovery_task.done()

        # Live events still arrive while the reload keeps failing.
        other = await client.create(item(note="live"))
        live = await events_until_quiet(feed)
        assert other.id in {e.record.id for e in live}

        (shrunk,) = await pad(client, (records[0].id, 10))
        await wait_for(lambda: feed._recovery_task is None or feed._recovery_task.done(), 60.0)
        await events_until_quiet(feed)
        expected = {r.id: r for r in [*records[1:], shrunk, other]}
        assert {k: v.version for k, v in feed.records.items()} == {
            k: v.version for k, v in expected.items()
        }


async def test_replayed_result_too_large_for_a_reply() -> None:
    async with memory_rig(None) as (service, client):
        record = await client.create(item())
        (padded,) = await pad(client, (record.id, LIMIT * 2), idempotency_key="k1")
        set_limit(service, LIMIT)
        with pytest.raises(MessageTooLargeError):
            await pad(client, (record.id, LIMIT * 2), idempotency_key="k1")
        set_limit(service, None)
        (replayed,) = await pad(client, (record.id, LIMIT * 2), idempotency_key="k1")
        assert replayed == padded


# ---------------------------------------------------------------------- dropped when published


def without_write_check(service: RecordHubService) -> None:
    """Let oversized changes be saved, so the hub refuses them when they are published."""
    service.engine.max_event_size = None


async def test_event_refused_when_published_is_reported_once(
    hub: Hub, caplog: pytest.LogCaptureFixture
) -> None:
    reports: list[DroppedEvent] = []
    service = hub.service
    service.relay._on_dropped = reports.append  # as if passed as on_event_dropped=
    limit = set_limit(service)
    without_write_check(service)
    client = await hub.client()
    async with client.watch(owner="o1") as feed:
        record = await client.create(item())
        assert (await next_event(feed)) is not None
        with caplog.at_level(logging.ERROR, logger="recordhub.relay"):
            # Saved (no write check), but too large for the reply too.
            with pytest.raises(MessageTooLargeError):
                await pad(client, (record.id, limit + 1000))
            small = await client.create(item(note="after"))
            event = await next_event(feed, 5.0)
        assert event is not None and event.record.id == small.id
    assert [(r.record_type, r.record_id, r.version) for r in reports] == [("item", record.id, 2)]
    assert reports[0].size > limit and reports[0].error
    assert any(str(record.id) in r.getMessage() for r in caplog.records)


async def test_failing_or_async_callback_does_not_stop_publishing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    seen: list[int] = []

    async def async_callback(report: DroppedEvent) -> None:
        await asyncio.sleep(0)
        seen.append(report.version)
        raise RuntimeError("callback failed")

    async with memory_rig(LIMIT, on_event_dropped=async_callback) as (service, client):
        without_write_check(service)
        async with client.watch(owner="o1") as feed:
            first = await client.create(item())
            assert (await next_event(feed)) is not None
            with caplog.at_level(logging.ERROR, logger="recordhub.relay"):
                with pytest.raises(MessageTooLargeError):  # saved; the reply is too large
                    await pad(client, (first.id, LIMIT + 1000))
                second = await client.create(item(note="a"))
                third = await client.create(item(note="b"))
                events = await events_until_quiet(feed)
        assert [e.record.id for e in events] == [second.id, third.id]
    assert seen == [2]
    assert any("callback failed" in (r.exc_text or "") or r.exc_info for r in caplog.records)


async def test_moved_record_refused_is_reported_once_after_both_attempts() -> None:
    reports: list[DroppedEvent] = []
    broker = MemoryBroker()
    transport = MemoryTransport(broker, max_payload=LIMIT)
    attempts: list[tuple[str, ...]] = []
    original = transport.publish

    async def publish(topic: tuple[str, ...], payload: bytes) -> None:
        attempts.append(topic)
        await original(topic, payload)

    transport.publish = publish  # type: ignore[method-assign]
    service = RecordHubService(
        storage=MemoryStorage(),
        transport=transport,
        record_types=[MovableType()],
        on_event_dropped=reports.append,
    )
    await service.start()
    client_transport = MemoryTransport(broker)
    await client_transport.connect()
    try:
        without_write_check(service)
        client = RecordClient(client_transport, MovableType, actor="tester", timeout=5.0)
        record = await client.create(item())
        attempts.clear()
        with pytest.raises(MessageTooLargeError):  # saved; the reply is too large
            await client.update(record, item(owner="o2", note="x" * LIMIT))
        await wait_for(lambda: len(reports) == 1)
        await asyncio.sleep(0.2)
    finally:
        await client_transport.close()
        await service.stop()
    assert len(reports) == 1 and reports[0].version == 2
    assert {t[-1] for t in attempts} == {"o1", "o2"}

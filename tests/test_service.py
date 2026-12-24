"""End-to-end behaviour through a client, against every configured backend."""

from __future__ import annotations

import asyncio
import uuid

import pytest

from recordhub import (
    ChangeType,
    ConflictError,
    InvalidDataError,
    NoResponderError,
    NotFoundError,
    RejectedError,
    Status,
)
from recordhub.transport import MemoryTransport
from tests.conftest import Hub
from tests.record_types import ArchiveParams, ItemData, ItemType, MovableType, SplitParams


def item(owner: str = "o1", category: str = "c1", quantity: int = 5, **kw: object) -> ItemData:
    return ItemData(owner=owner, category=category, quantity=quantity, **kw)


def item_type(hub: Hub) -> ItemType:
    rt = hub.service.engine.resolve("item")
    assert isinstance(rt, ItemType)
    return rt


async def test_create_get_history_query(hub: Hub) -> None:
    client = await hub.client()
    created = await client.create(item(note="  padded  ", tags=["x"]))
    assert created.version == 1
    assert created.status == Status.ACTIVE
    assert created.created_by == "tester"
    assert created.data.note == "padded"  # validate hook normalised it
    assert created.operation == "create"

    assert await client.get(created.id) == created
    await client.create(item(owner="o2"))
    await client.create(item(category="c2"))

    assert len(await client.query()) == 3
    assert len(await client.query(owner="o1")) == 2
    assert [r.id for r in await client.query(owner="o1", category="c1")] == [created.id]

    updated = await client.update(created, item(quantity=7))
    versions = await client.history(created.id)
    assert [v.version for v in versions] == [1, 2]
    assert versions[-1] == updated
    assert all(v.created_at == created.created_at for v in versions)


async def test_update_requires_current_version(hub: Hub) -> None:
    client = await hub.client()
    first = await client.create(item())
    await client.update(first, item(quantity=6))
    with pytest.raises(ConflictError):
        await client.update(first, item(quantity=9))  # stale version


async def test_keys_are_immutable_by_default(hub: Hub) -> None:
    client = await hub.client()
    record = await client.create(item())
    with pytest.raises(RejectedError, match="cannot change"):
        await client.update(record, item(owner="someone else"))


async def test_delete_is_a_version_and_final(hub: Hub) -> None:
    client = await hub.client()
    record = await client.create(item())
    deleted = await client.delete(record)
    assert deleted.status == Status.DELETED and deleted.version == 2
    assert await client.query() == []
    assert [r.id for r in await client.query(include_deleted=True)] == [record.id]
    with pytest.raises(RejectedError):
        await client.update(deleted, item())
    with pytest.raises(RejectedError, match="already deleted"):
        await client.delete(deleted.id)


async def test_hook_rejection_rolls_back(hub: Hub) -> None:
    client = await hub.client()
    with pytest.raises(RejectedError, match="refused by after_create"):
        await client.create(item(note="fail after create"))
    assert await client.query(include_deleted=True) == []

    kept = await client.create(item(note="keep"))
    with pytest.raises(RejectedError, match="kept"):
        await client.delete(kept)
    assert (await client.get(kept.id)).status == Status.ACTIVE


async def test_hooks_run_in_order(hub: Hub) -> None:
    rt = item_type(hub)
    client = await hub.client()
    record = await client.create(item())
    await client.update(record, item(quantity=1))
    await client.delete(record.id)
    assert rt.calls == [
        "validate", "before_create", "after_create",
        "validate", "before_update", "after_update",
        "before_delete", "after_delete",
    ]  # fmt: skip
    assert rt.committed == [ChangeType.CREATED, ChangeType.UPDATED, ChangeType.DELETED]


async def test_errors_cross_the_wire(hub: Hub) -> None:
    client = await hub.client()
    with pytest.raises(NotFoundError):
        await client.get(uuid.uuid4())
    with pytest.raises(InvalidDataError, match="negative"):
        await client.create({"owner": "o", "category": "c", "quantity": -1})
    with pytest.raises(InvalidDataError, match="actor"):
        await (await hub.client(actor=None)).create(item())


async def test_custom_operation_is_atomic(hub: Hub) -> None:
    client = await hub.client()
    record = await client.create(item(quantity=20))

    original, new = await client.call("split", SplitParams(id=record.id, quantity=5))
    assert (original.data.quantity, new.data.quantity) == (15, 5)
    assert original.operation == new.operation == "split"

    with pytest.raises(RejectedError, match="unlucky"):
        await client.call("split", {"id": str(record.id), "quantity": 13})
    assert (await client.get(record.id)).data.quantity == 15
    assert len(await client.query()) == 2


async def test_custom_status_blocks_client_updates(hub: Hub) -> None:
    client = await hub.client()
    record = await client.create(item())
    archived = await client.call("archive", ArchiveParams(id=record.id))
    assert archived.status == "archived"
    with pytest.raises(RejectedError, match="archived"):
        await client.update(archived, item(quantity=1))


async def test_no_responder(hub: Hub) -> None:
    client = await hub.client()
    client.prefix = "nobody_serves_this"
    with pytest.raises(NoResponderError):
        await client.get(uuid.uuid4())


# ---------------------------------------------------------------------- live feeds


async def test_feed_snapshot_then_changes(hub: Hub) -> None:
    writer = await hub.client()
    reader = await hub.client(actor=None)
    existing = await writer.create(item())
    await writer.create(item(owner="other"))

    async with reader.watch(owner="o1") as feed:
        assert list(feed.records) == [existing.id]

        created = await writer.create(item(category="c9"))
        await writer.create(item(owner="other", category="c9"))  # not watched
        updated = await writer.update(existing, item(quantity=1))
        await writer.delete(created.id)

        events = [await feed.next(timeout=5) for _ in range(3)]
        assert [(e.change, e.record.id) for e in events] == [
            (ChangeType.CREATED, created.id),
            (ChangeType.UPDATED, existing.id),
            (ChangeType.DELETED, created.id),
        ]
        assert feed.records == {existing.id: updated}


async def test_feed_sees_records_move_between_keys(hub: Hub) -> None:
    writer = await hub.client(MovableType)
    reader = await hub.client(MovableType, actor=None)
    record = await writer.create(item(owner="a"))

    async with reader.watch(owner="a") as old, reader.watch(owner="b") as new:
        moved = await writer.update(record, item(owner="b"))

        left = await old.next(timeout=5)
        assert left.previous_keys == {"owner": "a"}
        assert record.id not in old.records

        arrived = await new.next(timeout=5)
        assert arrived.record == moved
        assert new.records == {record.id: moved}


async def test_feed_ignores_stale_and_duplicate_events(hub: Hub) -> None:
    writer = await hub.client()
    reader = await hub.client(actor=None)
    record = await writer.create(item())
    async with reader.watch() as feed:
        stale = feed._event_model(change=ChangeType.CREATED, record=record)
        feed._queue.put_nowait(stale)  # older than the snapshot
        updated = await writer.update(record, item(quantity=2))
        event = await feed.next(timeout=5)
        assert event.record == updated


async def test_feed_resyncs_after_reconnect() -> None:
    from recordhub import RecordClient, RecordHubService
    from recordhub.storage import MemoryStorage
    from recordhub.transport import MemoryBroker

    broker = MemoryBroker()
    service = RecordHubService(
        storage=MemoryStorage(), transport=MemoryTransport(broker), record_types=[ItemType]
    )
    async with service, MemoryTransport(broker) as transport:
        client = RecordClient(transport, ItemType, actor="tester")
        async with client.watch() as feed:
            # Simulate missed messages: change records while the feed is not subscribed.
            assert feed._subscription is not None
            await feed._subscription.cancel()
            created = await client.create(item())
            await broker.simulate_reconnect()
            event = await feed.next(timeout=5)
            assert (event.change, event.record) == (ChangeType.CREATED, created)


async def test_concurrent_updates_one_wins(hub: Hub) -> None:
    client = await hub.client()
    record = await client.create(item())
    results = await asyncio.gather(
        *(client.update(record, item(quantity=n)) for n in range(5)), return_exceptions=True
    )
    assert sum(not isinstance(r, Exception) for r in results) == 1
    assert all(isinstance(r, ConflictError) for r in results if isinstance(r, Exception))

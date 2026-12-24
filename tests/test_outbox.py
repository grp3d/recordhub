"""Delivery through the transactional outbox."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncIterator, Collection
from contextlib import asynccontextmanager
from typing import Any

import pytest
from pydantic import BaseModel

from recordhub import (
    HookContext,
    RecordClient,
    RecordData,
    RecordHubService,
    RecordType,
    RejectedError,
    StorageUnavailableError,
    TransportError,
)
from recordhub import operation as op
from recordhub.core.channels import Topic
from recordhub.service.relay import OutboxRelay
from recordhub.storage import MemoryStorage, OutboxEntry, OutboxLease, Storage, storage_from_url
from recordhub.transport import MemoryBroker, MemoryTransport
from tests.conftest import NATS_URL, POSTGRES_URL, RABBITMQ_URL, Hub, _transport_factory
from tests.record_types import ItemData, ItemType, MovableType

# --------------------------------------------------------------------------- helpers


def item(owner: str = "alice", category: str = "tools", quantity: int = 1, **kw: Any) -> ItemData:
    return ItemData(owner=owner, category=category, quantity=quantity, **kw)


class FlakyTransport(MemoryTransport):
    """A memory transport whose publish can fail or block on demand, and counts publishes."""

    def __init__(self, broker: MemoryBroker, **kw: Any) -> None:
        super().__init__(broker, **kw)
        self.failing = False
        self.gate: asyncio.Event | None = None
        self.blocked = asyncio.Event()
        self.published: list[bytes] = []

    async def publish(self, topic: Topic, payload: bytes) -> None:
        if self.gate is not None:
            self.blocked.set()
            await self.gate.wait()
        if self.failing:
            raise TransportError("hub unavailable (simulated)")
        self.published.append(payload)
        await super().publish(topic, payload)


class _FlakyLease(OutboxLease):
    def __init__(self, inner: OutboxLease, storage: FlakyLeaseStorage) -> None:
        self._inner = inner
        self._storage = storage

    async def claim(self, record_types: Collection[str]) -> frozenset[str]:
        return await self._inner.claim(record_types)

    async def fetch(self, record_types: Collection[str], limit: int) -> list[OutboxEntry]:
        return await self._inner.fetch(record_types, limit)

    async def remove(self, seqs: Collection[int]) -> None:
        if self._storage.failing_removes > 0:
            self._storage.failing_removes -= 1
            raise StorageUnavailableError("lost the connection (simulated)")
        await self._inner.remove(seqs)


class FlakyLeaseStorage(MemoryStorage):
    """Memory storage whose outbox leases fail ``remove`` a set number of times."""

    def __init__(self) -> None:
        super().__init__()
        self.failing_removes = 0

    @asynccontextmanager
    async def outbox_lease(self) -> AsyncIterator[OutboxLease]:
        async with super().outbox_lease() as lease:
            yield _FlakyLease(lease, self)


async def outbox_entries(storage: Storage, *types: str) -> list[OutboxEntry]:
    async with storage.outbox_lease() as lease:
        return await lease.fetch(types or ("item", "movable", "blob"), 1000)


async def wait_until_outbox_empty(storage: Storage, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while await outbox_entries(storage):
        if time.monotonic() > deadline:
            raise AssertionError("the outbox never emptied")
        await asyncio.sleep(0.05)


async def no_event(feed: Any, wait: float = 0.3) -> None:
    with pytest.raises(TimeoutError):
        await feed.next(timeout=wait)


class BlobData(RecordData):
    owner: str
    blob: str = ""


class MakeParams(BaseModel):
    owner: str
    size: int


class BlobType(RecordType[BlobData]):
    """Records whose events can be made large while requests and replies stay small."""

    name = "blob"
    table = "blobs"
    data_model = BlobData
    key_fields = ("owner",)

    @op(params=MakeParams, result=str)
    async def make(self, params: MakeParams, ctx: HookContext) -> str:
        record = await ctx.create(self, BlobData(owner=params.owner, blob="x" * params.size))
        return str(record.id)


class Rig:
    """Services and clients on one in-memory broker, sharing one storage."""

    def __init__(self, storage: MemoryStorage | None = None) -> None:
        self.storage = storage or MemoryStorage()
        self.broker = MemoryBroker()
        self.services: list[RecordHubService] = []
        self._transports: list[MemoryTransport] = []

    async def start_service(
        self, transport: MemoryTransport | None = None, record_types: list[Any] | None = None
    ) -> RecordHubService:
        service = RecordHubService(
            storage=self.storage,
            transport=transport or MemoryTransport(self.broker),
            record_types=record_types or [ItemType(), MovableType()],
        )
        await service.start()
        self.services.append(service)
        return service

    async def client(self, record_type: type = ItemType) -> RecordClient[Any]:
        transport = MemoryTransport(self.broker)
        await transport.connect()
        self._transports.append(transport)
        return RecordClient(transport, record_type, actor="tester", timeout=2.0)

    async def close(self) -> None:
        for transport in self._transports:
            await transport.close()
        for service in self.services:
            await service.stop()


@pytest.fixture
async def rig() -> AsyncIterator[Rig]:
    r = Rig()
    try:
        yield r
    finally:
        await r.close()


# --------------------------------------------------------------------------- delivery


async def test_rolled_back_change_publishes_nothing(rig: Rig) -> None:
    await rig.start_service()
    client = await rig.client()
    async with client.watch(owner="alice") as feed:
        with pytest.raises(RejectedError):
            await client.create(item(note="fail after create"))
        await no_event(feed)
    assert await outbox_entries(rig.storage) == []


async def test_changes_made_without_a_service_are_published_once_one_runs(hub: Hub) -> None:
    """Changes committed while no service publishes are not lost."""
    client = await hub.client()
    storage = hub.service.engine.storage
    async with client.watch(owner="alice") as feed:
        await hub.service.stop()
        await storage.open()  # write through the engine with no service running
        engine = hub.service.engine
        first = await engine.create("item", item(quantity=1), actor="batch")
        second = await engine.update(
            "item", first.id, item(quantity=2), expected_version=1, actor="batch"
        )
        third = await engine.create("item", item(category="paint"), actor="batch")
        await no_event(feed)

        await hub.service.start()
        seen = [(e.record.id, e.record.version) for e in [await feed.next(10) for _ in range(3)]]
    assert sorted(seen) == sorted([(first.id, 1), (second.id, 2), (third.id, 1)])
    assert seen.index((first.id, 1)) < seen.index((second.id, 2))


async def test_events_held_while_hub_fails_are_delivered_in_order(rig: Rig) -> None:
    """The hub is unavailable while changes commit."""
    transport = FlakyTransport(rig.broker)
    await rig.start_service(transport)
    client = await rig.client()
    async with client.watch(owner="alice") as feed:
        record = await client.create(item())
        assert (await feed.next(2)).record.version == 1

        transport.failing = True
        for quantity in range(2, 7):
            record = await client.update(record, item(quantity=quantity))
        await no_event(feed)
        transport.failing = False

        versions = [(await feed.next(10)).record.version for _ in range(5)]
    assert versions == [2, 3, 4, 5, 6]


async def test_moved_record_reaches_old_and_new_subscribers(hub: Hub) -> None:
    client = await hub.client(MovableType)
    async with client.watch(owner="alice") as old, client.watch(owner="bob") as new:
        record = await client.create(item(owner="alice"))
        assert (await old.next(5)).record.id == record.id
        await client.update(record, item(owner="bob"))
        assert (await old.next(5)).record.data.owner == "bob"
        assert (await new.next(5)).record.data.owner == "bob"
        assert record.id not in old.records


async def test_republished_event_is_shown_once() -> None:
    """A publish that is repeated after a failure is harmless."""
    storage = FlakyLeaseStorage()
    rig = Rig(storage)
    try:
        transport = FlakyTransport(rig.broker)
        await rig.start_service(transport)
        client = await rig.client()
        async with client.watch(owner="alice") as feed:
            storage.failing_removes = 1
            record = await client.create(item())
            assert (await feed.next(5)).record.id == record.id
            await wait_until_outbox_empty(storage)
            await no_event(feed)
        assert len(transport.published) == 2  # published twice, shown once
    finally:
        await rig.close()


async def test_new_service_publishes_what_a_stopped_one_left_behind(rig: Rig) -> None:
    """The service stops while its relay is stuck publishing."""
    stuck = FlakyTransport(rig.broker)
    stuck.gate = asyncio.Event()
    first = await rig.start_service(stuck)
    client = await rig.client()
    async with client.watch(owner="alice") as feed:
        record = await client.create(item())
        await asyncio.wait_for(stuck.blocked.wait(), 2)
        await first.stop()
        rig.services.remove(first)

        await rig.start_service()
        event = await feed.next(5)
        assert (event.record.id, event.record.version) == (record.id, 1)
        await no_event(feed)


async def test_outbox_is_empty_once_events_are_delivered(hub: Hub) -> None:
    """Delivered events don't accumulate."""
    client = await hub.client()
    async with client.watch(owner="alice") as feed:
        for quantity in range(1, 11):
            await client.create(item(quantity=quantity))
        for _ in range(10):
            await feed.next(5)
    await wait_until_outbox_empty(hub.service.engine.storage)


async def test_too_large_event_is_logged_and_skipped(
    rig: Rig, caplog: pytest.LogCaptureFixture
) -> None:
    """An event the hub refuses by size doesn't block later events."""
    transport = MemoryTransport(rig.broker, max_payload=4000)
    await rig.start_service(transport, record_types=[BlobType()])
    client = await rig.client(BlobType)
    async with client.watch(owner="alice") as feed:
        with caplog.at_level(logging.ERROR, logger="recordhub"):
            big_id = await client.call("make", {"owner": "alice", "size": 10_000})
            small_id = await client.call("make", {"owner": "alice", "size": 10})
            event = await feed.next(5)
        assert str(event.record.id) == small_id
    assert any(big_id in r.getMessage() and "too large" in r.getMessage() for r in caplog.records)
    await wait_until_outbox_empty(rig.storage)


@pytest.mark.skipif(not NATS_URL, reason="test server URL not set")
async def test_oversized_event_is_skipped_on_nats(caplog: pytest.LogCaptureFixture) -> None:
    """Against a real hub: NATS refuses messages over its max_payload (1 MB)."""
    from recordhub.transport.nats import NatsTransport

    assert NATS_URL
    prefix = f"test{uuid.uuid4().hex[:10]}"
    storage = MemoryStorage()
    service = RecordHubService(
        storage=storage,
        transport=NatsTransport(NATS_URL),
        record_types=[BlobType()],
        prefix=prefix,
    )
    client_transport = NatsTransport(NATS_URL)
    await service.start()
    await client_transport.connect()
    try:
        client = RecordClient(client_transport, BlobType, actor="tester", prefix=prefix)
        async with client.watch(owner="alice") as feed:
            with caplog.at_level(logging.ERROR, logger="recordhub"):
                big_id = await client.call("make", {"owner": "alice", "size": 1_200_000})
                small_id = await client.call("make", {"owner": "alice", "size": 10})
                event = await feed.next(5)
            assert str(event.record.id) == small_id
        assert any(big_id in r.getMessage() for r in caplog.records)
    finally:
        await client_transport.close()
        await service.stop()


async def test_most_events_arrive_within_a_second(hub: Hub) -> None:
    """95% of events reach subscribers within 1 s of the change committing."""
    client = await hub.client()
    latencies = []
    async with client.watch(owner="alice") as feed:
        for quantity in range(50):
            started = time.monotonic()
            record = await client.create(item(quantity=quantity))
            event = await feed.next(5)
            assert event.record.id == record.id
            latencies.append(time.monotonic() - started)
    latencies.sort()
    assert latencies[int(len(latencies) * 0.95) - 1] < 1.0, latencies[-5:]


# --------------------------------------------------------------------------- several instances


class Pair:
    """Service instances sharing one database and one hub, as when scaling out."""

    def __init__(self, storage_kind: str, transport_kind: str) -> None:
        self.storage_kind = storage_kind
        self.prefix = f"test{uuid.uuid4().hex[:10]}"
        self.schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
        self.new_transport = _transport_factory(transport_kind)
        # One process: the instances share one in-memory storage, by name. Holding
        # it keeps the shared storage alive between instances.
        self._memory_url = f"memory://pair-{uuid.uuid4().hex}"
        self._memory = storage_from_url(self._memory_url)
        self.services: list[RecordHubService] = []
        self._transports: list[Any] = []

    def storage(self) -> Storage:
        if self.storage_kind == "memory":
            return storage_from_url(self._memory_url)
        assert POSTGRES_URL
        return storage_from_url(POSTGRES_URL, schema=self.schema)

    async def start(
        self,
        record_types: list[Any] | None = None,
        gate: asyncio.Event | None = None,
        **service_options: Any,
    ) -> tuple[RecordHubService, asyncio.Event]:
        """Start an instance. With ``gate``, its publishes wait until the gate opens."""
        transport = self.new_transport()
        blocked = asyncio.Event()
        if gate is not None:
            original = transport.publish

            async def publish(topic: Topic, payload: bytes) -> None:
                blocked.set()
                await gate.wait()
                await original(topic, payload)

            transport.publish = publish  # type: ignore[method-assign]
        service = RecordHubService(
            storage=self.storage(),
            transport=transport,
            record_types=record_types or [ItemType(), MovableType()],
            prefix=self.prefix,
            **service_options,
        )
        await service.start()
        self.services.append(service)
        return service, blocked

    async def client(self, record_type: type = ItemType) -> RecordClient[Any]:
        transport = self.new_transport()
        await transport.connect()
        self._transports.append(transport)
        return RecordClient(transport, record_type, actor="tester", prefix=self.prefix)

    async def close(self) -> None:
        for transport in self._transports:
            await transport.close()
        for service in self.services:
            await service.stop()
        if self.storage_kind == "postgres":
            from sqlalchemy import text
            from sqlalchemy.ext.asyncio import create_async_engine

            assert POSTGRES_URL
            engine = create_async_engine(POSTGRES_URL)
            async with engine.begin() as conn:
                await conn.execute(text(f'DROP SCHEMA IF EXISTS "{self.schema}" CASCADE'))
            await engine.dispose()


def _pair_params() -> list[Any]:
    def param(storage: str, transport: str, available: Any) -> Any:
        marks = [] if available else [pytest.mark.skip(reason="test server URL not set")]
        return pytest.param((storage, transport), id=f"{storage}-{transport}", marks=marks)

    return [
        param("memory", "memory", True),
        param("postgres", "memory", POSTGRES_URL),
        param("postgres", "rabbitmq", POSTGRES_URL and RABBITMQ_URL),
        param("postgres", "nats", POSTGRES_URL and NATS_URL),
    ]


@pytest.fixture(params=_pair_params())
async def pair(request: pytest.FixtureRequest) -> AsyncIterator[Pair]:
    p = Pair(*request.param)
    try:
        yield p
    finally:
        await p.close()


async def test_versions_arrive_in_order_with_two_instances(pair: Pair) -> None:
    """Changes made through both instances."""
    first, _ = await pair.start()
    second, _ = await pair.start()
    engines = [first.engine, second.engine]
    client = await pair.client()
    async with client.watch(owner="alice") as feed:
        records = [await client.create(item(category=f"c{i}")) for i in range(3)]
        for step in range(20):
            for i, record in enumerate(records):
                records[i] = await engines[step % 2].update(
                    "item",
                    record.id,
                    item(category=f"c{i}", quantity=step),
                    expected_version=record.version,
                    actor="tester",
                )
        seen: dict[Any, list[int]] = {r.id: [] for r in records}
        async with asyncio.timeout(30):
            while any(len(v) < 21 for v in seen.values()):
                event = await feed.next()
                seen[event.record.id].append(event.record.version)
    assert all(versions == list(range(1, 22)) for versions in seen.values())


async def test_other_instance_takes_over_from_a_stopped_leader(pair: Pair) -> None:
    """Events the leader left behind are published by another instance."""
    gate = asyncio.Event()
    leader, blocked = await pair.start(gate=gate)  # started first, so it leads
    await pair.start()
    client = await pair.client()
    try:
        async with client.watch(owner="alice") as feed:
            record = await client.create(item())
            await asyncio.wait_for(blocked.wait(), 5)
            await leader.stop()
            pair.services.remove(leader)
            event = await feed.next(OutboxRelay.CLAIM_INTERVAL + 4)
            assert (event.record.id, event.record.version) == (record.id, 1)
    finally:
        gate.set()


async def test_services_with_different_types_share_a_database(pair: Pair) -> None:
    """Each service leads and publishes its own record types (no starvation)."""
    await pair.start(record_types=[ItemType()])
    await pair.start(record_types=[MovableType()])
    items = await pair.client(ItemType)
    movables = await pair.client(MovableType)
    async with items.watch(owner="alice") as item_feed, movables.watch(owner="alice") as mov_feed:
        a = await items.create(item())
        b = await movables.create(item())
        assert (await item_feed.next(5)).record.id == a.id
        assert (await mov_feed.next(5)).record.id == b.id

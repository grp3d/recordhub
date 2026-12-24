"""Idempotency keys."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from recordhub import (
    ConflictError,
    HookContext,
    IdempotencyKeyReusedError,
    InvalidDataError,
    Record,
    RecordEngine,
    RecordType,
    RejectedError,
    RequestInProgressError,
    StorageUnavailableError,
)
from recordhub import operation as op
from recordhub.storage import MemoryStorage, Storage, StorageTransaction
from tests.conftest import POSTGRES_URL, Hub
from tests.record_types import ItemData, ItemType, MovableType


def item(owner: str = "alice", category: str = "tools", quantity: int = 10, **kw: Any) -> ItemData:
    return ItemData(owner=owner, category=category, quantity=quantity, **kw)


def key() -> str:
    return f"key-{uuid.uuid4().hex}"


async def count_idempotency(storage: Storage) -> int:
    if isinstance(storage, MemoryStorage):
        return len(storage._idempotency)
    from sqlalchemy import func, select

    from recordhub.storage.postgres import PostgresStorage

    assert isinstance(storage, PostgresStorage)
    async with storage._require_engine().connect() as conn:
        count = await conn.scalar(select(func.count()).select_from(storage.idempotency_table))
    assert count is not None
    return int(count)


# --------------------------------------------------------------------------- through the hub


async def test_create_retried_with_key_creates_once(hub: Hub) -> None:
    client = await hub.client()
    k = key()
    first = await client.create(item(), idempotency_key=k)
    second = await client.create(item(), idempotency_key=k)
    assert second == first
    assert [r.id for r in await client.query(owner="alice")] == [first.id]


async def test_custom_operation_retried_with_key_runs_once(hub: Hub) -> None:
    client = await hub.client()
    original = await client.create(item(quantity=10))
    k = key()
    first = await client.call("split", {"id": original.id, "quantity": 3}, idempotency_key=k)
    second = await client.call("split", {"id": original.id, "quantity": 3}, idempotency_key=k)
    assert second == first
    assert (await client.get(original.id)).data.quantity == 7
    assert len(await client.query(owner="alice")) == 2


@pytest.mark.parametrize("operation", ["update", "delete"])
async def test_update_and_delete_replay_instead_of_conflict(hub: Hub, operation: str) -> None:
    """The retry returns the first result, not a ConflictError."""
    client = await hub.client()
    record = await client.create(item())
    k = key()

    async def send() -> Record[Any]:
        if operation == "update":
            return await client.update(record, item(quantity=20), idempotency_key=k)
        return await client.delete(record, idempotency_key=k)

    first = await send()
    if operation == "update":
        await client.update(first, item(quantity=30))  # someone else changes it
    second = await send()
    assert second == first
    without_key = (
        client.update(record, item(quantity=20)) if operation == "update" else client.delete(record)
    )
    with pytest.raises(ConflictError):
        await without_key


async def test_failed_attempt_leaves_no_key(hub: Hub) -> None:
    """A rolled-back attempt is not stored; the retry runs."""
    client = await hub.client()
    k = key()
    with pytest.raises(RejectedError):
        await client.create(item(note="fail after create"), idempotency_key=k)
    created = await client.create(item(note="fixed"), idempotency_key=k)
    assert created.data.note == "fixed"


async def test_requests_without_key_store_nothing(hub: Hub) -> None:
    client = await hub.client()
    record = await client.create(item())
    await client.update(record, item(quantity=2))
    assert await count_idempotency(hub.service.engine.storage) == 0


@pytest.mark.parametrize("change", ["data", "actor", "operation"])
async def test_key_reused_for_different_request_is_rejected(hub: Hub, change: str) -> None:
    """A different create, or a different operation, under a used key."""
    client = await hub.client()
    k = key()
    first = await client.create(item(quantity=1), idempotency_key=k)
    with pytest.raises(IdempotencyKeyReusedError):
        if change == "data":
            await client.create(item(quantity=2), idempotency_key=k)
        elif change == "actor":
            await client.create(item(quantity=1), actor="someone-else", idempotency_key=k)
        else:
            await client.call("split", {"id": first.id, "quantity": 1}, idempotency_key=k)
    assert [(r.id, r.version) for r in await client.query(owner="alice")] == [(first.id, 1)]


@pytest.mark.parametrize("change", ["record_id", "expected_version"])
async def test_key_reused_for_different_update_is_rejected(hub: Hub, change: str) -> None:
    """The same data under a used key, for another record or version."""
    client = await hub.client()
    a = await client.create(item(category="a"))
    b = await client.create(item(category="b"))
    k = key()
    a = await client.update(a, item(category="a", quantity=2), idempotency_key=k)
    with pytest.raises(IdempotencyKeyReusedError):
        if change == "record_id":
            await client.update(b, item(category="a", quantity=2), idempotency_key=k)
        else:
            await client.update(a, item(category="a", quantity=2), idempotency_key=k)
    assert (await client.get(a.id)).version == 2
    assert (await client.get(b.id)).version == 1


@pytest.mark.parametrize("bad", ["", "x" * 256])
async def test_invalid_keys_are_rejected(hub: Hub, bad: str) -> None:
    client = await hub.client()
    with pytest.raises(InvalidDataError):
        await client.create(item(), idempotency_key=bad)
    assert await client.query(owner="alice") == []


async def test_key_expires_after_retention(hub: Hub) -> None:
    """After the retention period a retry is a new request."""
    hub.service.engine.idempotency_retention = timedelta(seconds=1)
    client = await hub.client()
    k = key()
    first = await client.create(item(), idempotency_key=k)
    await asyncio.sleep(1.5)
    second = await client.create(item(), idempotency_key=k)
    assert second.id != first.id
    # The new attempt replaced the expired entry, and replays from now on.
    assert await client.create(item(), idempotency_key=k) == second


async def test_keys_are_scoped_per_record_type(hub: Hub) -> None:
    items = await hub.client(ItemType)
    movables = await hub.client(MovableType)
    k = key()
    a = await items.create(item(), idempotency_key=k)
    b = await movables.create(item(), idempotency_key=k)
    assert a.id != b.id
    assert len(await items.query()) == 1 and len(await movables.query()) == 1


async def test_purge_removes_expired_keys(hub: Hub) -> None:
    """Expired keys are deleted by the service, not only ignored."""
    client = await hub.client()
    await client.create(item(), idempotency_key=key())
    storage = hub.service.engine.storage
    assert await count_idempotency(storage) == 1
    hub.service.engine.idempotency_retention = timedelta(0)
    await hub.service._purge_expired_keys()
    assert await count_idempotency(storage) == 0


# --------------------------------------------------------------------------- engine directly


async def test_engine_replay_returns_typed_results() -> None:
    engine = RecordEngine(MemoryStorage(), [ItemType()])
    k = key()
    first = await engine.create("item", item(), actor="tester", idempotency_key=k)
    again = await engine.create("item", item(), actor="tester", idempotency_key=k)
    assert isinstance(again, Record) and again == first
    k2 = key()
    split = await engine.call(
        "item", "split", {"id": first.id, "quantity": 4}, actor="tester", idempotency_key=k2
    )
    replay = await engine.call(
        "item", "split", {"id": first.id, "quantity": 4}, actor="tester", idempotency_key=k2
    )
    assert replay == split and all(isinstance(r, Record) for r in replay)


class FailsOnceStorage(MemoryStorage):
    """The first keyed transaction fails as if the database were unreachable."""

    def __init__(self) -> None:
        super().__init__()
        self.fail = True

    @asynccontextmanager
    async def transaction(
        self, *, idempotency_lock: tuple[str, str] | None = None
    ) -> AsyncIterator[StorageTransaction]:
        if idempotency_lock is not None and self.fail:
            self.fail = False
            raise StorageUnavailableError("database unavailable (simulated)")
        async with super().transaction(idempotency_lock=idempotency_lock) as tx:
            yield tx


async def test_retry_after_storage_unavailable_runs_once_memory() -> None:
    """Edge case: the database is unavailable when a keyed request arrives."""
    storage = FailsOnceStorage()
    engine = RecordEngine(storage, [ItemType()])
    k = key()
    with pytest.raises(StorageUnavailableError):
        await engine.create("item", item(), actor="tester", idempotency_key=k)
    first = await engine.create("item", item(), actor="tester", idempotency_key=k)
    assert await engine.create("item", item(), actor="tester", idempotency_key=k) == first
    assert len(await engine.query("item")) == 1


@pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set")
async def test_retry_after_storage_unavailable_runs_once_postgres() -> None:
    from tests.test_postgres_errors import FaultyPostgresStorage

    assert POSTGRES_URL
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    storage = FaultyPostgresStorage(POSTGRES_URL, schema=schema)
    await storage.open()
    await storage.register([ItemType])
    try:
        engine = RecordEngine(storage, [ItemType()])
        k = key()
        storage.inject = "57P01"  # admin shutdown: the connection is gone
        with pytest.raises(StorageUnavailableError):
            await engine.create("item", item(), actor="tester", idempotency_key=k)
        storage.inject = None
        first = await engine.create("item", item(), actor="tester", idempotency_key=k)
        assert await engine.create("item", item(), actor="tester", idempotency_key=k) == first
        assert len(await engine.query("item")) == 1
    finally:
        await _drop(storage, schema)


async def _drop(storage: Storage, schema: str) -> None:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    await storage.close()
    assert POSTGRES_URL
    engine = create_async_engine(POSTGRES_URL)
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
    await engine.dispose()


# --------------------------------------------------------------------------- in progress


class SlowParams(BaseModel):
    owner: str


class GateType(RecordType[ItemData]):
    """A custom operation that waits on a gate after writing, to hold its transaction open."""

    name = "gate"
    table = "gates"
    data_model = ItemData
    key_fields = ("owner",)

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()

    @op(params=SlowParams, result=str)
    async def slow(self, params: SlowParams, ctx: HookContext) -> str:
        record = await ctx.create(self, item(owner=params.owner))
        self.entered.set()
        await self.gate.wait()
        return str(record.id)


async def _in_progress_scenario(first: RecordEngine, second: RecordEngine, gate: GateType) -> None:
    k = key()
    params = {"owner": "alice"}
    running = asyncio.create_task(first.call("gate", "slow", params, actor="t", idempotency_key=k))
    try:
        await asyncio.wait_for(gate.entered.wait(), 5)
        started = time.monotonic()
        with pytest.raises(RequestInProgressError):
            await second.call("gate", "slow", params, actor="t", idempotency_key=k)
        assert time.monotonic() - started < 0.5
    finally:
        gate.gate.set()
    result = await running
    assert await second.call("gate", "slow", params, actor="t", idempotency_key=k) == result
    assert len(await second.query("gate")) == 1


async def test_retry_while_first_attempt_runs_fails_at_once_memory() -> None:
    gate = GateType()
    engine = RecordEngine(MemoryStorage(), [gate])
    await _in_progress_scenario(engine, engine, gate)


@pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set")
async def test_retry_while_first_attempt_runs_fails_at_once_across_instances() -> None:
    """Two service instances (separate pools) on one database."""
    from recordhub.storage.postgres import PostgresStorage

    assert POSTGRES_URL
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    storages = [PostgresStorage(POSTGRES_URL, schema=schema) for _ in range(2)]
    for storage in storages:
        await storage.open()
        await storage.register([GateType])
    try:
        gate = GateType()
        engines = [RecordEngine(storage, [gate]) for storage in storages]
        await _in_progress_scenario(engines[0], engines[1], gate)
    finally:
        await storages[1].close()
        await _drop(storages[0], schema)

"""``HookContext.get(..., lock=True)``: a hook can lock a record it only reads."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator

import pytest

from recordhub import RecordEngine, RejectedError
from recordhub.storage import Storage, storage_from_url
from tests.conftest import POSTGRES_URL
from tests.record_types import ItemData, ItemType, MovableType

STORAGES = [
    "memory",
    pytest.param(
        "postgres", marks=pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set")
    ),
]


@pytest.fixture(params=STORAGES)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[RecordEngine]:
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    storage: Storage = (
        storage_from_url("memory://")
        if request.param == "memory"
        else storage_from_url(str(POSTGRES_URL), schema=schema)
    )
    await storage.open()
    engine = RecordEngine(storage, [ItemType(), MovableType()])
    await storage.register([ItemType, MovableType])
    try:
        yield engine
    finally:
        await storage.close()
        if request.param == "postgres":
            from tests.test_urls import _drop_schema

            await _drop_schema(schema)


async def _take_concurrently(engine: RecordEngine, *, lock: bool) -> tuple[int, int]:
    """Ten takes of 3 from an item of 10, at once. Returns (accepted, item version)."""
    item = await engine.create(
        "item", ItemData(owner="o", category="c", quantity=10), actor="tester"
    )

    async def take() -> bool:
        try:
            await engine.call(
                "item",
                "take",
                {"id": item.id, "quantity": 3, "lock": lock, "pause": 0.05},
                actor="tester",
            )
            return True
        except RejectedError:
            return False

    results = await asyncio.gather(*(take() for _ in range(10)))
    return sum(results), (await engine.get("item", item.id)).version


async def test_locked_reads_serialise_decisions(engine: RecordEngine) -> None:
    accepted, version = await _take_concurrently(engine, lock=True)
    assert accepted == 3  # 3 x 3 <= 10; a fourth would exceed it
    assert version == 1  # the item itself was never written


@pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set")
async def test_without_the_lock_the_check_races() -> None:
    """Shows the lock matters: unlocked, concurrent takes overshoot on PostgreSQL."""
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    storage = storage_from_url(str(POSTGRES_URL), schema=schema)
    await storage.open()
    try:
        engine = RecordEngine(storage, [ItemType(), MovableType()])
        await storage.register([ItemType, MovableType])
        accepted, _ = await _take_concurrently(engine, lock=False)
        assert accepted > 3
    finally:
        await storage.close()
        from tests.test_urls import _drop_schema

        await _drop_schema(schema)


async def test_get_without_lock_is_unchanged(engine: RecordEngine) -> None:
    item = await engine.create(
        "item", ItemData(owner="o", category="c", quantity=1), actor="tester"
    )
    taken = await engine.call(
        "item", "take", {"id": item.id, "quantity": 1, "lock": False}, actor="tester"
    )
    assert taken.data.owner == str(item.id)

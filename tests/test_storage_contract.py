"""The outbox and idempotency guarantees every storage must give (storage/base.py)."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest

from recordhub import RequestInProgressError
from recordhub.storage import IdempotencyEntry, MemoryStorage, OutboxEntry, Storage
from tests.conftest import POSTGRES_URL
from tests.record_types import ItemType, MovableType


def _storages() -> list[object]:
    skip = [] if POSTGRES_URL else [pytest.mark.skip(reason="test server URL not set")]
    return ["memory", pytest.param("postgres", marks=skip)]


@pytest.fixture(params=_storages())
async def storage(request: pytest.FixtureRequest) -> AsyncIterator[Storage]:
    if request.param == "memory":
        yield MemoryStorage()
        return
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    from recordhub.storage.postgres import PostgresStorage

    assert POSTGRES_URL
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    pg = PostgresStorage(POSTGRES_URL, schema=schema)
    await pg.open()
    await pg.register([ItemType, MovableType])
    try:
        yield pg
    finally:
        await pg.close()
        engine = create_async_engine(POSTGRES_URL)
        async with engine.begin() as conn:
            await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


def _entry(record_type: str = "item", version: int = 1) -> OutboxEntry:
    return OutboxEntry(
        seq=None,
        record_type=record_type,
        record_id=uuid.uuid4(),
        version=version,
        keys=("alice", "tools"),
        previous_keys=None,
        payload=b'{"x": 1}',
    )


def _idem(key: str = "k", outcome: object = None, age: timedelta = timedelta()) -> IdempotencyEntry:
    return IdempotencyEntry(
        record_type="item",
        key=key,
        fingerprint="f1",
        operation="create",
        outcome={"n": 1} if outcome is None else outcome,
        created_at=datetime.now(UTC) - age,
    )


async def test_outbox_entries_appear_only_after_commit(storage: Storage) -> None:
    async with storage.outbox_lease() as lease:
        assert await lease.claim(["item"]) == {"item"}
        with pytest.raises(RuntimeError):
            async with storage.transaction() as tx:
                await tx.add_outbox(_entry())
                assert await lease.fetch(["item"], 10) == []
                raise RuntimeError("roll back")
        assert await lease.fetch(["item"], 10) == []

        async with storage.transaction() as tx:
            await tx.add_outbox(_entry(version=1))
            await tx.add_outbox(_entry(version=2))
        entries = await lease.fetch(["item"], 10)
        assert [e.version for e in entries] == [1, 2]
        assert entries[0].payload == b'{"x": 1}'
        assert entries[0].keys == ("alice", "tools")
        seqs = [e.seq for e in entries if e.seq is not None]
        assert len(seqs) == len(entries)
        assert seqs == sorted(seqs) and len(set(seqs)) == 2


async def test_outbox_keeps_previous_keys_and_filters_by_type(storage: Storage) -> None:
    moved = OutboxEntry(
        seq=None,
        record_type="movable",
        record_id=uuid.uuid4(),
        version=2,
        keys=("bob",),
        previous_keys=("alice",),
        payload=b"{}",
    )
    async with storage.transaction() as tx:
        await tx.add_outbox(_entry())
        await tx.add_outbox(moved)
    async with storage.outbox_lease() as lease:
        await lease.claim(["item", "movable"])
        [only] = await lease.fetch(["movable"], 10)
        assert only.previous_keys == ("alice",)
        assert len(await lease.fetch(["item", "movable"], 1)) == 1


async def test_only_one_lease_leads_a_type(storage: Storage) -> None:
    async with storage.outbox_lease() as first:
        assert await first.claim(["item"]) == {"item"}
        async with storage.outbox_lease() as second:
            assert await second.claim(["item", "movable"]) == {"movable"}
            assert await first.claim(["item", "movable"]) == {"item"}
    async with storage.outbox_lease() as third:
        assert await third.claim(["item", "movable"]) == {"item", "movable"}


async def test_remove_deletes_entries(storage: Storage) -> None:
    async with storage.transaction() as tx:
        for version in (1, 2, 3):
            await tx.add_outbox(_entry(version=version))
    async with storage.outbox_lease() as lease:
        await lease.claim(["item"])
        entries = await lease.fetch(["item"], 10)
        await lease.remove([e.seq for e in entries[:2] if e.seq is not None])
        assert [e.version for e in await lease.fetch(["item"], 10)] == [3]


@pytest.mark.parametrize("outcome", ["commit", "rollback"])
async def test_idempotency_lock_fails_fast_and_is_released(storage: Storage, outcome: str) -> None:
    lock = ("item", "key-1")
    try:
        async with storage.transaction(idempotency_lock=lock):
            with pytest.raises(RequestInProgressError):
                async with storage.transaction(idempotency_lock=lock):
                    pass
            if outcome == "rollback":
                raise RuntimeError("roll back")
    except RuntimeError:
        pass
    async with storage.transaction(idempotency_lock=lock):
        pass


async def test_idempotency_entries_round_trip_and_replace(storage: Storage) -> None:
    async with storage.transaction() as tx:
        assert await tx.get_idempotency("item", "k") is None
        await tx.put_idempotency(_idem(outcome={"n": 1}))
        staged = await tx.get_idempotency("item", "k")
        assert staged is not None and staged.outcome == {"n": 1}
    async with storage.transaction() as tx:
        await tx.put_idempotency(_idem(outcome=[1, "two"]))
    async with storage.transaction() as tx:
        stored = await tx.get_idempotency("item", "k")
        assert stored is not None
        assert stored.outcome == [1, "two"]
        assert (stored.fingerprint, stored.operation) == ("f1", "create")
        assert await tx.get_idempotency("movable", "k") is None


async def test_idempotency_entry_is_not_stored_on_rollback(storage: Storage) -> None:
    with pytest.raises(RuntimeError):
        async with storage.transaction() as tx:
            await tx.put_idempotency(_idem())
            raise RuntimeError("roll back")
    async with storage.transaction() as tx:
        assert await tx.get_idempotency("item", "k") is None


async def test_purge_removes_only_old_entries(storage: Storage) -> None:
    async with storage.transaction() as tx:
        await tx.put_idempotency(_idem("old", age=timedelta(hours=2)))
        await tx.put_idempotency(_idem("new"))
    removed = await storage.purge_idempotency(datetime.now(UTC) - timedelta(hours=1))
    assert removed == 1
    async with storage.transaction() as tx:
        assert await tx.get_idempotency("item", "old") is None
        assert await tx.get_idempotency("item", "new") is not None

"""PostgreSQL failures reach callers as meaningful recordhub errors.

Real driver errors are produced inside a storage call, then travel through the
service and the wire to the client. Skipped unless RECORDHUB_TEST_POSTGRES_URL is set.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from recordhub import (
    ConflictError,
    HookContext,
    InvalidDataError,
    Record,
    RecordClient,
    RecordHubError,
    RecordHubService,
    RecordType,
    StorageUnavailableError,
    operation,
)
from recordhub.transport import MemoryBroker, MemoryTransport
from tests.conftest import POSTGRES_URL
from tests.record_types import ItemData, ItemType

pytestmark = pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set")

if POSTGRES_URL:
    from recordhub.storage.postgres import PostgresStorage, _PostgresTransaction

    class FaultyTransaction(_PostgresTransaction):
        """Runs an injected failure, through the real driver, before each write."""

        async def _inject(self) -> None:
            inject = getattr(self._storage, "inject", None)
            if inject == "terminate":
                await self._execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
            elif inject:
                await self._execute(
                    text(
                        "DO $$ BEGIN RAISE EXCEPTION 'injected-secret' "
                        f"USING ERRCODE = '{inject}'; END $$"
                    )
                )

        async def insert(self, record_type: Any, record: Record[Any]) -> None:
            await self._inject()
            await super().insert(record_type, record)

        async def append(
            self, record_type: Any, record: Record[Any], expected_version: int
        ) -> None:
            await self._inject()
            await super().append(record_type, record, expected_version)

    class FaultyPostgresStorage(PostgresStorage):
        inject: str | None = None

        def _make_transaction(self, conn: AsyncConnection) -> _PostgresTransaction:
            return FaultyTransaction(self, conn)


class PairParams(BaseModel):
    first: UUID
    second: UUID
    quantity: int


class PairType(RecordType[ItemData]):
    """Test-only type whose operation locks two records in the order given."""

    name = "pair"
    table = "pairs"
    data_model = ItemData
    key_fields = ("owner", "category")

    @operation(params=PairParams, result=list[Record[ItemData]])
    async def touch_both(self, params: PairParams, ctx: HookContext) -> list[Record[ItemData]]:
        first = await ctx.get(self, params.first)
        a = await ctx.update(
            self, params.first, first.data.model_copy(update={"quantity": params.quantity})
        )
        await asyncio.sleep(0.3)  # hold the first row lock while the other call takes its own
        second = await ctx.get(self, params.second)
        b = await ctx.update(
            self, params.second, second.data.model_copy(update={"quantity": params.quantity})
        )
        return [a, b]


def item(quantity: int = 1) -> ItemData:
    return ItemData(owner="o1", category="c1", quantity=quantity)


class Pg:
    def __init__(self, storage: Any, service: RecordHubService, client: RecordClient[Any]):
        self.storage = storage
        self.service = service
        self.client = client


async def _drop_schema(schema: str) -> None:
    assert POSTGRES_URL
    engine = create_async_engine(POSTGRES_URL)
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
    await engine.dispose()


async def _make(record_types: Sequence[Any]) -> tuple[Pg, str]:
    assert POSTGRES_URL
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    storage = FaultyPostgresStorage(POSTGRES_URL, schema=schema)
    broker = MemoryBroker()
    service = RecordHubService(
        storage=storage, transport=MemoryTransport(broker), record_types=record_types
    )
    await service.start()
    transport = MemoryTransport(broker)
    await transport.connect()
    client = RecordClient(transport, type(record_types[0]), actor="tester", timeout=10)
    return Pg(storage, service, client), schema


@pytest.fixture
async def pg() -> AsyncIterator[Pg]:
    rig, schema = await _make([ItemType()])
    try:
        yield rig
    finally:
        await rig.client.transport.close()
        await rig.service.stop()
        await _drop_schema(schema)


@pytest.mark.parametrize(
    ("sqlstate", "expected"),
    [
        ("40P01", ConflictError),  # deadlock
        ("40001", ConflictError),  # serialization failure
        ("23505", ConflictError),  # unique violation
        ("23P01", ConflictError),  # exclusion violation
        ("23503", InvalidDataError),  # foreign key violation
        ("23514", InvalidDataError),  # check violation
        ("23502", InvalidDataError),  # not-null violation
        ("08006", StorageUnavailableError),  # connection failure
        ("57P01", StorageUnavailableError),  # admin shutdown
        ("53300", StorageUnavailableError),  # too many connections
        ("22012", RecordHubError),  # division by zero: unmapped
    ],
)
async def test_sqlstate_mapping(pg: Pg, sqlstate: str, expected: type[RecordHubError]) -> None:
    existing = await pg.client.create(item())
    async with pg.client.watch() as feed:
        pg.storage.inject = sqlstate
        attempts: list[Callable[[], Awaitable[object]]] = [
            lambda: pg.client.create(item(quantity=9)),
            lambda: pg.client.update(existing, item(quantity=7)),
        ]
        for attempt in attempts:
            with pytest.raises(expected) as caught:
                await attempt()
            if expected is RecordHubError:
                assert type(caught.value) is RecordHubError
                assert "database error" in str(caught.value)
                assert "injected-secret" not in str(caught.value)
        pg.storage.inject = None

        assert (await pg.client.get(existing.id)).version == 1
        assert [r.id for r in await pg.client.query()] == [existing.id]
        with pytest.raises(TimeoutError):  # nothing was published
            await feed.next(timeout=0.5)


async def test_real_deadlock_maps_to_conflict() -> None:
    rig, schema = await _make([PairType()])
    try:
        a = await rig.client.create(item())
        b = await rig.client.create(item())
        results = await asyncio.gather(
            rig.client.call("touch_both", PairParams(first=a.id, second=b.id, quantity=10)),
            rig.client.call("touch_both", PairParams(first=b.id, second=a.id, quantity=20)),
            return_exceptions=True,
        )
        errors = [r for r in results if isinstance(r, BaseException)]
        successes = [r for r in results if not isinstance(r, BaseException)]
        assert len(errors) == 1 and isinstance(errors[0], ConflictError), results
        assert len(successes) == 1
        winner = successes[0][0].data.quantity
        assert (await rig.client.get(a.id)).data.quantity == winner
        assert (await rig.client.get(b.id)).data.quantity == winner
    finally:
        await rig.client.transport.close()
        await rig.service.stop()
        await _drop_schema(schema)


async def test_terminated_connection_maps_to_storage_unavailable(pg: Pg) -> None:
    pg.storage.inject = "terminate"
    with pytest.raises(StorageUnavailableError):
        await pg.client.create(item())
    pg.storage.inject = None
    created = await pg.client.create(item())  # the pool recovered
    assert created.version == 1


async def test_unavailable_database() -> None:
    url = "postgresql+asyncpg://recordhub:recordhub@localhost:1/recordhub"
    broker = MemoryBroker()

    service = RecordHubService(
        storage=PostgresStorage(url), transport=MemoryTransport(broker), record_types=[ItemType]
    )
    with pytest.raises(StorageUnavailableError):
        await service.start()
    assert broker.servers == {} or all(not h for h in broker.servers.values())

    service = RecordHubService(
        storage=PostgresStorage(url, create_tables=False),
        transport=MemoryTransport(broker),
        record_types=[ItemType],
    )
    await service.start()
    transport = MemoryTransport(broker)
    await transport.connect()
    client = RecordClient(transport, ItemType, actor="tester", timeout=10)
    try:
        with pytest.raises(StorageUnavailableError):
            await client.create(item())
        with pytest.raises(StorageUnavailableError):
            await client.get(uuid.uuid4())
    finally:
        await transport.close()
        await service.stop()


async def test_failed_login_maps_to_storage_unavailable() -> None:
    """A wrong password means the database can't be used."""
    assert POSTGRES_URL
    from sqlalchemy.engine import make_url

    url = make_url(POSTGRES_URL)
    wrong = url.set(password="not-the-password").render_as_string(hide_password=False)
    service = RecordHubService(
        storage=PostgresStorage(wrong),
        transport=MemoryTransport(MemoryBroker()),
        record_types=[ItemType],
    )
    with pytest.raises(StorageUnavailableError, match="login failed") as exc:
        await service.start()
    assert "not-the-password" not in str(exc.value)
    assert str(url.password) not in str(exc.value)

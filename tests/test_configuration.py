"""Service tuning settings, the startup summary, and the configuration stance."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
import uuid
from collections.abc import AsyncIterator, Collection
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from recordhub import RecordEngine, RecordHubService, storage_from_url, transport_from_url
from recordhub.core.channels import change_pattern
from recordhub.storage import MemoryStorage, OutboxEntry, OutboxLease, Storage
from recordhub.transport import MemoryTransport, Transport
from tests.conftest import NATS_URL, POSTGRES_URL, RABBITMQ_URL
from tests.record_types import ItemData, ItemType
from tests.test_feed_recovery import wait_until
from tests.test_outbox import Pair


def item(category: str = "c", quantity: int = 1) -> ItemData:
    return ItemData(owner="alice", category=category, quantity=quantity)


def service(storage: Storage | None = None, transport: Transport | None = None, **kw: Any) -> Any:
    return RecordHubService(
        storage=storage or MemoryStorage(),
        transport=transport or MemoryTransport(),
        record_types=[ItemType()],
        prefix=kw.pop("prefix", "cfg"),
        **kw,
    )


class _CountingLease(OutboxLease):
    def __init__(self, inner: OutboxLease, storage: CountingStorage) -> None:
        self._inner = inner
        self._storage = storage

    async def claim(self, record_types: Collection[str]) -> frozenset[str]:
        return await self._inner.claim(record_types)

    async def fetch(self, record_types: Collection[str], limit: int) -> list[OutboxEntry]:
        entries = await self._inner.fetch(record_types, limit)
        self._storage.fetches.append((limit, len(entries)))
        return entries

    async def remove(self, seqs: Collection[int]) -> None:
        await self._inner.remove(seqs)


class CountingStorage(MemoryStorage):
    """Records each outbox fetch the relay makes: (limit, entries returned)."""

    def __init__(self) -> None:
        super().__init__()
        self.fetches: list[tuple[int, int]] = []

    @asynccontextmanager
    async def outbox_lease(self) -> AsyncIterator[OutboxLease]:
        async with super().outbox_lease() as lease:
            yield _CountingLease(lease, self)


# --------------------------------------------------------------------------- validation


DURATIONS = [
    "outbox_poll_interval",
    "outbox_claim_interval",
    "idempotency_cleanup_interval",
    "idempotency_retention",
]


@pytest.mark.parametrize("name", DURATIONS)
@pytest.mark.parametrize("bad", [0, -1, math.inf, math.nan, timedelta(0), True, "1"])
def test_invalid_durations_are_rejected(name: str, bad: Any) -> None:
    with pytest.raises(ValueError, match=name):
        service(**{name: bad})


@pytest.mark.parametrize("name", DURATIONS)
@pytest.mark.parametrize("good", [0.25, 3, timedelta(seconds=0.25)])
def test_valid_durations_are_accepted(name: str, good: Any) -> None:
    service(**{name: good})


@pytest.mark.parametrize("bad", [0, -1, 1.5, True, "10"])
def test_invalid_batch_size_is_rejected(bad: Any) -> None:
    with pytest.raises(ValueError, match="outbox_batch_size"):
        service(outbox_batch_size=bad)


@pytest.mark.parametrize("good", [1, 100_000])
def test_valid_batch_size_is_accepted(good: int) -> None:
    service(outbox_batch_size=good)


def test_defaults_are_unchanged() -> None:
    s = service()
    assert (s.relay._poll_interval, s.relay._claim_interval, s.relay._batch_size) == (0.5, 2.0, 100)
    assert s._cleanup_interval == 600.0
    assert s.engine.idempotency_retention == timedelta(hours=24)


def test_retention_accepts_seconds() -> None:
    assert service(idempotency_retention=90).engine.idempotency_retention == timedelta(seconds=90)


# --------------------------------------------------------------------------- behaviour


async def _polls_in_one_second(**kw: Any) -> int:
    storage = CountingStorage()
    s = service(storage, **kw)
    await s.start()
    try:
        # A second engine on the same storage: its changes don't nudge the relay.
        other = RecordEngine(storage, [ItemType()])
        await other.create("item", item(), actor="tester")
        await asyncio.sleep(0.05)
        before = len(storage.fetches)
        await asyncio.sleep(1.0)
        assert all(found == 0 for _, found in storage.fetches[before:])  # the event went out
        return len(storage.fetches) - before
    finally:
        await s.stop()


async def test_poll_interval_controls_how_often_the_outbox_is_checked() -> None:
    assert await _polls_in_one_second(outbox_poll_interval=0.1) >= 5
    assert await _polls_in_one_second() <= 3


@pytest.mark.parametrize(
    "storage_kind",
    [
        "memory",
        pytest.param(
            "postgres",
            marks=pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set"),
        ),
    ],
)
async def test_claim_interval_controls_takeover(storage_kind: str) -> None:
    """The other instance takes over within about the claim interval."""
    pair = Pair(storage_kind, "memory")
    gate = asyncio.Event()
    try:
        leader, blocked = await pair.start(gate=gate, outbox_claim_interval=0.2)
        await pair.start(outbox_claim_interval=0.2)
        client = await pair.client()
        async with client.watch(owner="alice") as feed:
            created = await client.create(item())
            await asyncio.wait_for(blocked.wait(), 5)
            started = time.monotonic()
            await leader.stop()
            pair.services.remove(leader)
            event = await feed.next(5)
            assert (event.record.id, event.record.version) == (created.id, 1)
            assert time.monotonic() - started < 1.5
    finally:
        gate.set()
        await pair.close()


async def test_batch_size_limits_each_publish_batch() -> None:
    """10 waiting events, batches of at most 3, all delivered in order."""
    storage = CountingStorage()
    engine = RecordEngine(storage, [ItemType()])
    record = await engine.create("item", item(quantity=0), actor="tester")
    for n in range(1, 10):
        record = await engine.update(
            "item", record.id, item(quantity=n), expected_version=record.version, actor="tester"
        )

    transport = MemoryTransport()
    received: list[int] = []

    async def on_event(payload: bytes) -> None:
        received.append(json.loads(payload)["record"]["version"])

    s = service(storage, transport, outbox_batch_size=3)
    await transport.connect()
    await transport.subscribe(change_pattern("cfg", "item", (None, None)), on_event)
    await s.start()
    try:
        await wait_until(lambda: len(received) >= 10)
    finally:
        await s.stop()
    assert received == list(range(1, 11))
    assert max(limit for limit, _ in storage.fetches) == 3
    assert max(found for _, found in storage.fetches) == 3


async def test_cleanup_interval_controls_key_cleanup() -> None:
    """Expired keys go within about the cleanup interval, with no manual purge."""
    storage = MemoryStorage()
    s = service(storage, idempotency_cleanup_interval=0.1, idempotency_retention=0.2)
    await s.start()
    try:
        await s.engine.create("item", item(), actor="tester", idempotency_key="k1")
        assert len(storage._idempotency) == 1
        await wait_until(lambda: not storage._idempotency, timeout=2)
    finally:
        await s.stop()


# --------------------------------------------------------------------------- startup line


def _startup_lines(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "recordhub.service" and r.getMessage().startswith("recordhub service started:")
    ]


async def test_startup_line(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="recordhub.service")
    s = RecordHubService(
        storage=storage_from_url("memory://"),
        transport=transport_from_url("memory://startup"),
        record_types=[ItemType()],
        prefix="cfgline",
        outbox_poll_interval=0.25,
        outbox_batch_size=7,
    )
    await s.start()
    await s.stop()
    [line] = _startup_lines(caplog)
    assert "storage=(memory)" in line and "hub=(memory startup)" in line
    assert "prefix=cfgline" in line and "record_types=item" in line
    for setting in (
        "outbox_poll_interval=0.25s",
        "outbox_claim_interval=2s",
        "outbox_batch_size=7",
        "idempotency_cleanup_interval=600s",
        "idempotency_retention=86400s",
    ):
        assert setting in line


async def test_no_startup_line_when_start_fails(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="recordhub.service")

    class Broken(MemoryStorage):
        async def open(self) -> None:
            raise RuntimeError("no")

    with pytest.raises(RuntimeError):
        await service(Broken()).start()
    assert _startup_lines(caplog) == []


def _live_combinations() -> list[Any]:
    return [
        pytest.param(
            hub,
            marks=pytest.mark.skipif(not (POSTGRES_URL and url), reason="test server URL not set"),
        )
        for hub, url in (("rabbitmq", RABBITMQ_URL), ("nats", NATS_URL))
    ]


@pytest.mark.parametrize("hub", _live_combinations())
async def test_startup_line_live(caplog: pytest.LogCaptureFixture, hub: str) -> None:
    """Real storage and hub named; user masked; no password."""
    assert POSTGRES_URL
    from sqlalchemy.engine import make_url

    caplog.set_level(logging.INFO, logger="recordhub.service")
    hub_url = RABBITMQ_URL if hub == "rabbitmq" else NATS_URL
    assert hub_url
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    s = RecordHubService(
        storage=storage_from_url(POSTGRES_URL, schema=schema),
        transport=transport_from_url(hub_url),
        record_types=[ItemType()],
        prefix=f"t{uuid.uuid4().hex[:8]}",
    )
    await s.start()
    await s.stop()
    from tests.test_urls import _drop_schema

    await _drop_schema(schema)
    [line] = _startup_lines(caplog)
    pg = make_url(POSTGRES_URL)
    assert f"storage=(postgres {pg.host}:{pg.port}/{pg.database} schema={schema}" in line
    assert f"user=xxx{str(pg.username)[-3:]}" in line
    assert f"user={pg.username})" not in line and f"user={pg.username} " not in line
    assert f":{pg.password}@" not in line
    assert f"hub=({hub} " in line
    if hub == "rabbitmq":
        assert "guest" not in line  # the test broker's user and password


# --------------------------------------------------------------------------- describe()


def test_describe_of_built_in_classes() -> None:
    assert storage_from_url("memory://").describe() == "memory"
    assert storage_from_url("memory://named").describe() == "memory named"
    assert transport_from_url("memory://").describe() == "memory"
    assert transport_from_url("memory://hubname").describe() == "memory hubname"
    pg = storage_from_url("postgresql://fred:s3cret@db.example:5432/app?schema=loans")
    assert pg.describe() == "postgres db.example:5432/app schema=loans user=xxxred"
    amqp = transport_from_url("amqp://fred:s3cret@mq.example:5672/prod?exchange=ex")
    assert amqp.describe() == "rabbitmq mq.example:5672/prod exchange=ex user=xxxred"
    nats = transport_from_url("nats://fred:s3cret@a:4222,b:4222")
    assert nats.describe() == "nats a:4222,b:4222 queue_group=recordhub user=xxxred"
    for d in (pg.describe(), amqp.describe(), nats.describe()):
        assert "s3cret" not in d


def test_describe_defaults_to_the_class_name() -> None:
    class ThirdPartyStorage(MemoryStorage):
        def describe(self) -> str:
            return Storage.describe(self)

    class ThirdPartyTransport(MemoryTransport):
        def describe(self) -> str:
            return Transport.describe(self)

    assert ThirdPartyStorage().describe() == "ThirdPartyStorage"
    assert ThirdPartyTransport().describe() == "ThirdPartyTransport"


# --------------------------------------------------------------------------- stance


def test_library_reads_no_environment() -> None:
    src = Path(__file__).parent.parent / "src" / "recordhub"
    offenders = [
        f"{path.relative_to(src)}: {pattern}"
        for path in src.rglob("*.py")
        for pattern in ("os.environ", "getenv", "environ.get", "dotenv")
        if re.search(re.escape(pattern), path.read_text())
    ]
    assert offenders == []


def _readme_example() -> str:
    readme = (Path(__file__).parent.parent / "README.md").read_text()
    block = readme.split("<!-- configuration-example:start -->")[1].split(
        "<!-- configuration-example:end -->"
    )[0]
    return block.split("```python\n")[1].split("```")[0]


@pytest.mark.filterwarnings("ignore:directory .* does not exist")
async def test_readme_configuration_example(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The README example runs from environment variables alone."""
    monkeypatch.chdir(tmp_path)  # no stray .env files
    hub_url = f"memory://readme-{uuid.uuid4().hex}"
    monkeypatch.setenv("TASKS_DATABASE_URL", "memory://")
    monkeypatch.setenv("TASKS_HUB_URL", hub_url)
    monkeypatch.setenv("TASKS_OUTBOX_POLL_INTERVAL", "0.2")
    monkeypatch.setenv("TASKS_IDEMPOTENCY_RETENTION", "3600")
    caplog.set_level(logging.INFO, logger="recordhub.service")

    namespace: dict[str, Any] = {"TaskType": ItemType, "__name__": "readme_example"}
    exec(compile(_readme_example(), "README.md", "exec", dont_inherit=True), namespace)
    service = namespace["service"]
    assert service._settings["outbox_poll_interval"] == 0.2
    assert service.engine.idempotency_retention == timedelta(hours=1)

    await service.start()
    transport = transport_from_url(namespace["settings"].hub_url)
    await transport.connect()
    try:
        from recordhub import RecordClient

        client = RecordClient(transport, ItemType, actor="tester", prefix="tasks")
        created = await client.create(item())
        assert (await client.get(created.id)).id == created.id
    finally:
        await transport.close()
        await service.stop()
    [line] = _startup_lines(caplog)
    assert f"hub=(memory {hub_url.removeprefix('memory://')})" in line

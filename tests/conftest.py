"""Shared fixtures.

Every test using ``hub`` runs against the in-memory backends, and also against
real servers when these are set (see docker-compose.yml):

    RECORDHUB_TEST_POSTGRES_URL   postgresql+asyncpg://recordhub:recordhub@localhost:55432/recordhub
    RECORDHUB_TEST_RABBITMQ_URL   amqp://guest:guest@localhost:5672/
    RECORDHUB_TEST_NATS_URL       nats://localhost:4222
    RECORDHUB_TEST_NATS_AUTH_URL  nats://localhost:4223  (server requiring user/password
                                  recordhub/recordhub; only the credential tests use it)

Tests whose server isn't configured are skipped. Set ``RECORDHUB_TEST_NO_SKIPS=1`` to make
any skipped test fail the run instead, which is how a full live run proves it ran everything.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

import pytest

from recordhub import RecordClient, RecordHubService
from recordhub.storage import Storage, storage_from_url
from recordhub.transport import Transport, transport_from_url
from tests.record_types import ItemType, MovableType

POSTGRES_URL = os.environ.get("RECORDHUB_TEST_POSTGRES_URL")
RABBITMQ_URL = os.environ.get("RECORDHUB_TEST_RABBITMQ_URL")
NATS_URL = os.environ.get("RECORDHUB_TEST_NATS_URL")
NATS_AUTH_URL = os.environ.get("RECORDHUB_TEST_NATS_AUTH_URL")
NO_SKIPS = os.environ.get("RECORDHUB_TEST_NO_SKIPS") == "1"


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """With ``RECORDHUB_TEST_NO_SKIPS=1``, fail the run if any test was skipped."""
    if not NO_SKIPS:
        return
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    skipped = reporter.stats.get("skipped", []) if reporter is not None else []
    if not skipped or reporter is None:
        return
    for report in skipped:
        reason = report.longrepr[2] if isinstance(report.longrepr, tuple) else report.longrepr
        reporter.write_line(f"SKIPPED (not allowed): {report.nodeid}: {reason}")
    reporter.write_line(f"RECORDHUB_TEST_NO_SKIPS=1: {len(skipped)} skipped test(s) fail the run")
    session.exitstatus = pytest.ExitCode.TESTS_FAILED


def _backend_params() -> list[Any]:
    def param(storage: str, transport: str, available: Any) -> Any:
        marks = [] if available else [pytest.mark.skip(reason="test server URL not set")]
        return pytest.param((storage, transport), id=f"{storage}-{transport}", marks=marks)

    return [
        param("memory", "memory", True),
        param("postgres", "memory", POSTGRES_URL),
        param("memory", "rabbitmq", RABBITMQ_URL),
        param("memory", "nats", NATS_URL),
        param("postgres", "rabbitmq", POSTGRES_URL and RABBITMQ_URL),
        param("postgres", "nats", POSTGRES_URL and NATS_URL),
    ]


@dataclass
class Hub:
    service: RecordHubService
    new_transport: Callable[[], Any]
    prefix: str
    _transports: list[Transport]

    async def client(
        self, record_type: type = ItemType, actor: str | None = "tester", timeout: float = 5.0
    ) -> RecordClient[Any]:
        transport = self.new_transport()
        await transport.connect()
        self._transports.append(transport)
        return RecordClient(
            transport, record_type, actor=actor, prefix=self.prefix, timeout=timeout
        )


def storage_url(kind: str) -> str:
    """The URL every test storage of this kind is built from."""
    if kind == "memory":
        return "memory://"
    assert POSTGRES_URL
    return POSTGRES_URL


async def _make_storage(kind: str, schema: str) -> Storage:
    if kind == "memory":
        return storage_from_url(storage_url(kind))
    return storage_from_url(storage_url(kind), schema=schema)


def _transport_factory(kind: str) -> Callable[[], Transport]:
    """New transports to one hub, all built from the same URL, as an application would."""
    if kind == "memory":
        # A named in-memory hub, shared by every transport built from this URL.
        url = f"memory://test-{uuid.uuid4().hex}"
    else:
        configured = RABBITMQ_URL if kind == "rabbitmq" else NATS_URL
        assert configured
        url = configured
    return lambda: transport_from_url(url)


@pytest.fixture(params=_backend_params())
async def hub(request: pytest.FixtureRequest) -> AsyncIterator[Hub]:
    storage_kind, transport_kind = request.param
    suffix = uuid.uuid4().hex[:10]
    prefix = f"test{suffix}"
    schema = f"recordhub_test_{suffix}"
    storage = await _make_storage(storage_kind, schema)
    new_transport = _transport_factory(transport_kind)
    service = RecordHubService(
        storage=storage,
        transport=new_transport(),
        record_types=[ItemType(), MovableType()],
        prefix=prefix,
    )
    transports: list[Transport] = []
    await service.start()
    try:
        yield Hub(service, new_transport, prefix, transports)
    finally:
        for transport in transports:
            await transport.close()
        await service.stop()
        if storage_kind == "postgres":
            from sqlalchemy import text
            from sqlalchemy.ext.asyncio import create_async_engine

            assert POSTGRES_URL
            engine = create_async_engine(POSTGRES_URL)
            async with engine.begin() as conn:
                await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

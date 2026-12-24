"""Lifecycle guarantees: a failed startup leaves nothing behind, and feeds
refuse to be opened twice or reopened."""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any

import pytest

from recordhub import RecordClient, RecordHubService, TransportError
from recordhub.core.channels import Topic
from recordhub.storage import MemoryStorage
from recordhub.transport import MemoryBroker, MemoryTransport
from recordhub.transport.base import RequestHandler, Subscription
from tests.conftest import NATS_URL, RABBITMQ_URL, Hub
from tests.record_types import ItemData, ItemType

# ---------------------------------------------------------------------- startup


class TrackingStorage(MemoryStorage):
    def __init__(self, fail_on: set[str] | None = None) -> None:
        super().__init__()
        self.fail_on = fail_on or set()
        self.open_calls = 0
        self.close_calls = 0

    async def open(self) -> None:
        if "open" in self.fail_on:
            raise RuntimeError("injected")
        self.open_calls += 1

    async def close(self) -> None:
        self.close_calls += 1

    async def register(self, record_types: Any) -> None:
        if "register" in self.fail_on:
            raise RuntimeError("injected")
        await super().register(record_types)


class TrackingTransport(MemoryTransport):
    def __init__(
        self,
        broker: MemoryBroker,
        fail_on: set[str] | None = None,
        *,
        block_on_serve: int | None = None,
        close_raises: bool = False,
    ) -> None:
        super().__init__(broker)
        self.fail_on = fail_on or set()
        self.block_on_serve = block_on_serve
        self.gate = asyncio.Event()
        self.blocked = asyncio.Event()
        self.close_raises = close_raises
        self.serve_calls = 0
        self.close_calls = 0

    async def connect(self) -> None:
        if "connect" in self.fail_on:
            raise RuntimeError("injected")
        await super().connect()

    async def serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
        self.serve_calls += 1
        if f"serve:{self.serve_calls}" in self.fail_on:
            raise RuntimeError("injected")
        if self.block_on_serve == self.serve_calls:
            self.blocked.set()
            await self.gate.wait()
        return await super().serve(channel, handler)

    async def close(self) -> None:
        self.close_calls += 1
        await super().close()
        if self.close_raises:
            raise RuntimeError("close failed")

    @property
    def connected(self) -> bool:
        return self._connected


def relay_tasks() -> list[asyncio.Task[Any]]:
    return [
        t for t in asyncio.all_tasks() if t.get_name() == "recordhub outbox relay" and not t.done()
    ]


def no_handlers(broker: MemoryBroker) -> bool:
    return all(not handlers for handlers in broker.servers.values())


async def enter(service: RecordHubService, style: str) -> None:
    if style == "start":
        await service.start()
    else:
        async with service:
            pass


# An unmanaged service never opens the storage or connects the transport, so
# those two failure points only apply when it manages its connections.
_START_FAILURES = [
    (fail_at, managed, style)
    for fail_at in ("open", "register", "connect", "serve:1", "serve:5")
    for managed in (True, False)
    for style in ("start", "async with")
    if managed or fail_at not in {"open", "connect"}
]


@pytest.mark.parametrize(("fail_at", "managed", "style"), _START_FAILURES)
async def test_start_failure_releases_everything(fail_at: str, managed: bool, style: str) -> None:
    broker = MemoryBroker()
    storage = TrackingStorage({fail_at} & {"open", "register"})
    transport = TrackingTransport(broker, {fail_at} - {"open", "register"})
    if not managed:
        await storage.open()
        await transport.connect()
    service = RecordHubService(
        storage=storage,
        transport=transport,
        record_types=[ItemType()],
        manage_connections=managed,
    )

    with pytest.raises(RuntimeError, match="injected"):
        await enter(service, style)

    assert no_handlers(broker)
    assert not relay_tasks()
    if managed:
        assert storage.close_calls == storage.open_calls
        assert not transport.connected
    else:
        assert storage.close_calls == 0
        assert transport.close_calls == 0
        assert transport.connected

    closes = (storage.close_calls, transport.close_calls)
    await service.stop()  # harmless after a failed start
    assert (storage.close_calls, transport.close_calls) == closes

    storage.fail_on.clear()
    transport.fail_on.clear()
    await service.start()
    try:
        client_transport = MemoryTransport(broker)
        await client_transport.connect()
        client = RecordClient(client_transport, ItemType, actor="tester")
        created = await client.create(ItemData(owner="o1", category="c1", quantity=1))
        assert created.version == 1
        await client_transport.close()
    finally:
        await service.stop()


async def test_start_cancelled_releases_everything() -> None:
    broker = MemoryBroker()
    storage = TrackingStorage()
    transport = TrackingTransport(broker, block_on_serve=5)
    service = RecordHubService(storage=storage, transport=transport, record_types=[ItemType()])

    task = asyncio.create_task(service.start())
    await transport.blocked.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert no_handlers(broker)
    assert storage.close_calls == storage.open_calls == 1
    assert not transport.connected


async def test_start_cleanup_error_does_not_replace_original(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker = MemoryBroker()
    transport = TrackingTransport(broker, {"serve:5"}, close_raises=True)
    service = RecordHubService(
        storage=TrackingStorage(), transport=transport, record_types=[ItemType()]
    )
    with caplog.at_level(logging.ERROR, logger="recordhub.service"):
        with pytest.raises(RuntimeError, match="injected"):
            await service.start()
    assert any("error while releasing" in r.getMessage() for r in caplog.records)
    assert no_handlers(broker)


@pytest.mark.parametrize(
    ("kind", "url"),
    [
        pytest.param(
            "rabbitmq",
            RABBITMQ_URL,
            marks=pytest.mark.skipif(not RABBITMQ_URL, reason="test server URL not set"),
        ),
        pytest.param(
            "nats",
            NATS_URL,
            marks=pytest.mark.skipif(not NATS_URL, reason="test server URL not set"),
        ),
    ],
)
async def test_start_failure_closes_live_transport(kind: str, url: str) -> None:
    base: Any
    if kind == "rabbitmq":
        from recordhub.transport.rabbitmq import RabbitMQTransport as base
    else:
        from recordhub.transport.nats import NatsTransport as base

    class FailingTransport(base):  # type: ignore[misc]
        fail = True
        calls = 0

        async def serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
            self.calls += 1
            if self.fail and self.calls == 5:
                raise RuntimeError("injected")
            return await super().serve(channel, handler)  # type: ignore[no-any-return]

    def connection(transport: Any) -> Any:
        return transport._connection if kind == "rabbitmq" else transport._nc

    prefix = f"test{uuid.uuid4().hex[:10]}"
    transport = FailingTransport(url)
    service = RecordHubService(
        storage=MemoryStorage(), transport=transport, record_types=[ItemType()], prefix=prefix
    )
    with pytest.raises(RuntimeError, match="injected"):
        await service.start()
    assert connection(transport) is None

    transport.fail = False
    await service.start()
    try:
        async with base(url) as client_transport:
            client = RecordClient(client_transport, ItemType, actor="tester", prefix=prefix)
            created = await client.create(ItemData(owner="o1", category="c1", quantity=1))
            assert created.version == 1
    finally:
        await service.stop()
    assert connection(transport) is None


# ---------------------------------------------------------------------- feed misuse
# These use the ``hub`` fixture, so they run on every backend combination.


def track_subscriptions(transport: Any) -> dict[str, int]:
    """Count subscriptions that are open (subscribed and not yet cancelled)."""
    active = {"n": 0}
    original = transport.subscribe

    async def subscribe(pattern: Any, handler: Any) -> Any:
        sub = await original(pattern, handler)
        active["n"] += 1
        original_cancel = sub.cancel
        cancelled = False

        async def cancel() -> None:
            nonlocal cancelled
            if not cancelled:
                cancelled = True
                active["n"] -= 1
            await original_cancel()

        sub.cancel = cancel
        return sub

    transport.subscribe = subscribe
    return active


def item(quantity: int = 1) -> ItemData:
    return ItemData(owner="o1", category="c1", quantity=quantity)


async def test_feed_misuse_open_twice_raises(hub: Hub) -> None:
    client = await hub.client()
    writer = await hub.client()
    active = track_subscriptions(client.transport)
    feed = client.watch()
    await feed.open()
    try:
        listeners = len(client.transport._reconnect_listeners)
        assert active["n"] == 1
        with pytest.raises(RuntimeError, match="already open"):
            await feed.open()
        assert active["n"] == 1
        assert len(client.transport._reconnect_listeners) == listeners

        created = await writer.create(item())
        event = await feed.next(timeout=5)
        assert event.record == created  # still working
    finally:
        await feed.close()
    assert active["n"] == 0


async def test_feed_misuse_reopen_after_close_raises(hub: Hub) -> None:
    client = await hub.client()
    active = track_subscriptions(client.transport)
    feed = client.watch()
    await feed.open()
    await feed.close()
    listeners = len(client.transport._reconnect_listeners)
    with pytest.raises(RuntimeError, match="create a new feed"):
        await feed.open()
    assert active["n"] == 0
    assert len(client.transport._reconnect_listeners) == listeners


async def test_feed_misuse_failed_open_can_be_retried(hub: Hub) -> None:
    client = await hub.client(timeout=1.0)
    active = track_subscriptions(client.transport)
    feed = client.watch()
    await hub.service.stop()
    with pytest.raises(TransportError):  # no responder, or a timeout on RabbitMQ
        await feed.open()
    assert active["n"] == 0

    await hub.service.start()
    await feed.open()
    try:
        assert active["n"] == 1
    finally:
        await feed.close()


async def test_relay_runs_only_while_the_service_runs() -> None:
    service = RecordHubService(
        storage=MemoryStorage(), transport=MemoryTransport(), record_types=[ItemType()]
    )
    assert not relay_tasks()
    async with service:
        assert len(relay_tasks()) == 1
    assert not relay_tasks()

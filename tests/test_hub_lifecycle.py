"""Starting, stopping, cancelling and reconnecting, on every hub.

Each test drives one hard moment in a connection's life and then checks that the
library left nothing behind: no task still running, no subscription or reconnect
listener still registered, no warning about a coroutine never awaited or a task
destroyed while pending.

* cancelling ``Feed.open()`` and ``RecordHubService.start()`` part-way;
* stopping a service while its handlers run;
* a hub reconnect while a request is in flight;
* closing a client while requests are waiting;
* many start/stop, connect/close and open/close cycles in a row.

Broker restarts need the container names, as in ``tests/test_reconnect.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator
from typing import Any

import pytest

from recordhub import Feed, RecordClient, RecordHubError, RecordHubService
from recordhub.storage import MemoryStorage
from recordhub.transport import MemoryTransport, Transport
from tests.conftest import Hub
from tests.record_types import ItemData, ItemType, TakeParams
from tests.test_reconnect import NATS_CONTAINER, RABBITMQ_CONTAINER, _restart

pytestmark = pytest.mark.filterwarnings(
    "error::RuntimeWarning", "error::pytest.PytestUnraisableExceptionWarning"
)


def item(owner: str = "o1", quantity: int = 100) -> ItemData:
    return ItemData(owner=owner, category="c", quantity=quantity)


def kind_of(transport: Transport) -> str:
    return type(transport).__name__.removesuffix("Transport").lower()


def is_connected(transport: Any) -> bool:
    kind = kind_of(transport)
    if kind == "memory":
        return bool(transport._connected)
    if kind == "rabbitmq":
        return transport._connection is not None
    return transport._nc is not None


def registrations(transport: Any) -> tuple[int, int]:
    """Reconnect listeners and subscriptions still registered on a transport."""
    return len(transport._reconnect_listeners), len(transport._subscriptions)


@pytest.fixture(autouse=True)
async def nothing_left_behind(caplog: pytest.LogCaptureFixture) -> AsyncIterator[None]:
    before = asyncio.all_tasks()
    with caplog.at_level(logging.ERROR, logger="asyncio"):
        yield
        deadline = time.monotonic() + 5.0
        while True:
            extra = [
                t
                for t in asyncio.all_tasks() - before
                if not t.done() and t is not asyncio.current_task()
            ]
            if not extra or time.monotonic() > deadline:
                break
            await asyncio.sleep(0.05)
    assert not extra, f"tasks left running: {[t.get_name() for t in extra]}"
    assert not [r for r in caplog.records if "pending" in r.getMessage()]


async def wait_feed_closed(feed: Feed[Any]) -> None:
    with contextlib.suppress(Exception):
        await feed.close()


# ---------------------------------------------------------------------- cancelled part-way

# Cancellation points: inside the injected latency, then spread across the real
# hub round trips that follow.
DELAYS = (0.0, 0.0005, 0.001, *(0.002 + i * 0.0015 for i in range(24)), 0.05, 0.1)


def with_latency(transport: Any, *methods: str, seconds: float = 0.002) -> None:
    """Make ``methods`` wait a little first, as a network round trip would."""
    for name in methods:
        original = getattr(transport, name)

        async def slowed(*args: Any, _original: Any = original, **kwargs: Any) -> Any:
            await asyncio.sleep(seconds)
            return await _original(*args, **kwargs)

        setattr(transport, name, slowed)


async def cancel_after(coro: Any, delay: float) -> bool:
    """Run ``coro``, cancel it after ``delay`` seconds; return True if it was cancelled."""
    task = asyncio.ensure_future(coro)
    if delay:
        await asyncio.sleep(delay)
    else:
        await asyncio.sleep(0)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        return True
    return False


async def test_cancelled_feed_open_leaves_nothing(hub: Hub) -> None:
    writer = await hub.client()
    reader = await hub.client()
    with_latency(reader.transport, "subscribe", "request")
    cancelled: list[Feed[Any]] = []
    for delay in DELAYS:
        feed = reader.watch(owner="o1")
        if await cancel_after(feed.open(), delay):
            cancelled.append(feed)
        else:
            await feed.close()
    assert cancelled, "every open finished before it could be cancelled"
    assert registrations(reader.transport) == (0, 0)
    # Nothing still delivers to the cancelled feeds.
    await writer.create(item())
    await asyncio.sleep(0.5)
    assert all(feed._queue.empty() for feed in cancelled)


async def test_subscription_cancelled_right_after_subscribing(hub: Hub) -> None:
    # A subscription cancelled as soon as subscribe() returns (a feed whose open()
    # is cancelled just after subscribing) must leave the connection usable.
    client = await hub.client()
    transport = client.transport
    topic = ("lifecycle", "probe")
    for yields in range(8):
        sub = await transport.subscribe(topic, _ignore)
        for _ in range(yields):
            await asyncio.sleep(0)
        await sub.cancel()
    received: asyncio.Queue[bytes] = asyncio.Queue()
    sub = await transport.subscribe(topic, _put_into(received))
    await transport.publish(topic, b"still working")
    assert await asyncio.wait_for(received.get(), 5) == b"still working"
    await sub.cancel()
    assert registrations(transport) == (0, 0)


async def _ignore(_: bytes) -> None:
    return None


def _put_into(queue: asyncio.Queue[bytes]) -> Any:
    async def put(payload: bytes) -> None:
        queue.put_nowait(payload)

    return put


async def test_cancelled_service_start_releases_everything(hub: Hub) -> None:
    outcomes = []
    for delay in DELAYS:
        transport = hub.new_transport()
        with_latency(transport, "connect", "serve")
        service = RecordHubService(
            storage=MemoryStorage(),
            transport=transport,
            record_types=[ItemType()],
            prefix=f"{hub.prefix}x",
        )
        was_cancelled = await cancel_after(service.start(), delay)
        outcomes.append(was_cancelled)
        if not was_cancelled:
            await service.stop()
        assert not is_connected(transport)
        assert service.relay._task is None
    assert any(outcomes), "every start finished before it could be cancelled"


# ---------------------------------------------------------------------- work in flight


async def slow_takes(
    client: RecordClient[Any], count: int, pause: float
) -> list[asyncio.Task[Any]]:
    records = [await client.create(item()) for _ in range(count)]
    tasks = [
        asyncio.create_task(
            client.call("take", TakeParams(id=r.id, quantity=1, lock=False, pause=pause))
        )
        for r in records
    ]
    await asyncio.sleep(0.3)  # the handlers are now running
    return tasks


async def test_stop_while_handlers_run(hub: Hub) -> None:
    client = await hub.client(timeout=5.0)
    tasks = await slow_takes(client, 3, pause=2.0)
    started = time.monotonic()
    await hub.service.stop()
    assert time.monotonic() - started < 5.0
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for result in results:
        assert not isinstance(result, BaseException) or isinstance(result, RecordHubError)


async def test_close_client_with_requests_waiting(hub: Hub) -> None:
    client = await hub.client(timeout=10.0)
    tasks = await slow_takes(client, 2, pause=2.0)
    started = time.monotonic()
    await client.transport.close()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    assert time.monotonic() - started < 1.5
    assert all(isinstance(r, RecordHubError) for r in results), results


async def test_request_in_flight_across_a_reconnect(hub: Hub) -> None:
    client = await hub.client(timeout=5.0)
    kind = kind_of(hub.service.transport)
    container = {"rabbitmq": RABBITMQ_CONTAINER, "nats": NATS_CONTAINER}.get(kind)
    if kind != "memory" and container is None:
        pytest.skip("broker container name not set")
    (task,) = await slow_takes(client, 1, pause=1.0)
    started = time.monotonic()
    if kind == "memory":
        broker = hub.service.transport
        assert isinstance(broker, MemoryTransport)
        await broker.broker.simulate_reconnect()
        assert (await task).id is not None
    else:
        assert container is not None
        await _restart(container)
        with contextlib.suppress(RecordHubError):
            await task
        assert time.monotonic() - started < 5.0 + 2.0 + 15.0  # timeout + margin + restart
        # The client works again once the hub is back.
        deadline = time.monotonic() + 60
        while True:
            try:
                await client.create(item())
                break
            except RecordHubError:
                assert time.monotonic() < deadline
                await asyncio.sleep(1)


# ---------------------------------------------------------------------- repeated cycles

CYCLES = 20


async def test_repeated_service_start_stop(hub: Hub) -> None:
    client = await hub.client()
    service = RecordHubService(
        storage=MemoryStorage(),
        transport=hub.new_transport(),
        record_types=[ItemType()],
        prefix=hub.prefix + "c",
    )
    own = RecordClient(client.transport, ItemType, actor="tester", prefix=hub.prefix + "c")
    for _ in range(CYCLES):
        await service.start()
        assert (await own.create(item())).version == 1
        await service.stop()
    assert not is_connected(service.transport)


async def test_repeated_client_connect_close(hub: Hub) -> None:
    transport = hub.new_transport()
    client = RecordClient(transport, ItemType, actor="tester", prefix=hub.prefix)
    for _ in range(CYCLES):
        await transport.connect()
        assert (await client.create(item())).version == 1
        await transport.close()
    assert registrations(transport) == (0, 0)


async def test_repeated_feed_open_close(hub: Hub) -> None:
    writer = await hub.client()
    reader = await hub.client()
    for i in range(CYCLES):
        async with reader.watch(owner="o1") as feed:
            await writer.create(item(quantity=i))
            assert (await feed.next(timeout=5)).record.data.quantity == i
    assert registrations(reader.transport) == (0, 0)

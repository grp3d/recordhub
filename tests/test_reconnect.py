"""Feeds recover when the message hub restarts.

These tests restart a real broker container, so they run only when both the
server URL and the container name are set (see README "Development"):

    RECORDHUB_TEST_RABBITMQ_CONTAINER   e.g. recordhub-rabbitmq-1
    RECORDHUB_TEST_NATS_CONTAINER       e.g. recordhub-nats-1
"""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from typing import Any
from uuid import UUID

import pytest

from recordhub import (
    ChangeEvent,
    NoResponderError,
    RecordClient,
    RecordHubService,
    TransportError,
)
from recordhub.storage import MemoryStorage
from tests.conftest import NATS_URL, RABBITMQ_URL, _transport_factory
from tests.record_types import ItemData, ItemType

RABBITMQ_CONTAINER = os.environ.get("RECORDHUB_TEST_RABBITMQ_CONTAINER")
NATS_CONTAINER = os.environ.get("RECORDHUB_TEST_NATS_CONTAINER")

RECOVERY_TIMEOUT = 90.0


def _param(kind: str, url: str | None, container: str | None) -> Any:
    marks = []
    if not (url and container):
        marks = [pytest.mark.skip(reason="test server URL or container name not set")]
    return pytest.param(kind, container, id=kind, marks=marks)


async def _docker(command: str, container: str) -> None:
    proc = await asyncio.create_subprocess_exec(
        "docker",
        command,
        container,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await proc.communicate()
    assert proc.returncode == 0, f"docker {command} {container} failed: {stderr.decode()}"


async def _restart(container: str) -> None:
    await _docker("restart", container)


async def _forget_events(storage: MemoryStorage) -> None:
    """Drop unpublished events, as if they had been lost before the outbox existed."""
    async with storage.outbox_lease() as lease:
        entries = await lease.fetch(["item"], 1000)
        await lease.remove([e.seq for e in entries if e.seq is not None])


async def _create_when_reachable(client: RecordClient[Any], data: ItemData) -> Any:
    """Retry a create until the hub and the service are back."""
    deadline = asyncio.get_running_loop().time() + RECOVERY_TIMEOUT
    while True:
        try:
            return await client.create(data)
        except TransportError:
            if asyncio.get_running_loop().time() > deadline:
                raise
            await asyncio.sleep(1)


@pytest.mark.parametrize(
    ("kind", "container"),
    [
        _param("rabbitmq", RABBITMQ_URL, RABBITMQ_CONTAINER),
        _param("nats", NATS_URL, NATS_CONTAINER),
    ],
)
async def test_feed_recovers_after_broker_restart(kind: str, container: str) -> None:
    prefix = f"test{uuid.uuid4().hex[:10]}"
    new_transport = _transport_factory(kind)
    service = RecordHubService(
        storage=MemoryStorage(),
        transport=new_transport(),
        record_types=[ItemType],
        prefix=prefix,
    )
    async with service, new_transport() as transport:
        client = RecordClient(transport, ItemType, actor="tester", prefix=prefix, timeout=5)
        async with client.watch() as feed:
            await _restart(container)

            # Written while the hub is down or still reconnecting: the relay
            # publishes it once the hub is back, and the feed's resync on
            # reconnect picks it up too.
            missed = await service.engine.create(
                "item", ItemData(owner="o1", category="c1", quantity=1), actor="tester"
            )

            # Once everything is back, live changes must flow again.
            live = await _create_when_reachable(
                client, ItemData(owner="o1", category="c1", quantity=2)
            )

            seen: dict[UUID, ChangeEvent[Any]] = {}
            async with asyncio.timeout(RECOVERY_TIMEOUT):
                while not {missed.id, live.id} <= seen.keys():
                    event = await feed.next()
                    seen[event.record.id] = event

            assert seen[missed.id].record == missed
            assert seen[live.id].record == live
            assert set(feed.records) == {missed.id, live.id}


async def _wait_for_hub_without_service(client: RecordClient[Any]) -> None:
    """Wait until the hub answers again while no service is serving."""
    deadline = asyncio.get_running_loop().time() + RECOVERY_TIMEOUT
    while True:
        try:
            await client.get(uuid.uuid4())
        except NoResponderError:
            return
        except TransportError:
            pass
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("hub did not come back in time")
        await asyncio.sleep(0.5)


@pytest.mark.parametrize(
    ("kind", "container"),
    [
        _param("rabbitmq", RABBITMQ_URL, RABBITMQ_CONTAINER),
        _param("nats", NATS_URL, NATS_CONTAINER),
    ],
)
async def test_feed_recovers_when_service_returns_after_client(kind: str, container: str) -> None:
    """The client reconnects first, so its first resyncs fail; the feed must keep trying."""
    prefix = f"test{uuid.uuid4().hex[:10]}"
    new_transport = _transport_factory(kind)
    storage = MemoryStorage()

    def make_service() -> RecordHubService:
        return RecordHubService(
            storage=storage, transport=new_transport(), record_types=[ItemType], prefix=prefix
        )

    service = make_service()
    await service.start()
    async with new_transport() as transport:
        client = RecordClient(transport, ItemType, actor="tester", prefix=prefix, timeout=5)
        async with client.watch() as feed:
            await service.stop()  # nobody serves requests from here on
            await _restart(container)
            await _wait_for_hub_without_service(client)

            # Committed while no service runs, and its event dropped, so only the
            # feed's resync can deliver it.
            missed = await service.engine.create(
                "item", ItemData(owner="o1", category="c1", quantity=1), actor="tester"
            )
            await _forget_events(storage)

            service = make_service()
            await service.start()
            try:
                started = asyncio.get_running_loop().time()
                async with asyncio.timeout(35):
                    event = await feed.next()
                assert event.record == missed
                assert asyncio.get_running_loop().time() - started < 35
            finally:
                await service.stop()


@pytest.mark.parametrize(
    ("kind", "container"),
    [
        _param("rabbitmq", RABBITMQ_URL, RABBITMQ_CONTAINER),
        _param("nats", NATS_URL, NATS_CONTAINER),
    ],
)
async def test_changes_committed_while_hub_is_down_are_delivered(
    kind: str, container: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Against a live hub: the relay holds events while the hub is down and sends them after."""
    prefix = f"test{uuid.uuid4().hex[:10]}"
    new_transport = _transport_factory(kind)
    storage = MemoryStorage()
    service = RecordHubService(
        storage=storage, transport=new_transport(), record_types=[ItemType], prefix=prefix
    )
    async with service, new_transport() as transport:
        client = RecordClient(transport, ItemType, actor="tester", prefix=prefix, timeout=5)
        async with client.watch() as feed:
            record = await client.create(ItemData(owner="o1", category="c1", quantity=1))
            assert (await feed.next(5)).record.version == 1

            with caplog.at_level(logging.WARNING, logger="recordhub.relay"):
                await _docker("stop", container)
                try:
                    for quantity in (2, 3, 4):
                        record = await service.engine.update(
                            "item",
                            record.id,
                            ItemData(owner="o1", category="c1", quantity=quantity),
                            expected_version=record.version,
                            actor="tester",
                        )
                    await asyncio.sleep(1)  # let the relay try, and fail, to publish
                finally:
                    await _docker("start", container)

                async with asyncio.timeout(RECOVERY_TIMEOUT):
                    while True:
                        async with storage.outbox_lease() as lease:
                            if not await lease.fetch(["item"], 10):
                                break
                        await asyncio.sleep(0.5)
                    while feed.records.get(record.id) != record:
                        await feed.next()
            retried = any(
                r.name == "recordhub.relay" and "retrying" in str(r.msg) for r in caplog.records
            )
            # RabbitMQ refuses publishes while down, so the relay holds the events
            # and retries. nats-py buffers publishes while reconnecting instead,
            # so the relay may never see a failure there.
            assert retried or kind == "nats"

"""In-process message hub, for tests and single-process use.

Every ``MemoryTransport`` attached to the same ``MemoryBroker`` can reach the
others, so a service and its clients can each have their own transport.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from recordhub.core.channels import Pattern, Topic
from recordhub.errors import (
    MessageTooLargeError,
    NoResponderError,
    RequestTimeoutError,
    TransportError,
)
from recordhub.transport.base import (
    MessageHandler,
    RequestHandler,
    Subscription,
    Transport,
    pattern_matches,
)

log = logging.getLogger("recordhub.transport.memory")


class _Sub(Subscription):
    def __init__(self, on_cancel: Callable[[], None], owner: list[Subscription]) -> None:
        self._on_cancel: Callable[[], None] | None = on_cancel
        self._owner = owner
        owner.append(self)

    async def cancel(self) -> None:
        if self._on_cancel is not None:
            self._on_cancel()
            self._on_cancel = None
            # Forget the handle too, so opening and closing feeds doesn't grow the list.
            if self in self._owner:
                self._owner.remove(self)


class _Subscriber:
    def __init__(self, pattern: Pattern, handler: MessageHandler) -> None:
        self.pattern = pattern
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()
        self.task = asyncio.create_task(self._pump(handler))

    async def _pump(self, handler: MessageHandler) -> None:
        while True:
            payload = await self.queue.get()
            try:
                await handler(payload)
            except Exception:
                log.exception("subscriber handler failed")


class MemoryBroker:
    """The shared hub that ``MemoryTransport`` instances talk through."""

    def __init__(self) -> None:
        self.name: str | None = None
        """Set when shared by name through ``transport_from_url("memory://name")``."""
        self.servers: dict[Topic, list[RequestHandler]] = {}
        self.subscribers: list[_Subscriber] = []
        self.transports: list[MemoryTransport] = []
        self._round_robin = itertools.count()
        self._handlers: set[asyncio.Future[bytes]] = set()

    def pick_server(self, channel: Topic) -> RequestHandler | None:
        handlers = self.servers.get(channel)
        if not handlers:
            return None
        return handlers[next(self._round_robin) % len(handlers)]

    def run_handler(self, call: Awaitable[bytes]) -> asyncio.Future[bytes]:
        """Run a request handler as the serving side would, kept referenced until done."""
        task = asyncio.ensure_future(call)
        self._handlers.add(task)
        task.add_done_callback(self._handler_done)
        return task

    def _handler_done(self, task: asyncio.Future[bytes]) -> None:
        self._handlers.discard(task)
        if not task.cancelled() and task.exception() is not None:
            log.error("request handler failed", exc_info=task.exception())

    async def simulate_reconnect(self) -> None:
        """Fire every transport's reconnect listeners, as if the hub connection dropped."""
        for transport in list(self.transports):
            await transport._notify_reconnected()


class MemoryTransport(Transport):
    """In-process transport on a ``MemoryBroker``, for tests.

    ``max_payload`` makes ``publish`` and ``request`` refuse larger messages with
    ``MessageTooLargeError``, as a real hub would.

    As on a real hub, a request's handler runs on the serving side: if the caller
    stops waiting (a timeout, cancellation or ``close()``), the handler still runs
    to completion, so a write whose caller gave up may still be saved.
    """

    def __init__(
        self, broker: MemoryBroker | None = None, *, max_payload: int | None = None
    ) -> None:
        super().__init__()
        self.broker = broker or MemoryBroker()
        self.max_payload = max_payload
        self._subscriptions: list[Subscription] = []
        self._connected = False
        # Requests waiting for a reply; closing the transport ends them.
        self._waiting: set[asyncio.Future[None]] = set()

    def describe(self) -> str:
        return f"memory {self.broker.name}" if self.broker.name else "memory"

    @property
    def max_message_size(self) -> int | None:
        return self.max_payload

    async def connect(self) -> None:
        if not self._connected:
            self._connected = True
            self.broker.transports.append(self)

    async def close(self) -> None:
        for waiter in list(self._waiting):
            if not waiter.done():
                waiter.set_result(None)
        for sub in list(self._subscriptions):
            await sub.cancel()
        self._subscriptions.clear()
        if self._connected:
            self._connected = False
            self.broker.transports.remove(self)

    async def serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
        self.broker.servers.setdefault(channel, []).append(handler)

        def remove() -> None:
            handlers = self.broker.servers.get(channel, [])
            if handler in handlers:
                handlers.remove(handler)

        return _Sub(remove, self._subscriptions)

    def _check_size(self, payload: bytes) -> None:
        if self.max_payload is not None and len(payload) > self.max_payload:
            raise MessageTooLargeError(
                f"message of {len(payload)} bytes exceeds max_payload {self.max_payload}"
            )

    async def request(self, channel: Topic, payload: bytes, *, timeout: float) -> bytes:
        self._check_size(payload)
        handler = self.broker.pick_server(channel)
        if handler is None:
            raise NoResponderError(f"no service is serving {'.'.join(channel)}")
        # The handler runs on the service's side: it finishes even if this caller
        # stops waiting (timeout, close, cancellation), as with a real hub.
        call = self.broker.run_handler(handler(payload))
        closed: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiting.add(closed)
        try:
            waiting: set[asyncio.Future[Any]] = {call, closed}
            done, _ = await asyncio.wait(
                waiting, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            self._waiting.discard(closed)
        if call in done:
            return call.result()
        if closed in done:
            raise TransportError("transport closed")
        raise RequestTimeoutError(f"no reply on {'.'.join(channel)} within {timeout}s")

    async def publish(self, topic: Topic, payload: bytes) -> None:
        self._check_size(payload)
        for subscriber in list(self.broker.subscribers):
            if pattern_matches(subscriber.pattern, topic):
                subscriber.queue.put_nowait(payload)

    async def subscribe(self, pattern: Pattern, handler: MessageHandler) -> Subscription:
        subscriber = _Subscriber(pattern, handler)
        self.broker.subscribers.append(subscriber)

        def remove() -> None:
            if subscriber in self.broker.subscribers:
                self.broker.subscribers.remove(subscriber)
            subscriber.task.cancel()

        return _Sub(remove, self._subscriptions)

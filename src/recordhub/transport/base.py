"""The message hub interface. Implement ``Transport`` to support another hub.

Two messaging patterns are needed:

* **Request/reply, competing consumers** - ``serve`` / ``request``. Several
  service instances may serve the same channel; each request is handled by
  exactly one of them.
* **Publish/subscribe, fan-out** - ``publish`` / ``subscribe``. Every matching
  subscriber gets every message, in publish order per subscriber.

Channels are hub-neutral tuples of segments (see ``recordhub.core.channels``).
Use ``encode_segment`` so that any characters in key values are safe.

``Transport.describe()`` is optional: a one-line, loggable summary for the
service's startup line. It must never include a password.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from types import TracebackType
from typing import Self

from recordhub.core.channels import Pattern, Topic

log = logging.getLogger("recordhub.transport")

RequestHandler = Callable[[bytes], Awaitable[bytes]]
MessageHandler = Callable[[bytes], Awaitable[None]]
ReconnectListener = Callable[[], Awaitable[None]]

_SAFE = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-")


async def complete_setup(setup: Awaitable[Subscription]) -> Subscription:
    """Await a subscription's setup; if the caller is cancelled, finish it, then undo it.

    Cancelling a hub call half-way can leave the hub with a subscription the
    caller never receives (or, on RabbitMQ, a channel in a bad state that its
    automatic recovery then restores). Transports wrap ``serve`` and
    ``subscribe`` setup in this so a cancelled caller leaves nothing behind.
    """
    task = asyncio.ensure_future(setup)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        with contextlib.suppress(Exception):
            subscription = await task
            await subscription.cancel()
        raise


def encode_segment(segment: str) -> str:
    """Percent-encode everything except ``[A-Za-z0-9_-]``.

    The result never contains separators or wildcard characters of any
    supported hub (``.``, ``*``, ``>``, ``#``, whitespace), and the encoding is
    reversible, so different values never collide.
    """
    if not segment:
        raise ValueError("channel segments must not be empty")
    return "".join(chr(b) if b in _SAFE else f"%{b:02X}" for b in segment.encode("utf-8"))


def pattern_matches(pattern: Pattern, topic: Topic) -> bool:
    return len(pattern) == len(topic) and all(
        p is None or p == t for p, t in zip(pattern, topic, strict=True)
    )


class Subscription(ABC):
    """Handle returned by ``serve`` and ``subscribe``."""

    @abstractmethod
    async def cancel(self) -> None:
        """Stop receiving messages. Safe to call twice."""


class Transport(ABC):
    def __init__(self) -> None:
        self._reconnect_listeners: list[ReconnectListener] = []

    @abstractmethod
    async def connect(self) -> None:
        """Connect to the hub. Calling it again while connected does nothing."""

    @abstractmethod
    async def close(self) -> None:
        """Disconnect and cancel all subscriptions."""

    def describe(self) -> str:
        """One line saying what this is and where it points, safe to log.

        Optional to override; the default is the class name. Never include a
        password; mask user names.
        """
        return type(self).__name__

    @property
    def max_message_size(self) -> int | None:
        """The largest message this connection accepts, in bytes, or ``None`` if unknown.

        The service refuses changes and replies larger than this. Optional to
        override; the default is ``None`` (no limit known, nothing refused early).
        """
        return None

    @abstractmethod
    async def serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
        """Handle requests on ``channel``. The handler's return value is the reply.

        Handlers may run concurrently with each other.
        """

    @abstractmethod
    async def request(self, channel: Topic, payload: bytes, *, timeout: float) -> bytes:
        """Send a request and wait for the reply.

        Raise ``NoResponderError`` if nobody serves the channel (where the hub can
        tell) and ``RequestTimeoutError`` if no reply arrives in time.
        """

    @abstractmethod
    async def publish(self, topic: Topic, payload: bytes) -> None:
        """Send ``payload`` to every current subscriber whose pattern matches ``topic``."""

    @abstractmethod
    async def subscribe(self, pattern: Pattern, handler: MessageHandler) -> Subscription:
        """Receive messages published to topics matching ``pattern``.

        The handler is awaited for one message at a time, in arrival order.
        Handler exceptions are logged and do not stop the subscription.
        """

    def add_reconnect_listener(self, listener: ReconnectListener) -> None:
        """Call ``listener`` after the connection is restored. Messages may have been lost."""
        self._reconnect_listeners.append(listener)

    def remove_reconnect_listener(self, listener: ReconnectListener) -> None:
        if listener in self._reconnect_listeners:
            self._reconnect_listeners.remove(listener)

    async def _notify_reconnected(self) -> None:
        for listener in list(self._reconnect_listeners):
            try:
                await listener()
            except Exception:
                log.exception("reconnect listener failed")

    async def __aenter__(self) -> Self:
        await self.connect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

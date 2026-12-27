"""RabbitMQ transport, using aio-pika. Install with ``pip install recordhub[rabbitmq]``.

Mapping onto RabbitMQ:

* **Requests** go through the default exchange to one queue per request
  channel, named after the channel. Every service instance consumes from that
  queue, so RabbitMQ load-balances requests between them. The queue expires
  ``rpc_queue_expires`` seconds after its last consumer leaves, after which
  clients get ``NoResponderError`` straight away instead of waiting for a
  timeout. Requests carry a TTL equal to the client's timeout, so a request
  nobody picked up in time is dropped instead of being handled late.
* **Replies** go to one exclusive queue per transport, matched by
  ``correlation_id``.
* **Changes** are published to a topic exchange. Each subscription gets its own
  exclusive, auto-deleted queue bound with the pattern (``None`` becomes ``*``).

RabbitMQ closes the channel on a message over its ``max_message_size`` instead of
returning a clear error, so the transport refuses larger messages itself with
``MessageTooLargeError``. Set ``max_message_size`` to match the broker (128 MiB
by default).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from typing import Any
from urllib.parse import unquote, urlsplit

from recordhub._redact import mask_user
from recordhub._url import missing_extra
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
    complete_setup,
    encode_segment,
)

try:
    import aio_pika
    from aio_pika.abc import (
        AbstractChannel,
        AbstractExchange,
        AbstractIncomingMessage,
        AbstractQueue,
        AbstractRobustConnection,
    )
    from aio_pika.connection import make_url
    from aio_pika.exceptions import DeliveryError, PublishError
    from aiormq.exceptions import AMQPError, ChannelInvalidStateError
except ImportError:
    raise missing_extra("The RabbitMQ hub", "rabbitmq") from None

__all__ = ["RabbitMQTransport"]

_log = logging.getLogger("recordhub.transport.rabbitmq")

_MAX_NAME_BYTES = 255
_CONTENT_TYPE = "application/json"

# What aio-pika raises while the connection is down or being restored.
_CONNECTION_ERRORS = (AMQPError, ChannelInvalidStateError, ConnectionError)


def _name(segments: Topic | Pattern) -> str:
    name = ".".join("*" if s is None else encode_segment(s) for s in segments)
    if len(name.encode()) > _MAX_NAME_BYTES:
        raise TransportError(f"channel name longer than {_MAX_NAME_BYTES} bytes: {name[:60]}...")
    return name


class _RabbitSubscription(Subscription):
    def __init__(self, transport: RabbitMQTransport, cancel: Any) -> None:
        self._transport = transport
        self._cancel = cancel

    async def cancel(self) -> None:
        if self._cancel is None:
            return
        cancel, self._cancel = self._cancel, None
        self._transport._subscriptions.discard(self)
        try:
            await cancel()
        except Exception:
            _log.debug("error while cancelling a subscription", exc_info=True)


class RabbitMQTransport(Transport):
    """``url`` is an AMQP URL, e.g. ``amqp://user:password@host:5672/vhost``."""

    def __init__(
        self,
        url: str,
        *,
        exchange: str = "recordhub.changes",
        prefetch: int = 32,
        rpc_queue_expires: float = 60.0,
        connection_name: str = "recordhub",
        max_message_size: int = 128 * 1024 * 1024,
    ) -> None:
        super().__init__()
        self._url = url
        self._max_message_size = max_message_size
        self._exchange_name = exchange
        self._prefetch = prefetch
        self._rpc_queue_expires_ms = int(rpc_queue_expires * 1000)
        self._connection_name = connection_name
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None
        self._reply_queue: AbstractQueue | None = None
        self._pending: dict[str, asyncio.Future[bytes]] = {}
        self._subscriptions: set[_RabbitSubscription] = set()
        self._background: set[asyncio.Task[None]] = set()

    @property
    def max_message_size(self) -> int | None:
        return self._max_message_size

    def describe(self) -> str:
        parts = urlsplit(self._url)
        host = parts.netloc.rpartition("@")[2]
        line = f"rabbitmq {host}{parts.path} exchange={self._exchange_name}"
        if parts.username:
            line += f" user={mask_user(unquote(parts.username))}"
        return line

    async def connect(self) -> None:
        """Connect, raising ``TransportError`` if RabbitMQ can't be reached or refuses the login."""
        if self._connection is not None:
            return
        # What aio_pika.connect_robust does, in two steps: holding the connection
        # before it connects lets a cancelled or failed connect close it below.
        connection = aio_pika.RobustConnection(
            make_url(self._url),
            client_properties={"connection_name": self._connection_name},
        )
        try:
            await connection.connect()
            connection.reconnect_callbacks.add(self._on_reconnect)
            channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
            await channel.set_qos(prefetch_count=self._prefetch)
            self._exchange = await channel.declare_exchange(
                self._exchange_name, aio_pika.ExchangeType.TOPIC, durable=True
            )
            self._reply_queue = await channel.declare_queue(
                f"recordhub.reply.{uuid.uuid4().hex}", exclusive=True, auto_delete=True
            )
            await self._reply_queue.consume(self._on_reply, no_ack=True)
        except BaseException as exc:
            self._exchange = self._reply_queue = None
            try:
                await connection.close()
            except Exception:
                _log.debug("error while closing a failed RabbitMQ connection", exc_info=True)
            if isinstance(exc, (*_CONNECTION_ERRORS, OSError)):
                raise TransportError(f"RabbitMQ is unavailable: {exc}") from exc
            raise
        self._connection = connection
        self._channel = channel

    async def close(self) -> None:
        for sub in list(self._subscriptions):
            await sub.cancel()
        for task in list(self._background):
            task.cancel()
        for future in self._pending.values():
            if not future.done():
                future.set_exception(TransportError("transport closed"))
        self._pending.clear()
        if self._connection is not None:
            connection, self._connection = self._connection, None
            await connection.close()
        self._channel = self._exchange = self._reply_queue = None

    def _on_reconnect(self, *_: Any) -> None:
        # Keep a reference: the event loop holds tasks only weakly.
        task = asyncio.get_running_loop().create_task(self._notify_reconnected())
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def _require_channel(self) -> AbstractChannel:
        if self._channel is None:
            raise TransportError("RabbitMQ transport is not connected")
        return self._channel

    # ------------------------------------------------------------------ request/reply

    async def _on_reply(self, message: AbstractIncomingMessage) -> None:
        future = self._pending.get(message.correlation_id or "")
        if future is not None and not future.done():
            future.set_result(message.body)

    async def serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
        return await complete_setup(self._serve(channel, handler))

    async def _serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
        amqp = self._require_channel()
        queue = await amqp.declare_queue(
            _name(channel), arguments={"x-expires": self._rpc_queue_expires_ms}
        )

        async def on_message(message: AbstractIncomingMessage) -> None:
            async with message.process(requeue=False, ignore_processed=True):
                reply = await handler(message.body)
                if message.reply_to:
                    await amqp.default_exchange.publish(
                        aio_pika.Message(
                            reply,
                            correlation_id=message.correlation_id,
                            content_type=_CONTENT_TYPE,
                        ),
                        routing_key=message.reply_to,
                        mandatory=False,
                    )

        tag = await queue.consume(on_message)
        sub = _RabbitSubscription(self, lambda: queue.cancel(tag))
        self._subscriptions.add(sub)
        return sub

    def _check_size(self, payload: bytes) -> None:
        if len(payload) > self._max_message_size:
            raise MessageTooLargeError(
                f"message of {len(payload)} bytes exceeds max_message_size {self._max_message_size}"
            )

    async def request(self, channel: Topic, payload: bytes, *, timeout: float) -> bytes:
        self._check_size(payload)
        amqp = self._require_channel()
        assert self._reply_queue is not None
        correlation_id = uuid.uuid4().hex
        future: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
        self._pending[correlation_id] = future
        try:
            try:
                await amqp.default_exchange.publish(
                    aio_pika.Message(
                        payload,
                        correlation_id=correlation_id,
                        reply_to=self._reply_queue.name,
                        expiration=timeout,
                        content_type=_CONTENT_TYPE,
                    ),
                    routing_key=_name(channel),
                    mandatory=True,
                    timeout=timeout,
                )
            except (DeliveryError, PublishError):
                raise NoResponderError(f"no service is serving {_name(channel)}") from None
            except _CONNECTION_ERRORS as exc:
                raise TransportError(f"RabbitMQ is unavailable: {exc}") from exc
            try:
                return await asyncio.wait_for(future, timeout)
            except TimeoutError:
                raise RequestTimeoutError(
                    f"no reply on {_name(channel)} within {timeout}s"
                ) from None
        finally:
            self._pending.pop(correlation_id, None)

    # ------------------------------------------------------------------ publish/subscribe

    async def publish(self, topic: Topic, payload: bytes) -> None:
        self._check_size(payload)
        if self._exchange is None:
            raise TransportError("RabbitMQ transport is not connected")
        try:
            await self._exchange.publish(
                aio_pika.Message(
                    payload,
                    content_type=_CONTENT_TYPE,
                    delivery_mode=aio_pika.DeliveryMode.NOT_PERSISTENT,
                ),
                routing_key=_name(topic),
                mandatory=False,
            )
        except _CONNECTION_ERRORS as exc:
            raise TransportError(f"RabbitMQ is unavailable: {exc}") from exc

    async def subscribe(self, pattern: Pattern, handler: MessageHandler) -> Subscription:
        return await complete_setup(self._subscribe(pattern, handler))

    async def _subscribe(self, pattern: Pattern, handler: MessageHandler) -> Subscription:
        amqp = self._require_channel()
        assert self._exchange is not None
        queue = await amqp.declare_queue(
            f"recordhub.sub.{uuid.uuid4().hex}", exclusive=True, auto_delete=True
        )
        await queue.bind(self._exchange, routing_key=_name(pattern))
        # Start consuming here, inside the setup, not in the pump task: cancelling
        # a task in the middle of an AMQP call closes the whole channel.
        messages = queue.iterator()
        await messages.consume()

        async def pump() -> None:
            # One message at a time keeps per-subscriber ordering.
            async with messages:
                async for message in messages:
                    async with message.process(requeue=False, ignore_processed=True):
                        try:
                            await handler(message.body)
                        except Exception:
                            _log.exception("subscriber handler failed")

        task = asyncio.create_task(pump())

        async def cancel() -> None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            with contextlib.suppress(Exception):
                await queue.delete(if_unused=False, if_empty=False)

        sub = _RabbitSubscription(self, cancel)
        self._subscriptions.add(sub)
        return sub

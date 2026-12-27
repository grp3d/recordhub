"""NATS transport, using nats-py. Install with ``pip install recordhub[nats]``.

Mapping onto NATS:

* **Requests** use NATS request/reply. Service instances subscribe with a shared
  queue group, so each request reaches one of them. NATS reports "no responders"
  immediately when nobody is subscribed.
* **Changes** are plain subjects; ``None`` pattern segments become ``*``.

Segments are joined with ``.`` after ``encode_segment``, so key values never
introduce extra tokens or wildcards. NATS limits a message to the server's
``max_payload`` (1 MB by default); larger messages raise ``MessageTooLargeError``
before they are sent.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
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
    import nats
    from nats.aio.client import Client
    from nats.aio.msg import Msg
    from nats.errors import Error as NatsError
    from nats.errors import MaxPayloadError, NoRespondersError
    from nats.errors import TimeoutError as NatsTimeoutError
except ImportError:
    raise missing_extra("The NATS hub", "nats") from None

__all__ = ["NatsTransport"]

_log = logging.getLogger("recordhub.transport.nats")


def _is_login_refused(exc: BaseException) -> bool:
    return isinstance(exc, nats.errors.AuthorizationError) or (
        "authorization violation" in str(exc).lower()
    )


async def _close_quietly(nc: Client) -> None:
    try:
        await nc.close()
    except Exception:
        _log.debug("error while closing a failed NATS connection", exc_info=True)


def _subject(segments: Topic | Pattern) -> str:
    return ".".join("*" if s is None else encode_segment(s) for s in segments)


class _NatsSubscription(Subscription):
    def __init__(self, transport: NatsTransport, sub: Any) -> None:
        self._transport = transport
        self._sub = sub

    async def cancel(self) -> None:
        if self._sub is None:
            return
        sub, self._sub = self._sub, None
        self._transport._subscriptions.discard(self)
        try:
            await sub.unsubscribe()
        except Exception:
            _log.debug("error while unsubscribing", exc_info=True)


class NatsTransport(Transport):
    """``servers`` is a URL or list of URLs, e.g. ``nats://localhost:4222``.

    Extra keyword arguments are passed to ``nats.connect`` (TLS, credentials
    files, reconnect settings...).
    """

    def __init__(
        self,
        servers: str | list[str],
        *,
        user: str | None = None,
        password: str | None = None,
        queue_group: str = "recordhub",
        connection_name: str = "recordhub",
        **connect_options: Any,
    ) -> None:
        super().__init__()
        self._servers = servers
        self._user = user
        self._password = password
        self._queue_group = queue_group
        self._connection_name = connection_name
        self._connect_options = connect_options
        self._nc: Client | None = None
        self._subscriptions: set[_NatsSubscription] = set()
        self._handler_tasks: set[asyncio.Task[None]] = set()
        # Requests waiting for a reply; closing the transport ends them.
        self._waiting: set[asyncio.Future[None]] = set()

    @property
    def max_message_size(self) -> int | None:
        """The server's ``max_payload``, known once connected."""
        return self._nc.max_payload if self._nc is not None else None

    def describe(self) -> str:
        servers = [self._servers] if isinstance(self._servers, str) else self._servers
        hosts: list[str] = []
        user = self._user
        for server in servers:
            parts = urlsplit(server if "://" in server else f"nats://{server}")
            hosts.append(parts.netloc.rpartition("@")[2])
            if user is None and parts.username:
                user = unquote(parts.username)
        line = f"nats {','.join(hosts)} queue_group={self._queue_group}"
        if user:
            line += f" user={mask_user(user)}"
        return line

    async def connect(self) -> None:
        """Connect, raising ``TransportError`` if NATS can't be reached or refuses the login.

        A refused login fails at once (retrying can't fix it); an unreachable
        server is retried per nats-py's reconnect settings first.
        """
        if self._nc is not None:
            return
        options = dict(self._connect_options)
        caller_error_cb = options.pop("error_cb", None)
        connecting = True

        async def on_error(exc: Exception) -> None:
            if connecting and _is_login_refused(exc):
                raise TransportError(f"NATS refused the login: {exc}")
            if caller_error_cb is not None:
                await caller_error_cb(exc)
            else:
                _log.warning("NATS connection error: %s", exc)

        nc = Client()
        try:
            await nc.connect(
                servers=self._servers,
                user=self._user,
                password=self._password,
                name=self._connection_name,
                reconnected_cb=self._notify_reconnected,
                error_cb=on_error,
                **options,
            )
        except BaseException as exc:
            await _close_quietly(nc)
            if isinstance(exc, TransportError):
                raise
            if isinstance(exc, (OSError, nats.errors.Error, asyncio.TimeoutError)):
                raise TransportError(f"NATS is unavailable: {exc}") from exc
            raise
        finally:
            connecting = False
        self._nc = nc

    async def close(self) -> None:
        for waiter in list(self._waiting):
            if not waiter.done():
                waiter.set_result(None)
        for sub in list(self._subscriptions):
            await sub.cancel()
        for task in list(self._handler_tasks):
            task.cancel()
        if self._nc is not None:
            nc, self._nc = self._nc, None
            await nc.drain()

    def _require(self) -> Client:
        if self._nc is None:
            raise TransportError("NATS transport is not connected")
        return self._nc

    async def serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
        return await complete_setup(self._serve(channel, handler))

    async def _serve(self, channel: Topic, handler: RequestHandler) -> Subscription:
        nc = self._require()

        async def respond(msg: Msg) -> None:
            try:
                reply = await handler(msg.data)
                if msg.reply:
                    await nc.publish(msg.reply, reply)
            except Exception:
                _log.exception("request handler failed on %s", msg.subject)

        async def on_message(msg: Msg) -> None:
            # nats-py delivers one message at a time per subscription; run
            # handlers as tasks so slow requests do not block the others.
            task = asyncio.create_task(respond(msg))
            self._handler_tasks.add(task)
            task.add_done_callback(self._handler_tasks.discard)

        sub = await nc.subscribe(_subject(channel), queue=self._queue_group, cb=on_message)
        # Wait until the server has the subscription, so the handler is live
        # when serve() returns.
        await nc.flush()
        handle = _NatsSubscription(self, sub)
        self._subscriptions.add(handle)
        return handle

    def _checked(self, payload: bytes) -> Client:
        nc = self._require()
        if len(payload) > nc.max_payload:
            raise MessageTooLargeError(
                f"message of {len(payload)} bytes exceeds NATS max_payload {nc.max_payload}"
            )
        return nc

    async def request(self, channel: Topic, payload: bytes, *, timeout: float) -> bytes:
        subject = _subject(channel)
        nc = self._checked(payload)
        closed: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiting.add(closed)
        call = asyncio.ensure_future(nc.request(subject, payload, timeout=timeout))
        try:
            waiting: set[asyncio.Future[Any]] = {call, closed}
            await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
        finally:
            self._waiting.discard(closed)
            if not call.done():
                call.cancel()
                with contextlib.suppress(BaseException):
                    await call
        if not call.done() or call.cancelled():
            raise TransportError("transport closed")
        try:
            msg = call.result()
        except MaxPayloadError:
            raise MessageTooLargeError("message exceeds NATS max_payload") from None
        except NoRespondersError:
            raise NoResponderError(f"no service is serving {subject}") from None
        except NatsTimeoutError:
            raise RequestTimeoutError(f"no reply on {subject} within {timeout}s") from None
        except NatsError as exc:
            raise TransportError(f"NATS request failed: {exc}") from exc
        return bytes(msg.data)

    async def publish(self, topic: Topic, payload: bytes) -> None:
        nc = self._checked(payload)
        try:
            await nc.publish(_subject(topic), payload)
        except MaxPayloadError:
            raise MessageTooLargeError("message exceeds NATS max_payload") from None

    async def subscribe(self, pattern: Pattern, handler: MessageHandler) -> Subscription:
        return await complete_setup(self._subscribe(pattern, handler))

    async def _subscribe(self, pattern: Pattern, handler: MessageHandler) -> Subscription:
        async def on_message(msg: Msg) -> None:
            try:
                await handler(msg.data)
            except Exception:
                _log.exception("subscriber handler failed on %s", msg.subject)

        nc = self._require()
        sub = await nc.subscribe(_subject(pattern), cb=on_message)
        # A feed subscribes before loading its snapshot; that only closes the gap
        # once the server has registered the subscription.
        await nc.flush()
        handle = _NatsSubscription(self, sub)
        self._subscriptions.add(handle)
        return handle

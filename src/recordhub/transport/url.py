"""``transport_from_url``: choose and configure the message hub from a URL."""

from __future__ import annotations

import weakref
from typing import Any
from urllib.parse import parse_qsl, quote, unquote, urlencode, urlsplit, urlunsplit

from recordhub._redact import redact_url
from recordhub._url import missing_extra, resolve_options, scheme_of
from recordhub.transport.base import Transport
from recordhub.transport.memory import MemoryBroker, MemoryTransport

SUPPORTED = ("amqp", "amqps", "nats", "tls", "memory")

_named_brokers: weakref.WeakValueDictionary[str, MemoryBroker] = weakref.WeakValueDictionary()


def transport_from_url(
    url: str, *, user: str | None = None, password: str | None = None, **options: Any
) -> Transport:
    """Build a hub connection from ``url``, without connecting.

    * ``amqp://`` or ``amqps://``: ``RabbitMQTransport``. Options ``exchange``,
      ``prefetch``, ``rpc_queue_expires``, ``max_message_size`` and
      ``connection_name`` may be query parameters; other query parameters go
      to aio-pika (for example ``heartbeat=30``).
    * ``nats://`` or ``tls://``: ``NatsTransport``. Several servers are separated
      by commas (``nats://a:4222,b:4222``). Options ``queue_group`` and
      ``connection_name``; nothing else may be in the query.
    * ``memory://``: a ``MemoryTransport`` on a new hub; ``memory://name`` joins
      the hub shared under that name in this process. Option ``max_payload``.

    ``user`` and ``password`` replace the URL's, so secrets can come from
    elsewhere. Keyword ``options`` override query parameters and may be
    anything the transport class accepts.
    """
    shown = redact_url(url)
    scheme = scheme_of(url)
    if scheme == "memory":
        return _memory(url, shown, user, password, options)
    if scheme in ("amqp", "amqps"):
        return _rabbitmq(url, shown, user, password, options)
    if scheme in ("nats", "tls"):
        return _nats(url, scheme, shown, user, password, options)
    raise ValueError(f"unsupported hub URL {shown}; supported schemes: {', '.join(SUPPORTED)}")


def _check_port(parts: Any, shown: str) -> None:
    try:
        parts.port  # noqa: B018 - raises on a bad port
    except ValueError:
        raise ValueError(f"malformed URL {shown}: bad port") from None


def _memory(
    url: str, shown: str, user: str | None, password: str | None, arguments: dict[str, Any]
) -> MemoryTransport:
    parts = urlsplit(url)
    if user is not None or password is not None or "@" in parts.netloc:
        raise ValueError(f"the in-memory hub takes no credentials ({shown})")
    options, _ = resolve_options(
        "the in-memory hub",
        parse_qsl(parts.query, keep_blank_values=True),
        arguments,
        shown,
        driver_reads_query=False,
    )
    name = parts.netloc + parts.path
    if not name:
        return MemoryTransport(MemoryBroker(), **options)
    broker = _named_brokers.get(name)
    if broker is None:
        broker = MemoryBroker()
        broker.name = name
        _named_brokers[name] = broker
    return MemoryTransport(broker, **options)


def _rabbitmq(
    url: str, shown: str, user: str | None, password: str | None, arguments: dict[str, Any]
) -> Transport:
    try:
        from recordhub.transport.rabbitmq import RabbitMQTransport
    except ImportError:
        raise missing_extra("The RabbitMQ hub", "rabbitmq") from None

    parts = urlsplit(url)
    _check_port(parts, shown)
    options, leftover = resolve_options(
        "RabbitMQ",
        parse_qsl(parts.query, keep_blank_values=True),
        arguments,
        shown,
        driver_reads_query=True,
    )
    userinfo, _, host = parts.netloc.rpartition("@")
    url_user, has_password, url_password = userinfo.partition(":")
    new_user = quote(user, safe="") if user is not None else url_user
    new_password = quote(password, safe="") if password is not None else url_password
    if password is not None or has_password:
        userinfo = f"{new_user}:{new_password}"
    else:
        userinfo = new_user
    netloc = f"{userinfo}@{host}" if userinfo else host
    rebuilt = urlunsplit(parts._replace(netloc=netloc, query=urlencode(leftover)))
    return RabbitMQTransport(rebuilt, **options)


def _nats(
    url: str,
    scheme: str,
    shown: str,
    user: str | None,
    password: str | None,
    arguments: dict[str, Any],
) -> Transport:
    try:
        from recordhub.transport.nats import NatsTransport
    except ImportError:
        raise missing_extra("The NATS hub", "nats") from None

    base, _, query = url.partition("?")
    servers: list[str] = []
    url_user: str | None = None
    url_password: str | None = None
    for piece in base.split(","):
        entry = piece if "://" in piece else f"{scheme}://{piece}"
        parts = urlsplit(entry)
        _check_port(parts, shown)
        userinfo, at, host = parts.netloc.rpartition("@")
        if at and url_user is None:
            raw_user, has_password, raw_password = userinfo.partition(":")
            url_user = unquote(raw_user)
            url_password = unquote(raw_password) if has_password else None
        if not host:
            raise ValueError(f"malformed NATS URL {shown}: a server has no host")
        servers.append(urlunsplit((parts.scheme, host, parts.path, "", "")))
    options, _ = resolve_options(
        "NATS",
        parse_qsl(query, keep_blank_values=True),
        arguments,
        shown,
        driver_reads_query=False,
    )
    return NatsTransport(
        servers,
        user=user if user is not None else url_user,
        password=password if password is not None else url_password,
        **options,
    )

"""Storage and hub from URLs, and credential redaction."""

from __future__ import annotations

import asyncio
import gc
import sys
import uuid
import weakref
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from recordhub import (
    MissingExtraError,
    RecordClient,
    RecordHubService,
    StorageUnavailableError,
    TransportError,
    storage_from_url,
    transport_from_url,
)
from recordhub._redact import mask_user, redact_url
from recordhub.storage import MemoryStorage
from recordhub.storage.postgres import PostgresStorage
from recordhub.transport import MemoryTransport
from recordhub.transport.nats import NatsTransport
from recordhub.transport.rabbitmq import RabbitMQTransport
from tests.conftest import NATS_AUTH_URL, POSTGRES_URL, RABBITMQ_URL
from tests.record_types import ItemData, ItemType

# --------------------------------------------------------------------------- redaction


@pytest.mark.parametrize(
    ("name", "masked"),
    [
        ("fred", "xxxred"),
        ("mike", "xxxike"),
        ("recordhub", "xxxhub"),
        ("bob", "xxx"),
        ("a", "xxx"),
        ("", "xxx"),
        ("averyveryverylongname", "xxxame"),
    ],
)
def test_mask_user(name: str, masked: str) -> None:
    assert mask_user(name) == masked


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "postgresql+asyncpg://fred:s3cret@db:5432/app?schema=x",
            "postgresql+asyncpg://xxxred:***@db:5432/app?schema=x",
        ),
        ("amqp://guest:guest@mq:5672/", "amqp://xxxest:***@mq:5672/"),
        ("amqps://mike@mq/vhost", "amqps://xxxike@mq/vhost"),
        ("nats://localhost:4222", "nats://localhost:4222"),
        (
            "nats://fred:s3cret@a:4222,b:4222?queue_group=g",
            "nats://xxxred:***@a:4222,b:4222?queue_group=g",
        ),
        ("nats://a:4222,nats://fred:s3cret@b:4222", "nats://a:4222,nats://xxxred:***@b:4222"),
        ("nats://a:4222,fred:s3cret@b:4222", "nats://a:4222,xxxred:***@b:4222"),
        ("postgresql://fr%40ed:p%40ss%2Fw0rd@h/db", "postgresql://xxx%40ed:***@h/db"),
        ("postgresql://fred:p@ss@h/db", "postgresql://xxxred:***@h/db"),
        ("memory://tests", "memory://tests"),
        ("not a url at all", "<unparseable URL>"),
        ("", "<unparseable URL>"),
    ],
)
def test_redact_url(url: str, expected: str) -> None:
    assert redact_url(url) == expected


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://fred:s3cret@h/db",
        "nats://fred:s3cret@a,b",
        "amqp://u:s3cret@h/",
        "postgresql://fred:s3%63ret@h/db",
        "x:s3cret@h",
    ],
)
def test_redacted_url_never_contains_the_password(url: str) -> None:
    out = redact_url(url)
    assert "s3cret" not in out and "s3%63ret" not in out


# --------------------------------------------------------------------------- building from URLs


PG = "postgresql://fred:s3cret@db.example:5432/app"
AMQP = "amqp://fred:s3cret@mq.example:5672/prod"
NATS = "nats://fred:s3cret@nats.example:4222"


def raises_value_error(match: str | None = None) -> Any:
    return pytest.raises(ValueError, match=match)


def assert_no_secret(exc: pytest.ExceptionInfo[BaseException]) -> None:
    assert "s3cret" not in str(exc.value)


# ---- schemes


@pytest.mark.parametrize("url", [PG, "postgres://fred:s3cret@db/app", "postgresql+asyncpg://h/db"])
def test_postgres_schemes_use_asyncpg(url: str) -> None:
    from recordhub.storage.postgres import PostgresStorage

    storage = storage_from_url(url)
    assert isinstance(storage, PostgresStorage)
    assert storage._url is not None and storage._url.startswith("postgresql+asyncpg://")


def test_other_postgres_drivers_are_rejected() -> None:
    with raises_value_error("asyncpg") as exc:
        storage_from_url("postgresql+psycopg://fred:s3cret@h/db")
    assert_no_secret(exc)


def test_hub_schemes() -> None:
    from recordhub.transport.nats import NatsTransport
    from recordhub.transport.rabbitmq import RabbitMQTransport

    assert isinstance(transport_from_url(AMQP), RabbitMQTransport)
    assert isinstance(transport_from_url("amqps://mq.example/"), RabbitMQTransport)
    assert isinstance(transport_from_url(NATS), NatsTransport)
    tls = transport_from_url("tls://nats.example:4222")
    assert isinstance(tls, NatsTransport) and tls._servers == ["tls://nats.example:4222"]
    assert isinstance(transport_from_url("memory://"), MemoryTransport)
    assert isinstance(storage_from_url("memory://"), MemoryStorage)


@pytest.mark.parametrize("url", ["mysql://fred:s3cret@h/db", "redis://fred:s3cret@h", "nope"])
def test_unsupported_scheme(url: str) -> None:
    with raises_value_error("supported") as exc:
        storage_from_url(url)
    assert_no_secret(exc)
    with raises_value_error("supported") as exc:
        transport_from_url(url)
    assert_no_secret(exc)


@pytest.mark.parametrize(
    "url", ["postgresql://fred:s3cret@host:notaport/db", "postgresql://", "postgresql+://x"]
)
def test_malformed_postgres_url(url: str) -> None:
    with raises_value_error() as exc:
        storage_from_url(url)
    assert_no_secret(exc)


def test_building_never_connects() -> None:
    storage_from_url("postgresql://fred:s3cret@127.0.0.1:1/db")  # nothing listens on port 1
    transport_from_url("amqp://fred:s3cret@127.0.0.1:1/")
    transport_from_url("nats://127.0.0.1:1")


def _pg(url: str, **options: Any) -> PostgresStorage:
    storage = storage_from_url(url, **options)
    assert isinstance(storage, PostgresStorage)
    return storage


def _amqp(url: str, **options: Any) -> RabbitMQTransport:
    transport = transport_from_url(url, **options)
    assert isinstance(transport, RabbitMQTransport)
    return transport


def _nats(url: str, **options: Any) -> NatsTransport:
    transport = transport_from_url(url, **options)
    assert isinstance(transport, NatsTransport)
    return transport


def _mem(url: str, **options: Any) -> MemoryTransport:
    transport = transport_from_url(url, **options)
    assert isinstance(transport, MemoryTransport)
    return transport


# ---- options


def test_postgres_options_from_query_and_arguments() -> None:
    s = _pg(PG + "?schema=loans&create_tables=false")
    assert (s._schema, s._create_tables) == ("loans", False)
    s = _pg(PG + "?schema=loans&create_tables=FALSE", schema="other", create_tables=True)
    assert (s._schema, s._create_tables) == ("other", True)  # arguments win
    s = _pg(PG, pool_size=3)  # anything the class takes passes through
    assert s._engine_options == {"pool_size": 3}


def test_rabbitmq_options_from_query_and_arguments() -> None:
    t = _amqp(
        AMQP + "?exchange=ex&prefetch=7&rpc_queue_expires=2.5&max_message_size=1000"
        "&connection_name=svc"
    )
    assert (t._exchange_name, t._prefetch, t._rpc_queue_expires_ms) == ("ex", 7, 2500)
    assert (t._max_message_size, t._connection_name) == (1000, "svc")
    t = _amqp(AMQP + "?exchange=ex&prefetch=7", exchange="other")
    assert (t._exchange_name, t._prefetch) == ("other", 7)


def test_nats_and_memory_options() -> None:
    t = _nats(NATS + "?queue_group=g&connection_name=svc")
    assert (t._queue_group, t._connection_name) == ("g", "svc")
    t = _nats(NATS + "?queue_group=g", queue_group="h", user_credentials="/x.creds")
    assert t._queue_group == "h" and t._connect_options == {"user_credentials": "/x.creds"}
    m = _mem("memory://?max_payload=100")
    assert m.max_payload == 100


@pytest.mark.parametrize(
    "url",
    [
        AMQP + "?prefetch=abc",
        AMQP + "?prefetch=0",
        AMQP + "?max_message_size=-1",
        AMQP + "?rpc_queue_expires=soon",
        PG + "?create_tables=maybe",
        "memory://?max_payload=x",
    ],
)
def test_invalid_option_values(url: str) -> None:
    option = urlsplit(url).query.partition("=")[0]
    with raises_value_error(option) as exc:
        (storage_from_url if url.startswith("postgresql") else transport_from_url)(url)
    assert_no_secret(exc)


@pytest.mark.parametrize(
    ("build", "url", "kwargs", "option"),
    [
        ("transport", NATS + "?exchange=x", {}, "exchange"),
        ("transport", NATS, {"exchange": "x"}, "exchange"),
        ("transport", AMQP + "?queue_group=g", {}, "queue_group"),
        ("transport", "memory://?prefetch=3", {}, "prefetch"),
        ("storage", PG + "?queue_group=g", {}, "queue_group"),
        ("storage", PG, {"exchange": "x"}, "exchange"),
        ("transport", AMQP, {"schema": "s"}, "schema"),
    ],
)
def test_option_of_another_kind_is_rejected(
    build: str, url: str, kwargs: dict[str, Any], option: str
) -> None:
    helper = storage_from_url if build == "storage" else transport_from_url
    with raises_value_error(option) as exc:
        helper(url, **kwargs)
    assert_no_secret(exc)


def test_driver_query_parameters_reach_the_driver() -> None:
    s = _pg(PG + "?schema=loans&ssl=require")
    assert s._url is not None and "ssl=require" in s._url and "schema" not in s._url
    t = _amqp(AMQP + "?heartbeat=30&exchange=ex")
    assert "heartbeat=30" in t._url and "exchange" not in t._url


@pytest.mark.parametrize("url", [NATS + "?heartbeat=30", "memory://?heartbeat=30"])
def test_unknown_parameters_are_rejected_where_nothing_reads_them(url: str) -> None:
    with raises_value_error("heartbeat") as exc:
        transport_from_url(url)
    assert_no_secret(exc)


# ---- credentials


def test_url_encoded_password_is_decoded_once() -> None:
    from sqlalchemy.engine import make_url

    s = _pg("postgresql://fred:p%40ss%25w@h/db")
    assert s._url is not None and make_url(s._url).password == "p@ss%w"
    t = _nats("nats://fred:p%40ss@h:4222")
    assert (t._user, t._password) == ("fred", "p@ss")


@pytest.mark.parametrize("password", ["plain", "p@ss/w:rd", "100%"])
def test_separate_credentials_replace_the_urls(password: str) -> None:
    from sqlalchemy.engine import make_url

    s = _pg(PG, user="ann", password=password)
    assert s._url is not None
    parsed = make_url(s._url)
    assert (parsed.username, parsed.password) == ("ann", password)

    t = _amqp(AMQP, user="ann", password=password)
    from yarl import URL

    amqp = URL(t._url)
    assert (amqp.user, amqp.password) == ("ann", password)

    n = _nats(NATS, user="ann", password=password)
    assert (n._user, n._password) == ("ann", password)
    assert all("@" not in server for server in n._servers)


def test_only_the_password_given_separately_keeps_the_urls_user() -> None:
    from sqlalchemy.engine import make_url

    s = _pg("postgresql://fred@h/db", password="pw")
    assert s._url is not None
    assert (make_url(s._url).username, make_url(s._url).password) == ("fred", "pw")


@pytest.mark.parametrize("kwargs", [{"user": "a"}, {"password": "s3cret"}])
def test_memory_urls_take_no_credentials(kwargs: dict[str, str]) -> None:
    with raises_value_error() as exc:
        storage_from_url("memory://x", **kwargs)
    assert_no_secret(exc)
    with raises_value_error() as exc:
        transport_from_url("memory://x", **kwargs)
    assert_no_secret(exc)
    with raises_value_error() as exc:
        transport_from_url("memory://fred:s3cret@x")
    assert_no_secret(exc)


# ---- NATS server lists


def test_nats_server_lists() -> None:
    t = _nats("nats://fred:s3cret@a:4222,b:4222?queue_group=g")
    assert t._servers == ["nats://a:4222", "nats://b:4222"]
    assert (t._user, t._password, t._queue_group) == ("fred", "s3cret", "g")
    t = _nats("tls://a:4222,tls://b:4223")
    assert t._servers == ["tls://a:4222", "tls://b:4223"]


# ---- memory names


def test_memory_names_share_instances() -> None:
    name = f"memory://{uuid.uuid4().hex}"
    assert storage_from_url(name) is storage_from_url(name)
    assert storage_from_url(name) is not storage_from_url(name + "x")
    assert storage_from_url("memory://") is not storage_from_url("memory://")
    a, b = _mem(name), _mem(name)
    assert a is not b and a.broker is b.broker
    assert _mem("memory://").broker is not _mem("memory://").broker


def test_named_memory_instances_are_released() -> None:
    name = f"memory://{uuid.uuid4().hex}"
    storage = storage_from_url(name)
    ref = weakref.ref(storage)
    del storage
    gc.collect()
    assert ref() is None
    assert storage_from_url(name) is not None  # a fresh one


async def test_service_and_client_share_a_named_memory_hub() -> None:
    hub_url = f"memory://{uuid.uuid4().hex}"
    service = RecordHubService(
        storage=storage_from_url("memory://"),
        transport=transport_from_url(hub_url),
        record_types=[ItemType()],
        prefix="t",
    )
    await service.start()
    transport = transport_from_url(hub_url)
    await transport.connect()
    try:
        client = RecordClient(transport, ItemType, actor="tester", prefix="t")
        created = await client.create(ItemData(owner="a", category="c", quantity=1))
        assert (await client.get(created.id)).id == created.id
    finally:
        await transport.close()
        await service.stop()


# ---- missing extras


@pytest.mark.parametrize(
    ("helper", "url", "modules", "extra"),
    [
        ("storage", PG, ["sqlalchemy", "recordhub.storage.postgres"], "recordhub[postgres]"),
        ("transport", AMQP, ["aio_pika", "recordhub.transport.rabbitmq"], "recordhub[rabbitmq]"),
        ("transport", NATS, ["nats", "recordhub.transport.nats"], "recordhub[nats]"),
    ],
)
def test_missing_extra_is_named(
    monkeypatch: pytest.MonkeyPatch, helper: str, url: str, modules: list[str], extra: str
) -> None:
    for module in modules:
        monkeypatch.setitem(sys.modules, module, None)
    build = storage_from_url if helper == "storage" else transport_from_url
    with pytest.raises(ImportError, match=extra.replace("[", r"\[").replace("]", r"\]")) as exc:
        build(url)
    assert isinstance(exc.value, MissingExtraError)
    assert "s3cret" not in str(exc.value)


# --------------------------------------------------------------------------- live


def _without_password(url: str) -> tuple[str, str, str]:
    """``url`` without user and password, plus the user and password."""
    parts = urlsplit(url)
    host = parts.netloc.rpartition("@")[2]
    return (
        urlunsplit(parts._replace(netloc=host)),
        parts.username or "",
        parts.password or "",
    )


async def _service_round_trip(storage: Any, transport: Any, client_transport: Any) -> None:
    prefix = f"t{uuid.uuid4().hex[:8]}"
    service = RecordHubService(
        storage=storage, transport=transport, record_types=[ItemType()], prefix=prefix
    )
    await service.start()
    try:
        await client_transport.connect()
        client = RecordClient(client_transport, ItemType, actor="tester", prefix=prefix)
        created = await client.create(ItemData(owner="a", category="c", quantity=1))
        assert (await client.get(created.id)).version == 1
    finally:
        await client_transport.close()
        await service.stop()


@pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set")
async def test_postgres_separate_password_live() -> None:
    assert POSTGRES_URL
    from sqlalchemy.engine import make_url

    url = make_url(POSTGRES_URL)
    bare = url.set(password=None).render_as_string(hide_password=False)
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    storage = storage_from_url(bare, password=url.password, schema=schema)
    try:
        hub = f"memory://{uuid.uuid4().hex}"
        await _service_round_trip(storage, transport_from_url(hub), transport_from_url(hub))
    finally:
        await _drop_schema(schema)

    wrong = storage_from_url(bare, password="not-the-password", schema=schema)
    service = RecordHubService(
        storage=wrong, transport=transport_from_url("memory://"), record_types=[ItemType()]
    )
    with pytest.raises(StorageUnavailableError) as exc:
        await service.start()
    assert "not-the-password" not in str(exc.value) and str(url.password) not in str(exc.value)


@pytest.mark.skipif(not POSTGRES_URL, reason="test server URL not set")
async def test_postgres_driver_option_in_url_live() -> None:
    assert POSTGRES_URL
    schema = f"recordhub_test_{uuid.uuid4().hex[:10]}"
    sep = "&" if "?" in POSTGRES_URL else "?"
    storage = storage_from_url(f"{POSTGRES_URL}{sep}ssl=disable&schema={schema}")
    try:
        hub = f"memory://{uuid.uuid4().hex}"
        await _service_round_trip(storage, transport_from_url(hub), transport_from_url(hub))
    finally:
        await _drop_schema(schema)


@pytest.mark.skipif(not RABBITMQ_URL, reason="test server URL not set")
async def test_rabbitmq_separate_password_and_driver_option_live() -> None:
    assert RABBITMQ_URL
    bare, user, password = _without_password(RABBITMQ_URL)
    url = bare + "?heartbeat=30"
    await _service_round_trip(
        storage_from_url("memory://"),
        transport_from_url(url, user=user, password=password),
        transport_from_url(url, user=user, password=password),
    )
    service = RecordHubService(
        storage=storage_from_url("memory://"),
        transport=transport_from_url(bare, user=user, password="not-the-password"),
        record_types=[ItemType()],
    )
    with pytest.raises(TransportError) as exc:
        await service.start()
    assert "not-the-password" not in str(exc.value)


@pytest.mark.skipif(not NATS_AUTH_URL, reason="authenticated NATS URL not set")
async def test_nats_separate_password_live() -> None:
    assert NATS_AUTH_URL
    creds = {"user": "recordhub", "password": "recordhub"}
    await _service_round_trip(
        storage_from_url("memory://"),
        transport_from_url(NATS_AUTH_URL, **creds),
        transport_from_url(NATS_AUTH_URL, **creds),
    )
    service = RecordHubService(
        storage=storage_from_url("memory://"),
        transport=transport_from_url(NATS_AUTH_URL, user="recordhub", password="not-the-password"),
        record_types=[ItemType()],
    )
    with pytest.raises(TransportError) as exc:
        await asyncio.wait_for(service.start(), 30)
    assert "not-the-password" not in str(exc.value)


@pytest.mark.skipif(not RABBITMQ_URL, reason="test server URL not set")
async def test_service_and_client_share_hub_options_from_one_url_live() -> None:
    assert RABBITMQ_URL
    sep = "&" if "?" in RABBITMQ_URL else "?"
    hub_url = f"{RABBITMQ_URL}{sep}exchange=test.{uuid.uuid4().hex[:8]}"
    prefix = f"t{uuid.uuid4().hex[:8]}"
    service = RecordHubService(
        storage=storage_from_url("memory://"),
        transport=transport_from_url(hub_url),
        record_types=[ItemType()],
        prefix=prefix,
    )
    await service.start()
    client_transport = transport_from_url(hub_url)
    await client_transport.connect()
    try:
        client = RecordClient(client_transport, ItemType, actor="tester", prefix=prefix)
        async with client.watch(owner="a") as feed:
            created = await client.create(ItemData(owner="a", category="c", quantity=1))
            assert (await feed.next(5)).record.id == created.id
    finally:
        await client_transport.close()
        await service.stop()


async def _drop_schema(schema: str) -> None:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    assert POSTGRES_URL
    engine = create_async_engine(POSTGRES_URL)
    async with engine.begin() as conn:
        await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
    await engine.dispose()

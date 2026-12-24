"""``storage_from_url``: choose and configure storage from a connection URL."""

from __future__ import annotations

import weakref
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from recordhub._redact import redact_url
from recordhub._url import missing_extra, resolve_options, scheme_of
from recordhub.storage.base import Storage
from recordhub.storage.memory import MemoryStorage

_POSTGRES_SCHEMES = ("postgresql", "postgres", "postgresql+asyncpg")
SUPPORTED = (*_POSTGRES_SCHEMES, "memory")

_named_memory: weakref.WeakValueDictionary[str, MemoryStorage] = weakref.WeakValueDictionary()


def storage_from_url(
    url: str, *, user: str | None = None, password: str | None = None, **options: Any
) -> Storage:
    """Build storage from ``url``, without connecting.

    * ``postgresql://``, ``postgres://`` or ``postgresql+asyncpg://`` give
      ``PostgresStorage`` (driver asyncpg). Options ``schema`` and
      ``create_tables`` may be query parameters; other query parameters go to
      asyncpg (for example ``ssl=require``).
    * ``memory://`` gives a new ``MemoryStorage``; ``memory://name`` gives the
      one shared under that name in this process.

    ``user`` and ``password`` replace the URL's, so secrets can come from
    elsewhere. Keyword ``options`` override query parameters and may be
    anything the storage class accepts.
    """
    shown = redact_url(url)
    scheme = scheme_of(url)
    if scheme == "memory":
        return _memory(url, shown, user, password, options)
    if scheme in _POSTGRES_SCHEMES:
        return _postgres(url, scheme, shown, user, password, options)
    if scheme.startswith(("postgresql+", "postgres+")):
        raise ValueError(
            f"unsupported PostgreSQL driver in {shown}: recordhub uses asyncpg "
            "(postgresql:// or postgresql+asyncpg://)"
        )
    raise ValueError(f"unsupported storage URL {shown}; supported schemes: {', '.join(SUPPORTED)}")


def _memory(
    url: str, shown: str, user: str | None, password: str | None, arguments: dict[str, Any]
) -> MemoryStorage:
    parts = urlsplit(url)
    if user is not None or password is not None or "@" in parts.netloc:
        raise ValueError(f"the in-memory storage takes no credentials ({shown})")
    options, _ = resolve_options(
        "the in-memory storage",
        parse_qsl(parts.query, keep_blank_values=True),
        arguments,
        shown,
        driver_reads_query=False,
    )
    name = parts.netloc + parts.path
    if not name:
        return MemoryStorage(**options)
    storage = _named_memory.get(name)
    if storage is None:
        storage = MemoryStorage(**options)
        storage.name = name
        _named_memory[name] = storage
    return storage


def _postgres(
    url: str,
    scheme: str,
    shown: str,
    user: str | None,
    password: str | None,
    arguments: dict[str, Any],
) -> Storage:
    try:
        from sqlalchemy.engine import make_url
        from sqlalchemy.exc import ArgumentError

        from recordhub.storage.postgres import PostgresStorage
    except ImportError:
        raise missing_extra("PostgreSQL storage", "postgres") from None

    try:
        parsed = make_url("postgresql+asyncpg" + url[len(scheme) :])
        parsed.port  # noqa: B018 - validates the port
    except (ArgumentError, ValueError):
        raise ValueError(f"malformed PostgreSQL URL {shown}") from None
    if not (parsed.host or parsed.database):
        raise ValueError(f"malformed PostgreSQL URL {shown}: no host or database")
    query: list[tuple[str, str]] = []
    for name, value in parsed.query.items():
        values = (value,) if isinstance(value, str) else value
        query.extend((name, v) for v in values)
    options, leftover = resolve_options(
        "PostgreSQL", query, arguments, shown, driver_reads_query=True
    )
    parsed = parsed.set(query=dict(leftover))
    if user is not None:
        parsed = parsed.set(username=user)
    if password is not None:
        parsed = parsed.set(password=password)
    return PostgresStorage(parsed.render_as_string(hide_password=False), **options)

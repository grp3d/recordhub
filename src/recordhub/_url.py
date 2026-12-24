"""Shared parts of ``storage_from_url`` and ``transport_from_url`` (internal).

recordhub's own options can come from a URL's query string or as keyword
arguments; arguments win. Query values are text and are converted here. An
option that belongs to a different kind of storage or hub is an error, so a
setting left over after switching (say, ``exchange`` in a NATS URL) can't be
silently ignored.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from typing import Any

from recordhub.errors import MissingExtraError


def _text(value: str) -> str:
    if not value:
        raise ValueError("must not be empty")
    return value


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise ValueError("must be a positive whole number")
    return number


def _positive_float(value: str) -> float:
    number = float(value)
    if not (number > 0 and math.isfinite(number)):
        raise ValueError("must be a positive number")
    return number


def _boolean(value: str) -> bool:
    lowered = value.lower()
    if lowered in ("true", "1", "yes"):
        return True
    if lowered in ("false", "0", "no"):
        return False
    raise ValueError("must be true or false")


Converter = Callable[[str], Any]

OPTIONS: dict[str, dict[str, Converter]] = {
    "PostgreSQL": {"schema": _text, "create_tables": _boolean},
    "the in-memory storage": {},
    "RabbitMQ": {
        "exchange": _text,
        "prefetch": _positive_int,
        "rpc_queue_expires": _positive_float,
        "max_message_size": _positive_int,
        "connection_name": _text,
    },
    "NATS": {"queue_group": _text, "connection_name": _text},
    "the in-memory hub": {"max_payload": _positive_int},
}
"""recordhub's options per kind of storage or hub, with their query-value converters."""

_ALL = {name for options in OPTIONS.values() for name in options}


def resolve_options(
    kind: str,
    query: list[tuple[str, str]],
    arguments: Mapping[str, Any],
    shown_url: str,
    *,
    driver_reads_query: bool,
) -> tuple[dict[str, Any], list[tuple[str, str]]]:
    """Split ``query`` into recordhub options and the rest, merged under ``arguments``.

    Returns the constructor options and the query parameters left for the
    driver. If the driver reads no query parameters, any leftover is an error.
    """
    own = OPTIONS[kind]
    options: dict[str, Any] = {}
    leftover: list[tuple[str, str]] = []
    for name, value in query:
        if name in own:
            try:
                options[name] = own[name](value)
            except ValueError as exc:
                raise ValueError(f"invalid {name!r} in {shown_url}: {exc}") from None
        elif name in _ALL:
            raise ValueError(_misplaced(name, kind, shown_url))
        elif driver_reads_query:
            leftover.append((name, value))
        else:
            raise ValueError(
                f"unknown option {name!r} in {shown_url}: {kind} reads no other URL options"
            )
    for name in arguments:
        if name in _ALL and name not in own:
            raise ValueError(_misplaced(name, kind, shown_url))
    options.update(arguments)
    return options, leftover


def _misplaced(name: str, kind: str, shown_url: str) -> str:
    owners = [k for k, opts in OPTIONS.items() if name in opts]
    return f"{name!r} is not an option for {kind} ({shown_url}); it belongs to {', '.join(owners)}"


def missing_extra(what: str, extra: str) -> MissingExtraError:
    return MissingExtraError(f"{what} needs the {extra} extra: pip install 'recordhub[{extra}]'")


def scheme_of(url: str) -> str:
    return url.partition("://")[0].lower() if "://" in url else ""

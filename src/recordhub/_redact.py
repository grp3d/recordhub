"""Hiding credentials in anything that may be logged or put in an error message."""

from __future__ import annotations

from urllib.parse import quote, unquote, urlsplit

_UNPARSEABLE = "<unparseable URL>"


def mask_user(name: str) -> str:
    """``xxx`` plus the last 3 characters of ``name``; just ``xxx`` if it has 3 or fewer.

    The fixed prefix hides the name's length, and a short name never appears whole.
    """
    return "xxx" + name[-3:] if len(name) > 3 else "xxx"


def _redact_one(url: str) -> str:
    parts = urlsplit(url)
    if not parts.scheme or "://" not in url:
        raise ValueError("not a URL")
    netloc = parts.netloc
    if "@" in netloc:
        userinfo, _, hosts = netloc.rpartition("@")
        user, has_password, _ = userinfo.partition(":")
        shown = quote(mask_user(unquote(user)), safe="") if user else ""
        netloc = f"{shown}{':***' if has_password else ''}@{hosts}"
    return parts._replace(netloc=netloc).geturl()


def redact_url(url: str) -> str:
    """``url`` with any password replaced by ``***`` and the user name masked.

    Handles comma-separated server lists (``nats://u:p@a:4222,nats://b:4222``).
    Never raises: anything it can't parse comes back as ``<unparseable URL>``.
    """
    try:
        query = ""
        base = url
        if "?" in url:
            base, _, rest = url.partition("?")
            query = "?" + rest
        pieces = base.split(",")
        out = [_redact_one(pieces[0])]
        for piece in pieces[1:]:
            out.append(_redact_one(piece) if "://" in piece else _redact_host(piece))
        return ",".join(out) + query
    except Exception:
        return _UNPARSEABLE


def _redact_host(piece: str) -> str:
    """A server-list entry without a scheme (``u:p@b:4222`` or ``b:4222``)."""
    if "@" not in piece:
        return piece
    userinfo, _, host = piece.rpartition("@")
    user, has_password, _ = userinfo.partition(":")
    shown = quote(mask_user(unquote(user)), safe="") if user else ""
    return f"{shown}{':***' if has_password else ''}@{host}"

"""JSON messages exchanged between clients and the service."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

MUTATING_BUILTINS = frozenset({"create", "update", "delete"})


class RequestEnvelope(BaseModel):
    """Every request: who is asking, and the operation's parameters."""

    actor: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=255)
    """Set by the caller to make a write safe to retry; reuse it on every retry."""


class ErrorInfo(BaseModel):
    code: str
    message: str


class ReplyEnvelope(BaseModel):
    """Every reply. ``result`` is set when ``ok``; ``error`` otherwise."""

    ok: bool
    result: Any = None
    error: ErrorInfo | None = None


class _Params(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CreateParams(_Params):
    data: dict[str, Any]


class GetParams(_Params):
    id: UUID


class HistoryParams(_Params):
    id: UUID


class QueryParams(_Params):
    keys: dict[str, str] = Field(default_factory=dict)
    """Key field values to match; fields left out match anything."""
    include_deleted: bool = False


class UpdateParams(_Params):
    id: UUID
    expected_version: int
    """The version the caller last read. The update fails with ``conflict`` if it moved on."""
    data: dict[str, Any]


class DeleteParams(_Params):
    id: UUID
    expected_version: int | None = None


BUILTIN_PARAMS: dict[str, type[_Params]] = {
    "create": CreateParams,
    "get": GetParams,
    "history": HistoryParams,
    "query": QueryParams,
    "update": UpdateParams,
    "delete": DeleteParams,
}

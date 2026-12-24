"""Records, their versions, and the change events published when they change."""

from datetime import datetime
from enum import StrEnum
from typing import Generic, TypeVar
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class Status(StrEnum):
    """Statuses every record type supports.

    A record type can declare extra statuses (see ``RecordType.statuses``) and
    move records into them from its own operations.
    """

    ACTIVE = "active"
    DELETED = "deleted"


class ChangeType(StrEnum):
    """What happened to a record."""

    CREATED = "created"
    UPDATED = "updated"
    DELETED = "deleted"


class RecordData(BaseModel):
    """Base class for the fields of a record type.

    Subclass it and declare the fields with normal Pydantic annotations. Nested
    models and lists are fine; they are stored with the version as one document.
    Instances are immutable: build a changed copy with ``model_copy(update=...)``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)


DataT = TypeVar("DataT", bound=RecordData)


class Record(BaseModel, Generic[DataT]):
    """One version of a record: its identity, bookkeeping, and data.

    Records are never edited in place. Each change stores a new version with
    ``version`` one higher than the last; ``created_*`` stay those of version 1.
    """

    model_config = ConfigDict(frozen=True)

    record_type: str
    id: UUID
    version: int
    status: str
    data: DataT
    created_at: datetime
    created_by: str
    updated_at: datetime
    updated_by: str
    operation: str
    """Operation that produced this version: ``create``, ``update``, or a custom one."""


class ChangeEvent(BaseModel, Generic[DataT]):
    """Published after a change commits. Always carries the full new version."""

    model_config = ConfigDict(frozen=True)

    change: ChangeType
    record: Record[DataT]
    previous_keys: dict[str, str] | None = None
    """Set when the change moved the record to different key values."""

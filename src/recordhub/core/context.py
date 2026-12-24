"""The context handed to record type hooks and custom operations."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeAlias
from uuid import UUID

from recordhub.core.record import Record, RecordData, Status

if TYPE_CHECKING:
    from recordhub.core.record_type import RecordType

RecordTypeRef: TypeAlias = "type[RecordType[Any]] | RecordType[Any] | str"
"""A record type given as its class, its registered instance, or its ``name``."""


class HookContext(ABC):
    """One unit of work: a single database transaction plus the events it will publish.

    Everything done through the context commits or rolls back together. Raising
    any exception from a hook or operation rolls back the whole unit, including
    the change that triggered the hook. Change events are published only after
    the commit succeeds.

    Writes made through the context run the target record type's hooks, the same
    as writes coming from a client. The record type must be registered with the
    service.
    """

    actor: str
    """Who asked for the change. Stored as ``created_by`` / ``updated_by``."""

    operation: str
    """Name of the operation this unit of work is running."""

    @abstractmethod
    async def get(
        self, record_type: RecordTypeRef, record_id: UUID, *, lock: bool = False
    ) -> Record[Any]:
        """Latest version of a record. Raises ``NotFoundError``.

        With ``lock=True`` the record is locked until this unit of work ends, so
        concurrent units of work that lock it run one after another. Use it when a
        decision depends on a record you read but don't write, for example a limit
        checked before creating related records.
        """

    @abstractmethod
    async def history(self, record_type: RecordTypeRef, record_id: UUID) -> list[Record[Any]]:
        """Every version of a record, oldest first. Raises ``NotFoundError``."""

    @abstractmethod
    async def query(
        self,
        record_type: RecordTypeRef,
        keys: Mapping[str, str] | None = None,
        *,
        include_deleted: bool = False,
    ) -> list[Record[Any]]:
        """Latest versions whose key fields equal ``keys``. Omitted key fields match anything."""

    @abstractmethod
    async def create(
        self,
        record_type: RecordTypeRef,
        data: RecordData | Mapping[str, Any],
        *,
        status: str = Status.ACTIVE,
    ) -> Record[Any]:
        """Create a record at version 1."""

    @abstractmethod
    async def update(
        self,
        record_type: RecordTypeRef,
        record_id: UUID,
        data: RecordData | Mapping[str, Any] | None = None,
        *,
        status: str | None = None,
        expected_version: int | None = None,
    ) -> Record[Any]:
        """Store a new version with new data, a new status, or both.

        Server-side code is trusted, so unlike a client update this may change a
        record whose status is not in ``editable_statuses``. Deleted records can
        never change.
        """

    @abstractmethod
    async def delete(
        self,
        record_type: RecordTypeRef,
        record_id: UUID,
        *,
        expected_version: int | None = None,
    ) -> Record[Any]:
        """Store a new version with status ``deleted``. History is kept."""

"""The storage interface. Implement these classes to support another database.

Besides records, a storage keeps two things for the service:

* an **outbox** of change events waiting to be published, written in the same
  transaction as the change, and read by the service's relay through an
  ``OutboxLease``;
* **idempotency entries**: the stored outcome of writes that carried an
  idempotency key.

Guarantees the engine and relay rely on:

1. Outbox entries added in one transaction become visible only if it commits,
   with ``seq`` in the order they were added.
2. For one record, a later version's entry has a higher ``seq`` and can't become
   visible before an earlier version's. The engine guarantees this by holding the
   record's row lock; storages must assign ``seq`` at insert time from a
   monotonic sequence.
3. At most one open lease leads a given record type at any time, across all
   processes.
4. The idempotency lock is never waited on, and is released at commit or rollback.

``Storage.describe()`` is optional: a one-line, loggable summary for the
service's startup line. It must never include a password.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Collection, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from recordhub.core.record import Record
from recordhub.core.record_type import KeyPattern, RecordType

RecordTypeClass = type[RecordType[Any]]


@dataclass(frozen=True)
class OutboxEntry:
    """A committed change event waiting to be published."""

    seq: int | None
    """Position in the outbox; ``None`` until stored."""
    record_type: str
    record_id: UUID
    version: int
    keys: tuple[str, ...]
    """The record's key values, in key-field order."""
    previous_keys: tuple[str, ...] | None
    """The old key values when the record moved, otherwise ``None``."""
    payload: bytes
    """The ``ChangeEvent`` JSON, published as is."""


@dataclass(frozen=True)
class IdempotencyEntry:
    """The stored outcome of a write that carried an idempotency key."""

    record_type: str
    key: str
    fingerprint: str
    """Hash of the whole request apart from the key."""
    operation: str
    outcome: Any
    """The JSON-compatible result the first attempt returned."""
    created_at: datetime


class OutboxLease(ABC):
    """A relay's claim to publish outbox entries for some record types."""

    @abstractmethod
    async def claim(self, record_types: Collection[str]) -> frozenset[str]:
        """Try, without waiting, to lead each type not yet led. Return all types now led.

        Raise ``StorageUnavailableError`` if the lease's connection is lost;
        leadership is then gone.
        """

    @abstractmethod
    async def fetch(self, record_types: Collection[str], limit: int) -> list[OutboxEntry]:
        """Up to ``limit`` entries of the given (led) types, in ``seq`` order."""

    @abstractmethod
    async def remove(self, seqs: Collection[int]) -> None:
        """Delete published (or abandoned) entries."""


class StorageTransaction(ABC):
    """Reads and writes inside one transaction.

    Implementations store, per record, the latest version (for ``get`` and
    ``query``) and every version (for ``history``). ``Record.data`` is stored as
    a document; key field values must be queryable.
    """

    @abstractmethod
    async def insert(self, record_type: RecordTypeClass, record: Record[Any]) -> None:
        """Store version 1 of a new record. Raise ``ConflictError`` if the id exists."""

    @abstractmethod
    async def append(
        self, record_type: RecordTypeClass, record: Record[Any], expected_version: int
    ) -> None:
        """Store a new version, making it the latest.

        Must be atomic with respect to other transactions: raise ``ConflictError``
        unless the latest stored version is still ``expected_version``.
        """

    @abstractmethod
    async def get(
        self, record_type: RecordTypeClass, record_id: UUID, *, for_update: bool = False
    ) -> Record[Any] | None:
        """Latest version, or None. ``for_update`` should lock the record where supported."""

    @abstractmethod
    async def history(self, record_type: RecordTypeClass, record_id: UUID) -> list[Record[Any]]:
        """Every version, oldest first. Empty if the record does not exist."""

    @abstractmethod
    async def query(
        self, record_type: RecordTypeClass, pattern: KeyPattern, *, include_deleted: bool
    ) -> list[Record[Any]]:
        """Latest versions matching ``pattern`` (``None`` matches any value), oldest first."""

    @abstractmethod
    async def add_outbox(self, entry: OutboxEntry) -> None:
        """Store an event to publish. Committed or rolled back with the transaction."""

    @abstractmethod
    async def get_idempotency(self, record_type: str, key: str) -> IdempotencyEntry | None:
        """The stored entry, or None."""

    @abstractmethod
    async def put_idempotency(self, entry: IdempotencyEntry) -> None:
        """Store the entry, replacing one with the same (record_type, key)."""


class Storage(ABC):
    """A database that can hold records of the registered record types."""

    @abstractmethod
    async def open(self) -> None:
        """Connect. Called once by the service before ``register``."""

    @abstractmethod
    async def close(self) -> None:
        """Release connections."""

    def describe(self) -> str:
        """One line saying what this is and where it points, safe to log.

        Optional to override; the default is the class name. Never include a
        password; mask user names.
        """
        return type(self).__name__

    @abstractmethod
    async def register(self, record_types: Sequence[RecordTypeClass]) -> None:
        """Prepare storage for these record types (for example, create missing tables)."""

    @abstractmethod
    def transaction(
        self, *, idempotency_lock: tuple[str, str] | None = None
    ) -> AbstractAsyncContextManager[StorageTransaction]:
        """Open a transaction. It commits when the block exits normally and rolls back on error.

        If ``idempotency_lock`` (record type, key) is given, take an exclusive lock
        on it for the life of the transaction without waiting, and raise
        ``RequestInProgressError`` if it is held. The lock must hold across every
        process using the same database.
        """

    @abstractmethod
    def outbox_lease(self) -> AbstractAsyncContextManager[OutboxLease]:
        """Open a lease for publishing outbox entries.

        Leadership taken through it is released when the block exits or the
        underlying connection is lost.
        """

    @abstractmethod
    async def purge_idempotency(self, older_than: datetime) -> int:
        """Delete idempotency entries created before ``older_than``. Return how many."""

"""In-process storage, for tests and single-process use. Nothing survives a restart."""

from __future__ import annotations

import asyncio
import itertools
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from recordhub.core.record import Record, Status
from recordhub.core.record_type import KeyPattern
from recordhub.errors import ConflictError, NotFoundError, RequestInProgressError
from recordhub.storage.base import (
    IdempotencyEntry,
    OutboxEntry,
    OutboxLease,
    RecordTypeClass,
    Storage,
    StorageTransaction,
)

_Versions = list[Record[Any]]


class MemoryStorage(Storage):
    """Keeps every version in a dict.

    Transactions are serialised with a lock, which makes them trivially
    isolated. Writes are staged and applied only on commit. Idempotency locks
    are checked before that lock is taken, so a concurrent duplicate fails at
    once instead of queuing behind the first attempt.
    """

    def __init__(self) -> None:
        self.name: str | None = None
        """Set when shared by name through ``storage_from_url("memory://name")``."""
        self._lock = asyncio.Lock()
        self._records: dict[str, dict[UUID, _Versions]] = {}
        self._outbox: list[OutboxEntry] = []
        self._seq = itertools.count(1)
        self._idempotency: dict[tuple[str, str], IdempotencyEntry] = {}
        self._in_flight: set[tuple[str, str]] = set()
        self._leaders: dict[str, _MemoryLease] = {}

    def describe(self) -> str:
        return f"memory {self.name}" if self.name else "memory"

    async def open(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def register(self, record_types: Sequence[RecordTypeClass]) -> None:
        for record_type in record_types:
            self._records.setdefault(record_type.name, {})

    @asynccontextmanager
    async def transaction(
        self, *, idempotency_lock: tuple[str, str] | None = None
    ) -> AsyncIterator[StorageTransaction]:
        if idempotency_lock is not None:
            if idempotency_lock in self._in_flight:
                raise RequestInProgressError(
                    "a request with this idempotency key is still being processed"
                )
            self._in_flight.add(idempotency_lock)
        try:
            async with self._lock:
                tx = _MemoryTransaction(self)
                yield tx
                tx.commit()
        finally:
            if idempotency_lock is not None:
                self._in_flight.discard(idempotency_lock)

    @asynccontextmanager
    async def outbox_lease(self) -> AsyncIterator[OutboxLease]:
        lease = _MemoryLease(self)
        try:
            yield lease
        finally:
            for name in [n for n, holder in self._leaders.items() if holder is lease]:
                del self._leaders[name]

    async def purge_idempotency(self, older_than: datetime) -> int:
        expired = [k for k, e in self._idempotency.items() if e.created_at < older_than]
        for k in expired:
            del self._idempotency[k]
        return len(expired)


class _MemoryLease(OutboxLease):
    def __init__(self, storage: MemoryStorage) -> None:
        self._storage = storage

    async def claim(self, record_types: Collection[str]) -> frozenset[str]:
        leaders = self._storage._leaders
        for name in record_types:
            leaders.setdefault(name, self)
        return frozenset(n for n, holder in leaders.items() if holder is self)

    async def fetch(self, record_types: Collection[str], limit: int) -> list[OutboxEntry]:
        wanted = set(record_types)
        return [e for e in self._storage._outbox if e.record_type in wanted][:limit]

    async def remove(self, seqs: Collection[int]) -> None:
        gone = set(seqs)
        self._storage._outbox = [e for e in self._storage._outbox if e.seq not in gone]


class _MemoryTransaction(StorageTransaction):
    def __init__(self, storage: MemoryStorage) -> None:
        self._storage = storage
        self._records = storage._records
        self._staged: dict[tuple[str, UUID], _Versions] = {}
        self._staged_outbox: list[OutboxEntry] = []
        self._staged_idempotency: dict[tuple[str, str], IdempotencyEntry] = {}

    def commit(self) -> None:
        for (type_name, record_id), versions in self._staged.items():
            self._records.setdefault(type_name, {})[record_id] = versions
        self._storage._outbox.extend(self._staged_outbox)
        self._storage._idempotency.update(self._staged_idempotency)

    async def add_outbox(self, entry: OutboxEntry) -> None:
        stored = OutboxEntry(
            seq=next(self._storage._seq),
            record_type=entry.record_type,
            record_id=entry.record_id,
            version=entry.version,
            keys=entry.keys,
            previous_keys=entry.previous_keys,
            payload=entry.payload,
        )
        self._staged_outbox.append(stored)

    async def get_idempotency(self, record_type: str, key: str) -> IdempotencyEntry | None:
        staged = self._staged_idempotency.get((record_type, key))
        return staged or self._storage._idempotency.get((record_type, key))

    async def put_idempotency(self, entry: IdempotencyEntry) -> None:
        self._staged_idempotency[(entry.record_type, entry.key)] = entry

    def _versions(self, record_type: RecordTypeClass, record_id: UUID) -> _Versions | None:
        staged = self._staged.get((record_type.name, record_id))
        if staged is not None:
            return staged
        return self._records.get(record_type.name, {}).get(record_id)

    async def insert(self, record_type: RecordTypeClass, record: Record[Any]) -> None:
        if self._versions(record_type, record.id) is not None:
            raise ConflictError(f"{record_type.name} {record.id} already exists")
        self._staged[(record_type.name, record.id)] = [record]

    async def append(
        self, record_type: RecordTypeClass, record: Record[Any], expected_version: int
    ) -> None:
        versions = self._versions(record_type, record.id)
        if versions is None:
            raise NotFoundError(f"{record_type.name} {record.id} not found")
        if versions[-1].version != expected_version:
            raise ConflictError(
                f"{record_type.name} {record.id} is at version {versions[-1].version}, "
                f"expected {expected_version}"
            )
        self._staged[(record_type.name, record.id)] = [*versions, record]

    async def get(
        self, record_type: RecordTypeClass, record_id: UUID, *, for_update: bool = False
    ) -> Record[Any] | None:
        versions = self._versions(record_type, record_id)
        return versions[-1] if versions else None

    async def history(self, record_type: RecordTypeClass, record_id: UUID) -> list[Record[Any]]:
        return list(self._versions(record_type, record_id) or [])

    async def query(
        self, record_type: RecordTypeClass, pattern: KeyPattern, *, include_deleted: bool
    ) -> list[Record[Any]]:
        ids = set(self._records.get(record_type.name, {}))
        ids.update(rid for name, rid in self._staged if name == record_type.name)
        found = []
        for record_id in ids:
            latest = await self.get(record_type, record_id)
            if latest is None:
                continue
            if not include_deleted and latest.status == Status.DELETED:
                continue
            if record_type.matches(pattern, latest.data):
                found.append(latest)
        found.sort(key=lambda r: (r.created_at, str(r.id)))
        return found

"""PostgreSQL storage, using SQLAlchemy Core with the asyncpg driver.

Install with ``pip install recordhub[postgres]``.

Each record type gets two tables:

``<table>``
    One row per record holding the latest version: ``id``, ``version``,
    ``status``, one ``key_<field>`` column per key field (indexed together),
    ``data`` (JSONB) and the created/updated bookkeeping columns.
``<table>_history``
    One row per version, primary key ``(id, version)``.

Two more tables are shared by every record type:

``recordhub_outbox``
    Change events committed but not yet published, in ``seq`` order. The relay
    deletes each one once it has been published.
``recordhub_idempotency``
    Stored outcomes of writes that carried an idempotency key, primary key
    ``(record_type, key)``, removed after the retention period.

The relay leads publishing for a record type by holding a session advisory lock;
a request with an idempotency key holds a transaction advisory lock on it.

``metadata`` exposes the table definitions, so Alembic can manage migrations.
Pass ``create_tables=False`` when it does.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from recordhub._redact import mask_user
from recordhub._url import missing_extra
from recordhub.core.record import Record, Status
from recordhub.core.record_type import KeyPattern
from recordhub.errors import (
    ConflictError,
    InvalidDataError,
    NotFoundError,
    RecordHubError,
    RequestInProgressError,
    StorageUnavailableError,
)
from recordhub.storage.base import (
    IdempotencyEntry,
    OutboxEntry,
    OutboxLease,
    RecordTypeClass,
    Storage,
    StorageTransaction,
)

try:
    import asyncpg
    import sqlalchemy.exc
    from sqlalchemy import (
        BigInteger,
        Column,
        DateTime,
        ForeignKey,
        Identity,
        Index,
        Integer,
        MetaData,
        PrimaryKeyConstraint,
        String,
        Table,
        Text,
        func,
        select,
    )
    from sqlalchemy.dialects.postgresql import JSONB
    from sqlalchemy.dialects.postgresql import UUID as PG_UUID
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    from sqlalchemy.engine import CursorResult, RowMapping, make_url
    from sqlalchemy.exc import DBAPIError
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
    from sqlalchemy.schema import CreateSchema
    from sqlalchemy.sql import Executable
except ImportError:
    raise missing_extra("PostgreSQL storage", "postgres") from None

__all__ = ["PostgresStorage"]

_log = logging.getLogger("recordhub.storage.postgres")

# Errors the driver raises for a database problem. Anything else (including
# errors from the transaction body) is left alone. SQLAlchemy 2.0 lets some asyncpg
# errors through unwrapped (a failed login while connecting), so those count too.
_DRIVER_ERRORS = (DBAPIError, asyncpg.PostgresError, OSError, sqlalchemy.exc.TimeoutError)

_CONFLICT_STATES = frozenset({"40P01", "40001", "23505", "23P01"})
_UNAVAILABLE_STATES = frozenset({"57P01", "57P02", "57P03", "53300"})


def _translate(exc: BaseException) -> RecordHubError:
    """Map a driver error to the recordhub error callers should see.

    Messages never include SQL, parameters or constraint names; full detail of
    unexpected errors goes to the log.
    """
    sqlstate = getattr(getattr(exc, "orig", exc), "sqlstate", None) or ""
    if sqlstate in _CONFLICT_STATES:
        return ConflictError(
            "the database aborted the change because of a concurrent change; nothing was changed"
        )
    if sqlstate.startswith("23"):
        return InvalidDataError("the database rejected the data (constraint violation)")
    if sqlstate.startswith("28"):  # invalid authorization: wrong user name or password
        return StorageUnavailableError("database login failed")
    if (
        sqlstate.startswith("08")
        or sqlstate in _UNAVAILABLE_STATES
        or (isinstance(exc, DBAPIError) and exc.connection_invalidated)
        or isinstance(exc, (OSError, sqlalchemy.exc.TimeoutError))
    ):
        return StorageUnavailableError("database unavailable")
    _log.error("unexpected database error", exc_info=exc)
    return RecordHubError("database error")


def _lock_key(name: str) -> int:
    """A stable signed 64-bit advisory lock key for ``name``."""
    digest = hashlib.blake2b(name.encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big", signed=True)


class PostgresStorage(Storage):
    """Stores records in PostgreSQL.

    ``url`` is a SQLAlchemy URL such as ``postgresql+asyncpg://user:pw@host/db``.
    Alternatively pass an existing ``AsyncEngine`` as ``engine``; it is then not
    disposed on ``close``.
    """

    def __init__(
        self,
        url: str | None = None,
        *,
        engine: AsyncEngine | None = None,
        schema: str | None = None,
        create_tables: bool = True,
        **engine_options: Any,
    ) -> None:
        if (url is None) == (engine is None):
            raise ValueError("pass exactly one of url or engine")
        self._url = url
        self._engine = engine
        self._owns_engine = engine is None
        self._engine_options = engine_options
        self._schema = schema
        self._create_tables = create_tables
        self.metadata = MetaData(schema=schema)
        self._tables: dict[str, tuple[Table, Table]] = {}
        self.outbox_table = Table(
            "recordhub_outbox",
            self.metadata,
            Column("seq", BigInteger, Identity(), primary_key=True),
            Column("record_type", Text, nullable=False),
            Column("record_id", PG_UUID(as_uuid=True), nullable=False),
            Column("version", Integer, nullable=False),
            Column("keys", JSONB, nullable=False),
            Column("previous_keys", JSONB(none_as_null=True), nullable=True),
            Column("payload", Text, nullable=False),
            Column(
                "created_at", DateTime(timezone=True), nullable=False, server_default=func.now()
            ),
            Index("ix_recordhub_outbox_type_seq", "record_type", "seq"),
        )
        self.idempotency_table = Table(
            "recordhub_idempotency",
            self.metadata,
            Column("record_type", Text, primary_key=True),
            Column("key", Text, primary_key=True),
            Column("fingerprint", Text, nullable=False),
            Column("operation", Text, nullable=False),
            Column("outcome", JSONB, nullable=False),
            Column("created_at", DateTime(timezone=True), nullable=False),
            Index("ix_recordhub_idempotency_created", "created_at"),
        )

    async def open(self) -> None:
        if self._engine is None:
            assert self._url is not None
            self._engine = create_async_engine(self._url, **self._engine_options)

    def describe(self) -> str:
        url = make_url(self._url) if self._url is not None else self._engine.url  # type: ignore[union-attr]
        where = f"{url.host}:{url.port}" if url.port else (url.host or "")
        parts = [f"postgres {where}/{url.database or ''}"]
        if self._schema:
            parts.append(f"schema={self._schema}")
        if url.username:
            parts.append(f"user={mask_user(url.username)}")
        return " ".join(parts)

    async def close(self) -> None:
        if self._engine is not None and self._owns_engine:
            await self._engine.dispose()
            self._engine = None

    async def register(self, record_types: Sequence[RecordTypeClass]) -> None:
        for record_type in record_types:
            self.define_tables(record_type)
        if self._create_tables:
            try:
                async with self._require_engine().begin() as conn:
                    if self._schema:
                        await conn.execute(CreateSchema(self._schema, if_not_exists=True))
                    await conn.run_sync(self.metadata.create_all)
            except _DRIVER_ERRORS as exc:
                raise _translate(exc) from exc

    def define_tables(self, record_type: RecordTypeClass) -> tuple[Table, Table]:
        """Add the record type's tables to ``metadata`` (idempotent) and return them."""
        existing = self._tables.get(record_type.name)
        if existing is not None:
            return existing
        key_columns = [Column(f"key_{f}", Text, nullable=False) for f in record_type.key_fields]
        key_index = (
            [Index(f"ix_{record_type.table}_keys", *(c.name for c in key_columns))]
            if key_columns
            else []
        )
        latest = Table(
            record_type.table,
            self.metadata,
            Column("id", PG_UUID(as_uuid=True), primary_key=True),
            Column("version", Integer, nullable=False),
            Column("status", String(48), nullable=False),
            *key_columns,
            Column("data", JSONB, nullable=False),
            Column("created_at", DateTime(timezone=True), nullable=False),
            Column("created_by", Text, nullable=False),
            Column("updated_at", DateTime(timezone=True), nullable=False),
            Column("updated_by", Text, nullable=False),
            Column("operation", String(48), nullable=False),
            *key_index,
        )
        target = f"{self._schema}.{record_type.table}" if self._schema else record_type.table
        history = Table(
            f"{record_type.table}_history",
            self.metadata,
            Column("id", PG_UUID(as_uuid=True), ForeignKey(f"{target}.id"), nullable=False),
            Column("version", Integer, nullable=False),
            Column("status", String(48), nullable=False),
            Column("data", JSONB, nullable=False),
            Column("updated_at", DateTime(timezone=True), nullable=False),
            Column("updated_by", Text, nullable=False),
            Column("operation", String(48), nullable=False),
            PrimaryKeyConstraint("id", "version"),
        )
        self._tables[record_type.name] = (latest, history)
        return latest, history

    def tables(self, record_type: RecordTypeClass) -> tuple[Table, Table]:
        try:
            return self._tables[record_type.name]
        except KeyError:
            raise NotFoundError(f"record type {record_type.name!r} is not registered") from None

    def _require_engine(self) -> AsyncEngine:
        if self._engine is None:
            raise RuntimeError("PostgresStorage is not open")
        return self._engine

    def _make_transaction(self, conn: AsyncConnection) -> _PostgresTransaction:
        """Build the transaction object (overridden in tests to inject failures)."""
        return _PostgresTransaction(self, conn)

    @asynccontextmanager
    async def transaction(
        self, *, idempotency_lock: tuple[str, str] | None = None
    ) -> AsyncIterator[StorageTransaction]:
        engine = self._require_engine()
        try:
            conn = await engine.connect()
        except _DRIVER_ERRORS as exc:
            raise _translate(exc) from exc
        try:
            locked = True
            try:
                await conn.begin()
                if idempotency_lock is not None:
                    type_name, key = idempotency_lock
                    key_id = _lock_key(f"idem:{type_name}:{key}")
                    locked = bool(await conn.scalar(select(func.pg_try_advisory_xact_lock(key_id))))
            except _DRIVER_ERRORS as exc:
                raise _translate(exc) from exc
            if not locked:
                await _quietly(conn.rollback(), "rollback")
                raise RequestInProgressError(
                    "a request with this idempotency key is still being processed"
                )
            try:
                yield self._make_transaction(conn)
            except BaseException:
                # The body's own error is what the caller needs, never the rollback's.
                await _quietly(conn.rollback(), "rollback")
                raise
            try:
                await conn.commit()
            except _DRIVER_ERRORS as exc:
                await _quietly(conn.rollback(), "rollback")
                raise _translate(exc) from exc
        finally:
            await _quietly(conn.close(), "close")

    @asynccontextmanager
    async def outbox_lease(self) -> AsyncIterator[OutboxLease]:
        engine = self._require_engine()
        try:
            conn = await engine.connect()
            conn = await conn.execution_options(isolation_level="AUTOCOMMIT")
        except _DRIVER_ERRORS as exc:
            raise _translate(exc) from exc
        try:
            yield _PostgresLease(self, conn)
        finally:
            # Session locks would outlive the lease on a pooled connection, so
            # release them; if that fails, drop the connection, which also does.
            try:
                await conn.execute(select(func.pg_advisory_unlock_all()))
            except Exception:
                await _quietly(conn.invalidate(), "invalidate")
            await _quietly(conn.close(), "close")

    async def purge_idempotency(self, older_than: datetime) -> int:
        table = self.idempotency_table
        try:
            async with self._require_engine().begin() as conn:
                result = await conn.execute(table.delete().where(table.c.created_at < older_than))
        except _DRIVER_ERRORS as exc:
            raise _translate(exc) from exc
        return int(result.rowcount)


class _PostgresLease(OutboxLease):
    def __init__(self, storage: PostgresStorage, conn: AsyncConnection) -> None:
        self._storage = storage
        self._conn = conn
        self._held: set[str] = set()

    async def _execute(self, statement: Executable) -> CursorResult[Any]:
        try:
            return await self._conn.execute(statement)
        except _DRIVER_ERRORS as exc:
            self._held.clear()
            raise _translate(exc) from exc

    async def claim(self, record_types: Collection[str]) -> frozenset[str]:
        for name in record_types:
            if name in self._held:
                continue
            key_id = _lock_key(f"outbox:{name}")
            if (await self._execute(select(func.pg_try_advisory_lock(key_id)))).scalar():
                self._held.add(name)
        return frozenset(self._held)

    async def fetch(self, record_types: Collection[str], limit: int) -> list[OutboxEntry]:
        names = list(record_types)
        if not names:
            return []
        table = self._storage.outbox_table
        stmt = (
            select(table).where(table.c.record_type.in_(names)).order_by(table.c.seq).limit(limit)
        )
        rows = (await self._execute(stmt)).mappings().all()
        return [
            OutboxEntry(
                seq=row["seq"],
                record_type=row["record_type"],
                record_id=row["record_id"],
                version=row["version"],
                keys=tuple(row["keys"]),
                previous_keys=(
                    tuple(row["previous_keys"]) if row["previous_keys"] is not None else None
                ),
                payload=row["payload"].encode(),
            )
            for row in rows
        ]

    async def remove(self, seqs: Collection[int]) -> None:
        if not seqs:
            return
        table = self._storage.outbox_table
        await self._execute(table.delete().where(table.c.seq.in_(list(seqs))))


async def _quietly(action: Any, what: str) -> None:
    """Await a cleanup step whose failure must not hide the real outcome."""
    try:
        await action
    except Exception:
        _log.debug("database %s failed", what, exc_info=True)


class _PostgresTransaction(StorageTransaction):
    def __init__(self, storage: PostgresStorage, conn: AsyncConnection) -> None:
        self._storage = storage
        self._conn = conn

    async def _execute(self, statement: Executable) -> CursorResult[Any]:
        try:
            return await self._conn.execute(statement)
        except _DRIVER_ERRORS as exc:
            raise _translate(exc) from exc

    async def _scalar(self, statement: Executable) -> Any:
        try:
            return await self._conn.scalar(statement)
        except _DRIVER_ERRORS as exc:
            raise _translate(exc) from exc

    @staticmethod
    def _version_columns(record_type: RecordTypeClass, record: Record[Any]) -> dict[str, Any]:
        return {
            "version": record.version,
            "status": record.status,
            "data": record.data.model_dump(mode="json"),
            "updated_at": record.updated_at,
            "updated_by": record.updated_by,
            "operation": record.operation,
        }

    async def _insert_history(self, record_type: RecordTypeClass, record: Record[Any]) -> None:
        _, history = self._storage.tables(record_type)
        await self._execute(
            history.insert().values(id=record.id, **self._version_columns(record_type, record))
        )

    async def insert(self, record_type: RecordTypeClass, record: Record[Any]) -> None:
        latest, _ = self._storage.tables(record_type)
        keys = record_type.keys_dict(record_type.key_values(record.data))
        exists = await self._scalar(select(latest.c.id).where(latest.c.id == record.id))
        if exists is not None:
            raise ConflictError(f"{record_type.name} {record.id} already exists")
        await self._execute(
            latest.insert().values(
                id=record.id,
                created_at=record.created_at,
                created_by=record.created_by,
                **{f"key_{f}": v for f, v in keys.items()},
                **self._version_columns(record_type, record),
            )
        )
        await self._insert_history(record_type, record)

    async def append(
        self, record_type: RecordTypeClass, record: Record[Any], expected_version: int
    ) -> None:
        latest, _ = self._storage.tables(record_type)
        keys = record_type.keys_dict(record_type.key_values(record.data))
        result = await self._execute(
            latest.update()
            .where(latest.c.id == record.id, latest.c.version == expected_version)
            .values(
                **{f"key_{f}": v for f, v in keys.items()},
                **self._version_columns(record_type, record),
            )
        )
        if result.rowcount != 1:
            current = await self._scalar(select(latest.c.version).where(latest.c.id == record.id))
            if current is None:
                raise NotFoundError(f"{record_type.name} {record.id} not found")
            raise ConflictError(
                f"{record_type.name} {record.id} is at version {current}, "
                f"expected {expected_version}"
            )
        await self._insert_history(record_type, record)

    async def add_outbox(self, entry: OutboxEntry) -> None:
        table = self._storage.outbox_table
        await self._execute(
            table.insert().values(
                record_type=entry.record_type,
                record_id=entry.record_id,
                version=entry.version,
                keys=list(entry.keys),
                previous_keys=list(entry.previous_keys) if entry.previous_keys else None,
                payload=entry.payload.decode(),
            )
        )

    async def get_idempotency(self, record_type: str, key: str) -> IdempotencyEntry | None:
        table = self._storage.idempotency_table
        stmt = select(table).where(table.c.record_type == record_type, table.c.key == key)
        row = (await self._execute(stmt)).mappings().first()
        if row is None:
            return None
        return IdempotencyEntry(
            record_type=row["record_type"],
            key=row["key"],
            fingerprint=row["fingerprint"],
            operation=row["operation"],
            outcome=row["outcome"],
            created_at=row["created_at"],
        )

    async def put_idempotency(self, entry: IdempotencyEntry) -> None:
        table = self._storage.idempotency_table
        values = {
            "fingerprint": entry.fingerprint,
            "operation": entry.operation,
            "outcome": entry.outcome,
            "created_at": entry.created_at,
        }
        stmt = (
            pg_insert(table)
            .values(record_type=entry.record_type, key=entry.key, **values)
            .on_conflict_do_update(index_elements=["record_type", "key"], set_=values)
        )
        await self._execute(stmt)

    def _to_record(self, record_type: RecordTypeClass, row: RowMapping) -> Record[Any]:
        return record_type.record_model().model_validate(
            {
                "record_type": record_type.name,
                "id": row["id"],
                "version": row["version"],
                "status": row["status"],
                "data": row["data"],
                "created_at": row["created_at"],
                "created_by": row["created_by"],
                "updated_at": row["updated_at"],
                "updated_by": row["updated_by"],
                "operation": row["operation"],
            }
        )

    async def get(
        self, record_type: RecordTypeClass, record_id: UUID, *, for_update: bool = False
    ) -> Record[Any] | None:
        latest, _ = self._storage.tables(record_type)
        stmt = select(latest).where(latest.c.id == record_id)
        if for_update:
            stmt = stmt.with_for_update()
        row = (await self._execute(stmt)).mappings().first()
        return self._to_record(record_type, row) if row else None

    async def history(self, record_type: RecordTypeClass, record_id: UUID) -> list[Record[Any]]:
        latest, history = self._storage.tables(record_type)
        stmt = (
            select(history, latest.c.created_at, latest.c.created_by)
            .join(latest, latest.c.id == history.c.id)
            .where(history.c.id == record_id)
            .order_by(history.c.version)
        )
        rows = (await self._execute(stmt)).mappings().all()
        return [self._to_record(record_type, row) for row in rows]

    async def query(
        self, record_type: RecordTypeClass, pattern: KeyPattern, *, include_deleted: bool
    ) -> list[Record[Any]]:
        latest, _ = self._storage.tables(record_type)
        stmt = select(latest)
        for field, value in zip(record_type.key_fields, pattern, strict=True):
            if value is not None:
                stmt = stmt.where(latest.c[f"key_{field}"] == value)
        if not include_deleted:
            stmt = stmt.where(latest.c.status != Status.DELETED.value)
        stmt = stmt.order_by(latest.c.created_at, latest.c.id)
        rows = (await self._execute(stmt)).mappings().all()
        return [self._to_record(record_type, row) for row in rows]

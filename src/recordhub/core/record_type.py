"""``RecordType``: the base class an implementation subclasses to define a kind of record.

A record type declares:

* ``name`` - identifies the type on the message hub.
* ``table`` - the storage table name (storage backends derive any extra tables from it).
* ``data_model`` - a ``RecordData`` subclass holding the fields.
* ``key_fields`` - the fields subscribers can filter a change feed by.

and may override hooks to validate and react to changes, and add custom
operations with the ``@operation`` decorator. See the README for the full list.
"""

from __future__ import annotations

import inspect
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, ClassVar, Generic, TypeVar

from pydantic import BaseModel

from recordhub.core.context import HookContext
from recordhub.core.record import ChangeEvent, DataT, Record, RecordData, Status
from recordhub.errors import DefinitionError, InvalidDataError

IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,47}$")
"""Allowed shape for record type names, table names, statuses and operation names."""

BUILTIN_OPERATIONS = frozenset({"create", "get", "history", "query", "update", "delete"})

KeyPattern = tuple[str | None, ...]
"""Key values in ``key_fields`` order; ``None`` matches any value."""

_FnT = TypeVar("_FnT", bound=Callable[..., Awaitable[Any]])


@dataclass(frozen=True)
class OperationSpec:
    """A custom operation declared with ``@operation``."""

    name: str
    method_name: str
    params: type[BaseModel]
    result: Any
    """Type of the return value, used by clients to parse it. ``None`` returns raw JSON."""


def operation(
    name: str | None = None, *, params: type[BaseModel], result: Any = None
) -> Callable[[_FnT], _FnT]:
    """Expose a method of a ``RecordType`` subclass as a custom operation.

    The method must be ``async def method(self, params, ctx) -> result``. It runs
    in its own unit of work: every write it makes through ``ctx`` commits or
    rolls back together, and the change events go out after the commit.

    ``result`` is the type of the return value (for example ``Record[MyData]``
    or ``list[Record[MyData]]``); clients use it to parse the reply.
    """

    def decorate(fn: _FnT) -> _FnT:
        is_async = inspect.iscoroutinefunction(fn)
        if not is_async:
            raise DefinitionError(f"operation {fn.__name__!r} must be an async method")
        fn.__recordhub_operation__ = (name or fn.__name__, params, result)  # type: ignore[attr-defined]
        return fn

    return decorate


class RecordType(Generic[DataT]):
    """Base class for a kind of record. Subclass it once per record type.

    Class attributes to set (required unless noted):

    ``name``
        Lowercase identifier used on the message hub.
    ``table``
        Lowercase identifier used as the storage table name.
    ``data_model``
        The ``RecordData`` subclass with the record's fields.
    ``key_fields`` (default ``()``)
        Names of ``str`` fields in ``data_model`` that change feeds filter by.
        They are the only fields a subscriber can select records on.
    ``key_fields_mutable`` (default ``False``)
        Whether an update may change key field values. When it does, the change
        event also reaches subscribers of the old values.
    ``statuses`` (default ``active``, ``deleted``)
        Every status a record may have. Must include ``active`` and ``deleted``.
    ``editable_statuses`` (default ``active``)
        Statuses in which clients may update a record.
    ``max_key_length`` (default 64)
        Longest allowed key value, so channel names stay within hub limits.

    Pass ``abstract=True`` in the class statement for an intermediate base class
    that does not set the required attributes::

        class AuditedType(RecordType[DataT], abstract=True): ...

    Hooks are instance methods, so a subclass can take dependencies in
    ``__init__`` and the service is given configured instances.
    """

    name: ClassVar[str]
    table: ClassVar[str]
    data_model: ClassVar[type[RecordData]]
    key_fields: ClassVar[tuple[str, ...]] = ()
    key_fields_mutable: ClassVar[bool] = False
    statuses: ClassVar[frozenset[str]] = frozenset(Status)
    editable_statuses: ClassVar[frozenset[str]] = frozenset({Status.ACTIVE})
    max_key_length: ClassVar[int] = 64
    operations: ClassVar[Mapping[str, OperationSpec]] = MappingProxyType({})

    def __init_subclass__(cls, abstract: bool = False, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        cls._collect_operations()
        if not abstract:
            cls._check_definition()

    # ------------------------------------------------------------------ definition checks

    @classmethod
    def _collect_operations(cls) -> None:
        ops = dict(cls.operations)
        for attr, value in vars(cls).items():
            marker = getattr(value, "__recordhub_operation__", None)
            if marker is None:
                continue
            op_name, params, result = marker
            if not IDENTIFIER.match(op_name):
                raise DefinitionError(f"{cls.__name__}: invalid operation name {op_name!r}")
            if op_name in BUILTIN_OPERATIONS:
                raise DefinitionError(
                    f"{cls.__name__}: {op_name!r} is a built-in operation; "
                    "override the hooks instead"
                )
            if not (isinstance(params, type) and issubclass(params, BaseModel)):
                raise DefinitionError(
                    f"{cls.__name__}.{attr}: params must be a pydantic model class"
                )
            ops[op_name] = OperationSpec(op_name, attr, params, result)
        cls.operations = MappingProxyType(ops)

    @classmethod
    def _check_definition(cls) -> None:
        where = cls.__name__
        for attr in ("name", "table", "data_model"):
            if not hasattr(cls, attr):
                raise DefinitionError(f"{where}: missing class attribute {attr!r}")
        for attr in ("name", "table"):
            value = getattr(cls, attr)
            if not isinstance(value, str) or not IDENTIFIER.match(value):
                raise DefinitionError(
                    f"{where}.{attr} must be a lowercase identifier of at most 48 characters, "
                    f"got {value!r}"
                )
        if not (isinstance(cls.data_model, type) and issubclass(cls.data_model, RecordData)):
            raise DefinitionError(f"{where}.data_model must be a RecordData subclass")

        if isinstance(cls.key_fields, str) or not isinstance(cls.key_fields, tuple):
            raise DefinitionError(f"{where}.key_fields must be a tuple of field names")
        if len(set(cls.key_fields)) != len(cls.key_fields):
            raise DefinitionError(f"{where}.key_fields contains duplicates")
        model_fields = cls.data_model.model_fields
        for field in cls.key_fields:
            info = model_fields.get(field)
            if info is None:
                raise DefinitionError(
                    f"{where}.key_fields: {field!r} is not a field of {cls.data_model.__name__}"
                )
            annotation = info.annotation
            if not (isinstance(annotation, type) and issubclass(annotation, str)):
                raise DefinitionError(
                    f"{where}.key_fields: {field!r} must be annotated as str "
                    f"(or a str subclass such as a StrEnum), got {annotation!r}"
                )

        statuses = frozenset(cls.statuses)
        missing = set(Status) - statuses
        if missing:
            raise DefinitionError(f"{where}.statuses must include {sorted(missing)}")
        for status in statuses:
            if not IDENTIFIER.match(status):
                raise DefinitionError(f"{where}.statuses: invalid status {status!r}")
        editable = frozenset(cls.editable_statuses)
        if not editable <= statuses:
            raise DefinitionError(f"{where}.editable_statuses must be a subset of statuses")
        if Status.DELETED in editable:
            raise DefinitionError(f"{where}.editable_statuses cannot include 'deleted'")
        cls.statuses = statuses
        cls.editable_statuses = editable

    # ------------------------------------------------------------------ helpers (do not override)

    @classmethod
    def record_model(cls) -> type[Record[Any]]:
        """``Record`` parametrized with this type's data model."""
        return Record[cls.data_model]  # type: ignore[name-defined]

    @classmethod
    def event_model(cls) -> type[ChangeEvent[Any]]:
        """``ChangeEvent`` parametrized with this type's data model."""
        return ChangeEvent[cls.data_model]  # type: ignore[name-defined]

    @classmethod
    def coerce_data(cls, data: RecordData | Mapping[str, Any]) -> RecordData:
        """Return ``data`` as an instance of ``data_model``, validating a mapping."""
        if isinstance(data, cls.data_model):
            return data
        if isinstance(data, RecordData):
            raise InvalidDataError(
                f"{cls.name} expects {cls.data_model.__name__}, got {type(data).__name__}"
            )
        if isinstance(data, Mapping):
            return cls.data_model.model_validate(data)
        raise InvalidDataError(f"{cls.name} data must be a mapping or {cls.data_model.__name__}")

    @classmethod
    def key_values(cls, data: RecordData) -> tuple[str, ...]:
        """The key field values of ``data``, in ``key_fields`` order."""
        values = tuple(str(getattr(data, field)) for field in cls.key_fields)
        for field, value in zip(cls.key_fields, values, strict=True):
            cls._check_key_value(field, value)
        return values

    @classmethod
    def key_pattern(cls, keys: Mapping[str, str] | None = None) -> KeyPattern:
        """Turn ``{field: value}`` into a pattern. Fields left out match any value."""
        keys = dict(keys or {})
        unknown = set(keys) - set(cls.key_fields)
        if unknown:
            raise InvalidDataError(
                f"{cls.name}: {sorted(unknown)} are not key fields; key fields are "
                f"{list(cls.key_fields)}"
            )
        pattern: list[str | None] = []
        for field in cls.key_fields:
            value = keys.get(field)
            if value is not None:
                value = str(value)
                cls._check_key_value(field, value)
            pattern.append(value)
        return tuple(pattern)

    @classmethod
    def keys_dict(cls, values: tuple[str, ...]) -> dict[str, str]:
        return dict(zip(cls.key_fields, values, strict=True))

    @classmethod
    def matches(cls, pattern: KeyPattern, data: RecordData) -> bool:
        return all(
            expected is None or expected == actual
            for expected, actual in zip(pattern, cls.key_values(data), strict=True)
        )

    @classmethod
    def _check_key_value(cls, field: str, value: str) -> None:
        if not value:
            raise InvalidDataError(f"{cls.name}: key field {field!r} must not be empty")
        if len(value) > cls.max_key_length:
            raise InvalidDataError(
                f"{cls.name}: key field {field!r} is longer than {cls.max_key_length} characters"
            )

    # ------------------------------------------------------------------ hooks (override these)
    #
    # All hooks except on_committed run inside the unit of work. Raise
    # RejectedError (or InvalidDataError) to refuse the change; any exception
    # rolls back everything in the unit.

    async def validate(self, data: DataT, ctx: HookContext, current: Record[DataT] | None) -> DataT:
        """Check and normalise data before a create (``current`` is None) or an update.

        Return the data to store, which may be a modified copy. Runs before the
        ``before_*`` hook. Not called when an update changes only the status.
        """
        return data

    async def before_create(self, data: DataT, ctx: HookContext) -> None:
        """Called after ``validate``, before the record is stored."""

    async def after_create(self, record: Record[DataT], ctx: HookContext) -> None:
        """Called after the record is stored, still inside the transaction.

        Use ``ctx`` to write related records atomically with this one.
        """

    async def before_update(self, current: Record[DataT], data: DataT, ctx: HookContext) -> None:
        """Called after ``validate``, before the new version is stored."""

    async def after_update(
        self, previous: Record[DataT], record: Record[DataT], ctx: HookContext
    ) -> None:
        """Called after the new version is stored, still inside the transaction."""

    async def before_delete(self, current: Record[DataT], ctx: HookContext) -> None:
        """Called before the record is marked deleted."""

    async def after_delete(
        self, previous: Record[DataT], record: Record[DataT], ctx: HookContext
    ) -> None:
        """Called after the record is marked deleted, still inside the transaction."""

    async def on_committed(self, event: ChangeEvent[DataT]) -> None:
        """Called once per change event after the transaction commits.

        For side effects outside the database (notifications, metrics). The
        change is already committed, so exceptions here are logged, not raised.
        The event reaches subscribers separately, through the outbox relay
        (possibly in another service instance), and may not have been published
        yet when this runs.
        """

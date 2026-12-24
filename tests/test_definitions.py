"""Record type declarations are checked when the class is defined."""

from __future__ import annotations

from enum import StrEnum

import pytest
from pydantic import BaseModel

from recordhub import DefinitionError, RecordData, RecordType, operation
from recordhub.transport import encode_segment
from tests.record_types import ItemData, ItemType


class Region(StrEnum):
    NORTH = "north"


class Data(RecordData):
    label: str
    region: Region
    count: int
    maybe: str | None = None


class P(BaseModel):
    x: int


def test_valid_definition_with_enum_key() -> None:
    class Ok(RecordType[Data]):
        name = "ok_type"
        table = "ok_types"
        data_model = Data
        key_fields = ("label", "region")

    assert Ok.key_pattern({"region": Region.NORTH}) == (None, "north")
    assert Ok.key_values(Data(label="a", region=Region.NORTH, count=1)) == ("a", "north")


@pytest.mark.parametrize(
    ("attrs", "message"),
    [
        ({"table": "t"}, "missing class attribute 'name'"),
        ({"name": "Bad-Name", "table": "t"}, "lowercase identifier"),
        ({"name": "n", "table": "x" * 49}, "lowercase identifier"),
        ({"name": "n", "table": "t", "key_fields": ("nope",)}, "not a field"),
        ({"name": "n", "table": "t", "key_fields": ("count",)}, "must be annotated as str"),
        ({"name": "n", "table": "t", "key_fields": ("maybe",)}, "must be annotated as str"),
        ({"name": "n", "table": "t", "key_fields": "label"}, "tuple of field names"),
        ({"name": "n", "table": "t", "key_fields": ("label", "label")}, "duplicates"),
        ({"name": "n", "table": "t", "statuses": frozenset({"active"})}, "must include"),
        (
            {"name": "n", "table": "t", "editable_statuses": frozenset({"deleted"})},
            "cannot include 'deleted'",
        ),
    ],
)
def test_invalid_definitions(attrs: dict[str, object], message: str) -> None:
    namespace = {"data_model": Data, **attrs}
    with pytest.raises(DefinitionError, match=message):
        type("Bad", (RecordType,), namespace)


def test_abstract_base_skips_checks_and_shares_operations() -> None:
    class Base(RecordType[Data], abstract=True):
        @operation(params=P)
        async def ping(self, params: P, ctx: object) -> int:
            return params.x

    class Concrete(Base):
        name = "concrete"
        table = "concretes"
        data_model = Data

    assert set(Concrete.operations) == {"ping"}


def test_operation_cannot_shadow_builtin() -> None:
    with pytest.raises(DefinitionError, match="built-in"):

        class Bad(RecordType[Data]):
            name = "bad"
            table = "bads"
            data_model = Data

            @operation("update", params=P)
            async def mine(self, params: P, ctx: object) -> None: ...


def test_operation_must_be_async() -> None:
    with pytest.raises(DefinitionError, match="async"):
        operation(params=P)(lambda self, params, ctx: None)  # type: ignore[type-var]


def test_key_pattern_rejects_unknown_and_empty() -> None:
    with pytest.raises(Exception, match="not key fields"):
        ItemType.key_pattern({"quantity": "1"})
    with pytest.raises(Exception, match="must not be empty"):
        ItemType.key_values(ItemData(owner="", category="c", quantity=1))


def test_segment_encoding_is_safe_and_injective() -> None:
    assert encode_segment("plain_value-1") == "plain_value-1"
    encoded = encode_segment("a.b *>#%ü")
    assert not set(encoded) & set(".*># ")
    assert encode_segment("a.b") != encode_segment("a%2Eb")


def test_storage_unavailable_error_is_public() -> None:
    import recordhub
    from recordhub import RecordHubError, StorageUnavailableError, TransportError
    from recordhub.errors import error_from_code

    assert "StorageUnavailableError" in recordhub.__all__
    assert StorageUnavailableError.code == "storage_unavailable"
    assert issubclass(StorageUnavailableError, RecordHubError)
    assert not issubclass(StorageUnavailableError, TransportError)
    assert isinstance(error_from_code("storage_unavailable", "m"), StorageUnavailableError)


def test_new_errors_are_public() -> None:
    import recordhub
    from recordhub import (
        IdempotencyKeyReusedError,
        InvalidDataError,
        MessageTooLargeError,
        RecordHubError,
        RequestInProgressError,
        TransportError,
    )
    from recordhub.errors import error_from_code

    expected = {
        RequestInProgressError: ("in_progress", RecordHubError),
        IdempotencyKeyReusedError: ("idempotency_key_reused", InvalidDataError),
        MessageTooLargeError: ("message_too_large", TransportError),
    }
    for cls, (code, base) in expected.items():
        assert cls.__name__ in recordhub.__all__
        assert cls.code == code
        assert issubclass(cls, base)
        assert type(error_from_code(code, "m")) is cls
    assert not issubclass(RequestInProgressError, TransportError)


def test_url_helpers_are_public() -> None:
    import recordhub
    from recordhub.storage import storage_from_url
    from recordhub.transport import transport_from_url

    assert recordhub.storage_from_url is storage_from_url
    assert recordhub.transport_from_url is transport_from_url
    assert {"storage_from_url", "transport_from_url"} <= set(recordhub.__all__)

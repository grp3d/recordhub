"""Key values for ``RecordClient.watch()`` given as a mapping, as keywords, or both."""

from __future__ import annotations

import pytest

from recordhub import ChangeType, InvalidDataError
from tests.conftest import Hub
from tests.record_types import ItemData


def item(owner: str = "o1", category: str = "c1") -> ItemData:
    return ItemData(owner=owner, category=category, quantity=1)


async def test_mapping_works_like_keywords(hub: Hub) -> None:
    writer = await hub.client()
    reader = await hub.client(actor=None)
    existing = await writer.create(item())
    await writer.create(item(owner="other"))
    keys: dict[str, str] = {"owner": "o1"}

    async with reader.watch(keys) as by_mapping, reader.watch(owner="o1") as by_keyword:
        assert by_mapping.records == by_keyword.records == {existing.id: existing}
        created = await writer.create(item(category="c2"))
        await writer.create(item(owner="other", category="c2"))  # not watched
        for feed in (by_mapping, by_keyword):
            event = await feed.next(timeout=5)
            assert (event.change, event.record.id) == (ChangeType.CREATED, created.id)


async def test_mapping_and_keywords_merge(hub: Hub) -> None:
    writer = await hub.client()
    reader = await hub.client(actor=None)
    wanted = await writer.create(item(category="c1"))
    await writer.create(item(category="c2"))

    async with reader.watch({"owner": "o1"}, category="c1") as feed:
        assert list(feed.records) == [wanted.id]


async def test_mapping_with_include_deleted(hub: Hub) -> None:
    writer = await hub.client()
    reader = await hub.client(actor=None)
    record = await writer.create(item())
    await writer.delete(record.id)

    async with reader.watch({"owner": "o1"}, include_deleted=True) as feed:
        assert list(feed.records) == [record.id]


async def test_a_field_given_twice_is_rejected(hub: Hub) -> None:
    reader = await hub.client(actor=None)
    with pytest.raises(ValueError, match="'owner' given twice"):
        reader.watch({"owner": "o1"}, owner="o2")


async def test_unknown_key_field_in_mapping_is_rejected(hub: Hub) -> None:
    reader = await hub.client(actor=None)
    with pytest.raises(InvalidDataError, match="not key fields"):
        reader.watch({"colour": "red"})

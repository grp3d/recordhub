"""Neutral record types used only by the tests."""

from __future__ import annotations

import asyncio
from uuid import UUID

from pydantic import BaseModel, Field

from recordhub import HookContext, InvalidDataError, Record, RecordData, RecordType, RejectedError
from recordhub import operation as op


class ItemData(RecordData):
    owner: str
    category: str
    quantity: int
    note: str = ""
    tags: list[str] = Field(default_factory=list)


class SplitParams(BaseModel):
    id: UUID
    quantity: int


class ArchiveParams(BaseModel):
    id: UUID


class PadItem(BaseModel):
    id: UUID
    size: int


class PadParams(BaseModel):
    items: list[PadItem]


class TakeParams(BaseModel):
    id: UUID
    quantity: int
    lock: bool = True
    pause: float = 0.0


class ItemType(RecordType[ItemData]):
    name = "item"
    table = "items"
    data_model = ItemData
    key_fields = ("owner", "category")
    statuses = frozenset({"active", "deleted", "archived"})

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.committed: list[str] = []

    async def validate(
        self, data: ItemData, ctx: HookContext, current: Record[ItemData] | None
    ) -> ItemData:
        self.calls.append("validate")
        if data.quantity < 0:
            raise InvalidDataError("quantity cannot be negative")
        return data.model_copy(update={"note": data.note.strip()})

    async def before_create(self, data: ItemData, ctx: HookContext) -> None:
        self.calls.append("before_create")

    async def after_create(self, record: Record[ItemData], ctx: HookContext) -> None:
        self.calls.append("after_create")
        if record.data.note == "fail after create":
            raise RejectedError("refused by after_create")

    async def before_update(
        self, current: Record[ItemData], data: ItemData, ctx: HookContext
    ) -> None:
        self.calls.append("before_update")

    async def after_update(
        self, previous: Record[ItemData], record: Record[ItemData], ctx: HookContext
    ) -> None:
        self.calls.append("after_update")

    async def before_delete(self, current: Record[ItemData], ctx: HookContext) -> None:
        self.calls.append("before_delete")
        if current.data.note == "keep":
            raise RejectedError("this item is kept")

    async def after_delete(
        self, previous: Record[ItemData], record: Record[ItemData], ctx: HookContext
    ) -> None:
        self.calls.append("after_delete")

    async def on_committed(self, event: object) -> None:
        self.committed.append(getattr(event, "change", "?"))

    @op(params=SplitParams, result=list[Record[ItemData]])
    async def split(self, params: SplitParams, ctx: HookContext) -> list[Record[ItemData]]:
        """Move ``quantity`` out of an item into a new item with the same keys."""
        current = await ctx.get(self, params.id)
        if not 0 < params.quantity < current.data.quantity:
            raise RejectedError("split quantity must be between 0 and the item's quantity")
        remaining = current.data.model_copy(
            update={"quantity": current.data.quantity - params.quantity}
        )
        updated = await ctx.update(self, params.id, remaining, expected_version=current.version)
        new = await ctx.create(self, current.data.model_copy(update={"quantity": params.quantity}))
        if params.quantity == 13:
            raise RejectedError("unlucky split")  # proves both writes roll back together
        return [updated, new]

    @op(params=TakeParams, result=Record[ItemData])
    async def take(self, params: TakeParams, ctx: HookContext) -> Record[ItemData]:
        """Record taking ``quantity`` from an item without changing the item.

        Earlier takes are ``movable`` records owned by the item's id; their total
        may not exceed the item's quantity. The decision depends on a record this
        operation only reads, so it locks it (unless ``lock`` is false, to show the
        race); ``pause`` widens the window between the check and the write.
        """
        item = await ctx.get(self, params.id, lock=params.lock)
        taken = sum(r.data.quantity for r in await ctx.query("movable", {"owner": str(params.id)}))
        if taken + params.quantity > item.data.quantity:
            raise RejectedError(f"only {item.data.quantity - taken} left")
        if params.pause:
            await asyncio.sleep(params.pause)
        return await ctx.create(
            "movable",
            ItemData(owner=str(params.id), category=item.data.category, quantity=params.quantity),
        )

    @op(params=ArchiveParams, result=Record[ItemData])
    async def archive(self, params: ArchiveParams, ctx: HookContext) -> Record[ItemData]:
        return await ctx.update(self, params.id, status="archived")

    @op(params=PadParams, result=list[Record[ItemData]])
    async def pad(self, params: PadParams, ctx: HookContext) -> list[Record[ItemData]]:
        """Set each item's note to ``size`` characters: a small request, a large record."""
        updated = []
        for item in params.items:
            current = await ctx.get(self, item.id)
            data = current.data.model_copy(update={"note": "x" * item.size})
            updated.append(await ctx.update(self, item.id, data, expected_version=current.version))
        return updated


class MovableType(RecordType[ItemData]):
    """Same fields, but key values may change on update."""

    name = "movable"
    table = "movables"
    data_model = ItemData
    key_fields = ("owner",)
    key_fields_mutable = True

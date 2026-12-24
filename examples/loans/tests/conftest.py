"""A loans service on every storage and hub combination the library tests use.

The record types are imported inside the fixture, so this file only needs them
when a test runs.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from recordhub import Record, RecordClient, RecordHubService
from recordhub.transport import Transport
from tests.conftest import POSTGRES_URL, _backend_params, _make_storage, _transport_factory

TODAY = date(2027, 1, 15)


class Clock:
    """A settable "today" for the service's rules."""

    def __init__(self, today: date = TODAY) -> None:
        self.today = today

    def __call__(self) -> date:
        return self.today


@dataclass
class Loans:
    service: RecordHubService
    new_transport: Callable[[], Transport]
    prefix: str
    clock: Clock
    _transports: list[Transport] = field(default_factory=list)

    async def transport(self) -> Transport:
        transport = self.new_transport()
        await transport.connect()
        self._transports.append(transport)
        return transport

    async def loans(self, actor: str = "tester") -> RecordClient[Any]:
        from examples.loans.records import LoanType

        return RecordClient(await self.transport(), LoanType, actor=actor, prefix=self.prefix)

    async def payments(self, actor: str = "tester") -> RecordClient[Any]:
        from examples.loans.records import PaymentType

        return RecordClient(await self.transport(), PaymentType, actor=actor, prefix=self.prefix)

    async def new_loan(self, **changes: Any) -> Record[Any]:
        """Create a loan with sensible terms (monthly, 1000.00, Jan 2027 to Jan 2028)."""
        client = await self.loans()
        return await client.create(loan_terms(**changes))

    async def pay(
        self,
        loan_id: Any,
        principal: str,
        interest: str = "0",
        *,
        paid: date | None = None,
        key: str | None = None,
    ) -> Record[Any]:
        client = await self.payments()
        amount = Decimal(principal) + Decimal(interest)
        payment: Record[Any] = await client.call(
            "record_payment",
            {
                "loan_id": loan_id,
                "amount": amount,
                "principal_portion": Decimal(principal),
                "interest_portion": Decimal(interest),
                "paid_date": paid or self.clock.today,
            },
            idempotency_key=key,
        )
        return payment

    async def summary(self, loan_id: Any) -> Any:
        [summary] = await (await self.loans()).call("summaries", {"id": loan_id})
        return summary


def loan_terms(**changes: Any) -> dict[str, Any]:
    terms: dict[str, Any] = {
        "lender_id": "L1",
        "borrower_id": "B1",
        "principal": Decimal("1000.00"),
        "interest_rate": Decimal("0.08"),
        "payment_frequency": "monthly",
        "start_date": date(2027, 1, 1),
        "first_due_date": date(2027, 2, 1),
        "maturity_date": date(2028, 1, 1),
    }
    terms.update(changes)
    return terms


async def start_loans(storage_kind: str, transport_kind: str, clock: Clock) -> tuple[Loans, str]:
    from examples.loans.records import LoanType, PaymentType

    suffix = uuid.uuid4().hex[:10]
    schema = f"recordhub_test_{suffix}"
    storage = await _make_storage(storage_kind, schema)
    new_transport = _transport_factory(transport_kind)
    service = RecordHubService(
        storage=storage,
        transport=new_transport(),
        record_types=[LoanType(today=clock), PaymentType(today=clock)],
        prefix=f"loans{suffix}",
    )
    await service.start()
    return Loans(service, new_transport, f"loans{suffix}", clock), schema


async def stop_loans(loans: Loans, storage_kind: str, schema: str) -> None:
    for transport in loans._transports:
        await transport.close()
    await loans.service.stop()
    if storage_kind == "postgres":
        assert POSTGRES_URL
        from tests.test_urls import _drop_schema

        await _drop_schema(schema)


@pytest.fixture(params=_backend_params())
async def loans(request: pytest.FixtureRequest) -> AsyncIterator[Loans]:
    storage_kind, transport_kind = request.param
    hub, schema = await start_loans(storage_kind, transport_kind, Clock())
    try:
        yield hub
    finally:
        await stop_loans(hub, storage_kind, schema)

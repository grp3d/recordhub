"""Loans: creation rules, lists, derived figures, lifecycle."""

from __future__ import annotations

import asyncio
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from examples.loans.tests.conftest import Loans, loan_terms
from recordhub import ChangeType, InvalidDataError, NotFoundError, RecordHubError, RejectedError

# --------------------------------------------------------------------------- creating


async def test_create(loans: Loans) -> None:
    client = await loans.loans()
    async with client.watch(lender_id="L1") as feed:
        loan = await loans.new_loan()
        event = await feed.next(5)
    assert loan.status == "active" and loan.version == 1
    assert loan.data.principal == Decimal("1000.00")
    assert (event.change, event.record.id, event.record.operation) == (
        ChangeType.CREATED,
        loan.id,
        "create",
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"principal": Decimal("0")},
        {"principal": Decimal("-5")},
        {"principal": Decimal("100.001")},
        {"interest_rate": Decimal("-0.01")},
        {"interest_rate": Decimal("0.0812345")},
        {"start_date": date(2027, 2, 2)},  # after the first due date
        {"first_due_date": date(2028, 2, 1)},  # after maturity
        {"lender_id": ""},
        {"parent_loan_id": "00000000-0000-0000-0000-000000000001"},
    ],
)
async def test_invalid_terms_are_rejected(loans: Loans, changes: dict[str, Any]) -> None:
    client = await loans.loans()
    with pytest.raises(InvalidDataError):
        await client.create(loan_terms(**changes))
    assert await client.query() == []


async def test_loans_cant_be_edited(loans: Loans) -> None:
    loan = await loans.new_loan()
    client = await loans.loans()
    with pytest.raises(RejectedError):
        await client.update(loan, loan_terms(principal=Decimal("2000.00")))


# --------------------------------------------------------------------------- reading


async def test_summaries_filter_by_lender_and_borrower(loans: Loans) -> None:
    a = await loans.new_loan(lender_id="L1", borrower_id="B1")
    b = await loans.new_loan(lender_id="L1", borrower_id="B2")
    c = await loans.new_loan(lender_id="L2", borrower_id="B1")
    client = await loans.loans()

    async def ids(**params: Any) -> set[Any]:
        return {s.loan.id for s in await client.call("summaries", params)}

    assert await ids() == {a.id, b.id, c.id}
    assert await ids(lender_id="L1") == {a.id, b.id}
    assert await ids(borrower_id="B1") == {a.id, c.id}
    assert await ids(lender_id="L1", borrower_id="B2") == {b.id}
    assert await ids(id=c.id) == {c.id}
    with pytest.raises(InvalidDataError):
        await client.call("summaries", {"id": a.id, "lender_id": "L1"})


async def test_summary_shows_derived_balance_and_next_due(loans: Loans) -> None:
    loan = await loans.new_loan()
    await loans.pay(loan.id, "250.00", "50.00")
    await loans.pay(loan.id, "100.00")
    summary = await loans.summary(loan.id)
    assert summary.balance == Decimal("650.00")
    assert summary.next_due_date == date(2027, 4, 1)
    assert summary.payments_made == 2
    assert summary.loan.version == 1  # payments never write the loan


# --------------------------------------------------------------------------- closing


async def test_close_a_paid_off_loan(loans: Loans) -> None:
    """Closing is allowed before maturity once the balance is 0."""
    loan = await loans.new_loan()
    await loans.pay(loan.id, "1000.00")
    client = await loans.loans()
    async with client.watch(lender_id="L1") as feed:
        closed = await client.call("close", {"id": loan.id})
        event = await feed.next(5)
    assert closed.status == "closed"
    assert (event.change, event.record.operation) == (ChangeType.UPDATED, "close")


async def test_close_with_money_owing_is_rejected(loans: Loans) -> None:
    loan = await loans.new_loan()
    await loans.pay(loan.id, "999.99")
    client = await loans.loans()
    with pytest.raises(RejectedError, match=r"0\.01"):
        await client.call("close", {"id": loan.id})
    await _unchanged(client, loan)


# --------------------------------------------------------------------------- rolling over


async def _matured_loan(loans: Loans, owing: str = "800.00") -> Any:
    loan = await loans.new_loan(
        start_date=date(2026, 1, 1), first_due_date=date(2026, 2, 1), maturity_date=date(2027, 1, 1)
    )
    paid = Decimal("1000.00") - Decimal(owing)
    if paid:
        await loans.pay(loan.id, str(paid), paid=date(2026, 6, 1))
    return loan


async def test_roll_over(loans: Loans) -> None:
    loan = await _matured_loan(loans)
    client = await loans.loans()
    async with client.watch(lender_id="L1") as feed:
        result = await client.call("roll_over", {"id": loan.id})
        events = [await feed.next(5), await feed.next(5)]
    assert result.old.status == "rolled_over"
    new = result.new
    assert new.status == "active"
    assert new.data.principal == Decimal("800.00")
    assert new.data.parent_loan_id == loan.id
    assert (new.data.lender_id, new.data.borrower_id) == ("L1", "B1")
    assert new.data.interest_rate == loan.data.interest_rate
    assert new.data.start_date == date(2027, 1, 15)
    assert new.data.maturity_date == date(2028, 1, 15)
    assert new.data.first_due_date == date(2027, 2, 15)
    assert {(e.change, e.record.operation) for e in events} == {
        (ChangeType.UPDATED, "roll_over"),
        (ChangeType.CREATED, "roll_over"),
    }


@pytest.mark.parametrize("case", ["before maturity", "paid off", "closed"])
async def test_roll_over_is_rejected(loans: Loans, case: str) -> None:
    client = await loans.loans()
    if case == "before maturity":
        loan = await loans.new_loan()
    else:
        loan = await _matured_loan(loans, owing="0")
        if case == "closed":
            await client.call("close", {"id": loan.id})
    before = await client.get(loan.id)
    with pytest.raises(RejectedError):
        await client.call("roll_over", {"id": loan.id})
    await _unchanged(client, before)
    assert len(await client.query()) == 1  # no new loan


async def test_concurrent_rollovers_one_wins(loans: Loans) -> None:
    loan = await _matured_loan(loans)
    client = await loans.loans()
    results = await asyncio.gather(
        client.call("roll_over", {"id": loan.id}),
        client.call("roll_over", {"id": loan.id}),
        return_exceptions=True,
    )
    assert sum(not isinstance(r, BaseException) for r in results) == 1
    assert all(isinstance(r, RejectedError) for r in results if isinstance(r, BaseException))


# --------------------------------------------------------------------------- deleting


async def test_delete_a_loan_without_payments(loans: Loans) -> None:
    loan = await loans.new_loan()
    client = await loans.loans()
    await client.delete(loan)
    assert await client.call("summaries", {}) == []
    assert await client.query() == []
    assert [v.status for v in await client.history(loan.id)] == ["active", "deleted"]


async def test_delete_with_payments_is_rejected(loans: Loans) -> None:
    loan = await loans.new_loan()
    await loans.pay(loan.id, "10.00")
    client = await loans.loans()
    with pytest.raises(RejectedError):
        await client.delete(loan.id)
    await _unchanged(client, loan)


async def test_delete_closed_loan_is_rejected(loans: Loans) -> None:
    loan = await loans.new_loan(principal=Decimal("10.00"))
    await loans.pay(loan.id, "10.00")
    client = await loans.loans()
    closed = await client.call("close", {"id": loan.id})
    with pytest.raises(RejectedError):
        await client.delete(loan.id)
    await _unchanged(client, closed)


# --------------------------------------------------------------------------- finished loans


@pytest.mark.parametrize("finish", ["close", "roll_over"])
async def test_finished_loans_never_change(loans: Loans, finish: str) -> None:
    client = await loans.loans()
    if finish == "close":
        loan = await loans.new_loan(principal=Decimal("10.00"))
        first = await loans.pay(loan.id, "10.00")
        await client.call("close", {"id": loan.id})
    else:
        loan = await _matured_loan(loans)
        [first] = await (await loans.payments()).query(loan_id=str(loan.id))
        await client.call("roll_over", {"id": loan.id})
    payments = await loans.payments()
    finished = await client.get(loan.id)
    loan_count = len(await client.query(include_deleted=True))
    payment_count = len(await payments.query(loan_id=str(loan.id)))
    attempts: list[Any] = [
        loans.pay(loan.id, "1.00"),
        payments.call(
            "correct_payment",
            {
                "payment_id": first.id,
                "amount": Decimal("-1.00"),
                "principal_portion": Decimal("-1.00"),
                "interest_portion": Decimal("0"),
            },
        ),
        client.call("close", {"id": loan.id}),
        client.call("roll_over", {"id": loan.id}),
    ]
    for attempt in attempts:
        with pytest.raises(RecordHubError):
            await attempt
    await _unchanged(client, finished)
    assert len(await client.query(include_deleted=True)) == loan_count
    assert len(await payments.query(loan_id=str(loan.id))) == payment_count


async def _unchanged(client: Any, loan: Any) -> Any:
    """Check the loan is still as given (same status and version); return it."""
    current = await client.get(loan.id)
    assert (current.status, current.version) == (loan.status, loan.version)
    return current


async def test_unknown_loan(loans: Loans) -> None:
    client = await loans.loans()
    with pytest.raises(NotFoundError):
        await client.call("close", {"id": "00000000-0000-0000-0000-000000000009"})

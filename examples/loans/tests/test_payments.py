"""Payments and corrections: append-only, derived figures, rejections."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from examples.loans.tests.conftest import Loans
from recordhub import ChangeType, InvalidDataError, RecordHubError, RejectedError


async def test_record_payment(loans: Loans) -> None:
    loan = await loans.new_loan()
    client = await loans.payments()
    async with client.watch(loan_id=str(loan.id)) as feed:
        payment = await loans.pay(loan.id, "250.00", "50.00")
        event = await feed.next(5)
    data = payment.data
    assert (data.lender_id, data.borrower_id, data.loan_id) == ("L1", "B1", str(loan.id))
    assert data.amount == Decimal("300.00")
    assert data.balance_after == Decimal("750.00")
    assert data.next_due_after == date(2027, 3, 1)
    assert (event.change, event.record.operation) == (ChangeType.CREATED, "record_payment")
    assert event.record.data.balance_after == Decimal("750.00")
    assert (await (await loans.loans()).get(loan.id)).version == 1


async def test_payments_followed_by_lender(loans: Loans) -> None:
    a = await loans.new_loan(lender_id="L1")
    b = await loans.new_loan(lender_id="L2")
    await loans.pay(a.id, "1.00")
    await loans.pay(b.id, "2.00")
    mine = await (await loans.payments()).query(lender_id="L2")
    assert [p.data.amount for p in mine] == [Decimal("2.00")]


def _payment(**changes: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "amount": Decimal("100.00"),
        "principal_portion": Decimal("100.00"),
        "interest_portion": Decimal("0"),
        "paid_date": date(2027, 1, 10),
    }
    values.update(changes)
    return values


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"amount": Decimal("0"), "principal_portion": Decimal("0")}, InvalidDataError),
        (
            {"amount": Decimal("-5"), "principal_portion": Decimal("-5")},
            InvalidDataError,
        ),
        (
            {
                "amount": Decimal("10"),
                "principal_portion": Decimal("20"),
                "interest_portion": Decimal("-10"),
            },
            InvalidDataError,
        ),
        ({"interest_portion": Decimal("1.00")}, InvalidDataError),  # doesn't add up
        (
            {"amount": Decimal("100.001"), "principal_portion": Decimal("100.001")},
            InvalidDataError,
        ),
        ({"paid_date": date(2027, 1, 16)}, InvalidDataError),  # after today
        ({"paid_date": date(2026, 12, 31)}, InvalidDataError),  # before the start
        (
            {"amount": Decimal("1000.01"), "principal_portion": Decimal("1000.01")},
            RejectedError,
        ),  # overpayment
    ],
)
async def test_invalid_payments_are_rejected(
    loans: Loans, changes: dict[str, Any], error: type[Exception]
) -> None:
    loan = await loans.new_loan()
    client = await loans.payments()
    with pytest.raises(error):
        await client.call("record_payment", {"loan_id": loan.id, **_payment(**changes)})
    assert await client.query(loan_id=str(loan.id)) == []


async def test_paying_exactly_the_balance_leaves_the_loan_active(loans: Loans) -> None:
    loan = await loans.new_loan()
    payment = await loans.pay(loan.id, "1000.00")
    assert payment.data.balance_after == Decimal("0.00")
    summary = await loans.summary(loan.id)
    assert (summary.loan.status, summary.balance) == ("active", Decimal("0.00"))


async def test_payment_at_maturity_keeps_next_due_at_maturity(loans: Loans) -> None:
    loan = await loans.new_loan(
        start_date=date(2026, 1, 1),
        first_due_date=date(2026, 12, 1),
        maturity_date=date(2027, 1, 1),
    )
    first = await loans.pay(loan.id, "10.00", paid=date(2026, 12, 1))
    assert first.data.next_due_after == date(2027, 1, 1)
    later = await loans.pay(loan.id, "10.00")  # today, after maturity
    assert later.data.next_due_after == date(2027, 1, 1)


async def test_retried_payment_is_recorded_once(loans: Loans) -> None:
    loan = await loans.new_loan()
    first = await loans.pay(loan.id, "100.00", key="ref-1")
    again = await loans.pay(loan.id, "100.00", key="ref-1")
    assert again.id == first.id
    assert len(await (await loans.payments()).query(loan_id=str(loan.id))) == 1


async def test_clients_cant_write_payments_directly(loans: Loans) -> None:
    loan = await loans.new_loan()
    payment = await loans.pay(loan.id, "10.00")
    client = await loans.payments()
    data = payment.data.model_dump()
    with pytest.raises(RejectedError):
        await client.create(data)
    with pytest.raises(RejectedError):
        await client.update(payment, data)
    with pytest.raises(RejectedError):
        await client.delete(payment)


# --------------------------------------------------------------------------- corrections


async def _correct(
    loans: Loans, payment_id: Any, principal: str, interest: str = "0", **kw: Any
) -> Any:
    client = await loans.payments()
    amount = Decimal(principal) + Decimal(interest)
    return await client.call(
        "correct_payment",
        {
            "payment_id": payment_id,
            "amount": amount,
            "principal_portion": Decimal(principal),
            "interest_portion": Decimal(interest),
            **kw,
        },
    )


async def test_correction_restores_the_balance(loans: Loans) -> None:
    loan = await loans.new_loan()
    original = await loans.pay(loan.id, "250.00", "50.00")
    correction = await _correct(loans, original.id, "-50.00", "-10.00")
    assert correction.data.corrects_payment_id == original.id
    assert correction.data.amount == Decimal("-60.00")
    assert correction.data.paid_date == loans.clock.today
    assert correction.data.balance_after == Decimal("800.00")
    assert correction.data.next_due_after == date(2027, 3, 1)  # corrections don't move it
    client = await loans.payments()
    assert (await client.get(original.id)).version == 1
    assert correction.operation == "correct_payment"


async def test_corrections_cant_exceed_the_original(loans: Loans) -> None:
    loan = await loans.new_loan()
    original = await loans.pay(loan.id, "100.00", "20.00")
    await _correct(loans, original.id, "-60.00")
    with pytest.raises(RejectedError):
        await _correct(loans, original.id, "-50.00")  # 110 > 100
    with pytest.raises(RejectedError):
        await _correct(loans, original.id, "0", "-30.00")  # 30 > 20
    await _correct(loans, original.id, "-40.00", "-20.00")  # exactly the rest


@pytest.mark.parametrize("case", ["a correction", "positive", "not adding up", "post-dated"])
async def test_invalid_corrections_are_rejected(loans: Loans, case: str) -> None:
    """A correction names only the payment, so it always belongs to that payment's loan."""
    loan = await loans.new_loan()
    original = await loans.pay(loan.id, "100.00")
    target = original.id
    principal, kw = "-10.00", dict[str, Any]()
    if case == "a correction":
        target = (await _correct(loans, original.id, "-1.00")).id
    elif case == "positive":
        principal = "10.00"
    elif case == "post-dated":
        kw = {"paid_date": date(2027, 2, 1)}
    if case == "not adding up":
        client = await loans.payments()
        with pytest.raises(InvalidDataError):
            await client.call(
                "correct_payment",
                {
                    "payment_id": target,
                    "amount": Decimal("-5"),
                    "principal_portion": Decimal("-10"),
                    "interest_portion": Decimal("0"),
                },
            )
        return
    with pytest.raises(RecordHubError):
        await _correct(loans, target, principal, **kw)


async def test_retried_correction_is_recorded_once(loans: Loans) -> None:
    loan = await loans.new_loan()
    original = await loans.pay(loan.id, "100.00")
    client = await loans.payments()
    params = {
        "payment_id": original.id,
        "amount": Decimal("-10.00"),
        "principal_portion": Decimal("-10.00"),
        "interest_portion": Decimal("0"),
    }
    first = await client.call("correct_payment", params, idempotency_key="fix-1")
    again = await client.call("correct_payment", params, idempotency_key="fix-1")
    assert again.id == first.id

"""Concurrent requests on one loan never break its money rules."""

from __future__ import annotations

import asyncio
from datetime import date
from decimal import Decimal

from examples.loans.tests.conftest import Loans
from recordhub import RejectedError


async def test_concurrent_payments_never_overpay(loans: Loans) -> None:
    loan = await loans.new_loan()
    results = await asyncio.gather(
        *(loans.pay(loan.id, "300.00") for _ in range(6)), return_exceptions=True
    )
    accepted = [r for r in results if not isinstance(r, BaseException)]
    assert len(accepted) == 3  # 3 x 300 = 900 <= 1000; a fourth would overpay
    assert all(isinstance(r, RejectedError) for r in results if isinstance(r, BaseException))
    assert (await loans.summary(loan.id)).balance == Decimal("100.00")


async def test_close_racing_a_correction_never_leaves_money_owing(loans: Loans) -> None:
    """Close locks the loan before it derives the balance."""
    loan = await loans.new_loan()
    payment = await loans.pay(loan.id, "1000.00")
    loan_client = await loans.loans()
    payment_client = await loans.payments()
    await asyncio.gather(
        loan_client.call("close", {"id": loan.id}),
        payment_client.call(
            "correct_payment",
            {
                "payment_id": payment.id,
                "amount": Decimal("-1.00"),
                "principal_portion": Decimal("-1.00"),
                "interest_portion": Decimal("0"),
            },
        ),
        return_exceptions=True,
    )
    summary = await loans.summary(loan.id)
    assert not (summary.loan.status == "closed" and summary.balance != 0)


async def test_rollover_racing_a_payment_uses_the_balance_after_it(loans: Loans) -> None:
    loan = await loans.new_loan(
        start_date=date(2026, 1, 1), first_due_date=date(2026, 2, 1), maturity_date=date(2027, 1, 1)
    )
    loan_client = await loans.loans()
    results = await asyncio.gather(
        loan_client.call("roll_over", {"id": loan.id}),
        loans.pay(loan.id, "100.00"),
        return_exceptions=True,
    )
    rollover, payment = results
    assert not isinstance(rollover, BaseException)
    expected = Decimal("1000.00") if isinstance(payment, BaseException) else Decimal("900.00")
    assert rollover.new.data.principal == expected

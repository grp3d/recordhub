"""Accounting and notification subscribers, including a restart."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from datetime import date
from decimal import Decimal
from typing import Any

from examples.loans.monitor import run_once
from examples.loans.subscribers import accounting, notifications
from examples.loans.tests.conftest import Loans
from tests.test_feed_recovery import wait_until

Runner = Callable[..., Coroutine[Any, Any, None]]


@asynccontextmanager
async def running(loans: Loans, runner: Runner, **kw: Any) -> AsyncIterator[list[str]]:
    lines: list[str] = []
    ready = asyncio.Event()
    task = asyncio.create_task(
        runner(await loans.transport(), loans.prefix, out=lines.append, ready=ready, **kw)
    )
    await asyncio.wait_for(ready.wait(), 10)
    try:
        yield lines
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def _has(lines: list[str], text: str) -> Callable[[], bool]:
    return lambda: any(text in line for line in lines)


async def test_accounting_ledger(loans: Loans) -> None:
    """One line per change."""
    async with running(loans, accounting.run) as lines:
        loan = await loans.new_loan(
            start_date=date(2026, 1, 1),
            first_due_date=date(2026, 2, 1),
            maturity_date=date(2027, 1, 1),
        )
        payment = await loans.pay(loan.id, "250.00", "50.00")
        client = await loans.payments()
        await client.call(
            "correct_payment",
            {
                "payment_id": payment.id,
                "amount": Decimal("-50.00"),
                "principal_portion": Decimal("-50.00"),
                "interest_portion": Decimal("0"),
            },
        )
        result = await (await loans.loans()).call("roll_over", {"id": loan.id})
        spare = await loans.new_loan(principal=Decimal("5.00"))
        await (await loans.loans()).delete(spare.id)
        await wait_until(_has(lines, f"LOAN DELETED {spare.id}"))
    body = lines[1:]
    assert lines[0] == "accounting: following 0 loan(s) and 0 payment(s)"
    expected = [
        f"LOAN CREATED {loan.id}: lender L1, borrower B1, principal 1000.00",
        f"PAYMENT {payment.id} on loan {loan.id}: 300.00 (principal 250.00, interest 50.00), "
        "balance 750.00",
        f"of {payment.id} on loan {loan.id}: -50.00 (principal -50.00, interest 0.00), "
        "balance 800.00",
        f"LOAN ROLLED OVER {loan.id}",
        f"LOAN OPENED BY ROLLOVER {result.new.id} from {loan.id}: principal 800.00",
        f"LOAN CREATED {spare.id}",
        f"LOAN DELETED {spare.id}",
    ]
    for text in expected:
        assert any(text in line for line in body), text
    assert len(body) == len(expected)


async def test_accounting_after_a_restart(loans: Loans) -> None:
    """Changes made while stopped are in the state it loads on start."""
    loan = await loans.new_loan()
    async with running(loans, accounting.run) as lines:
        assert lines[0] == "accounting: following 1 loan(s) and 0 payment(s)"
    await loans.pay(loan.id, "10.00")  # while stopped
    async with running(loans, accounting.run) as lines:
        assert lines[0] == "accounting: following 1 loan(s) and 1 payment(s)"
        await loans.pay(loan.id, "20.00")
        await wait_until(_has(lines, "balance 970.00"))


async def test_notifications(loans: Loans) -> None:
    """Payments and monitor alerts, for one lender only."""
    mine = await loans.new_loan(lender_id="L2", borrower_id="B2")
    other = await loans.new_loan(lender_id="L1")
    async with running(loans, notifications.run, lender_id="L2") as lines:
        await loans.pay(other.id, "1.00")
        await loans.pay(mine.id, "100.00")
        await wait_until(_has(lines, "received on loan"))
        await run_once(await loans.loans(), await loans.transport(), loans.prefix, date(2027, 3, 1))
        await wait_until(_has(lines, "has been due"))
        await asyncio.sleep(0.1)
    assert lines[0] == "notifications: following 0 payment(s)"
    assert lines[1:] == [
        f"to L2 and B2: payment of 100.00 received on loan {mine.id}; 900.00 remaining, "
        "next due 2027-03-01",
        f"to B2: a payment on loan {mine.id} has been due since 2027-03-01; 900.00 remaining",
    ]

"""Accounting: one ledger line for every loan and payment change.

It follows all loans and all payments through recordhub feeds. The kind of change
comes from the record's ``operation`` and status. On start it reports what its
feeds loaded; changes made while it was stopped are part of that current state,
not replayed one by one.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from examples.loans.records import LoanType, PaymentType
from recordhub import ChangeEvent, ChangeType, Feed, RecordClient
from recordhub.transport import Transport


def ledger_line(event: ChangeEvent[Any]) -> str | None:
    record = event.record
    data = record.data
    if record.record_type == LoanType.name:
        if event.change == ChangeType.CREATED and data.parent_loan_id is not None:
            return (
                f"LOAN OPENED BY ROLLOVER {record.id} from {data.parent_loan_id}: "
                f"principal {data.principal:.2f}"
            )
        if event.change == ChangeType.CREATED:
            return (
                f"LOAN CREATED {record.id}: lender {data.lender_id}, borrower "
                f"{data.borrower_id}, principal {data.principal:.2f}"
            )
        if event.change == ChangeType.DELETED:
            return f"LOAN DELETED {record.id}"
        if record.status == "closed":
            return f"LOAN CLOSED {record.id}"
        if record.status == "rolled_over":
            return f"LOAN ROLLED OVER {record.id}"
        return None
    if record.operation == "correct_payment":
        kind = f"CORRECTION {record.id} of {data.corrects_payment_id}"
    else:
        kind = f"PAYMENT {record.id}"
    return (
        f"{kind} on loan {data.loan_id}: {data.amount:.2f} (principal "
        f"{data.principal_portion:.2f}, interest {data.interest_portion:.2f}), balance "
        f"{data.balance_after:.2f}"
    )


async def run(
    transport: Transport,
    prefix: str,
    *,
    out: Callable[[str], None] = print,
    ready: asyncio.Event | None = None,
) -> None:
    """Follow every loan and payment until cancelled."""
    loans = RecordClient(transport, LoanType, prefix=prefix)
    payments = RecordClient(transport, PaymentType, prefix=prefix)
    async with loans.watch() as loan_feed, payments.watch() as payment_feed:
        out(
            f"accounting: following {len(loan_feed.records)} loan(s) and "
            f"{len(payment_feed.records)} payment(s)"
        )
        if ready is not None:
            ready.set()
        await asyncio.gather(_follow(loan_feed, out), _follow(payment_feed, out))


async def _follow(feed: Feed[Any], out: Callable[[str], None]) -> None:
    async for event in feed:
        line = ledger_line(event)
        if line is not None:
            out(line)

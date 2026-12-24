"""Notifications: messages to lenders and borrowers about payments and alerts.

It follows payments through a recordhub feed and the monitor's alerts through a
plain hub subscription, optionally for one lender and/or borrower only.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

from examples.loans.monitor import PAYMENT_DUE, alert_pattern
from examples.loans.records import PaymentType
from recordhub import ChangeEvent, RecordClient
from recordhub.transport import Transport


def payment_message(event: ChangeEvent[Any]) -> str:
    data = event.record.data
    to = f"to {data.lender_id} and {data.borrower_id}"
    if data.corrects_payment_id is not None:
        return (
            f"{to}: payment {data.corrects_payment_id} on loan {data.loan_id} was corrected "
            f"by {data.amount:.2f}; {data.balance_after:.2f} remaining"
        )
    return (
        f"{to}: payment of {data.amount:.2f} received on loan {data.loan_id}; "
        f"{data.balance_after:.2f} remaining, next due {data.next_due_after}"
    )


def alert_message(alert: dict[str, Any]) -> str:
    if alert["alert"] == PAYMENT_DUE:
        return (
            f"to {alert['borrower_id']}: a payment on loan {alert['loan_id']} has been due since "
            f"{alert['due_date']}; {alert['balance']} remaining"
        )
    return (
        f"to {alert['lender_id']} and {alert['borrower_id']}: loan {alert['loan_id']} is paid "
        "off and can be closed"
    )


async def run(
    transport: Transport,
    prefix: str,
    *,
    lender_id: str | None = None,
    borrower_id: str | None = None,
    out: Callable[[str], None] = print,
    ready: asyncio.Event | None = None,
) -> None:
    """Report payments and alerts (for one lender/borrower if given) until cancelled."""
    # Only the filters given.
    keys: dict[str, str] = {
        k: v for k, v in (("lender_id", lender_id), ("borrower_id", borrower_id)) if v
    }
    payments = RecordClient(transport, PaymentType, prefix=prefix)

    async def on_alert(payload: bytes) -> None:
        out(alert_message(json.loads(payload)))

    alerts = await transport.subscribe(
        alert_pattern(prefix, lender_id=lender_id, borrower_id=borrower_id), on_alert
    )
    try:
        async with payments.watch(keys) as feed:
            out(f"notifications: following {len(feed.records)} payment(s)")
            if ready is not None:
                ready.set()
            async for event in feed:
                out(payment_message(event))
    finally:
        await alerts.cancel()

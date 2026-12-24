"""The monitor: raises "payment due" and "payoff eligible" alerts on the hub.

It asks the service for every active loan with its derived balance and next due
date (one request), and publishes an alert for each loan that needs one. Alerts are
the application's own messages, not record changes: nothing is written to the
database, each run sends them at most once, and a later run sends them again while
the condition holds, so subscribers should treat repeats as harmless.

Topic: ``(prefix, "alerts", kind, lender_id, borrower_id)``; payload: JSON.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from datetime import date
from typing import Any

from examples.loans.records import LoanSummary, LoanType
from examples.loans.settings import LoansSettings
from recordhub import RecordClient, RecordHubError
from recordhub.transport import Transport

log = logging.getLogger("examples.loans.monitor")

PAYMENT_DUE = "payment_due"
PAYOFF_ELIGIBLE = "payoff_eligible"

Topic = tuple[str, ...]
Pattern = tuple[str | None, ...]


def alert_topic(prefix: str, kind: str, lender_id: str, borrower_id: str) -> Topic:
    return (prefix, "alerts", kind, lender_id, borrower_id)


def alert_pattern(
    prefix: str,
    kind: str | None = None,
    lender_id: str | None = None,
    borrower_id: str | None = None,
) -> Pattern:
    """What to subscribe to; ``None`` matches any value."""
    return (prefix, "alerts", kind, lender_id, borrower_id)


def alert_for(summary: LoanSummary, today: date) -> dict[str, Any] | None:
    """The alert this loan needs today, if any."""
    loan = summary.loan
    if loan.status != "active":
        return None
    alert: dict[str, Any] = {
        "loan_id": str(loan.id),
        "lender_id": loan.data.lender_id,
        "borrower_id": loan.data.borrower_id,
        "checked_on": today.isoformat(),
        "balance": f"{summary.balance:.2f}",
    }
    if summary.balance == 0:
        return {"alert": PAYOFF_ELIGIBLE, **alert}
    if today >= summary.next_due_date:
        return {"alert": PAYMENT_DUE, **alert, "due_date": summary.next_due_date.isoformat()}
    return None


async def run_once(
    loans: RecordClient[Any], transport: Transport, prefix: str, today: date
) -> list[dict[str, Any]]:
    """One check: publish and return the alerts for today."""
    summaries: list[LoanSummary] = await loans.call("summaries", {"active_only": True})
    alerts = [a for a in (alert_for(s, today) for s in summaries) if a is not None]
    for alert in alerts:
        topic = alert_topic(prefix, alert["alert"], alert["lender_id"], alert["borrower_id"])
        await transport.publish(topic, json.dumps(alert).encode())
    return alerts


async def run(
    settings: LoansSettings,
    *,
    once: bool = False,
    today: date | None = None,
    out: Callable[[str], None] = print,
) -> None:
    """Check once, or every ``monitor_interval`` seconds until cancelled.

    ``today`` (from ``--today``) makes every check run as that date, to look ahead in
    a demo; otherwise each check uses the real date. A failed check is logged and the
    next one runs on schedule; with ``once`` the error is raised.
    """
    transport = settings.make_transport()
    await transport.connect()
    try:
        loans = RecordClient(
            transport,
            LoanType,
            actor="monitor",
            prefix=settings.prefix,
            timeout=settings.request_timeout,
        )
        while True:
            checked_on = today or date.today()
            try:
                alerts = await run_once(loans, transport, settings.prefix, checked_on)
                out(f"monitor: {checked_on}: {len(alerts)} alert(s)")
                for alert in alerts:
                    out(f"  {alert['alert']} loan {alert['loan_id']} balance {alert['balance']}")
            except RecordHubError as exc:
                if once:
                    raise
                log.error(
                    "monitor check failed: %s; next check in %ss", exc, settings.monitor_interval
                )
            if once:
                return
            await asyncio.sleep(settings.monitor_interval)
    finally:
        await transport.close()

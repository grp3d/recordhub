"""The monitor: alerts for the right loans, published on the hub, nothing written."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import uuid
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from examples.loans import monitor
from examples.loans.monitor import PAYMENT_DUE, PAYOFF_ELIGIBLE, alert_pattern, run_once
from examples.loans.settings import LoansSettings
from examples.loans.tests.conftest import Loans
from recordhub import RecordHubError
from tests.test_feed_recovery import wait_until


async def _listen(loans: Loans, **filters: Any) -> list[dict[str, Any]]:
    received: list[dict[str, Any]] = []

    async def handler(payload: bytes) -> None:
        received.append(json.loads(payload))

    transport = await loans.transport()
    await transport.subscribe(alert_pattern(loans.prefix, **filters), handler)
    return received


async def _check(loans: Loans, today: date) -> list[dict[str, Any]]:
    return await run_once(await loans.loans(), await loans.transport(), loans.prefix, today)


async def test_alerts(loans: Loans) -> None:
    """Payment due when the due date has come; payoff eligible at balance 0; nothing else."""
    overdue = await loans.new_loan(lender_id="L1")  # first due 2027-02-01
    paid_off = await loans.new_loan(lender_id="L2", principal=Decimal("10.00"))
    await loans.pay(paid_off.id, "10.00")
    closed = await loans.new_loan(lender_id="L3", principal=Decimal("10.00"))
    await loans.pay(closed.id, "10.00")
    await (await loans.loans()).call("close", {"id": closed.id})
    deleted = await loans.new_loan(lender_id="L4")
    await (await loans.loans()).delete(deleted.id)
    later = await loans.new_loan(lender_id="L5", first_due_date=date(2027, 6, 1))

    received = await _listen(loans)
    sent = await _check(loans, date(2027, 2, 1))
    assert {(a["alert"], a["loan_id"]) for a in sent} == {
        (PAYMENT_DUE, str(overdue.id)),
        (PAYOFF_ELIGIBLE, str(paid_off.id)),
    }
    await wait_until(lambda: len(received) == 2)
    due = next(a for a in received if a["alert"] == PAYMENT_DUE)
    assert due == {
        "alert": PAYMENT_DUE,
        "loan_id": str(overdue.id),
        "lender_id": "L1",
        "borrower_id": "B1",
        "checked_on": "2027-02-01",
        "due_date": "2027-02-01",
        "balance": "1000.00",
    }
    eligible = next(a for a in received if a["alert"] == PAYOFF_ELIGIBLE)
    assert "due_date" not in eligible and eligible["balance"] == "0.00"
    assert str(later.id) not in {a["loan_id"] for a in received}


async def test_alerts_filtered_by_lender(loans: Loans) -> None:
    await loans.new_loan(lender_id="L1")
    mine = await loans.new_loan(lender_id="L2")
    received = await _listen(loans, lender_id="L2")
    everything = await _listen(loans)
    await _check(loans, date(2027, 3, 1))
    await wait_until(lambda: len(everything) == 2)
    await asyncio.sleep(0.1)
    assert [a["loan_id"] for a in received] == [str(mine.id)]


async def test_one_request_per_run_and_nothing_written(loans: Loans) -> None:
    """One request per run, however many loans; the monitor writes nothing."""
    loan = await loans.new_loan()
    await loans.pay(loan.id, "10.00")
    client = await loans.loans()
    calls: list[str] = []
    original = client.call

    async def counting_call(operation: str, *args: Any, **kwargs: Any) -> Any:
        calls.append(operation)
        return await original(operation, *args, **kwargs)

    client.call = counting_call  # type: ignore[method-assign]
    for _ in range(3):
        await loans.new_loan()
    await run_once(client, await loans.transport(), loans.prefix, date(2027, 6, 1))
    assert calls == ["summaries"]
    assert len(await client.history(loan.id)) == 1
    assert len(await (await loans.payments()).query()) == 1


async def test_hub_down(caplog: pytest.LogCaptureFixture) -> None:
    """Nothing serves this hub: a single check fails clearly; the repeating one carries on."""
    settings = LoansSettings(
        hub_url=f"memory://nobody-{uuid.uuid4().hex}", request_timeout=0.1, monitor_interval=0.05
    )
    with pytest.raises(RecordHubError):
        await monitor.run(settings, once=True, out=lambda _: None)

    caplog.set_level(logging.ERROR, logger="examples.loans.monitor")
    task = asyncio.create_task(monitor.run(settings, out=lambda _: None))
    await wait_until(lambda: len(caplog.records) >= 2)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    assert "monitor check failed" in caplog.records[0].getMessage()

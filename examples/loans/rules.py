"""Pure loan rules: no I/O, no recordhub. Everything here is easy to test alone.

* Dates move in whole calendar months; a day that doesn't exist in the target month
  becomes that month's last day (31 Jan + 1 month = 28 or 29 Feb).
* A loan's balance and next due date are derived from its payments, never stored on
  the loan (``loan_position``).
* Interest is recorded for information only and never calculated.
"""

from __future__ import annotations

import calendar
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Protocol
from uuid import UUID


class PaymentFrequency(StrEnum):
    MONTHLY = "monthly"
    QUARTERLY = "quarterly"
    SEMI_ANNUAL = "semi_annual"

    @property
    def months(self) -> int:
        return {"monthly": 1, "quarterly": 3, "semi_annual": 6}[self.value]


class LoanTerms(Protocol):
    @property
    def principal(self) -> Decimal: ...
    @property
    def payment_frequency(self) -> PaymentFrequency: ...
    @property
    def start_date(self) -> date: ...
    @property
    def first_due_date(self) -> date: ...
    @property
    def maturity_date(self) -> date: ...


class PaymentLike(Protocol):
    @property
    def principal_portion(self) -> Decimal: ...
    @property
    def corrects_payment_id(self) -> UUID | None: ...


@dataclass(frozen=True)
class LoanPosition:
    balance: Decimal
    next_due_date: date
    payments_made: int
    """Payments that aren't corrections."""


@dataclass(frozen=True)
class RolloverTerms:
    principal: Decimal
    start_date: date
    first_due_date: date
    maturity_date: date


def add_months(day: date, months: int) -> date:
    """``day`` moved by whole months, clamped to the end of a shorter month."""
    index = day.year * 12 + day.month - 1 + months
    year, month = divmod(index, 12)
    last = calendar.monthrange(year, month + 1)[1]
    return date(year, month + 1, min(day.day, last))


def term_length(start: date, end: date) -> tuple[int, int]:
    """(months, days) from ``start`` to ``end``: as many whole months as fit, then days."""
    months = (end.year - start.year) * 12 + end.month - start.month
    while months > 0 and add_months(start, months) > end:
        months -= 1
    return months, (end - add_months(start, months)).days


def loan_position(loan: LoanTerms, payments: Iterable[PaymentLike]) -> LoanPosition:
    """The loan's balance and next due date, derived from all its payments.

    Balance: principal minus every principal portion, corrections included. Next due
    date: the first due date plus one period per payment that isn't a correction,
    never past maturity. Each step is counted from the first due date, so a schedule
    on the 31st stays on the 31st where the month allows.
    """
    paid = Decimal(0)
    made = 0
    for payment in payments:
        paid += payment.principal_portion
        if payment.corrects_payment_id is None:
            made += 1
    due = add_months(loan.first_due_date, loan.payment_frequency.months * made)
    return LoanPosition(loan.principal - paid, min(due, loan.maturity_date), made)


def rollover_terms(loan: LoanTerms, balance: Decimal, today: date) -> RolloverTerms:
    """Terms of the new loan when ``loan`` rolls over on ``today`` owing ``balance``.

    The new loan borrows the unpaid balance for a term of the same length (in months
    and days), starting today; its first payment is due one period from today.
    """
    months, days = term_length(loan.start_date, loan.maturity_date)
    maturity = add_months(today, months) + timedelta(days=days)
    first_due = min(add_months(today, loan.payment_frequency.months), maturity)
    return RolloverTerms(balance, today, first_due, maturity)


def check_money(value: Decimal, name: str) -> Decimal:
    """A finite amount with at most two decimal places."""
    if not value.is_finite() or _places(value) > 2:
        raise ValueError(f"{name} must be an amount with at most 2 decimal places, not {value}")
    return value


def check_rate(value: Decimal) -> Decimal:
    """A finite rate of 0 or more (a fraction: 0.08 is 8%), at most 6 decimal places."""
    if not value.is_finite() or value < 0 or _places(value) > 6:
        raise ValueError(
            f"interest_rate must be 0 or more with at most 6 decimal places, not {value}"
        )
    return value


def _places(value: Decimal) -> int:
    exponent = value.normalize().as_tuple().exponent
    assert isinstance(exponent, int)
    return max(0, -exponent)

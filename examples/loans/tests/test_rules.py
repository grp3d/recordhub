"""Pure loan rules: dates, derived position, rollover terms, money checks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from examples.loans.rules import (
    PaymentFrequency,
    add_months,
    check_money,
    check_rate,
    loan_position,
    rollover_terms,
    term_length,
)


@dataclass
class Terms:
    principal: Decimal
    payment_frequency: PaymentFrequency
    start_date: date
    first_due_date: date
    maturity_date: date


@dataclass
class Paid:
    principal_portion: Decimal
    corrects_payment_id: UUID | None = None


def terms(freq: PaymentFrequency = PaymentFrequency.MONTHLY, **kw: object) -> Terms:
    values: dict[str, object] = {
        "principal": Decimal("1000.00"),
        "payment_frequency": freq,
        "start_date": date(2027, 1, 1),
        "first_due_date": date(2027, 2, 1),
        "maturity_date": date(2028, 1, 1),
    }
    values.update(kw)
    return Terms(**values)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("start", "months", "expected"),
    [
        (date(2027, 1, 31), 1, date(2027, 2, 28)),
        (date(2028, 1, 31), 1, date(2028, 2, 29)),
        (date(2027, 1, 31), 2, date(2027, 3, 31)),  # from the original day, not from 28 Feb
        (date(2027, 11, 15), 3, date(2028, 2, 15)),
        (date(2027, 5, 10), 0, date(2027, 5, 10)),
        (date(2027, 12, 31), 6, date(2028, 6, 30)),
    ],
)
def test_add_months(start: date, months: int, expected: date) -> None:
    assert add_months(start, months) == expected


@pytest.mark.parametrize(
    ("start", "end", "expected"),
    [
        (date(2026, 1, 1), date(2027, 1, 1), (12, 0)),
        (date(2027, 1, 15), date(2027, 7, 20), (6, 5)),
        (date(2027, 1, 31), date(2027, 2, 28), (1, 0)),
        (date(2027, 3, 1), date(2027, 3, 1), (0, 0)),
        (date(2027, 3, 1), date(2027, 3, 20), (0, 19)),
    ],
)
def test_term_length(start: date, end: date, expected: tuple[int, int]) -> None:
    assert term_length(start, end) == expected


def test_position_of_a_new_loan() -> None:
    pos = loan_position(terms(), [])
    assert (pos.balance, pos.next_due_date, pos.payments_made) == (
        Decimal("1000.00"),
        date(2027, 2, 1),
        0,
    )


def test_position_after_payments_and_corrections() -> None:
    first = uuid4()
    payments = [
        Paid(Decimal("250.00")),
        Paid(Decimal("100.00")),
        Paid(Decimal("-50.00"), corrects_payment_id=first),
    ]
    pos = loan_position(terms(), payments)
    assert pos.balance == Decimal("700.00")
    assert pos.payments_made == 2  # the correction doesn't count
    assert pos.next_due_date == date(2027, 4, 1)


@pytest.mark.parametrize(
    ("freq", "expected"),
    [
        (PaymentFrequency.QUARTERLY, date(2027, 8, 1)),
        (PaymentFrequency.SEMI_ANNUAL, date(2028, 1, 1)),  # capped at maturity
    ],
)
def test_next_due_follows_frequency(freq: PaymentFrequency, expected: date) -> None:
    pos = loan_position(terms(freq), [Paid(Decimal("1")), Paid(Decimal("1"))])
    assert pos.next_due_date == expected


def test_next_due_never_passes_maturity() -> None:
    pos = loan_position(terms(), [Paid(Decimal("1"))] * 30)
    assert pos.next_due_date == date(2028, 1, 1)


def test_month_end_schedule_keeps_its_day() -> None:
    loan = terms(first_due_date=date(2027, 1, 31))
    assert loan_position(loan, [Paid(Decimal("1"))]).next_due_date == date(2027, 2, 28)
    assert loan_position(loan, [Paid(Decimal("1"))] * 2).next_due_date == date(2027, 3, 31)


def test_rollover_terms() -> None:
    old = terms(start_date=date(2026, 1, 1), maturity_date=date(2027, 1, 1))
    new = rollover_terms(old, Decimal("800.00"), date(2027, 1, 15))
    assert new.principal == Decimal("800.00")
    assert new.start_date == date(2027, 1, 15)
    assert new.maturity_date == date(2028, 1, 15)  # same 12-month term
    assert new.first_due_date == date(2027, 2, 15)  # one period after today


def test_rollover_keeps_leftover_days_and_caps_first_due() -> None:
    old = terms(
        PaymentFrequency.SEMI_ANNUAL,
        start_date=date(2027, 1, 1),
        maturity_date=date(2027, 3, 11),  # 2 months 10 days
    )
    new = rollover_terms(old, Decimal("10.00"), date(2027, 4, 1))
    assert new.maturity_date == date(2027, 6, 11)
    assert new.first_due_date == date(2027, 6, 11)  # six months later, capped at maturity


@pytest.mark.parametrize("value", ["10", "10.5", "10.55", "-3.20", "0"])
def test_money_with_at_most_two_places(value: str) -> None:
    assert check_money(Decimal(value), "amount") == Decimal(value)


@pytest.mark.parametrize("value", ["10.555", "1e-3", "NaN", "Infinity"])
def test_money_with_more_places_is_rejected(value: str) -> None:
    with pytest.raises(ValueError, match="amount"):
        check_money(Decimal(value), "amount")


def test_rates() -> None:
    assert check_rate(Decimal("0.081234")) == Decimal("0.081234")
    assert check_rate(Decimal("0")) == Decimal("0")
    for bad in ("-0.01", "0.0812345", "NaN"):
        with pytest.raises(ValueError, match="interest_rate"):
            check_rate(Decimal(bad))

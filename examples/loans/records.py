"""The two record types: loans and their payments, with every rule the service enforces.

* A **loan** holds its terms and lifecycle only. It changes through ``close``,
  ``roll_over`` and ``delete``; clients can't edit it.
* A **payment** is append-only. Payments are made only through ``record_payment``
  and ``correct_payment``, which lock the loan so concurrent payments are checked
  one after another.
* A loan's balance and next due date are never stored on the loan: they are derived
  from its payments (``rules.loan_position``). Each payment records them as they
  were right after it, like a line on a statement.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from examples.loans import rules
from examples.loans.rules import PaymentFrequency
from recordhub import (
    HookContext,
    InvalidDataError,
    NotFoundError,
    Record,
    RecordData,
    RecordType,
    RejectedError,
    operation,
)

Clock = Callable[[], date]

ACTIVE, CLOSED, ROLLED_OVER, DELETED = "active", "closed", "rolled_over", "deleted"

# --------------------------------------------------------------------------- data


class LoanData(RecordData):
    lender_id: str
    borrower_id: str
    principal: Decimal
    interest_rate: Decimal
    """A fraction (0.08 is 8%). Recorded for information; interest isn't calculated."""
    payment_frequency: PaymentFrequency
    start_date: date
    first_due_date: date
    maturity_date: date
    parent_loan_id: UUID | None = None
    """The loan this one was rolled over from."""


class PaymentData(RecordData):
    loan_id: str
    lender_id: str
    borrower_id: str
    amount: Decimal
    principal_portion: Decimal
    interest_portion: Decimal
    paid_date: date
    corrects_payment_id: UUID | None = None
    balance_after: Decimal
    """The loan's balance right after this payment."""
    next_due_after: date
    """The loan's next due date right after this payment."""


# --------------------------------------------------------------------------- operation params


class LoanId(BaseModel):
    id: UUID


class SummariesParams(BaseModel):
    id: UUID | None = None
    lender_id: str | None = None
    borrower_id: str | None = None
    active_only: bool = False


class LoanSummary(BaseModel):
    loan: Record[LoanData]
    balance: Decimal
    next_due_date: date
    payments_made: int


class RolloverResult(BaseModel):
    old: Record[LoanData]
    new: Record[LoanData]


class RecordPaymentParams(BaseModel):
    loan_id: UUID
    amount: Decimal
    principal_portion: Decimal
    interest_portion: Decimal
    paid_date: date


class CorrectPaymentParams(BaseModel):
    payment_id: UUID
    amount: Decimal
    principal_portion: Decimal
    interest_portion: Decimal
    paid_date: date | None = None
    """Defaults to today."""


# --------------------------------------------------------------------------- loans


class LoanType(RecordType[LoanData]):
    name = "loan"
    table = "loans"
    data_model = LoanData
    key_fields = ("lender_id", "borrower_id")
    statuses = frozenset({ACTIVE, CLOSED, ROLLED_OVER, DELETED})
    editable_statuses = frozenset()  # no client edits; changes go through the operations

    def __init__(self, today: Clock = date.today) -> None:
        self.today = today

    async def validate(
        self, data: LoanData, ctx: HookContext, current: Record[LoanData] | None
    ) -> LoanData:
        if not data.lender_id or not data.borrower_id:
            raise InvalidDataError("lender_id and borrower_id are required")
        _check(rules.check_money, data.principal, "principal")
        if data.principal <= 0:
            raise InvalidDataError("principal must be more than 0")
        _check(lambda v, _: rules.check_rate(v), data.interest_rate, "interest_rate")
        if not data.start_date <= data.first_due_date <= data.maturity_date:
            raise InvalidDataError(
                "dates must be in order: start_date <= first_due_date <= maturity_date"
            )
        if data.parent_loan_id is not None and ctx.operation != "roll_over":
            raise InvalidDataError("parent_loan_id is set only by roll_over")
        return data

    async def before_delete(self, current: Record[LoanData], ctx: HookContext) -> None:
        if current.status != ACTIVE:
            raise RejectedError(f"loan {current.id} is {current.status} and can't be deleted")
        if await _payments(ctx, current.id):
            raise RejectedError(f"loan {current.id} has payments and can't be deleted")

    @operation(params=SummariesParams, result=list[LoanSummary])
    async def summaries(self, params: SummariesParams, ctx: HookContext) -> list[LoanSummary]:
        """Loans with their derived balance and next due date (deleted loans left out)."""
        if params.id is not None:
            if params.lender_id or params.borrower_id:
                raise InvalidDataError("give a loan id or lender/borrower filters, not both")
            try:
                found = [await ctx.get(self, params.id)]
            except NotFoundError:
                found = []
            found = [loan for loan in found if loan.status != DELETED]
        else:
            keys = {
                k: v
                for k, v in (("lender_id", params.lender_id), ("borrower_id", params.borrower_id))
                if v
            }
            found = await ctx.query(self, keys)
        if params.active_only:
            found = [loan for loan in found if loan.status == ACTIVE]
        result = []
        for loan in sorted(found, key=lambda r: r.created_at):
            position = rules.loan_position(loan.data, await _payment_data(ctx, loan.id))
            result.append(
                LoanSummary(
                    loan=loan,
                    balance=position.balance,
                    next_due_date=position.next_due_date,
                    payments_made=position.payments_made,
                )
            )
        return result

    @operation(params=LoanId, result=Record[LoanData])
    async def close(self, params: LoanId, ctx: HookContext) -> Record[LoanData]:
        """Close a paid-off loan, before or after maturity."""
        loan, position = await _locked_active_loan(ctx, params.id)
        if position.balance != 0:
            raise RejectedError(f"loan {loan.id} still owes {position.balance}; it can't be closed")
        return await ctx.update(self, loan.id, status=CLOSED)

    @operation(params=LoanId, result=RolloverResult)
    async def roll_over(self, params: LoanId, ctx: HookContext) -> RolloverResult:
        """Roll a matured loan's unpaid balance into a new loan with the same terms."""
        loan, position = await _locked_active_loan(ctx, params.id)
        today = self.today()
        if today < loan.data.maturity_date:
            raise RejectedError(
                f"loan {loan.id} matures on {loan.data.maturity_date}; it can't be rolled over "
                "before then"
            )
        if position.balance <= 0:
            raise RejectedError(f"loan {loan.id} is paid off; close it instead")
        terms = rules.rollover_terms(loan.data, position.balance, today)
        old = await ctx.update(self, loan.id, status=ROLLED_OVER)
        new = await ctx.create(
            self,
            loan.data.model_copy(
                update={
                    "principal": terms.principal,
                    "start_date": terms.start_date,
                    "first_due_date": terms.first_due_date,
                    "maturity_date": terms.maturity_date,
                    "parent_loan_id": loan.id,
                }
            ),
        )
        return RolloverResult(old=old, new=new)


# --------------------------------------------------------------------------- payments

PAYMENT_OPERATIONS = frozenset({"record_payment", "correct_payment"})


class PaymentType(RecordType[PaymentData]):
    name = "loan_payment"
    table = "loan_payments"
    data_model = PaymentData
    key_fields = ("loan_id", "lender_id", "borrower_id")
    editable_statuses = frozenset()  # payments are never edited

    def __init__(self, today: Clock = date.today) -> None:
        self.today = today

    async def before_create(self, data: PaymentData, ctx: HookContext) -> None:
        if ctx.operation not in PAYMENT_OPERATIONS:
            raise RejectedError("payments are made with record_payment or correct_payment")

    async def before_delete(self, current: Record[PaymentData], ctx: HookContext) -> None:
        raise RejectedError("payments are never deleted; record a correction instead")

    @operation(params=RecordPaymentParams, result=Record[PaymentData])
    async def record_payment(
        self, params: RecordPaymentParams, ctx: HookContext
    ) -> Record[PaymentData]:
        """Record a payment on an active loan. It may not exceed what is owed."""
        _check_portions(params.amount, params.principal_portion, params.interest_portion)
        if params.amount <= 0 or params.principal_portion < 0 or params.interest_portion < 0:
            raise InvalidDataError(
                "a payment's amount must be more than 0, and its portions 0 or more"
            )
        loan, position = await _locked_active_loan(ctx, params.loan_id)
        self._check_date(params.paid_date, loan)
        if params.principal_portion > position.balance:
            raise RejectedError(
                f"principal portion {params.principal_portion} exceeds the remaining balance "
                f"{position.balance}"
            )
        return await self._append(ctx, loan, params, params.paid_date, corrects=None)

    @operation(params=CorrectPaymentParams, result=Record[PaymentData])
    async def correct_payment(
        self, params: CorrectPaymentParams, ctx: HookContext
    ) -> Record[PaymentData]:
        """Reverse part or all of an earlier payment with a negative payment that points at it."""
        _check_portions(params.amount, params.principal_portion, params.interest_portion)
        if params.amount >= 0 or params.principal_portion > 0 or params.interest_portion > 0:
            raise InvalidDataError(
                "a correction's amount must be below 0, and its portions 0 or less"
            )
        original = await ctx.get(self, params.payment_id)
        if original.data.corrects_payment_id is not None:
            raise RejectedError("a correction can't be corrected; record a payment instead")
        loan, _ = await _locked_active_loan(ctx, UUID(original.data.loan_id))
        paid_date = params.paid_date or self.today()
        self._check_date(paid_date, loan)
        earlier = [
            p for p in await _payment_data(ctx, loan.id) if p.corrects_payment_id == original.id
        ]
        for portion in ("principal_portion", "interest_portion"):
            corrected = -sum((getattr(p, portion) for p in earlier), Decimal(0))
            if corrected - getattr(params, portion) > getattr(original.data, portion):
                raise RejectedError(
                    f"the corrections to payment {original.id} would exceed its {portion} "
                    f"of {getattr(original.data, portion)}"
                )
        return await self._append(ctx, loan, params, paid_date, corrects=original.id)

    def _check_date(self, paid_date: date, loan: Record[LoanData]) -> None:
        if paid_date > self.today():
            raise InvalidDataError(f"paid_date {paid_date} is in the future")
        if paid_date < loan.data.start_date:
            raise InvalidDataError(
                f"paid_date {paid_date} is before the loan's start date {loan.data.start_date}"
            )

    async def _append(
        self,
        ctx: HookContext,
        loan: Record[LoanData],
        params: RecordPaymentParams | CorrectPaymentParams,
        paid_date: date,
        corrects: UUID | None,
    ) -> Record[PaymentData]:
        payment = PaymentData(
            loan_id=str(loan.id),
            lender_id=loan.data.lender_id,
            borrower_id=loan.data.borrower_id,
            amount=params.amount,
            principal_portion=params.principal_portion,
            interest_portion=params.interest_portion,
            paid_date=paid_date,
            corrects_payment_id=corrects,
            balance_after=Decimal(0),
            next_due_after=loan.data.first_due_date,
        )
        after = rules.loan_position(loan.data, [*await _payment_data(ctx, loan.id), payment])
        payment = payment.model_copy(
            update={"balance_after": after.balance, "next_due_after": after.next_due_date}
        )
        return await ctx.create(self, payment)


# --------------------------------------------------------------------------- helpers


async def _payments(ctx: HookContext, loan_id: UUID) -> list[Record[Any]]:
    return await ctx.query(PaymentType.name, {"loan_id": str(loan_id)})


async def _payment_data(ctx: HookContext, loan_id: UUID) -> Sequence[PaymentData]:
    return [p.data for p in await _payments(ctx, loan_id)]


async def _locked_active_loan(
    ctx: HookContext, loan_id: UUID
) -> tuple[Record[LoanData], rules.LoanPosition]:
    """The loan, locked until this request ends, and its position from its payments.

    Locking first means no other payment, correction, close or rollover on this loan
    can commit between reading its balance and acting on it.
    """
    loan: Record[LoanData] = await ctx.get(LoanType.name, loan_id, lock=True)
    if loan.status != ACTIVE:
        raise RejectedError(f"loan {loan.id} is {loan.status}")
    return loan, rules.loan_position(loan.data, await _payment_data(ctx, loan.id))


def _check(check: Callable[[Decimal, str], Decimal], value: Decimal, name: str) -> None:
    try:
        check(value, name)
    except ValueError as exc:
        raise InvalidDataError(str(exc)) from None


def _check_portions(amount: Decimal, principal: Decimal, interest: Decimal) -> None:
    for name, value in (
        ("amount", amount),
        ("principal_portion", principal),
        ("interest_portion", interest),
    ):
        _check(rules.check_money, value, name)
    if principal + interest != amount:
        raise InvalidDataError(
            f"principal_portion {principal} plus interest_portion {interest} must equal amount "
            f"{amount}"
        )

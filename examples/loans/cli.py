"""Command line: ``python -m examples.loans <command>``.

Processes: ``service``, ``monitor``, ``accounting``, ``notifications``.
Operator commands: ``loan ...`` and ``payment ...``. These are recordhub clients of
the running service; every rule is checked there, and a refusal is printed as
``error: <message>`` with exit code 1.

Settings come from ``LOANS_*`` environment variables (see ``settings.py``).
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import uuid
from collections.abc import Callable, Sequence
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import ValidationError

from examples.loans import monitor, service
from examples.loans.records import LoanSummary, LoanType, PaymentType
from examples.loans.settings import LoansSettings, SettingsError, load_settings
from examples.loans.subscribers import accounting, notifications
from recordhub import RecordClient, RecordHubError
from recordhub.transport import Transport

Out = Callable[[str], None]


def _stdout(line: str) -> None:
    print(line, flush=True)  # subscribers run for hours; show each line as it happens


def _stderr(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def main() -> None:
    """Entry point for ``python -m examples.loans``."""
    try:
        sys.exit(asyncio.run(amain(sys.argv[1:])))
    except KeyboardInterrupt:
        sys.exit(0)


async def amain(
    argv: Sequence[str] | None = None, *, out: Out = _stdout, err: Out = _stderr
) -> int:
    """Run one command; returns the exit code. Usable from tests."""
    args = _parser().parse_args(argv)
    try:
        settings = load_settings()
        result: int = await args.run(args, settings, out)
        return result
    except (RecordHubError, SettingsError) as exc:
        err(f"error: {exc}")
        return 1
    except ValidationError as exc:
        err(f"error: {_validation_message(exc)}")
        return 1


# --------------------------------------------------------------------------- processes


async def _service(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    _log_to_console()
    await service.run(settings)
    return 0


async def _monitor(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    _log_to_console()
    await monitor.run(settings, once=args.once, today=args.today, out=out)
    return 0


async def _accounting(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    _log_to_console()
    async with _connected(settings) as transport:
        await accounting.run(transport, settings.prefix, out=out)
    return 0


async def _notifications(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    _log_to_console()
    async with _connected(settings) as transport:
        await notifications.run(
            transport,
            settings.prefix,
            lender_id=args.lender,
            borrower_id=args.borrower,
            out=out,
        )
    return 0


# --------------------------------------------------------------------------- loans


async def _loan_create(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    async with _clients(settings, args.actor) as (loans, _):
        loan = await loans.create(
            {
                "lender_id": args.lender,
                "borrower_id": args.borrower,
                "principal": args.principal,
                "interest_rate": args.rate,
                "payment_frequency": args.frequency,
                "start_date": args.start,
                "first_due_date": args.first_due,
                "maturity_date": args.maturity,
            }
        )
    out(str(loan.id) if args.quiet else f"created loan {loan.id}")
    return 0


async def _loan_list(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    params = {"lender_id": args.lender, "borrower_id": args.borrower, "active_only": args.active}
    async with _clients(settings, args.actor) as (loans, _):
        summaries: list[LoanSummary] = await loans.call("summaries", params)
    if not summaries:
        out("no loans")
    for s in summaries:
        d = s.loan.data
        out(
            f"{s.loan.id}  {d.lender_id} -> {d.borrower_id}  {s.loan.status:<11}  "
            f"principal {d.principal:>10.2f}  balance {s.balance:>10.2f}  "
            f"next due {s.next_due_date}"
        )
    return 0


async def _loan_show(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    async with _clients(settings, args.actor) as (loans, payments):
        found: list[LoanSummary] = await loans.call("summaries", {"id": args.id})
        loan = found[0].loan if found else await loans.get(args.id)
        paid = await payments.query(loan_id=str(args.id))
    d = loan.data
    out(f"loan {loan.id} ({loan.status}, version {loan.version})")
    out(f"  lender {d.lender_id}, borrower {d.borrower_id}")
    out(f"  principal {d.principal:.2f} at {d.interest_rate} ({d.payment_frequency})")
    out(f"  start {d.start_date}, first due {d.first_due_date}, maturity {d.maturity_date}")
    if d.parent_loan_id:
        out(f"  rolled over from {d.parent_loan_id}")
    if found:
        out(f"  balance {found[0].balance:.2f}, next due {found[0].next_due_date}")
    out(f"  payments: {len(paid)}")
    for p in sorted(paid, key=lambda r: (r.data.paid_date, r.created_at)):
        pd = p.data
        what = f"correction of {pd.corrects_payment_id}" if pd.corrects_payment_id else "payment"
        out(
            f"    {pd.paid_date}  {pd.amount:>10.2f}  (principal {pd.principal_portion:.2f}, "
            f"interest {pd.interest_portion:.2f})  balance after {pd.balance_after:.2f}  "
            f"{what}  {p.id}"
        )
    return 0


async def _loan_close(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    async with _clients(settings, args.actor) as (loans, _):
        await loans.call("close", {"id": args.id})
    out(f"closed loan {args.id}")
    return 0


async def _loan_roll_over(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    async with _clients(settings, args.actor) as (loans, _):
        result = await loans.call("roll_over", {"id": args.id})
    new = result.new
    out(
        str(new.id)
        if args.quiet
        else f"rolled over loan {args.id} into {new.id}: principal {new.data.principal:.2f}, "
        f"maturity {new.data.maturity_date}"
    )
    return 0


async def _loan_delete(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    async with _clients(settings, args.actor) as (loans, _):
        await loans.delete(args.id)
    out(f"deleted loan {args.id}")
    return 0


# --------------------------------------------------------------------------- payments


async def _payment_record(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    reference = args.reference or uuid.uuid4().hex
    async with _clients(settings, args.actor) as (_, payments):
        payment = await payments.call(
            "record_payment",
            {
                "loan_id": args.loan_id,
                "amount": args.amount,
                "principal_portion": args.principal,
                "interest_portion": args.interest,
                "paid_date": args.date,
            },
            idempotency_key=reference,
        )
    _report_payment(payment, reference, args.quiet, out)
    return 0


async def _payment_correct(args: argparse.Namespace, settings: LoansSettings, out: Out) -> int:
    reference = args.reference or uuid.uuid4().hex
    async with _clients(settings, args.actor) as (_, payments):
        payment = await payments.call(
            "correct_payment",
            {
                "payment_id": args.payment_id,
                "amount": args.amount,
                "principal_portion": args.principal,
                "interest_portion": args.interest,
                "paid_date": args.date,
            },
            idempotency_key=reference,
        )
    _report_payment(payment, reference, args.quiet, out)
    return 0


def _report_payment(payment: Any, reference: str, quiet: bool, out: Out) -> None:
    if quiet:
        out(str(payment.id))
        return
    kind = "correction" if payment.data.corrects_payment_id else "payment"
    out(
        f"recorded {kind} {payment.id} (reference {reference}): balance "
        f"{payment.data.balance_after:.2f}, next due {payment.data.next_due_after}"
    )


# --------------------------------------------------------------------------- plumbing


class _connected:
    """A connected transport from settings, closed on exit."""

    def __init__(self, settings: LoansSettings) -> None:
        self._transport = settings.make_transport()

    async def __aenter__(self) -> Transport:
        await self._transport.connect()
        return self._transport

    async def __aexit__(self, *exc: object) -> None:
        await self._transport.close()


class _clients:
    """Loan and payment clients on one connection."""

    def __init__(self, settings: LoansSettings, actor: str | None) -> None:
        self._settings = settings
        self._actor = actor or settings.actor
        self._connection = _connected(settings)

    async def __aenter__(self) -> tuple[RecordClient[Any], RecordClient[Any]]:
        transport = await self._connection.__aenter__()
        common: dict[str, Any] = {
            "actor": self._actor,
            "prefix": self._settings.prefix,
            "timeout": self._settings.request_timeout,
        }
        return (
            RecordClient(transport, LoanType, **common),
            RecordClient(transport, PaymentType, **common),
        )

    async def __aexit__(self, *exc: object) -> None:
        await self._connection.__aexit__()


def _log_to_console() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")


def _validation_message(exc: ValidationError) -> str:
    return "; ".join(f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors())


def _decimal(text: str) -> Decimal:
    try:
        return Decimal(text)
    except InvalidOperation:
        raise argparse.ArgumentTypeError(f"not a number: {text!r}") from None


def _date(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a date (YYYY-MM-DD): {text!r}") from None


def _uuid(text: str) -> uuid.UUID:
    try:
        return uuid.UUID(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an id: {text!r}") from None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m examples.loans", description="The recordhub loans sample."
    )
    commands = parser.add_subparsers(required=True, metavar="command")

    def command(
        group: Any, name: str, run: Any, help: str, *, operator: bool = False
    ) -> argparse.ArgumentParser:
        sub: argparse.ArgumentParser = group.add_parser(name, help=help, description=help)
        sub.set_defaults(run=run)
        if operator:
            sub.add_argument("--actor", help="name recorded on the change (default: setting)")
        return sub

    command(commands, "service", _service, "run the loans service")
    mon = command(commands, "monitor", _monitor, "check loans and publish alerts")
    mon.add_argument("--once", action="store_true", help="check once and exit")
    mon.add_argument("--today", type=_date, help="check as if today were this date")
    command(commands, "accounting", _accounting, "run the accounting subscriber")
    notes = command(commands, "notifications", _notifications, "run the notification subscriber")
    notes.add_argument("--lender", help="only this lender")
    notes.add_argument("--borrower", help="only this borrower")

    loan = commands.add_parser("loan", help="manage loans").add_subparsers(
        required=True, metavar="action"
    )
    create = command(loan, "create", _loan_create, "create a loan", operator=True)
    create.add_argument("--lender", required=True)
    create.add_argument("--borrower", required=True)
    create.add_argument("--principal", type=_decimal, required=True)
    create.add_argument("--rate", type=_decimal, required=True, help="fraction: 0.08 is 8%%")
    create.add_argument(
        "--frequency", choices=["monthly", "quarterly", "semi_annual"], required=True
    )
    create.add_argument("--start", type=_date, required=True)
    create.add_argument("--first-due", type=_date, required=True)
    create.add_argument("--maturity", type=_date, required=True)
    create.add_argument("--quiet", action="store_true", help="print only the new id")
    listing = command(loan, "list", _loan_list, "list loans with balances", operator=True)
    listing.add_argument("--lender")
    listing.add_argument("--borrower")
    listing.add_argument("--active", action="store_true", help="active loans only")
    for name, run, help in (
        ("show", _loan_show, "show a loan and its payments"),
        ("close", _loan_close, "close a paid-off loan"),
        ("roll-over", _loan_roll_over, "roll a matured loan into a new one"),
        ("delete", _loan_delete, "delete a loan that has no payments"),
    ):
        sub = command(loan, name, run, help, operator=True)
        sub.add_argument("id", type=_uuid)
        if name == "roll-over":
            sub.add_argument("--quiet", action="store_true", help="print only the new id")

    payment = commands.add_parser("payment", help="record payments").add_subparsers(
        required=True, metavar="action"
    )
    for name, run, target, help in (
        ("record", _payment_record, "loan_id", "record a payment"),
        ("correct", _payment_correct, "payment_id", "correct a payment (negative values)"),
    ):
        sub = command(payment, name, run, help, operator=True)
        sub.add_argument(target, type=_uuid)
        sub.add_argument("--amount", type=_decimal, required=True)
        sub.add_argument("--principal", type=_decimal, required=True)
        sub.add_argument("--interest", type=_decimal, default=Decimal(0))
        sub.add_argument(
            "--date",
            type=_date,
            required=name == "record",
            help="paid date" + ("" if name == "record" else " (default: today)"),
        )
        sub.add_argument("--reference", help="retry key: the same reference records it once")
        sub.add_argument("--quiet", action="store_true", help="print only the new id")
    return parser

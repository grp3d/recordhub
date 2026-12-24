"""The loans service: serves both record types from the database over the hub.

Every rule lives in ``records.py`` and runs here; the command line, monitor and
subscribers are clients and never touch the database.
"""

from __future__ import annotations

from datetime import date

from examples.loans.records import Clock, LoanType, PaymentType
from examples.loans.settings import LoansSettings
from recordhub import RecordHubService


def build_service(settings: LoansSettings, *, today: Clock = date.today) -> RecordHubService:
    """The service, configured from settings. ``today`` is replaceable only in code."""
    return RecordHubService(
        storage=settings.make_storage(),
        transport=settings.make_transport(),
        record_types=[LoanType(today=today), PaymentType(today=today)],
        prefix=settings.prefix,
    )


async def run(settings: LoansSettings) -> None:
    """Serve until cancelled (Ctrl-C). recordhub logs its startup line."""
    await build_service(settings).serve_forever()

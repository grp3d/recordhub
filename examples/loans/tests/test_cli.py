"""The command line, run in-process against a service on a named in-memory hub."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from examples.loans.cli import amain
from examples.loans.records import LoanType, PaymentType
from examples.loans.tests.conftest import Clock
from recordhub import RecordHubService, storage_from_url, transport_from_url


@dataclass
class Cli:
    out: list[str] = field(default_factory=list)
    err: list[str] = field(default_factory=list)

    async def __call__(self, *argv: str) -> int:
        self.out.clear()
        self.err.clear()
        return await amain(list(argv), out=self.out.append, err=self.err.append)

    @property
    def last(self) -> str:
        return self.out[-1]


@pytest.fixture
async def cli(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> AsyncIterator[Cli]:
    monkeypatch.chdir(tmp_path)  # no stray .env files
    hub_url = f"memory://cli-{uuid.uuid4().hex}"
    monkeypatch.setenv("LOANS_HUB_URL", hub_url)
    monkeypatch.setenv("LOANS_PREFIX", "cli")
    clock = Clock()
    service = RecordHubService(
        storage=storage_from_url("memory://"),
        transport=transport_from_url(hub_url),
        record_types=[LoanType(today=clock), PaymentType(today=clock)],
        prefix="cli",
    )
    await service.start()
    try:
        yield Cli()
    finally:
        await service.stop()


CREATE = [
    "loan", "create", "--lender", "L1", "--borrower", "B1", "--principal", "1000",
    "--rate", "0.08", "--frequency", "monthly", "--start", "2026-01-01",
    "--first-due", "2026-02-01", "--maturity", "2027-01-01", "--quiet",
]  # fmt: skip


async def _loan(cli: Cli) -> str:
    assert await cli(*CREATE) == 0
    return cli.last


async def test_create_list_show(cli: Cli) -> None:
    loan = await _loan(cli)
    uuid.UUID(loan)  # --quiet prints only the id
    assert await cli("loan", "list", "--lender", "L1") == 0
    assert loan in cli.last and "balance    1000.00" in cli.last
    assert await cli("loan", "show", loan) == 0
    assert "balance 1000.00, next due 2026-02-01" in "\n".join(cli.out)


async def test_record_a_payment_and_retry_it(cli: Cli) -> None:
    loan = await _loan(cli)
    args = ["payment", "record", loan, "--amount", "300", "--principal", "250",
            "--interest", "50", "--date", "2026-02-01", "--reference", "r1"]  # fmt: skip
    assert await cli(*args) == 0
    assert "balance 750.00, next due 2026-03-01" in cli.last and "reference r1" in cli.last
    first = cli.last.split()[2]
    assert await cli(*args) == 0
    assert cli.last.split()[2] == first  # the retry returns the same payment
    await cli("loan", "show", loan)
    assert "payments: 1" in "\n".join(cli.out)


async def test_rejections_are_messages_not_tracebacks(cli: Cli) -> None:
    loan = await _loan(cli)
    code = await cli("payment", "record", loan, "--amount", "2000", "--principal", "2000",
                     "--date", "2026-02-01")  # fmt: skip
    assert code == 1
    [message] = cli.err
    assert message.startswith("error: ") and "exceeds the remaining balance 1000" in message
    assert "Traceback" not in message


async def test_lifecycle_commands(cli: Cli) -> None:
    loan = await _loan(cli)
    await cli("payment", "record", loan, "--amount", "100", "--principal", "100",
              "--date", "2026-02-01", "--quiet")  # fmt: skip
    payment = cli.last
    assert await cli("payment", "correct", payment, "--amount", "-40", "--principal", "-40") == 0
    assert "recorded correction" in cli.last and "balance 940.00" in cli.last
    assert await cli("loan", "delete", loan) == 1  # it has payments
    assert await cli("loan", "close", loan) == 1  # money owing
    assert await cli("loan", "roll-over", loan, "--quiet") == 0
    new = cli.last
    await cli("loan", "show", new)
    shown = "\n".join(cli.out)
    assert "principal 940.00" in shown and f"rolled over from {loan}" in shown

    spare = await _loan(cli)
    assert await cli("loan", "delete", spare) == 0
    await cli("loan", "list")
    assert spare not in "\n".join(cli.out)


async def test_close_a_paid_off_loan(cli: Cli) -> None:
    loan = await _loan(cli)
    await cli("payment", "record", loan, "--amount", "1000", "--principal", "1000",
              "--date", "2026-03-01")  # fmt: skip
    assert await cli("loan", "close", loan) == 0
    assert cli.last == f"closed loan {loan}"


async def test_monitor_once(cli: Cli) -> None:
    await _loan(cli)
    assert await cli("monitor", "--once", "--today", "2026-02-01") == 0
    assert cli.out[0] == "monitor: 2026-02-01: 1 alert(s)"
    assert cli.out[1].startswith("  payment_due loan ")
    assert await cli("monitor", "--once", "--today", "2026-01-15") == 0
    assert cli.out == ["monitor: 2026-01-15: 0 alert(s)"]


async def test_missing_hub_setting(cli: Cli, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LOANS_HUB_URL")
    assert await cli("loan", "list") == 1
    assert cli.err == ["error: missing setting: LOANS_HUB_URL"]


async def test_bad_arguments_exit_2(cli: Cli) -> None:
    with pytest.raises(SystemExit) as exc:
        await cli("payment", "record", "not-an-id", "--amount", "1", "--principal", "1",
                  "--date", "2026-01-01")  # fmt: skip
    assert exc.value.code == 2


@pytest.mark.parametrize("url", ["kafka://x", "nats://localhost:4222?no_such_option=1"])
async def test_bad_hub_url_is_a_message(
    cli: Cli, monkeypatch: pytest.MonkeyPatch, url: str
) -> None:
    monkeypatch.setenv("LOANS_HUB_URL", url)
    assert await cli("loan", "list") == 1
    [message] = cli.err
    assert message.startswith("error: ") and "LOANS_HUB_URL" in message


async def test_bad_database_url_is_a_message(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("LOANS_HUB_URL", "memory://unused")
    monkeypatch.setenv("LOANS_DATABASE_URL", "mysql://db/app")
    err: list[str] = []
    assert await amain(["service"], out=lambda _: None, err=err.append) == 1
    assert len(err) == 1 and err[0].startswith("error: ") and "LOANS_DATABASE_URL" in err[0]

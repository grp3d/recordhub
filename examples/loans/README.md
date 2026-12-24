# Loans: a sample application on recordhub

A small loan book: lenders lend to borrowers, borrowers pay, an operator closes
paid-off loans and rolls over matured ones, a monitor raises "payment due" and
"payoff eligible" alerts, and two subscribers (accounting and notifications)
follow everything as it happens. It is deliberately small, but its rules are
real: no overpayment, no payments on finished loans, corrections instead of
edits, and safe concurrent requests.

## What it shows

| recordhub feature | Where |
|---|---|
| Record types with key fields, custom statuses and validation | `LoanType`, `PaymentType` in `records.py` |
| Operations: rule-checked writes and read-only queries | `record_payment`, `correct_payment`, `close`, `roll_over`, `summaries` |
| Records that clients can't edit (`editable_statuses = frozenset()`), and writes only through operations (`ctx.operation`) | `records.py` |
| Locking a record for the length of a request (`ctx.get(..., lock=True)`) so concurrent payments can't overpay | `_locked_active_loan` in `records.py` |
| Soft delete with a rule (`before_delete`) | `LoanType.before_delete` |
| Idempotent retries with `idempotency_key` | `payment record --reference` |
| Live feeds filtered by key fields, and catching up after a restart | `subscribers/` |
| Application messages next to record changes (`Transport.publish` / `subscribe`) | `monitor.py`, `subscribers/notifications.py` |
| Configuration with pydantic-settings and the URL helpers | `settings.py` |
| Testing against every backend with an injected clock | `tests/` |

A loan's balance and next due date are never stored on the loan. They are
derived from its payments whenever they are needed, so they can't drift out of
step. Each payment records them as they stood right after it, like a line on a
statement.

## Files

```
examples/loans/
  __main__.py      python -m examples.loans: hands over to cli.py
  cli.py           command line: the four processes and the operator commands
  settings.py      LOANS_* settings (pydantic-settings) and the storage/hub they build
  rules.py         pure loan arithmetic: dates, balances, rollover terms, money checks
  records.py       the loan and payment record types, with every rule the service enforces
  service.py       the service: both record types, served from the database over the hub
  monitor.py       checks every active loan and publishes alerts
  subscribers/
    accounting.py      a ledger line for every loan and payment change
    notifications.py   messages to lenders and borrowers about payments and alerts
  demo.sh          the walkthrough below, as a script
  tests/           every rule and process, against every backend combination
```

## The rules

* **Loans** have a lender, a borrower, a principal (more than 0, at most 2
  decimal places), an interest rate (recorded for information; interest isn't
  calculated), a payment frequency (`monthly`, `quarterly`, `semi_annual`), and
  start, first due and maturity dates in that order. Lender and borrower never
  change. Statuses: `active`, `closed`, `rolled_over`, `deleted`.
* **Payments** are append-only. A payment's amount is its principal portion plus
  its interest portion. It is refused if the loan isn't active, if its principal
  portion is more than the balance, if it is dated in the future or before the
  loan started, or if it isn't positive.
* Each payment moves the next due date on by one period, never past maturity.
* **Corrections** are negative payments that point at the payment they correct.
  All corrections to a payment together can't exceed it, portion by portion.
  They don't move the due date.
* **Close** a loan when its balance is 0, before or after maturity. It isn't
  closed automatically.
* **Roll over** a loan on or after maturity while something is still owed: the
  loan becomes `rolled_over`, and a new loan for the balance starts today with
  the same lender, borrower, rate, frequency and term length.
* **Delete** a loan only while it is active and has no payments (to fix a loan
  entered by mistake).

## Settings

Every process reads `LOANS_*` environment variables, or a `.env` file in the
current directory. Passwords can also come from files in `/run/secrets`.

| Setting | Default | Used by |
|---|---|---|
| `LOANS_HUB_URL` | required | everything |
| `LOANS_HUB_PASSWORD` | none | everything, if the hub needs one |
| `LOANS_DATABASE_URL` | none | the service only (required there) |
| `LOANS_DATABASE_PASSWORD` | none | the service only |
| `LOANS_PREFIX` | `loans` | everything: the service and its clients must agree |
| `LOANS_ACTOR` | `operator` | operator commands: the name recorded on changes (`--actor` overrides) |
| `LOANS_REQUEST_TIMEOUT` | `10` | clients: seconds to wait for the service |
| `LOANS_MONITOR_INTERVAL` | `86400` | the monitor, when it repeats |

## Running it

From the repository root, with the servers from `docker-compose.yml` running
(`docker compose up -d`) and `uv sync --all-extras` done:

```bash
export LOANS_DATABASE_URL='postgresql://recordhub:recordhub@localhost:55432/recordhub?schema=loans'
export LOANS_HUB_URL='amqp://guest:guest@localhost:5672/'

python -m examples.loans service          # terminal 1: creates its tables on start
python -m examples.loans accounting       # terminal 2
python -m examples.loans notifications    # terminal 3 (--lender / --borrower to filter)
```

(Use `uv run python ...`, or activate `.venv` first.) Only the service needs
`LOANS_DATABASE_URL`; the other processes and the commands below talk to it over
the hub.

Operator commands, in a fourth terminal with the same `LOANS_HUB_URL`:

```bash
python -m examples.loans loan create --lender L1 --borrower B1 --principal 1000 \
    --rate 0.08 --frequency monthly --start 2026-01-01 --first-due 2026-02-01 \
    --maturity 2027-01-01
python -m examples.loans loan list [--lender L1] [--borrower B1] [--active]
python -m examples.loans loan show <loan-id>
python -m examples.loans payment record <loan-id> --amount 300 --principal 250 \
    --interest 50 --date 2026-02-01 [--reference <retry-key>]
python -m examples.loans payment correct <payment-id> --amount -50 --principal -50
python -m examples.loans loan close <loan-id>
python -m examples.loans loan roll-over <loan-id>
python -m examples.loans loan delete <loan-id>
python -m examples.loans monitor --once [--today 2027-03-01]
python -m examples.loans monitor          # every LOANS_MONITOR_INTERVAL seconds
```

A refused request prints `error: <reason>` and exits with 1. `--quiet` on the
commands that create something prints only the new id, for scripts. `--today`
on the monitor checks as if it were that date, to look ahead; the service always
uses the real date.

## The walkthrough

`examples/loans/demo.sh` runs these steps against a running service (start the
three processes above first, then run it from the repository root in a fourth
terminal with the same settings). Watch the accounting and notifications
terminals as it goes.

1. Create loan A (started a year ago, matures today) and loan B (starts today).
2. Pay 300 on A (250 principal, 50 interest): balance 750, next due a month on.
3. Try to pay 900 on A: refused, nothing changes.
4. Correct the first payment by −50: balance 800.
5. Repeat step 2 with the same `--reference`: you get the same payment back.
6. Run the monitor: a payment-due alert for A, none for B.
7. Roll over A: a new loan for the 800 still owed, maturing in a year.
8. Pay off B: the monitor reports it can be closed; close it; a further payment
   is refused.
9. Pay the new loan, then try to delete it (refused: it has payments); create and
   delete loan C; list the loans.
10. Look ahead with `--today`: nothing due in a month, the new loan due in two.

The script takes a few seconds. Running it again adds more loans next to the
first ones; use a new `?schema=` in `LOANS_DATABASE_URL` for a clean start.

**Switching hub.** Stop the processes, set
`LOANS_HUB_URL=nats://localhost:4222`, start them again and rerun the script.
Nothing else changes.

## Known limitations

* **Alerts aren't stored.** The monitor publishes them straight to the hub: a
  subscriber that isn't running at the time misses them, and each run sends them
  at most once. A later run sends them again while the loan still needs one, so
  treat repeats as harmless.
* **Subscribers catch up from the current state, not a replay.** On start, a feed
  loads the records as they are now; changes made while it was stopped are part
  of that state, not reported one by one. A real ledger would also keep its own
  position.
* **Interest isn't calculated.** The rate is recorded, and the interest portion of
  a payment is whatever the operator enters.
* **No authentication.** Anyone who can reach the hub can send commands, and the
  actor is whatever the client says. Restrict the hub with its own users.

## Tests

`uv run pytest examples` runs the sample's tests on the in-memory backends; with
the `RECORDHUB_TEST_*` variables from the main README set, they also run against
PostgreSQL, RabbitMQ and NATS in every combination.

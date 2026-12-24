#!/usr/bin/env bash
# The loans walkthrough (see README.md). Run from the repository root, with the
# service, accounting and notifications already running in other terminals and the
# same LOANS_* settings exported here. Each step prints what to look for.
set -euo pipefail

loans() { uv run --quiet python -m examples.loans "$@"; }
# A date relative to today, in whole months (negative for the past).
months() {
  uv run --quiet python -c "from datetime import date; from examples.loans.rules import add_months; print(add_months(date.today(), $1))"
}
step() { printf '\n=== %s\n' "$*"; }
run_id=$(date +%s)  # keeps retry references unique between runs
today=$(months 0)

step "1. Create loan A (a year ago, matures today) and loan B (starts today)"
a=$(loans loan create --lender L1 --borrower B1 --principal 1000 --rate 0.08 \
  --frequency monthly --start "$(months -12)" --first-due "$(months -11)" --maturity "$today" --quiet)
b=$(loans loan create --lender L2 --borrower B2 --principal 500 --rate 0.05 \
  --frequency monthly --start "$today" --first-due "$(months 1)" --maturity "$(months 12)" --quiet)
echo "A = $a"
echo "B = $b"

step "2. Pay 300 on A (250 principal, 50 interest): balance 750, next due moves one month"
p1=$(loans payment record "$a" --amount 300 --principal 250 --interest 50 --date "$today" \
  --reference "demo-$run_id-1" --quiet)
loans loan show "$a"

step "3. Try to pay 900 principal on A: rejected, nothing changes"
loans payment record "$a" --amount 900 --principal 900 --date "$today" || true

step "4. Correct the first payment by -50 principal: balance back to 800"
loans payment correct "$p1" --amount -50 --principal -50

step "5. Retry step 2 with the same reference: the same payment, not a new one"
again=$(loans payment record "$a" --amount 300 --principal 250 --interest 50 --date "$today" \
  --reference "demo-$run_id-1" --quiet)
echo "first $p1, retry $again"

step "6. Run the monitor: a payment-due alert for A; nothing for B"
loans monitor --once

step "7. Roll over A: a new 12-month loan for the 800 still owed"
new=$(loans loan roll-over "$a" --quiet)
loans loan show "$new"

step "8. Pay off B, see the payoff alert, close it; a later payment is rejected"
loans payment record "$b" --amount 500 --principal 500 --date "$today"
loans monitor --once
loans loan close "$b"
loans payment record "$b" --amount 1 --principal 1 --date "$today" || true

step "9. Pay the new loan, then try to delete it (rejected); create and delete loan C"
loans payment record "$new" --amount 50 --principal 50 --date "$today"
loans loan delete "$new" || true
c=$(loans loan create --lender L3 --borrower B3 --principal 10 --rate 0 \
  --frequency quarterly --start "$today" --first-due "$(months 3)" --maturity "$(months 12)" --quiet)
loans loan delete "$c"
loans loan list

step "10. Look ahead: one month ahead nothing is due; two months ahead the new loan is"
loans monitor --once --today "$(months 1)"
loans monitor --once --today "$(months 2)"

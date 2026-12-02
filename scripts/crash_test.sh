#!/usr/bin/env bash
# Crash recovery: kill -9 the worker in the middle of a backlog, restart it, and prove
# that every event took effect exactly once. Needs `make up` and `make app-up`.
#
#   make crash-test
#   COUNT=50000 KILL_AFTER=6 make crash-test
set -euo pipefail

RUN="${RUN:-crash$(date +%s)}"
COUNT="${COUNT:-20000}"
KILL_AFTER="${KILL_AFTER:-4}"
TIMEOUT="${TIMEOUT:-300}"
RUN_FILTER="event_id LIKE '${RUN}\\_%'"

dc() { docker compose --profile app "$@"; }
psql_q() {
  docker compose exec -T postgres psql -U finpulse -d finpulse -t -A -c "$1"
}
processed() {
  psql_q "SELECT count(*) FROM processed_events WHERE $RUN_FILTER"
}
total_balance() {
  psql_q "SELECT sum(balance) FROM accounts WHERE account_id LIKE 'acc_%'"
}

dc ps --status running --services | grep -x worker >/dev/null || {
  echo "the worker container is not running: start it with 'make app-up'"
  exit 1
}

echo "1/5 baseline money: run '$RUN', $COUNT events"
before=$(total_balance)

echo "2/5 stop the worker and queue the events"
dc stop worker >/dev/null
uv run python scripts/send_events.py --run "$RUN" --count "$COUNT"

echo "3/5 start the worker, then kill -9 it after ${KILL_AFTER}s"
dc start worker >/dev/null
sleep "$KILL_AFTER"
kill_time=$(date -u +%Y-%m-%dT%H:%M:%SZ)
dc kill -s SIGKILL worker >/dev/null
done_at_kill=$(processed)
if [ "$done_at_kill" -eq 0 ] || [ "$done_at_kill" -ge "$COUNT" ]; then
  echo "the kill missed the middle of the run ($done_at_kill of $COUNT done)."
  echo "change KILL_AFTER or COUNT and rerun."
  dc start worker >/dev/null
  exit 2
fi

echo "4/5 restart the worker and wait for the backlog to drain"
dc start worker >/dev/null
deadline=$((SECONDS + TIMEOUT))
until [ "$(processed)" -ge "$COUNT" ]; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "timeout: $(processed) of $COUNT processed after ${TIMEOUT}s"
    exit 1
  fi
  sleep 2
done

echo "5/5 verify"
processed_total=$(processed)
applied=$(psql_q \
  "SELECT count(*) FROM processed_events WHERE $RUN_FILTER AND status = 'applied'")
ledger=$(psql_q "SELECT count(*) FROM ledger_entries WHERE $RUN_FILTER")
after=$(total_balance)
mismatches=$(psql_q \
  "SELECT count(*) FROM account_reconciliation WHERE balance <> expected")
duplicates=$(dc logs --since "$kill_time" worker 2>&1 |
  grep -c -- '-> duplicate' || true)

fail=0
check() {
  local label="$1" expected="$2" actual="$3" mark="ok"
  if [ "$expected" != "$actual" ]; then
    mark="FAIL"
    fail=1
  fi
  printf '  %-28s %-12s %-12s %s\n' "$label" "$expected" "$actual" "$mark"
}

printf '\n  %-28s %-12s %-12s\n' "check" "expected" "actual"
check "events processed" "$COUNT" "$processed_total"
check "events applied" "$COUNT" "$applied"
check "ledger entries" "$((COUNT * 2))" "$ledger"
check "total balance unchanged" "$before" "$after"
check "reconciliation mismatches" "0" "$mismatches"
printf '  %-28s %s\n' "processed when killed" "$done_at_kill of $COUNT"
printf '  %-28s %s\n' "redelivered after the crash" "$duplicates"

if [ "$fail" -ne 0 ]; then
  echo "RESULT: FAIL"
  exit 1
fi
if [ "$duplicates" -eq 0 ]; then
  echo "RESULT: INCONCLUSIVE (the crash did not cause any redelivery)"
  exit 2
fi
echo "RESULT: PASS"

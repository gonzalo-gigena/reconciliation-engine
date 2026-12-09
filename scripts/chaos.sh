#!/usr/bin/env bash
# Phase 7, scaled down (docs/PLAN.md §6): the same payments.events traffic is consumed twice,
# once cleanly and once with faults, and the two databases must end up identical.
# Faults: consumers killed with SIGKILL (mid-transaction, before the offset commit), the
# broker restarted, Postgres restarted. Uses the local compose stack; destroys the
# payments.events topic and the recon_clean / recon_chaos databases.
#
#   N=50000 scripts/chaos.sh
#
# Records are produced once with rpk, so both runs read identical bytes, offsets and broker
# timestamps. Not covered here: a real Postgres failover (needs a replica), the 5 M / 10x peak
# volume and the 60 s lag target (need production-like hardware), settlement ingest.
set -euo pipefail
cd "$(dirname "$0")/.."

N=${N:-50000}
DAY=${DAY:-$(date -u -v-1d +%F 2>/dev/null || date -u -d yesterday +%F)} # within the 90 d window
BIN=target/release/recon
WORK=$(mktemp -d)
PIDS=()
LAST=
kill_all() { [[ ${#PIDS[@]} -eq 0 ]] || kill -9 "${PIDS[@]}" 2>/dev/null || true; PIDS=(); }
trap 'kill_all; rm -rf "$WORK"' EXIT

dc() { docker compose "$@"; }
psql_() { dc exec -T postgres psql -U recon -v ON_ERROR_STOP=1 -Atq "$@"; }
log() { echo "[$(date +%T)] $*"; }

wait_pg() { until psql_ -c 'SELECT 1' >/dev/null 2>&1; do sleep 1; done; }
wait_kafka() { until dc exec -T redpanda rpk cluster health 2>/dev/null | grep -q 'Healthy:.*true'; do sleep 1; done; }

# Offsets committed in Postgres (the consumer's source of truth), summed over partitions.
done_count() { psql_ -d "$1" -c "SELECT coalesce(sum(committed_offset), 0) FROM consumer_watermarks WHERE topic = 'payments.events'" 2>/dev/null || echo 0; }

fresh_db() {
  psql_ -c "DROP DATABASE IF EXISTS $1 WITH (FORCE)" -c "CREATE DATABASE $1"
  for f in migrations/*.sql; do psql_ -d "$1" <"$f"; done
}

start_consumer() { # db group; sets LAST to the pid
  DATABASE_URL="postgres://recon:recon@localhost:55432/$1" CONSUMER_GROUP=$2 \
    "$BIN" consume >>"$WORK/$1.log" 2>&1 &
  LAST=$!
  disown "$LAST" # no "Killed: 9" job noise when the script kills it
  PIDS+=("$LAST")
}

wait_drained() { # db total
  local start=$SECONDS
  until [[ $(done_count "$1") -ge $2 ]]; do
    if ((SECONDS - start > 900)); then log "timeout: $(done_count "$1")/$2"; tail -20 "$WORK/$1.log"; exit 1; fi
    sleep 1
  done
}

# Waits until the run has processed `pct` percent of `total`.
at_pct() { until [[ $(done_count "$1") -ge $(($2 * $3 / 100)) ]]; do sleep 0.2; done; }

# Everything the consumer decides, independent of ids it generates itself.
fingerprint() {
  psql_ -d "$1" <<'SQL'
SELECT 'transactions', count(*), coalesce(sum(amount_cents), 0),
       md5(coalesce(string_agg(payment_id || ':' || event_type || ':' || amount_cents || ':' || event_id, ',' ORDER BY payment_id), ''))
FROM transactions;
SELECT 'processed_events', count(*), count(*) FILTER (WHERE outcome = 'dlq'),
       md5(coalesce(string_agg(event_id || ':' || outcome, ',' ORDER BY event_id), ''))
FROM processed_events;
SELECT 'pending_events', count(*), 0, md5(coalesce(string_agg(event_id::text, ',' ORDER BY event_id), ''))
FROM pending_events;
SELECT 'dlq', count(*), count(DISTINCT (payload->>'source_partition', payload->>'source_offset')),
       md5(coalesce(string_agg(payload->>'reason_code' || '@' || (payload->>'source_partition') || ':' || (payload->>'source_offset'),
                               ',' ORDER BY (payload->>'source_partition')::int, (payload->>'source_offset')::bigint), ''))
FROM outbox WHERE topic = 'payments.events.dlq';
SELECT 'exceptions', count(*), coalesce(sum(difference_cents), 0),
       md5(coalesce(string_agg(category || ':' || coalesce(payment_id, ''), ',' ORDER BY category, payment_id), ''))
FROM exceptions;
SQL
}

log "building"
cargo build --release -q
wait_pg
wait_kafka

log "producing $N captures (+refunds, +invalid cases) for $DAY"
"$BIN" simulate --date "$DAY" --count "$N" --out "$WORK/records.txt" >/dev/null
TOTAL=$(wc -l <"$WORK/records.txt" | tr -d ' ')
dc exec -T redpanda rpk topic delete payments.events >/dev/null 2>&1 || true
scripts/create-topics.sh >/dev/null
dc exec -T redpanda rpk topic produce payments.events -f '%k %v\n' <"$WORK/records.txt" >/dev/null
log "produced $TOTAL records"

log "clean run"
fresh_db recon_clean
t0=$SECONDS
start_consumer recon_clean "clean-$$"
wait_drained recon_clean "$TOTAL"
log "clean run drained in $((SECONDS - t0)) s ($((TOTAL / (SECONDS - t0 + 1))) rec/s)"
kill_all

log "chaos run: 2 consumers"
fresh_db recon_chaos
G="chaos-$$"
t0=$SECONDS
start_consumer recon_chaos "$G"; a=$LAST
start_consumer recon_chaos "$G"; b=$LAST

at_pct recon_chaos "$TOTAL" 15
log "SIGKILL consumer A, start A'"
kill -9 "$a"
start_consumer recon_chaos "$G"; a=$LAST

at_pct recon_chaos "$TOTAL" 35
log "restart broker"
dc restart redpanda >/dev/null

at_pct recon_chaos "$TOTAL" 55
log "restart postgres"
dc restart postgres >/dev/null
wait_pg

at_pct recon_chaos "$TOTAL" 75
log "SIGKILL both consumers, start two new ones"
kill -9 "$a" "$b"
start_consumer recon_chaos "$G"
start_consumer recon_chaos "$G"

wait_drained recon_chaos "$TOTAL"
log "chaos run drained in $((SECONDS - t0)) s"

fingerprint recon_clean >"$WORK/clean.txt"
fingerprint recon_chaos >"$WORK/chaos.txt"
cat "$WORK/clean.txt"
if ! diff -u "$WORK/clean.txt" "$WORK/chaos.txt"; then
  log "FAIL: the chaos run differs from the clean run"
  exit 1
fi
# No record may be lost: every captured payment and refund is stored.
stored=$(psql_ -d recon_chaos -c "SELECT count(*) FROM transactions")
expected=$((N + N / 10))
[[ $stored -eq $expected ]] || { log "FAIL: $stored transactions stored, want $expected"; exit 1; }
log "PASS: identical end state, $stored transactions, no loss or duplicates"

#!/usr/bin/env bash
# Creates the Kafka topics of docs/PLAN.md §5.1 on the local compose Redpanda. Idempotent.
set -euo pipefail
day=86400000
rpk() { docker compose exec -T redpanda rpk "$@"; }
create() { rpk topic create "$@" 2>&1 | grep -v TOPIC_ALREADY_EXISTS || true; }
create payments.events          -p 24 -c retention.ms=$((7 * day))
create payments.events.dlq      -p 6  -c retention.ms=$((30 * day))
create recon.ledger-adjustments -p 12 -c retention.ms=$((30 * day))
create recon.day-closed         -p 6  -c cleanup.policy=compact
rpk topic list

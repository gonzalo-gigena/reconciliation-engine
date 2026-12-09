# reconciliation-engine

Reconciles internal payment events (from Kafka) against provider settlement files, at millions of
transactions per day. It records matches, turns differences into exceptions and publishes ledger
adjustments. It is written in Rust and uses Postgres and Kafka.

The full design, contracts and decision log are in [`docs/PLAN.md`](docs/PLAN.md). This README
covers the overview and how to run the engine.

## Architecture

How a settlement file flows through the engine:

![Settlement file flow](docs/architecture.svg)

Components and data stores:

```mermaid
flowchart LR
    P[payments producer<br/>or recon simulate] -->|payments.events<br/>24 partitions| C[recon consume]
    F[provider settlement file] -->|recon ingest / POST /files| I[ingest]

    subgraph PG[Postgres]
        T[(transactions<br/>pending_events<br/>processed_events<br/>consumer_watermarks)]
        S[(source_files<br/>settlement_lines<br/>rejected_lines)]
        R[(runs<br/>matches<br/>exceptions<br/>adjustments)]
        O[(outbox)]
    end

    C -->|valid, per-partition batch txn| T
    C -->|invalid → DLQ record| O
    I -->|raw copy| RS[(raw store)]
    I -->|chunked UNNEST insert| S

    W[recon worker] -->|schedule eligible groups,<br/>lease + fencing token| R
    T --> W
    S --> W

    API[recon serve<br/>/api/v1, /metrics] --> R
    API -->|resolutions| O
    CL[recon close] -->|day-closed| O

    O --> RL[recon relay]
    RL -->|payments.events.dlq| K1[ops]
    RL -->|recon.ledger-adjustments| K2[ledger]
    RL -->|recon.day-closed| K3[payouts / finance]
```

The binary runs one role per process. Run as many copies of each as you need:

| Command | Role | Source |
|---|---|---|
| `recon consume` | Reads `payments.events`. Validates the envelope and data (including a PAN scan), deduplicates, parks refunds that arrive before their capture, and writes each partition's batch in **one transaction**. The Kafka offset is committed after that transaction. Invalid records go to the DLQ through the outbox. | `kafka.rs`, `consumer.rs`, `contract.rs` |
| `recon ingest` | Loads a settlement file: copies it to the raw store, checks sha256 and revision, inserts lines in resumable chunks and checks the trailer. A corrected file (`revision + 1`) supersedes the previous revision and queues a new run. | `ingest.rs`, `card_processor.rs` |
| `recon worker` | Queues a `(provider, business_date)` group once its watermarks show all events are in (§3.5). It claims runs with `SKIP LOCKED` and a lease, then writes results in one fenced transaction. | `runs.rs`, `matcher.rs` |
| `recon relay` | Publishes outbox rows (DLQ, ledger adjustments, day-closed) to Kafka. Delivery is at-least-once. | `outbox.rs` |
| `recon serve` | Ops HTTP API: files, runs, exceptions, resolutions and match rules, with idempotency keys and OpenAPI. Also serves `/healthz`, `/readyz` and `/metrics` (Prometheus, alerts included). | `api.rs`, `metrics.rs` |
| `recon close` | Makes a day final and emits `recon.day-closed`. Late events become exceptions on the open day. | `runs.rs` |
| `recon redrive` | Re-publishes DLQ'd records for one reason code. | `outbox.rs` |
| `recon maintain` | Daily job: purges old dedupe and idempotency rows and creates monthly partitions. | `maintain.rs` |
| `recon simulate` | Generates synthetic events: valid ones plus every invalid case. | `simulate.rs` |

**Matching rules** (`matcher.rs`, pure functions with no I/O). Each group also looks at days D−1 and D+1:

- **R1:** same reference and same amount.
- **R2:** a line with no reference and a unique amount match in both directions.
- **R3:** one payment split across several lines with the same reference.
- **R4:** a batch line equals the sum of `net` of the lines with its value date.

The matcher never guesses. Anything left unmatched becomes an exception.

**Money** is `Cents(i64)`, and totals are `Total(i128)`. Floats are banned in three places: in the
crate (`clippy.toml` plus `#![deny]` lints), in migrations (`scripts/check-migrations.sh`, all
amounts are `BIGINT`) and in JSON, where amounts must be integers.

**Delivery guarantees:** see PLAN §3.2 and §5.1.

- Database writes and their outbox messages commit in one transaction, so nothing is half-written.
- Transient errors are retried and never sent to the DLQ.
- A worker that lost its lease cannot commit, because its fencing token is stale.

### Layout

```
src/            one crate: lib (modules above) + main.rs (CLI, env settings)
migrations/     SQL schema, applied in order (0001..0005)
tests/          integration tests against a real Postgres (ingest, events, api)
scripts/        create-topics.sh, check-migrations.sh, chaos.sh
docs/PLAN.md    design, contracts, settings, phase log
```

## Running locally

Requirements:

- Rust 1.85 or later.
- Docker with Compose.
- A C toolchain plus `make`. `rdkafka` builds librdkafka from source.
- `psql` is optional. The steps below run it inside the container.

```sh
# 1. Postgres 17 (localhost:55432) and Redpanda (localhost:9092)
docker compose up -d

# 2. Schema
for f in migrations/*.sql; do docker compose exec -T postgres psql -U recon -v ON_ERROR_STOP=1 -q < "$f"; done

# 3. Kafka topics (idempotent)
scripts/create-topics.sh

# 4. Build
cargo build --release
export DATABASE_URL=postgres://recon:recon@localhost:55432/recon
```

Run each process in its own terminal:

```sh
target/release/recon consume
target/release/recon relay
target/release/recon worker

# API: tokens are configured as caller:roles:sha256(token)
TOKEN=dev-secret
export API_TOKENS="ops:read+write+rules:$(printf %s "$TOKEN" | shasum -a 256 | cut -d' ' -f1)"
target/release/recon serve        # http://127.0.0.1:8080
```

Feed it data:

```sh
# Synthetic payment events for yesterday (UTC)
target/release/recon simulate --date "$(date -u -v-1d +%F)" --count 1000

# A settlement file (CARD_PROCESSOR format, see src/card_processor.rs)
target/release/recon ingest settlement.csv --provider CARD_PROCESSOR --date 2026-12-08 --kind settlement --revision 1

# Look at the results
curl -H "Authorization: Bearer $TOKEN" 'http://127.0.0.1:8080/api/v1/exceptions?limit=20'
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/metrics   # only /healthz and /readyz skip auth

# Finalize the day
target/release/recon close --provider CARD_PROCESSOR --date 2026-12-08
```

The API description is served at `/api/v1/openapi.json`. The usage text at the top of `src/main.rs` lists every environment variable and its
default. PLAN §7 gives the valid ranges. An invalid setting makes startup fail.

## Tests

```sh
# Unit tests only (money, contract, matcher, metrics alerts, adapter, simulator)
cargo test --lib

# Everything, including integration tests against Postgres
docker compose up -d postgres
DATABASE_URL=postgres://recon:recon@localhost:55432/recon cargo test
```

- **Unit tests** live next to the code. They include proptests for money parsing and formatting,
  every reason code of the event contract, per-rule matcher tests and the alert thresholds.
- **Integration tests** (`tests/`) need Postgres. Each test creates its own throwaway database
  and runs the migrations on it. Without `DATABASE_URL` they print `SKIP` and pass, so plain
  `cargo test` works without Docker.
  - `ingest.rs`: duplicate, truncated and resumed files, revision supersede, trailer checks.
  - `events.rs`: duplicates, the DLQ, refunds before captures, orphan TTL, fencing, late events.
    It also checks that batched consumption matches one-by-one consumption.
  - `api.rs`: auth roles, idempotency replay, `409` and `422` responses, partial adjustments,
    the OpenAPI document and `/metrics`.

CI (`.github/workflows/ci.yml`) runs these checks. Run them before you push:

```sh
scripts/check-migrations.sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

### Load and chaos run

`scripts/chaos.sh` needs the full compose stack. It produces the same records once and consumes
them twice into two databases:

- **Clean run:** one consumer, no faults.
- **Chaos run:** two consumers, with these faults:
  - a consumer is SIGKILLed;
  - the broker restarts;
  - Postgres restarts;
  - both consumers are SIGKILLed.

The script fails unless both databases end in the same state, with no lost or duplicated rows.

```sh
N=50000 scripts/chaos.sh
```

This run is destructive. It recreates the `payments.events` topic and the `recon_clean` and
`recon_chaos` databases.

## License

[MIT](LICENSE)

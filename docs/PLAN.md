# Reconciliation Engine — Plan v3

Source design: "Reconciliation Engine, Step by Step" artifact.
Target: millions of transactions/day, Rust, Postgres, Kafka.
Status: Phases 0–6 implemented on branch `feat/recon-engine`; Phase 7 scaled down locally (`scripts/chaos.sh`); consumer batching done (~870 records/s with one consumer). Next: Phase 7 at full scale on staging.

**Decisions (2026-12-08):**
- Currency is USD only.
- The maximum transaction amount is a setting.
- The upstream payment producer does not exist yet. We own the event contract and ship a simulator.
- All times are UTC.
- Providers are generic US providers (§8).
- A day that has been closed is final. Late events become exceptions on the current open day (§3.4).

**Phase 4 decisions (2026-12-08):**
- Closing a day is an explicit step (`recon close`), not automatic after a run, because a corrected file can still arrive. It needs the group's latest run to be `done`.
- A provider's ruleset version is its number of `match_rules` rows. Rows are append-only, and a run uses the first N rows. Migration 0004 seeds the four default rules for `CARD_PROCESSOR`.
- Expected-file SLA (§3.5.1) is simplified to "a settlement file is loaded". The `file_missing` alert comes in Phase 6.
- A redrive is marked by a Kafka header (`x-redrive`). A plain redelivery of a DLQ'd event is a duplicate; only a redrive retries it. Redrive keeps the original key and broker timestamp.
- A transient DB error retries the record inline (since 2026-12-09: the whole batch), which pauses every partition the instance owns.
- Run exceptions belong to one group: the payment's date if there is a payment, otherwise the line's. A match in a neighbouring day cancels the other group's open exception.
- Late *settlement lines* for a closed day are not handled yet (only late events are).

**Phase 5 decisions (2026-12-08):**
- Auth is static service tokens until an identity provider exists: `API_TOKENS` lists `caller:role+role:sha256(token)`, so only hashes are configured. OIDC replaces `api::parse_tokens` and `api::authenticate`. Roles are `read`, `write`, `rules`.
- `POST /files` takes the raw file as the body and `provider`, `date`, `kind`, `revision` as query parameters. It loads the file before answering (`201`). The idempotency hash covers the parameters and the file's sha256.
- Idempotency: the claim row is committed first (it is what makes a concurrent retry see `409`). The handler's writes and the stored response then commit in **one transaction**. A 4xx is stored and replayed like a success; a 5xx releases the key so the client can retry. An unfinished claim older than 15 min (crashed handler) may be taken over by a request with the same body.
- Adjustment accounts, from the sign of `difference_cents`: positive (the provider has more than we booked) debits `provider_clearing:<provider>` and credits `recon_suspense`; negative is the reverse. The currency is the first `ALLOWED_CURRENCIES` entry (USD).
- `rematch` queues a run of the exception's group with the current rules (`409 group_closed` on a closed day). The exception stays open until that run replaces it.
- A row lock and a sum must be separate statements: under READ COMMITTED, a subquery in the `FOR UPDATE` statement reads the snapshot from before the lock wait. Both the remaining-amount check and rule version bumps lock first, then read.
- `/readyz` checks Postgres only; the API process never talks to Kafka (its writes go through the outbox). `/metrics` comes in Phase 6. The OpenAPI document is served at `/api/v1/openapi.json`.

**Phase 6 decisions (2026-12-09):**
- Every metric is read from Postgres at scrape time (`GET /metrics` on the API process), so one scrape covers the whole system. A dead consumer or relay shows up as stale numbers, not as a missing series. Ages use the database clock, the same clock that stamped the rows, so host clock skew cannot fire or hide an alert.
- Alerts are evaluated in Rust by a pure function (`metrics::alerts`) and exported as `recon_alert{alert,...} 1`. Prometheus needs one routing rule (`recon_alert == 1`). This keeps thresholds unit-tested with `cargo test` instead of `promtool`.
- Consumer lag is in messages: every 15 s the consumer records each owned partition's broker high-water mark (`consumer_watermarks.high_water_offset`), and lag is that minus the committed offset. If the check goes stale (`consumer_stale`), the lag number is not trusted.
- File SLA: a provider is expected to send a settlement file every day from its first file on, due `FILE_SLA_SECS` after the end of the day. A provider that never sent a file is not tracked.
- Match-rate drop: the latest reconciled day against the mean of up to 7 earlier days; it needs at least 3 earlier days. A day without transactions is skipped, not counted as 0 %.
- An `outbox_stuck` alert was added (oldest unpublished row): the DLQ and ledger adjustments both depend on the relay.
- No in-process latency histograms yet, so no file uses floats. They come with the `metrics` crate when a latency SLO exists.
- `recon maintain` (run daily) deletes `processed_events` older than 14 days and expired `idempotency_keys` in batches of 10k. It also creates monthly partitions of `transactions` and `settlement_lines` for the next 2 months. The current month is never created, because the DEFAULT partition may already hold its rows; data from before the first run stays in DEFAULT.

**Phase 7, scaled down (2026-12-09):**
- `scripts/chaos.sh` uses existing tools instead of new code: `rpk topic produce` for load (from `recon simulate --out`), `docker compose restart` and `kill -9` for faults, and SQL fingerprints for the comparison. Records are produced once, so the clean run and the faulted run read identical bytes, offsets and broker timestamps.
- Faults: a consumer SIGKILLed at 15 %, a broker restart at 35 %, a Postgres restart at 55 %, both consumers SIGKILLed at 75 %. Two consumers share the group, so rebalances are covered.
- Result with `N=5000` (5,523 records, 23 invalid): **identical end state** across transactions, processed events, pending events, DLQ and exceptions. No loss, no duplicates.
- **Finding: one consumer handles ~400 records/s**, below the 600 msg/s design peak (§2), because each record is its own transaction. Fixed by batching (below).
- Finding: after a SIGKILL its partitions are idle for ~45 s (the group session timeout). Fixed: 10 s (below).
- Not covered locally: a real Postgres failover (needs a replica), 5 M transactions at 10× peak, the 60 s lag target, settlement ingest under faults. These need staging.

**Consumer batching (2026-12-09):**
- The consumer buffers records per partition and handles each partition's run as **one transaction** (`consumer::handle_batch`). A batch closes at `CONSUMER_BATCH` records (500) or `CONSUMER_BATCH_MS` (100 ms) after the first buffered record, whichever comes first, and at partition EOF. One deadline covers the whole buffer, so a batch can close early but never late. The Kafka offset (last + 1) is committed after the transaction commits.
- Records run in offset order through the same per-record code as before, on the same transaction, so each sees what the earlier ones wrote. Records that affect each other (same `event_id` twice, same `payment_id` with other content, a refund parked and then released by a later capture, the over-refund sum) get the outcome they got one at a time. `tests/events.rs` checks this by running the same records batched and one by one and comparing outcomes and end state.
- No SAVEPOINT per record. A permanent outcome (DLQ, duplicate) is decided before that record writes anything, so a failing statement can only be a database error. That rolls back the whole batch, which is retried with backoff; nothing is committed and nothing goes to the DLQ. A record that fails every time stalls its batch, as it stalled its partition before.
- The watermark (`committed_offset`, `max_occurred_at`, `caught_up`) is written once per batch in the same transaction. A batch that ends at partition EOF sets `caught_up = true` itself, so a separate EOF update can't be overwritten by a late batch.
- **Found while measuring:** the 15 s consumer-lag check (Phase 6) ran `fetch_watermarks` for every owned partition inside the consume loop. Each call waits ~0.5 s behind in-flight fetches, so consumption stopped for ~12 s every 15 s. That stall, as much as one transaction per record, caused the ~400/s. The check now runs as a separate task, one at a time.
- **Found while running `N=50000`:** the simulator's reference `REF-sim-<day>-<i>` normalizes to a 13+ digit run once `i ≥ 10000`, and ~10 % of those pass Luhn, so 4,401 valid records went to the DLQ as `pan_detected`. Dashes in the reference are now `X`.
- Result: `N=50000 scripts/chaos.sh` (55,023 records) **PASS**; clean run **774 records/s** as the script reports it (wall time including startup), ~870/s steady state. Per batch of 500: ~570 ms of database time, mostly round trips (about 8 statements per record).
- `session.timeout.ms` is **10 s** (was librdkafka's 45 s default), so a killed consumer's partitions move after ~10 s, well inside the 60 s lag target. Heartbeats run on librdkafka's own thread, so a long batch or DB retry doesn't trigger it; `max.poll.interval.ms` (300 s) covers a stuck loop. Redpanda's minimum is 6 s.

---

## 1. Review history

| Review | Score | Result |
|---|---|---|
| v1: `ecc:production-audit` | 52/100 | 6 blockers: split topics, no schema or DLQ, money type unspecified, offset commit, HTTP idempotency, PANs in raw files. Fixed in v2. |
| v2: fresh-session architect review | 66/100 | 5 blockers, 9 high, 9 medium, 2 nit. All are addressed in v3 (the table below shows where); #5 was resolved by the owner's decision (§8). |

| v2 finding | Where v3 addresses it |
|---|---|
| #1 business-key duplicates | §3.1 `payment_id` is the movement's own id, `UNIQUE`; §3.2 content hash |
| #2 late events after day close | §3.4 |
| #3 matcher runs before events are in | §3.5 watermarks |
| #4 rebalance causes a double run | §5.1: no `groups-ready` topic; Postgres `runs` table with lease and fencing |
| #6 partition key undefined or unchecked | §3.1 `root_payment_id`; §3.2 `key_mismatch` |
| #7 settlement date vs. transaction date | §3.3 `txn_date` ≠ `value_date`; ±1-day window |
| #8 gross/net/fee and sign | §3.3 |
| #9 over-adjustment | §5.2 remaining-amount check under row lock |
| #10 DLQ redrive impossible | §3.2 `outcome` column; `redrive` subcommand |
| #11 DLQ write not atomic | §5.1 DLQ goes through the outbox; transient vs. permanent errors |
| #12 pending-event races | §3.2 released in-band; sweeper scoped to owned partitions |
| #13 corrected files | §3.3 file revisions supersede |
| #14 PANs in the DLQ | §5.1 redaction |
| #15 sum headroom vs. setting | §2, §7: setting capped at 10¹², totals in i128 |
| #16 batch lines above the transaction max | §3.3 `MAX_SETTLEMENT_LINE_CENTS` |
| #17 trailer with unparseable lines | §3.3 |
| #18 validation depends on the clock | §3.1: validated against the Kafka record timestamp |
| #19 duplicated envelope fields | §5.1: `event_type` is the single source of truth |
| #20 `parse_cents` edge cases | §4 table |
| #21 lint scope | §4 crate-wide `disallowed-types` and a CI migration check |
| #22 idempotency semantics | §5.2 |
| #23 re-run semantics | §5.2 run key and supersede rule |
| #24 cuts | `groups-ready`, `read_committed` and `recon.exceptions` removed; `processed_events` as a 14-day plain table; separate `recon:rules` role |
| #25 gaps in Proves | §6 |

---

## 2. Throughput budget

| Item | Number |
|---|---|
| Volume | 1–5 M txns/day |
| Avg rate | 12–60 msg/s |
| Design peak (10× avg) | 600 msg/s |
| `payments.events` partitions | 24 |
| Settlement file size | ~1 M lines, 1–2 GB |
| Ingest | 10k-line chunks (`UNNEST` batch insert; switch to `COPY` if Phase 7 misses the target), target ≥ 50k lines/s |
| Match group in memory | ~1 M rows × ~120 B ≈ 120 MB per worker |
| Sums | Each amount is i64 and stays below 2⁵³ (§7). Totals accumulate in **i128**, so 5 M × 10¹² cannot overflow. |

The 2⁵³ cap exists because JSON consumers written in JavaScript lose precision above it.

---

## 3. Data contracts

### 3.1 Payment event `data` (the type comes from the envelope's `event_type`, §5.1)

| Field | Type | Required | Valid | Invalid → DLQ reason |
|---|---|---|---|---|
| `payment_id` | string | yes | `^[A-Za-z0-9_-]{1,64}$`. This is the **id of this money movement** (the capture id, refund id, chargeback id or reversal id), unique per movement. | `invalid_payment_id` |
| `root_payment_id` | string | every type except capture | Same pattern. **Always the original capture id**, never an intermediate movement. Must be absent on a capture. | `missing_root` / `unexpected_root` / `invalid_root_payment_id` |
| `amount_cents` | JSON **integer** (i64) | yes | `1 ..= MAX_TXN_CENTS`. Always positive; the direction comes from `event_type`. | `amount_not_integer`, `amount_non_positive`, `amount_too_large` |
| `currency` | string | yes | Listed in `ALLOWED_CURRENCIES` (default `USD`) | `unsupported_currency` |
| `provider` | enum | yes | Listed in the `PROVIDERS` setting | `unknown_provider` |
| `reference` | string | yes | After normalization (trim, uppercase, drop `-` and spaces): `^[A-Z0-9]{1,64}$` | `invalid_reference` |
| `merchant_id` | string | yes | `^[A-Za-z0-9_-]{1,64}$` | `invalid_merchant_id` |
| `occurred_at` | RFC 3339 timestamp, UTC (`Z` suffix) only | yes | Between **Kafka record timestamp − 90 d** and **record timestamp + 5 min**. Never compared with `now()`, so lag, replay or redrive cannot change whether an event is valid. | `invalid_timestamp`, `timestamp_not_utc`, `timestamp_out_of_range` |
| `metadata` | object | no | ≤ 4 KB, string values only | `metadata_rejected` |

**PAN check.** Every string field (`reference`, `merchant_id`, `metadata` values) is scanned for 13–19 digit runs that pass the Luhn check. A hit means DLQ `pan_detected`, with the value redacted (§5.1).

**Unknown fields** in `data` are ignored, not rejected. This keeps "adding an optional field" non-breaking.

**Derived by us:**
- `business_date` = UTC date of `occurred_at`.
- `signed_amount_cents` = `+` for `captured` and `chargeback_reversed`, `−` for `refunded` and `chargeback`.

### 3.2 Idempotency and ordering on consume

- **Kafka key check.** The key must equal `root_payment_id ?? payment_id`. Otherwise DLQ `key_mismatch`.
- **`processed_events`** columns: `event_id` (PK), `content_sha256`, `outcome` (`stored` or `dlq`), `processed_at`. It is a plain table (PK `event_id`); rows older than 14 days, twice Kafka's 7-day retention, are deleted in batches. Permanent duplicate protection is the unpartitioned `transaction_keys` registry, because a partitioned table cannot enforce a unique `payment_id` across partitions.
  - Same `event_id` and same hash: skip.
  - Same `event_id` and different hash: DLQ `conflicting_duplicate` plus an alert.
- **Business key.** `transactions.payment_id` is `UNIQUE`.
  - New `event_id`, same `payment_id`, same content: skip. This covers a producer retry that created a new event id.
  - New `event_id`, same `payment_id`, different content: DLQ `conflicting_duplicate`.
- **Movements without a known root.** A refund, chargeback or reversal whose root is unknown is parked in `pending_events`. It is released **in-band** when the root capture is processed, which happens on the same partition because of the key rule.
  - A sweeper moves entries older than `ORPHAN_EVENT_TTL` to the DLQ as `orphan_event`.
  - The sweeper only touches partitions this instance currently owns, and locks the root row.
- **Refund total.** `sum(refunds + chargebacks − reversals) ≤ capture`. The check runs under `SELECT … FOR UPDATE` on the root transaction row. A breach creates an `over_refund` **exception** (it is real data, so it is not DLQ'd).
- **Error classes.**
  - Permanent errors (validation, conflicts) go to the DLQ, and the offset is committed.
  - Transient errors (database down, timeouts) **never** go to the DLQ. The consumer pauses the partition and retries with backoff, without committing.

### 3.3 Settlement files and lines

**File (`source_files`).**
- `sha256 UNIQUE`: the same bytes are a duplicate.
- `UNIQUE (provider, txn_date, file_kind, revision)`. A corrected file comes in as `revision + 1`. It **supersedes** the previous revision: the old lines are marked superseded (never deleted), and a group re-run is queued (§5.2).
- If a provider re-sends a different file under the same revision, it is rejected as `409 revision_conflict`.
- Supersede happens when revision N+1 finishes loading, not when it arrives, so a rejected correction never hides a good file. The highest `loaded` revision of `(provider, txn_date, file_kind)` wins; the others become `superseded` (`superseded_by` set), their open `unparseable_line` exceptions are cancelled, and a `runs` row is queued for `(provider, txn_date)`. Until Phase 4 versions the rules, that row uses `ruleset_version = 1` and a fingerprint over the group's loaded file hashes.
- A revision number stays taken even if its file was rejected; the fix comes as the next revision.
- **Load.** The file is copied untouched into the raw store (local directory for now; the bucket with encryption replaces one function). Lines go in `CHUNK_LINES` chunks; each chunk is one transaction that inserts its lines and rejected lines (`INSERT … SELECT FROM UNNEST(arrays) ON CONFLICT DO NOTHING`, not `COPY`: one round trip per chunk without a staging table) and moves `last_line_done`, fenced on its previous value. Sending the same bytes again while the file is `received`/`loading` resumes after `last_line_done`; once it is `loaded` or `rejected` it is a `duplicate_file`.
- Lines of a `loading` or `rejected` file stay in `settlement_lines` but are inert: **matching reads only lines whose file is `loaded` and that are not `superseded`.**
- A rejected file records `reject_reason`: `bad_header`, `trailer_missing`, `trailer_malformed`, `data_after_trailer`, `trailer_count_mismatch`, `trailer_amount_mismatch`, `too_many_rejected_lines`.

**Line (produced by adapters).**

| Field | Type | Valid |
|---|---|---|
| `file_id`, `line_no` | i64, i32 | `UNIQUE (file_id, line_no)` |
| `reference` | `Option<String>` | normalized as in §3.1, or `None` (handled by R2) |
| `txn_date` | date (UTC) | The transaction's own date. **Used for grouping.** Adapters convert provider cut-offs to UTC. |
| `value_date` | date (UTC) | Settlement date (T+n). Stored, used by R4 (deposit), never used for grouping. |
| `gross_cents`, `fee_cents`, `net_cents` | i64, signed, **merchant view** (money to the merchant is `+`) | Each between `−MAX_SETTLEMENT_LINE_CENTS` and `+MAX_SETTLEMENT_LINE_CENTS`. `gross ≠ 0`. `net == gross − fee` (checked). |
| `kind` | enum | `txn` \| `batch` \| `fee` \| `adjustment`. Batch lines are allowed above `MAX_TXN_CENTS`. |
| `currency`, `provider` | as in §3.1 | |

- A batch line that does not equal the sum of its lines' `net` is a `deposit_mismatch` exception. If any difference is too large for one amount (over 2⁵³ cents), the run **fails** instead of storing a wrong number.
- R1–R3 compare the internal `amount_cents` with `gross_cents`. A fee difference is recorded on the match, not raised as an exception. R4 compares the sum of `net_cents` with the bank deposit.
- Matching for group `(provider, D)` also considers still-unmatched lines and transactions from `D−1` and `D+1`. The window is a rule parameter.

**Rejected lines and the trailer.**
- A line that fails parsing or validation is stored in `rejected_lines` with a reason. It is never dropped.
- More than `MAX_REJECTED_LINE_BPS` rejected lines means the whole file is rejected.
- In an accepted file, **each rejected line becomes an `unparseable_line` exception** (`file_id`/`file_line_no` point at the rejected line, `business_date` is the file's `txn_date`, `difference_cents = 0` because the amount is unknown).
- The trailer **line count** is checked against all lines. The trailer **amount** is checked against the parsed lines, with the count and list of rejected lines reported next to it.

### 3.4 Late events vs. closed days
A `day-closed` message is final and is never reopened. An event or line whose `business_date`/`txn_date` belongs to a closed group goes to the **current open day** of that provider as a `late_event` exception. The exception references the original date, and its resolution posts a normal adjustment.

### 3.5 When a group may run (watermarks)
A group `(provider, D)` becomes eligible only when **all** of the following hold:
1. Every expected file for `(provider, D)` is ingested, or its arrival SLA has passed, which raises a `file_missing` alert.
2. **For each of the 24 partitions,** either the committed watermark (max `occurred_at` committed) is ≥ `D + 1 day + RUN_GRACE`, or the partition is fully caught up (committed offset = high-water mark), so an idle partition can't stall the group.
3. No `pending_events` exist with `business_date = D`.

Watermarks live in `consumer_watermarks(partition, max_occurred_at, committed_offset)` and are updated in the same transaction as each batch.

---

## 4. Money rules

1. **One type:** `struct Cents(i64)`.
   - No `From<f64>`, no `as` casts. `Add` and `Sub` go through `checked_*` and return `Result`.
   - Totals use `Total(i128)`.
2. **Parsing from the string, never through a float:** `parse_cents(s, decimal_sep) -> Result<Cents, MoneyError>`. Only ASCII digits are accepted (`is_ascii_digit`, never `is_numeric`/`to_digit`). Adapters trim; `parse_cents` does not.

   | Input | Result |
   |---|---|
   | `"12.20"` | `1220` |
   | `"12.2"` | `1220` |
   | `"12"` | `1200` |
   | `"0.05"` | `5` |
   | `"00012.20"` | `1220` |
   | `"-3.00"` | `-300` (only where the adapter allows a sign) |
   | `"0.00"` | `0`. The parse succeeds; field validation then rejects zero. |
   | `"-0.00"`, `"-0"` | error `negative_zero` |
   | `"+12.20"` | error `explicit_plus` |
   | `" 12.20"`, `"12.20 "` | error `whitespace` |
   | `".5"`, `"12."` | error `malformed` |
   | `"12.205"` | error `too_many_decimals` |
   | `"1e3"`, `"NaN"`, `""`, `"12.2.0"`, `"１２.２０"` (full-width digits) | error `malformed` |
   | `"1,234.00"` | error, unless the adapter declares `,` as the thousands separator |
   | an absolute value ≥ 2⁵³ | error `out_of_range` |
3. **JSON:** amounts are integers only. `serde` with `i64` rejects `1220.0` and `"1220"`, and a test pins that behavior.
4. **Postgres:**
   - Amounts are `BIGINT` with `CHECK (amount_cents <> 0)` (or `gross_cents <> 0` on lines).
   - Upper bounds are settings, enforced in code.
   - A CI check fails if any migration contains `NUMERIC`, `REAL`, `DOUBLE` or `FLOAT`.
5. **Lint, crate-wide:**
   - `clippy.toml` sets `disallowed-types = ["f32", "f64"]`, and `#![deny(clippy::float_arithmetic, clippy::as_conversions, clippy::cast_possible_truncation)]` is set at the crate root.
   - Only `src/metrics.rs` is allowed floats (latency histograms), via `#[allow]`.
   - Ratios such as the rejected-line threshold are integer basis points.
6. **Tests:**
   - a table test of every row above;
   - a `proptest` round-trip `parse(format(c)) == c` for `c` between −(2⁵³−1) and 2⁵³−1;
   - the sum of 1 M random amounts in `Total` equals a reference i128 fold;
   - an overflow test: `checked_add` at the boundary returns `Err`.

---

## 5. Contracts

### 5.1 Kafka

**Envelope.** Its fields are the single source of truth for identity, type and version.

```json
{
  "event_id": "0193a7c2-…",
  "event_type": "payment.captured",
  "schema_version": 1,
  "produced_at": "2026-11-27T10:14:03Z",
  "producer": "payments",
  "data": { … }
}
```

| Envelope field | Valid | Invalid → DLQ reason |
|---|---|---|
| `event_id` | UUID v7 | `invalid_event_id` |
| `event_type` | `payment.captured` \| `payment.refunded` \| `payment.chargeback` \| `payment.chargeback_reversed` | `unknown_event_type` |
| `schema_version` | in the supported set (currently `{1}`) | `unsupported_schema_version` |
| `produced_at` | UTC, **at most** 5 min after the Kafka record timestamp. There is no lower bound, because an at-least-once producer may re-send the same envelope hours later. | `produced_at_skew`, `invalid_timestamp`, `timestamp_not_utc` |
| `producer` | in the `PRODUCERS` setting | `unknown_producer` |

**Topics.**

| Topic | Producer → Consumer | Key | Partitions | Retention | `data` |
|---|---|---|---|---|---|
| `payments.events` | payments (simulator for now) → recon | `root_payment_id ?? payment_id` | 24 | 7 d | §3.1 |
| `payments.events.dlq` | recon outbox → ops | same as the source | 6 | 30 d | `{original_redacted, reason_code, detail, source_partition, source_offset, failed_at}` |
| `recon.ledger-adjustments` | recon outbox → ledger | `exception_id` | 12 | 30 d | `{adjustment_id, exception_id, debit_account, credit_account, amount_cents, currency, reason_code, rule_id, rule_version}` |
| `recon.day-closed` | recon outbox → payouts/finance | `provider:business_date` | 6 | compacted | `{provider, business_date, matched_count, matched_cents, fee_cents, open_exceptions, closed_at}` |

- **Removed in v3:**
  - `recon.groups-ready` is replaced by the `runs` table below.
  - `recon.exceptions` is deferred until it has a consumer; the database and API cover it.
- **The DLQ goes through the outbox.** The DLQ record, the `processed_events` row (`outcome = dlq`) and the watermark update are written in **one Postgres transaction**, then the offset is committed. The relay publishes the record. If the DLQ publish fails, the record stays in the outbox, so nothing is lost.
- **Redaction.** Before writing to the DLQ, PAN-like values are replaced with `sha256:<hash> last4:<1234>`.
- **Redrive.** `recon redrive --reason X --since T` re-publishes from the DLQ outbox history. For those `event_id`s, the consumer treats `outcome = dlq` as "allowed to retry".
- **Producer settings:** `acks=all`, `enable.idempotence=true`, `compression.type=zstd`.
- **Consumer settings:** `enable.auto.commit=false`, `session.timeout.ms=10000`. Records are handled in per-partition batches, one transaction each, and the offset is committed after that transaction. (`read_committed` was dropped: without transactional producers it does nothing.)
- **Relay:** multiple instances may run. Each claims outbox rows with `FOR UPDATE SKIP LOCKED`. Delivery is at-least-once, so downstream consumers deduplicate on `adjustment_id` or on `provider:business_date`. That requirement is part of the contract.
- **Matching work queue:** a Postgres `runs` table, not Kafka.
  - Columns: `run_id`, `provider`, `business_date`, `ruleset_version`, `input_fingerprint`, `status`, `lease_until`, `fencing_token`.
  - Workers claim runs with `SKIP LOCKED` and renew the lease.
  - All results are written in **one transaction** that checks `fencing_token` is still current. A zombie worker's commit fails.
- **Schema evolution:** adding an optional field is allowed. Removing, renaming or retyping requires `schema_version + 1`, and both versions are accepted for one release. JSON Schemas live in `contracts/kafka/*.json`, with a contract test against the Rust types.

### 5.2 HTTP (internal ops API, `/api/v1`)

- **Auth:** OIDC service tokens. Roles: `recon:read`; `recon:write` to resolve exceptions and force runs; `recon:rules` for rule versions.
- **Bodies:** snake_case, amounts as integer cents.
- **Errors:** `{"error":{"code","message","details":[{field,code,message}]}}`.
- **Lists:** cursor pagination.
- **Documentation:** OpenAPI generated with `utoipa`.

**`Idempotency-Key`** (required on every POST that writes):

| Case | Result |
|---|---|
| Missing key | `400 missing_idempotency_key` |
| Same key, same body | The stored response is replayed |
| Same key, different body | `422 idempotency_key_reused` |
| Same key while the first request is still in flight | `409 request_in_progress` |

- Keys are scoped to `(caller, route, key)`, stored with a SHA-256 of the request body, and kept for 7 days.
- `adjustment_id = UUIDv5(caller, route, key)`, so a retried request produces the same id downstream.

| Method & path | Purpose | Success | Errors |
|---|---|---|---|
| `POST /files` | Manual upload of a provider file (the normal path is SFTP→bucket) | `201` + `Location` | `409 duplicate_file`, `409 revision_conflict`, `422 trailer_mismatch`, `413` > 5 GB |
| `GET /files/{id}` | Status, `last_line_done`, counts, rejected lines, superseded-by | `200` | `404` |
| `POST /reconciliation-runs` `{provider, business_date}` | Queue a run. Its key is `(group, ruleset_version, input_fingerprint)`, where the fingerprint covers file revisions and transaction count/sum. Same key: returns the existing run. A new key **supersedes** the previous run atomically: the old run's open exceptions are cancelled and replaced. | `202` + `Location` | `409 group_closed` (use the §3.4 late path), `422 not_eligible` (§3.5, with the reason) |
| `GET /reconciliation-runs/{id}` | Counts, match rate, rule versions, superseded-by | `200` | `404` |
| `GET /exceptions?provider=&business_date=&category=&status=&cursor=&limit=` | Work queue | `200` | `422` (`limit` 1..500) |
| `GET /exceptions/{id}` | Detail, history, prior adjustments, remaining amount | `200` | `404` |
| `POST /exceptions/{id}/resolutions` `{action: adjust\|accept\|rematch, amount_cents?, reason_code, note}` | Resolve the exception (see the rules below). | `201` | `409 already_resolved`, `422 amount_exceeds_remaining` |
| `GET /match-rules` | Active rules and versions | `200` | |
| `POST /match-rules/{id}/versions` | New version (append-only); requires `recon:rules` | `201` | `422 invalid_params` |
| `GET /healthz` / `GET /readyz` / `GET /metrics` | Liveness / Postgres and Kafka reachable / Prometheus | `200` | `/readyz` `503` |

Rules for `adjust`:
- `difference_cents = provider − internal`, signed.
- The adjustment amount must satisfy `1 ≤ amount ≤ |difference| − Σ prior adjustments`, checked under `SELECT … FOR UPDATE` on the exception row.
- The exception is resolved when the remaining amount reaches 0.
- The debit and credit accounts are derived on the server from the sign of `difference_cents`, never taken from the request.

---

## 6. Phases

| Phase | Deliverable | Proves |
|---|---|---|
| 0 ✅ | Single crate, `docker-compose` (Postgres 17, Redpanda), migrations with every `CHECK`/`UNIQUE`, `clippy.toml`, CI migration check for float types | `sqlx migrate run`; `cargo clippy -D warnings`; the CI check fails on a planted `NUMERIC` |
| 1 ✅ | `money.rs` (`Cents`, `Total`, `parse_cents`); `contract.rs` (envelope and data validation returning reason codes; PAN scan) | Every §4 table row; proptests; every §3.1/§5.1 reason code has a test |
| 2 ✅ | `matcher.rs`: pure R1–R4 with a ±1-day window and gross/fee handling; never guesses | Per-rule tests; the demo golden test; "paired + unpaired = total"; i128 sum overflow guard |
| 3 ✅ | Ingest: raw store (local now; encryption comes with the bucket), sha256, revisions and supersede, chunked `UNNEST` insert with checkpoint, trailer check, `rejected_lines` turned into exceptions, first adapter | Duplicate file; truncated file; kill and resume; corrected-file revision supersedes and re-queues the run; `net ≠ gross − fee` is rejected |
| 4 ✅ | Kafka: `simulate` (valid plus every invalid case), consumer (validate → DB or DLQ through the outbox, pending events, watermarks), `runs` worker with lease and fencing, relay, `redrive` | Duplicate delivery; business-key duplicate with a new `event_id`; poison message; key mismatch; refund before capture; orphan TTL; crash between DB and commit; DLQ publish failure; redrive; **worker killed or lease lost mid-run (zombie commit rejected)**; run deferred while lag is high; late event after day close |
| 5 ✅ | HTTP API (`axum`) and OpenAPI, auth roles, idempotency store | OpenAPI contract tests; same key + same body replays; same key + different body gives `422`; concurrent same key gives `409`; two partial adjustments cannot exceed the remaining amount |
| 6 ✅ | Metrics, health checks, alerts (file SLA, DLQ rate, consumer lag, watermark age, match-rate drop, open-exception amount) | `/metrics` scrape test; alert rules unit-tested |
| 7 (local ✅) | Load and chaos: 5 M synthetic txns plus a 1 M-line file at 10× peak, with a broker restart, Postgres failover and consumer kills during the run | Lag stays under 60 s; groups close within the SLA; final state equals a run without faults (no lost or duplicated rows) |

Dependencies: `tokio`, `axum`, `sqlx`, `rdkafka` (`cmake-build`), `serde`/`serde_json`, `uuid` (v5, v7), `chrono`, `sha2`, `csv`, `utoipa`, `metrics` + `metrics-exporter-prometheus`, `tracing`, `thiserror`. Dev-only: `proptest`, `testcontainers`.

**Deferred:**
- four-eyes approval above an adjustment threshold (add it when ops policy asks for it);
- the `recon.exceptions` topic (add it when it has a consumer);
- Avro/Protobuf with a schema registry (add it when more than two teams produce events).

## 7. Settings

| Name | Default | Valid |
|---|---|---|
| `MAX_TXN_CENTS` | `1000000000` ($10M) | `1 ..= 1000000000000` (10¹²) |
| `MAX_SETTLEMENT_LINE_CENTS` | `100000000000000` (10¹⁴) | `MAX_TXN_CENTS ..= 9007199254740991` (2⁵³−1) |
| `ALLOWED_CURRENCIES` | `USD` | ISO 4217 codes with 2 minor digits |
| `PROVIDERS` | `CARD_PROCESSOR,ACH,BANK` | non-empty list of `^[A-Z][A-Z0-9_]{1,31}$` |
| `PRODUCERS` | `payments,simulator` | non-empty list |
| `CHUNK_LINES` | `10000` | `1000 ..= 100000` |
| `MAX_REJECTED_LINE_BPS` | `10` (0.1 %) | `0 ..= 500` |
| `ORPHAN_EVENT_TTL` | `24h` | `1h ..= 7d` |
| `CONSUMER_BATCH` | `500` records per transaction | `1 ..= 10000` |
| `CONSUMER_BATCH_MS` | `100` (ms after the first buffered record) | `1 ..= 10000` |
| `RUN_GRACE` | `2h` | `0 ..= 24h` |
| `RUN_LEASE` | `5m` | `1m ..= 30m` |
| `IDEMPOTENCY_TTL` | `7d` | `1d ..= 30d` |
| `FILE_SLA_SECS` | `43200` (12 h after the end of the day) | positive |
| `ALERT_DLQ_PER_HOUR` | `50` | positive |
| `ALERT_CONSUMER_LAG` | `36000` messages (60 s at the 600 msg/s peak) | positive |
| `ALERT_CONSUMER_STALE_SECS` | `300` | positive |
| `ALERT_WATERMARK_AGE_SECS` | `3600` | positive |
| `ALERT_MATCH_RATE_DROP_BPS` | `500` | positive |
| `ALERT_OPEN_EXCEPTION_CENTS` | `1000000` ($10k) per provider | positive |
| `ALERT_OUTBOX_AGE_SECS` | `300` | positive |

Invalid settings make startup fail.

## 8. Currency vs. providers (v2 finding #5): decided 2026-12-08
Option **(a)** was chosen: USD only, with generic US providers. The Mexican names in the source artifact (PROSA, EGLOBAL, SPEI) are not used. `PROVIDERS` defaults to `CARD_PROCESSOR,ACH,BANK`. The first adapter (Phase 3) is `CARD_PROCESSOR`, using a made-up format until a real spec exists.

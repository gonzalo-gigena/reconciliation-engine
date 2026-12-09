-- Reconciliation engine schema. See docs/PLAN.md.
-- Money is BIGINT cents everywhere. Upper bounds are settings enforced in code (§4.4);
-- the database enforces what never changes: non-zero, sign, uniqueness, arithmetic identities.
-- Big tables are range-partitioned by date. Phase 0 ships DEFAULT partitions only;
-- ponytail: the monthly-partition maintenance job lands in Phase 6, before any real volume.

-- ---------------------------------------------------------------- files (§3.3)

CREATE TABLE source_files (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider       TEXT        NOT NULL CHECK (provider ~ '^[A-Z][A-Z0-9_]{1,31}$'),
    txn_date       DATE        NOT NULL,
    file_kind      TEXT        NOT NULL CHECK (file_kind IN ('settlement', 'deposit')),
    revision       INT         NOT NULL CHECK (revision >= 1),
    sha256         BYTEA       NOT NULL UNIQUE CHECK (octet_length(sha256) = 32),
    storage_uri    TEXT        NOT NULL,
    status         TEXT        NOT NULL DEFAULT 'received'
                   CHECK (status IN ('received', 'loading', 'loaded', 'rejected', 'superseded')),
    last_line_done INT         NOT NULL DEFAULT 0 CHECK (last_line_done >= 0),
    superseded_by  BIGINT      REFERENCES source_files (id),
    received_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (provider, txn_date, file_kind, revision)
);

CREATE TABLE settlement_lines (
    id          BIGINT GENERATED ALWAYS AS IDENTITY,
    file_id     BIGINT  NOT NULL REFERENCES source_files (id),
    line_no     INT     NOT NULL CHECK (line_no >= 1),
    provider    TEXT    NOT NULL,
    kind        TEXT    NOT NULL CHECK (kind IN ('txn', 'batch', 'fee', 'adjustment')),
    reference   TEXT    CHECK (reference ~ '^[A-Z0-9]{1,64}$'),
    txn_date    DATE    NOT NULL,
    value_date  DATE    NOT NULL,
    currency    CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    gross_cents BIGINT  NOT NULL CHECK (gross_cents <> 0),
    fee_cents   BIGINT  NOT NULL,
    net_cents   BIGINT  NOT NULL,
    superseded  BOOLEAN NOT NULL DEFAULT false,
    CHECK (net_cents = gross_cents - fee_cents),
    PRIMARY KEY (id, txn_date),
    -- Partition key must be in every unique constraint. txn_date is derived from the line's
    -- own content, so re-loading the same line yields the same txn_date and still collides.
    UNIQUE (file_id, line_no, txn_date)
) PARTITION BY RANGE (txn_date);
CREATE TABLE settlement_lines_default PARTITION OF settlement_lines DEFAULT;
CREATE INDEX settlement_lines_match_idx ON settlement_lines (provider, txn_date, reference, gross_cents)
    WHERE NOT superseded;

CREATE TABLE rejected_lines (
    file_id      BIGINT NOT NULL REFERENCES source_files (id),
    line_no      INT    NOT NULL CHECK (line_no >= 1),
    reason_code  TEXT   NOT NULL,
    raw_redacted TEXT   NOT NULL, -- PAN-like values replaced before insert (§5.1)
    PRIMARY KEY (file_id, line_no)
);

-- ---------------------------------------------------------------- payment events (§3.1, §3.2)

-- Business-key registry. Unpartitioned so payment_id is globally unique (§3.2).
CREATE TABLE transaction_keys (
    payment_id     TEXT   PRIMARY KEY CHECK (payment_id ~ '^[A-Za-z0-9_-]{1,64}$'),
    business_date  DATE   NOT NULL,
    content_sha256 BYTEA  NOT NULL CHECK (octet_length(content_sha256) = 32)
);

CREATE TABLE transactions (
    payment_id      TEXT        NOT NULL REFERENCES transaction_keys (payment_id),
    root_payment_id TEXT        REFERENCES transaction_keys (payment_id),
    event_id        UUID        NOT NULL,
    event_type      TEXT        NOT NULL CHECK (event_type IN
                    ('payment.captured', 'payment.refunded', 'payment.chargeback', 'payment.chargeback_reversed')),
    amount_cents    BIGINT      NOT NULL CHECK (amount_cents > 0), -- direction comes from event_type
    currency        CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    provider        TEXT        NOT NULL,
    reference       TEXT        NOT NULL CHECK (reference ~ '^[A-Z0-9]{1,64}$'),
    merchant_id     TEXT        NOT NULL,
    occurred_at     TIMESTAMPTZ NOT NULL,
    business_date   DATE        NOT NULL,
    metadata        JSONB,
    CHECK ((event_type = 'payment.captured') = (root_payment_id IS NULL)),
    PRIMARY KEY (payment_id, business_date)
) PARTITION BY RANGE (business_date);
CREATE TABLE transactions_default PARTITION OF transactions DEFAULT;
CREATE INDEX transactions_match_idx ON transactions (provider, business_date, reference, amount_cents);
CREATE INDEX transactions_root_idx ON transactions (root_payment_id) WHERE root_payment_id IS NOT NULL;

-- Short-lived dedupe window (§3.2): rows older than 14 days are deleted in batches.
-- Permanent duplicate protection is transaction_keys; this table catches DLQ'd events and
-- same-event_id-different-content conflicts while Kafka can still redeliver.
CREATE TABLE processed_events (
    event_id       UUID        PRIMARY KEY,
    content_sha256 BYTEA       NOT NULL CHECK (octet_length(content_sha256) = 32),
    outcome        TEXT        NOT NULL CHECK (outcome IN ('stored', 'dlq')),
    processed_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX processed_events_age_idx ON processed_events (processed_at);

CREATE TABLE pending_events (
    event_id        UUID        PRIMARY KEY,
    root_payment_id TEXT        NOT NULL,
    kafka_partition INT         NOT NULL CHECK (kafka_partition >= 0),
    business_date   DATE        NOT NULL,
    envelope        JSONB       NOT NULL,
    parked_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX pending_events_root_idx ON pending_events (root_payment_id);
CREATE INDEX pending_events_date_idx ON pending_events (business_date);

CREATE TABLE consumer_watermarks (
    topic            TEXT        NOT NULL,
    kafka_partition  INT         NOT NULL CHECK (kafka_partition >= 0),
    max_occurred_at  TIMESTAMPTZ,
    committed_offset BIGINT      NOT NULL CHECK (committed_offset >= 0),
    PRIMARY KEY (topic, kafka_partition)
);

-- ---------------------------------------------------------------- matching (§5.1 runs, §5.2)

CREATE TABLE match_rules (
    rule_id     TEXT        NOT NULL,
    version     INT         NOT NULL CHECK (version >= 1),
    provider    TEXT        NOT NULL,
    round       SMALLINT    NOT NULL CHECK (round BETWEEN 1 AND 4),
    params      JSONB       NOT NULL,
    active_from TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by  TEXT        NOT NULL,
    PRIMARY KEY (rule_id, version)
);

CREATE TABLE runs (
    run_id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider          TEXT        NOT NULL,
    business_date     DATE        NOT NULL,
    ruleset_version   INT         NOT NULL CHECK (ruleset_version >= 1),
    input_fingerprint BYTEA       NOT NULL CHECK (octet_length(input_fingerprint) = 32),
    status            TEXT        NOT NULL DEFAULT 'queued'
                      CHECK (status IN ('queued', 'running', 'done', 'failed', 'superseded')),
    lease_until       TIMESTAMPTZ,
    fencing_token     BIGINT      NOT NULL DEFAULT 0,
    superseded_by     BIGINT      REFERENCES runs (run_id),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (provider, business_date, ruleset_version, input_fingerprint)
);
CREATE INDEX runs_claim_idx ON runs (status, lease_until) WHERE status IN ('queued', 'running');

CREATE TABLE day_closures (
    provider      TEXT        NOT NULL,
    business_date DATE        NOT NULL,
    run_id        BIGINT      NOT NULL REFERENCES runs (run_id),
    closed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (provider, business_date) -- closed is final (§3.4)
);

CREATE TABLE matches (
    match_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       BIGINT      NOT NULL REFERENCES runs (run_id),
    rule_id      TEXT        NOT NULL,
    rule_version INT         NOT NULL,
    kind         TEXT        NOT NULL CHECK (kind IN ('one_to_one', 'one_to_many', 'aggregate')),
    fee_cents    BIGINT      NOT NULL DEFAULT 0,
    active       BOOLEAN     NOT NULL DEFAULT true, -- false once its run is superseded
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (rule_id, rule_version) REFERENCES match_rules (rule_id, version)
);

CREATE TABLE match_items (
    match_id      BIGINT  NOT NULL REFERENCES matches (match_id),
    line_id       BIGINT,
    line_txn_date DATE,
    payment_id    TEXT    REFERENCES transaction_keys (payment_id),
    active        BOOLEAN NOT NULL DEFAULT true,
    CHECK ((line_id IS NULL) = (line_txn_date IS NULL)),
    CHECK ((line_id IS NULL) <> (payment_id IS NULL)), -- exactly one side per item
    FOREIGN KEY (line_id, line_txn_date) REFERENCES settlement_lines (id, txn_date)
);
-- Each line / payment belongs to at most one active match.
CREATE UNIQUE INDEX match_items_line_once ON match_items (line_id) WHERE active AND line_id IS NOT NULL;
CREATE UNIQUE INDEX match_items_payment_once ON match_items (payment_id) WHERE active AND payment_id IS NOT NULL;

-- ---------------------------------------------------------------- exceptions and adjustments

CREATE TABLE exceptions (
    exception_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id           BIGINT      REFERENCES runs (run_id),
    category         TEXT        NOT NULL CHECK (category IN (
                     'missing_at_provider', 'missing_internal', 'amount_mismatch', 'ambiguous',
                     'over_refund', 'late_event', 'unparseable_line')),
    provider         TEXT        NOT NULL,
    business_date    DATE        NOT NULL,
    original_date    DATE,       -- set for late_event (§3.4)
    line_id          BIGINT,
    line_txn_date    DATE,
    payment_id       TEXT        REFERENCES transaction_keys (payment_id),
    difference_cents BIGINT      NOT NULL, -- provider − internal (§5.2)
    status           TEXT        NOT NULL DEFAULT 'open'
                     CHECK (status IN ('open', 'resolved', 'accepted', 'cancelled')),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((category = 'late_event') = (original_date IS NOT NULL)),
    FOREIGN KEY (line_id, line_txn_date) REFERENCES settlement_lines (id, txn_date)
);
CREATE INDEX exceptions_queue_idx ON exceptions (provider, business_date, status, category);

-- Status history is append-only; exceptions.status is the current value.
CREATE TABLE exception_events (
    exception_id BIGINT      NOT NULL REFERENCES exceptions (exception_id),
    status       TEXT        NOT NULL,
    actor        TEXT        NOT NULL,
    note         TEXT,
    at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX exception_events_idx ON exception_events (exception_id, at);

CREATE TABLE adjustments (
    adjustment_id  UUID        PRIMARY KEY, -- UUIDv5(caller, route, idempotency key) (§5.2)
    exception_id   BIGINT      NOT NULL REFERENCES exceptions (exception_id),
    amount_cents   BIGINT      NOT NULL CHECK (amount_cents > 0),
    currency       CHAR(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    debit_account  TEXT        NOT NULL,
    credit_account TEXT        NOT NULL CHECK (credit_account <> debit_account),
    reason_code    TEXT        NOT NULL,
    actor          TEXT        NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX adjustments_exception_idx ON adjustments (exception_id);

-- ---------------------------------------------------------------- delivery plumbing

CREATE TABLE idempotency_keys (
    caller         TEXT        NOT NULL,
    route          TEXT        NOT NULL,
    key            TEXT        NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
    request_sha256 BYTEA       NOT NULL CHECK (octet_length(request_sha256) = 32),
    status_code    SMALLINT,   -- NULL while the first request is in flight (→ 409)
    response       JSONB,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (caller, route, key)
);

CREATE TABLE outbox (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        TEXT        NOT NULL,
    msg_key      TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

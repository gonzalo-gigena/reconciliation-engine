-- Phase 4: consumer, runs worker, relay (docs/PLAN.md §3.2, §3.5, §5.1).

-- §3.5.2: a partition with nothing left to read cannot stall a group. Set on partition EOF,
-- cleared by every processed record.
ALTER TABLE consumer_watermarks ADD COLUMN caught_up BOOLEAN NOT NULL DEFAULT false;

-- A parked event is re-validated from the record it arrived in when its root shows up,
-- so the time checks give the same answer (§3.1) and a later DLQ can point at its source.
ALTER TABLE pending_events ADD COLUMN msg_key          TEXT;
ALTER TABLE pending_events ADD COLUMN kafka_offset     BIGINT      NOT NULL CHECK (kafka_offset >= 0);
ALTER TABLE pending_events ADD COLUMN record_timestamp TIMESTAMPTZ NOT NULL;
ALTER TABLE pending_events ALTER COLUMN envelope TYPE TEXT; -- the raw payload, byte for byte
CREATE INDEX pending_events_sweep_idx ON pending_events (kafka_partition, parked_at);

-- Redrive (§5.1) reads DLQ history from the outbox by topic, reason and time.
CREATE INDEX outbox_topic_idx ON outbox (topic, created_at);

-- Default rules. The ruleset version of a provider is how many rule rows it has: rows are
-- append-only, so every new rule version moves it up by one (runs.rs `ruleset`).
INSERT INTO match_rules (rule_id, version, provider, round, params, active_from, created_by) VALUES
    ('ref_amount',  1, 'CARD_PROCESSOR', 1, '{"window_days": 1}', '2026-01-01', 'migration'),
    ('amount_date', 1, 'CARD_PROCESSOR', 2, '{"window_days": 1}', '2026-01-01', 'migration'),
    ('split',       1, 'CARD_PROCESSOR', 3, '{"window_days": 1}', '2026-01-01', 'migration'),
    ('deposit',     1, 'CARD_PROCESSOR', 4, '{}',                 '2026-01-01', 'migration');

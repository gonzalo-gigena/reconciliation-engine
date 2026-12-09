-- Phase 6: consumer lag (docs/PLAN.md §6). The consumer records each owned partition's
-- broker high-water mark; lag = high_water_offset − committed_offset. high_water_at going
-- stale means the consumer stopped looking, so lag is unknown (alert consumer_stale).
ALTER TABLE consumer_watermarks ADD COLUMN high_water_offset BIGINT CHECK (high_water_offset >= 0);
ALTER TABLE consumer_watermarks ADD COLUMN high_water_at     TIMESTAMPTZ;

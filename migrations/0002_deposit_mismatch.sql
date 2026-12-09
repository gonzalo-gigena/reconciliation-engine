-- The aggregate round (R4) reports a batch line that does not equal the sum of its lines.
ALTER TABLE exceptions DROP CONSTRAINT exceptions_category_check;
ALTER TABLE exceptions ADD CONSTRAINT exceptions_category_check CHECK (category IN (
    'missing_at_provider', 'missing_internal', 'amount_mismatch', 'ambiguous',
    'deposit_mismatch', 'over_refund', 'late_event', 'unparseable_line'));

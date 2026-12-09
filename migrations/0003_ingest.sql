-- Phase 3 ingest (docs/PLAN.md §3.3).

-- Why a file was rejected (trailer_missing, trailer_mismatch, too_many_rejected_lines, ...).
ALTER TABLE source_files ADD COLUMN reject_reason TEXT;
ALTER TABLE source_files ADD CONSTRAINT source_files_reject_reason_check
    CHECK ((status = 'rejected') = (reject_reason IS NOT NULL));

-- An unparseable_line exception points at its rejected line; rejected lines never reach
-- settlement_lines, so line_id cannot carry it.
ALTER TABLE exceptions ADD COLUMN file_id BIGINT;
ALTER TABLE exceptions ADD COLUMN file_line_no INT;
ALTER TABLE exceptions ADD CONSTRAINT exceptions_rejected_line_fkey
    FOREIGN KEY (file_id, file_line_no) REFERENCES rejected_lines (file_id, line_no);
ALTER TABLE exceptions ADD CONSTRAINT exceptions_rejected_line_check
    CHECK ((category = 'unparseable_line') = (file_id IS NOT NULL AND file_line_no IS NOT NULL));

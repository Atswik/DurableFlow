-- Keep the submitted maximum immutable; a manual retry grants exactly one attempt.
ALTER TABLE jobs ADD COLUMN manual_attempt_limit INTEGER CHECK (manual_attempt_limit > 0);

-- RunLedger V2 migration: retryable_failed is non-terminal (can be atomically re-claimed back
-- to in_progress on same-key retry), so only terminal step states require completed_at IS NOT NULL.
ALTER TABLE steps DROP CONSTRAINT steps_state_completed_pair;

ALTER TABLE steps
    ADD CONSTRAINT steps_state_completed_pair CHECK (
        (state IN ('in_progress', 'retryable_failed')) = (completed_at IS NULL)
    );

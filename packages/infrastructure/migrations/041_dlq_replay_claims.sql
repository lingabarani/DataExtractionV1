-- Durable, fenced replay claims. Preserve existing rows and original error evidence.
ALTER TABLE staging_dataextraction.dead_letter_queue
    ADD COLUMN IF NOT EXISTS replay_claim_id TEXT,
    ADD COLUMN IF NOT EXISTS replay_lease_until TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_replay_outcome TEXT,
    ADD COLUMN IF NOT EXISTS last_replay_note TEXT;

CREATE UNIQUE INDEX IF NOT EXISTS uq_dlq_replay_claim
    ON staging_dataextraction.dead_letter_queue (replay_claim_id)
    WHERE replay_claim_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_dlq_replay_lease
    ON staging_dataextraction.dead_letter_queue (replay_lease_until, id)
    WHERE status = 'REPLAYING';

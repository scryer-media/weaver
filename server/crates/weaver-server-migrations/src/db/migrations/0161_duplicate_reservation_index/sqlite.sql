-- Every admission looks for reservations that ran out. Only a job not yet
-- finished holds one: finishing it clears the time, so this index holds the
-- queued jobs only, while the snapshots table keeps every job ever admitted.
CREATE INDEX IF NOT EXISTS idx_duplicate_job_snapshots_reservation
    ON duplicate_job_snapshots (reservation_expires_at)
    WHERE reservation_expires_at IS NOT NULL;

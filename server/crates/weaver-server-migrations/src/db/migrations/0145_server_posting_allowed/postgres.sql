-- Whether a server may be posted to. Off for every server until the
-- operator allows it; nothing to backfill.
ALTER TABLE servers ADD COLUMN posting_allowed BOOLEAN NOT NULL DEFAULT FALSE;

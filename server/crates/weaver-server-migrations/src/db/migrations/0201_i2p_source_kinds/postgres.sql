-- An uploaded starter file is stored under its own kind, and a source that
-- is a path on the server leaves. At most 32 rows.
ALTER TABLE i2p_bootstrap_source DROP CONSTRAINT i2p_bootstrap_source_kind_check;
DELETE FROM i2p_bootstrap_source
 WHERE kind = 'file' AND location !~ '^[0-9a-fA-F]{64}$';
UPDATE i2p_bootstrap_source SET kind = 'upload' WHERE kind = 'file';
ALTER TABLE i2p_bootstrap_source
    ADD CONSTRAINT i2p_bootstrap_source_kind_check CHECK (kind IN ('https','upload'));

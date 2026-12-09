-- Torrent upload jobs: an upload job of kind 1 makes a .torrent from a
-- file or folder and may seed it. Nothing to backfill.

-- The pick and the counts range on the kind first: the posting runner and
-- the torrent maker each read only their own jobs.
DROP INDEX upload_jobs_status_staging;
CREATE INDEX upload_jobs_kind_status_staging ON upload_jobs (kind, status, staging_bytes);
CREATE INDEX upload_jobs_kind_status_id ON upload_jobs (kind, status, id);
-- The torrent jobs of one kind, newest first, as the qBittorrent facade's
-- torrent creator lists them.
CREATE INDEX upload_jobs_kind_id ON upload_jobs (kind, id);

-- One row per torrent upload job, written with the job and deleted with
-- it. It holds what the job was asked for, which a run and the job's
-- listing both read, and once the .torrent is made its file and info
-- hashes. Trackers are JSON tiers of URLs and web seeds a JSON list, each
-- bounded at write. Read by job id, one page at a time.
CREATE TABLE upload_torrents (
    job_id           BIGINT PRIMARY KEY NOT NULL,
    source_path      TEXT NOT NULL,
    -- 1 v1, 2 v2, 3 hybrid.
    format           BIGINT NOT NULL,
    piece_length     BIGINT NOT NULL,
    total_pieces     BIGINT NOT NULL,
    private          BIGINT NOT NULL,
    ignore_dotfiles  BIGINT NOT NULL,
    start_seeding    BIGINT NOT NULL,
    trackers         TEXT NOT NULL,
    web_seeds        TEXT NOT NULL,
    comment          TEXT,
    source           TEXT,
    torrent_path     TEXT,
    torrent_len      BIGINT,
    torrent_blake3   BYTEA,
    info_hash_v1     BYTEA,
    info_hash_v2     BYTEA,
    -- The torrent job seeding it.
    seed_job_id      BIGINT
);

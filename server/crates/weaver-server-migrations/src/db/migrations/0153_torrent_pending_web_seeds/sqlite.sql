-- The web seeds a magnet was given before its metainfo is known: those its
-- link names (`ws=`) and those the operator adds, in the order they were
-- named, each URL sealed as a tracker URL is. Rows exist only while a magnet
-- has no metainfo: they are deleted in the same transaction that stores it,
-- whose `url-list` then holds them. A removal needs no delete of its own:
-- the rows go with their torrent's row. The stored text is sealed, so no
-- constraint here can compare two URLs: a duplicate is refused in the
-- service, under the lock that guards the write. Read by job id only,
-- through the key. Nothing to backfill.
CREATE TABLE torrent_pending_web_seeds (
    job_id   INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    url      TEXT NOT NULL,
    named_by TEXT NOT NULL CHECK (named_by IN ('torrent', 'operator')),
    PRIMARY KEY (job_id, position)
) WITHOUT ROWID;

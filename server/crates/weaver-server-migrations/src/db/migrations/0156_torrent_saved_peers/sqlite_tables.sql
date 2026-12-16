-- A torrent's saved bans and peers leave its ledger row, each for a table
-- of its own keyed by the torrent, so a ledger write never rewrites them
-- and no ledger read carries them.
--
-- Each ban, keyed by its address as 4 or 16 bytes and the endpoint's port,
-- or 0 for a ban of every port of the address (0 is no peer's port). An
-- address is banned once: `operator` is 1 for the operator's ban, which
-- always has port 0, and 0 for the torrent's own. At most the session's
-- bound of each kind a torrent. `made` orders a torrent's bans as they
-- were made, a count of the torrent's own and not a time, so a restore
-- rebuilds them in that order and the session forgets its oldest first.
-- A save inserts and deletes only what changed, by key; rows leave with
-- their torrent and when the session forgets a ban. A restore reads a
-- page of torrents' bans by job id, at most the bound a torrent, newest
-- made first; `idx_torrent_bans_job_made` holds them in that order.
CREATE TABLE torrent_bans (
    job_id   INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    addr     BLOB NOT NULL,
    port     INTEGER NOT NULL,
    operator INTEGER NOT NULL,
    made     INTEGER NOT NULL,
    PRIMARY KEY (job_id, addr, port)
) WITHOUT ROWID;
CREATE INDEX idx_torrent_bans_job_made ON torrent_bans (job_id, made);

-- The peers a torrent's next start begins with, one versioned value a
-- torrent (its layout is in `saved_peers.rs`), at most 100,001 bytes,
-- written only when the peers change and read by job id when the torrent
-- is restored. One row a torrent, none while it saves no peers; it leaves
-- with its torrent.
CREATE TABLE torrent_saved_peers (
    job_id INTEGER PRIMARY KEY NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    peers  BLOB NOT NULL
);

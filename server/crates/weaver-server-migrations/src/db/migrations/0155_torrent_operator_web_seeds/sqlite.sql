-- The web seeds the operator named for a torrent whose metainfo is known,
-- each by its URL's keyed digest (`url_key`, as `torrent_trackers` keys a
-- tracker), so no URL is stored twice: the URL itself is in the metainfo's
-- `url-list`. A seed listed there whose digest is here is the operator's;
-- any other is the torrent's. Rows are written and deleted in the same
-- transaction as the metainfo edit that lists or drops the seed, or that
-- stores a magnet's metainfo; they go with their torrent's row. Read by
-- job id only, through the key. Nothing to backfill.
CREATE TABLE torrent_operator_web_seeds (
    job_id  INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    url_key BLOB NOT NULL,
    PRIMARY KEY (job_id, url_key)
) WITHOUT ROWID;

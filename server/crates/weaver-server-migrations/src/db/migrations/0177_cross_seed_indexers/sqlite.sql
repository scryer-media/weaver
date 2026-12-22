-- The indexers searched for cross-seeds of the torrents held here, and what
-- was searched on each.
--
-- What a restart loses without each column of cross_seed_indexers: it is
-- what the operator entered, and is kept until they delete the indexer.
--   name, url  what it is called and where it is asked.
--   api_key    the key it is asked with, sealed with the instance key; NULL
--              for one that takes none. It is never part of url.
--   enabled    whether the operator has it searched.
CREATE TABLE cross_seed_indexers (
    id      INTEGER PRIMARY KEY NOT NULL,
    name    TEXT NOT NULL,
    url     TEXT NOT NULL,
    api_key TEXT,
    enabled INTEGER NOT NULL DEFAULT 1
);

-- The categories a search of the indexer is limited to; with no row it is
-- not limited. Without them a restart would search all of them.
CREATE TABLE cross_seed_indexer_categories (
    indexer_id INTEGER NOT NULL REFERENCES cross_seed_indexers (id) ON DELETE CASCADE,
    category   INTEGER NOT NULL,
    PRIMARY KEY (indexer_id, category)
);

-- When a torrent was searched for on an indexer. A row goes with its torrent
-- or its indexer. What a restart loses without each column:
--   first_at  how long the torrent has been searched for: it would be without
--             end.
--   last_at   when it was last: it would be searched for again at once.
CREATE TABLE cross_seed_searches (
    job_id     INTEGER NOT NULL REFERENCES torrents (job_id) ON DELETE CASCADE,
    indexer_id INTEGER NOT NULL REFERENCES cross_seed_indexers (id) ON DELETE CASCADE,
    first_at   INTEGER NOT NULL,
    last_at    INTEGER NOT NULL,
    PRIMARY KEY (job_id, indexer_id)
);
CREATE INDEX idx_cross_seed_searches_last ON cross_seed_searches (indexer_id, last_at, job_id);

-- What was learned of an indexer: one row each, gone with it. What a restart
-- loses without each column:
--   snoozed_until  how long the indexer asked not to be: it would be asked at
--                  once, and may bar the account for it.
--   swept_at       when the last pass over the torrents began: a restart
--                  would begin another.
--   caps_at        when the indexer said what it answers: it would be asked
--                  again at each start. NULL until it has, and the columns
--                  after it then say nothing.
--   searches_*     the kinds of search it answers.
--   tv_*, movie_*  the ids a search of that kind takes.
CREATE TABLE cross_seed_indexer_state (
    indexer_id    INTEGER PRIMARY KEY NOT NULL
                  REFERENCES cross_seed_indexers (id) ON DELETE CASCADE,
    snoozed_until INTEGER,
    swept_at      INTEGER,
    caps_at       INTEGER,
    searches_any   INTEGER NOT NULL DEFAULT 0,
    searches_tv    INTEGER NOT NULL DEFAULT 0,
    searches_movie INTEGER NOT NULL DEFAULT 0,
    tv_tvdbid      INTEGER NOT NULL DEFAULT 0,
    tv_tmdbid      INTEGER NOT NULL DEFAULT 0,
    tv_imdbid      INTEGER NOT NULL DEFAULT 0,
    tv_tvmazeid    INTEGER NOT NULL DEFAULT 0,
    movie_tmdbid   INTEGER NOT NULL DEFAULT 0,
    movie_imdbid   INTEGER NOT NULL DEFAULT 0
);

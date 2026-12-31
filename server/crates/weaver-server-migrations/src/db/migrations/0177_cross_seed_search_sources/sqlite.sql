-- The sources searched for cross-seeds of what is held here, how each is
-- asked, and what was searched on each. At most 100, each kept until the
-- operator deletes it.
--
-- What a restart loses without each column of cross_seed_search_sources: it
-- is what the operator entered.
--   name     what it is called.
--   method   how it is asked: get or post.
--   url      where it is asked: a template past its host and port.
--   body     the template of what a post sends, of 8 KiB at most; NULL for
--            none. Read when a request is made and when the operator opens
--            the source, by its id: no list reads it.
--   secret   what stands for {key} in the templates, sealed with the instance
--            key; NULL for a source that takes none.
--   enabled  whether the operator has it searched.
CREATE TABLE cross_seed_search_sources (
    id      INTEGER PRIMARY KEY NOT NULL,
    name    TEXT NOT NULL,
    method  TEXT NOT NULL,
    url     TEXT NOT NULL,
    body    TEXT,
    secret  TEXT,
    enabled INTEGER NOT NULL DEFAULT 1
);

-- The headers a search source is asked with, in the operator's order; value
-- is a template. At most 16 of a source, gone with it, and read by its id as
-- the body is. Without them a restart would ask it otherwise.
CREATE TABLE cross_seed_search_source_headers (
    search_source_id INTEGER NOT NULL
                     REFERENCES cross_seed_search_sources (id) ON DELETE CASCADE,
    position         INTEGER NOT NULL,
    name             TEXT NOT NULL,
    value            TEXT NOT NULL,
    PRIMARY KEY (search_source_id, position)
);

-- When a torrent, or a finished Usenet job, was searched for on a source.
-- `subject` says which of them `job_id` is: torrent or usenet. A torrent of
-- that id may have a row in the history too, so the two are told apart. A row
-- goes with its torrent, with the job's row in cross_seed_usenet_jobs, or with
-- its source. What a restart loses without each column:
--   first_at  how long it has been searched for: it would be without end.
--   last_at   when it was last: it would be searched for again at once.
CREATE TABLE cross_seed_searches (
    job_id           INTEGER NOT NULL,
    subject          TEXT NOT NULL,
    search_source_id INTEGER NOT NULL
                     REFERENCES cross_seed_search_sources (id) ON DELETE CASCADE,
    first_at         INTEGER NOT NULL,
    last_at          INTEGER NOT NULL,
    PRIMARY KEY (job_id, subject, search_source_id)
);
CREATE INDEX idx_cross_seed_searches_last
    ON cross_seed_searches (search_source_id, last_at, job_id);

-- What was learned of a search source: one row each, gone with it. What a
-- restart loses without each column:
--   snoozed_until  how long the source asked not to be: it would be asked at
--                  once, and may bar the account for it.
--   swept_at       when the last pass over the torrents began: a restart
--                  would begin another.
--   fault          why it last gave no answer, until it is asked another
--                  way: the operator would not see it until it fails again.
--   fault_status   the HTTP status of that, when it was one.
--   fault_at       when that was.
CREATE TABLE cross_seed_search_source_state (
    search_source_id INTEGER PRIMARY KEY NOT NULL
                     REFERENCES cross_seed_search_sources (id) ON DELETE CASCADE,
    snoozed_until    INTEGER,
    swept_at         INTEGER,
    fault            TEXT,
    fault_status     INTEGER,
    fault_at         INTEGER
);

-- The items fetched and not decided, by age: few among the rows kept of
-- those that were, which reading them would otherwise go through.
CREATE INDEX idx_cross_seed_snatches_undecided
    ON cross_seed_snatches (at, origin, origin_id, guid_hash)
 WHERE state = 'fetched' AND decision IS NULL;

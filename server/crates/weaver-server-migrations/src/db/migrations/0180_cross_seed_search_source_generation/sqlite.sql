-- cross_seed_search_sources.generation: how many times the source was asked
-- another way or with another secret. What was learned of it is written only
-- while it is asked as it was: without the column, an answer under way as it
-- is edited would be taken for one of the new request's.
ALTER TABLE cross_seed_search_sources ADD COLUMN generation INTEGER NOT NULL DEFAULT 0;

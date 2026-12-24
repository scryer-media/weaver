-- cross_seed_indexers.generation: how many times the indexer was asked
-- elsewhere or with another key. What was learned of it is written only
-- while it is asked where it was: without the column, an answer under way
-- as it is edited would be taken for the new address's.
ALTER TABLE cross_seed_indexers ADD COLUMN generation INTEGER NOT NULL DEFAULT 0;

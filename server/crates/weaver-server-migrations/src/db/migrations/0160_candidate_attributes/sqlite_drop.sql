-- The step before this one moved each candidate's attributes to
-- `semantic_duplicate_candidate_attributes`; the candidate row keeps none.
ALTER TABLE semantic_duplicate_candidates DROP COLUMN source_metadata_json;

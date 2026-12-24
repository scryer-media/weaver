-- Directories the operator lets every script write, beside the ones a run
-- brings itself. A save replaces the rows, at most 32 of them.
--
-- Keyed by place rather than by path: a path may be longer than an index
-- entry can be on every engine.
CREATE TABLE script_confinement_paths (
    position INTEGER NOT NULL PRIMARY KEY,
    path TEXT NOT NULL
);

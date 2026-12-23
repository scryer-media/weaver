-- An instance may wait for a rule to name it. Nothing else starts it.
-- SQLite widens a CHECK only by rebuilding the table. Dropping a table that
-- others refer to deletes or clears their rows, so each of them is rebuilt
-- against the new table and dropped before it. A rename carries the
-- references along.
CREATE TABLE script_instances_new (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    script TEXT NOT NULL,
    trigger_kind TEXT NOT NULL CHECK (trigger_kind IN ('post_processing', 'queue', 'scan', 'schedule', 'feed', 'rule')),
    trigger_detail TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL,
    blocking BOOLEAN NOT NULL,
    timeout_seconds BIGINT,
    schedule_days TEXT NOT NULL DEFAULT '',
    schedule_times TEXT NOT NULL DEFAULT '',
    run_at_startup BOOLEAN NOT NULL DEFAULT FALSE,
    run_order BIGINT NOT NULL,
    created_at_ms BIGINT NOT NULL,
    updated_at_ms BIGINT NOT NULL
);
INSERT INTO script_instances_new (
    id, name, script, trigger_kind, trigger_detail, enabled, blocking,
    timeout_seconds, schedule_days, schedule_times, run_at_startup, run_order,
    created_at_ms, updated_at_ms
)
SELECT
    id, name, script, trigger_kind, trigger_detail, enabled, blocking,
    timeout_seconds, schedule_days, schedule_times, run_at_startup, run_order,
    created_at_ms, updated_at_ms
FROM script_instances
ORDER BY rowid;

CREATE TABLE script_instance_inputs_new (
    instance_id TEXT NOT NULL REFERENCES script_instances_new(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    value TEXT NOT NULL,
    secret_id TEXT REFERENCES secrets(id) ON DELETE RESTRICT,
    sealed_value TEXT,
    position BIGINT NOT NULL,
    PRIMARY KEY (instance_id, name),
    CHECK (secret_id IS NULL OR sealed_value IS NULL),
    CHECK ((secret_id IS NULL AND sealed_value IS NULL) OR value = '')
);
INSERT INTO script_instance_inputs_new (
    instance_id, name, value, secret_id, sealed_value, position
)
SELECT instance_id, name, value, secret_id, sealed_value, position
FROM script_instance_inputs
ORDER BY rowid;
DROP TABLE script_instance_inputs;

CREATE TABLE script_instance_categories_new (
    instance_id TEXT NOT NULL REFERENCES script_instances_new(id) ON DELETE CASCADE,
    category TEXT NOT NULL,
    PRIMARY KEY (instance_id, category)
);
INSERT INTO script_instance_categories_new (instance_id, category)
SELECT instance_id, category
FROM script_instance_categories
ORDER BY rowid;
DROP TABLE script_instance_categories;

CREATE TABLE feed_scripts_new (
    feed_id BIGINT NOT NULL REFERENCES rss_feeds(id) ON DELETE CASCADE,
    instance_id TEXT NOT NULL REFERENCES script_instances_new(id) ON DELETE CASCADE,
    run_order BIGINT NOT NULL,
    PRIMARY KEY (feed_id, instance_id)
);
INSERT INTO feed_scripts_new (feed_id, instance_id, run_order)
SELECT feed_id, instance_id, run_order
FROM feed_scripts
ORDER BY rowid;
DROP TABLE feed_scripts;

CREATE TABLE script_outputs_new (
    id TEXT PRIMARY KEY,
    job_id BIGINT,
    event TEXT NOT NULL,
    script TEXT NOT NULL,
    seq BIGINT NOT NULL UNIQUE,
    raw_bytes BIGINT NOT NULL,
    truncated BOOLEAN NOT NULL,
    output BLOB NOT NULL,
    stored_bytes BIGINT NOT NULL,
    result_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    instance_id TEXT REFERENCES script_instances_new(id) ON DELETE SET NULL
);
INSERT INTO script_outputs_new (
    id, job_id, event, script, seq, raw_bytes, truncated, output,
    stored_bytes, result_json, status, created_at, instance_id
)
SELECT
    id, job_id, event, script, seq, raw_bytes, truncated, output,
    stored_bytes, result_json, status, created_at, instance_id
FROM script_outputs
ORDER BY rowid;
DROP TABLE script_outputs;

DROP TABLE script_instances;
ALTER TABLE script_instances_new RENAME TO script_instances;
ALTER TABLE script_instance_inputs_new RENAME TO script_instance_inputs;
ALTER TABLE script_instance_categories_new RENAME TO script_instance_categories;
ALTER TABLE feed_scripts_new RENAME TO feed_scripts;
ALTER TABLE script_outputs_new RENAME TO script_outputs;

CREATE INDEX script_instances_trigger ON script_instances(trigger_kind, trigger_detail, run_order);
CREATE INDEX script_instance_inputs_secret ON script_instance_inputs(secret_id);
CREATE INDEX feed_scripts_instance ON feed_scripts(instance_id);
CREATE INDEX script_outputs_job_seq ON script_outputs(job_id, seq);
CREATE INDEX script_outputs_event_seq ON script_outputs(event, seq) WHERE job_id IS NULL;
CREATE INDEX script_outputs_status_seq ON script_outputs(status, seq);
CREATE INDEX script_outputs_instance ON script_outputs(instance_id);

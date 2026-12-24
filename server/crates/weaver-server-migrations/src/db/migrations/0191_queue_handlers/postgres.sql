-- Each queued row is one call: the event, and the handler that is to act on
-- it. Every row written before this is a script's, which is what the defaults
-- say, so nothing is backfilled. `handler_id` names which of the handler's
-- own entries the call is for; scripts have none, as one call runs every
-- script the event selects. The other columns are for a handler that tries
-- again: the tries made, the time in milliseconds the next is due, and what
-- the last one came to. `facts` is what the event says, packed, for a
-- handler that is not a script; a script's context stays in `payload`.
-- `delivery_id` is what a delivery's receiver knows it by: kept because a try
-- after a restart would otherwise go out under another id and be taken for
-- another message. It is null for a script, which no receiver is told of.
ALTER TABLE script_event_queue ADD COLUMN handler TEXT NOT NULL DEFAULT 'script';
ALTER TABLE script_event_queue ADD COLUMN handler_id BIGINT;
ALTER TABLE script_event_queue ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE script_event_queue ADD COLUMN due_at BIGINT NOT NULL DEFAULT 0;
ALTER TABLE script_event_queue ADD COLUMN cause TEXT;
ALTER TABLE script_event_queue ADD COLUMN status_code INTEGER;
ALTER TABLE script_event_queue ADD COLUMN facts BYTEA;
ALTER TABLE script_event_queue ADD COLUMN delivery_id TEXT;
DROP INDEX script_event_queue_pending;
CREATE INDEX script_event_queue_pending ON script_event_queue(handler, state, priority, seq);
CREATE INDEX script_event_queue_target ON script_event_queue(handler, state, handler_id, seq);

-- A result row says which handler's call it records. The columns after
-- it are a delivery's; a script's result stays in `result_json`.
ALTER TABLE script_outputs ADD COLUMN handler TEXT NOT NULL DEFAULT 'script';
ALTER TABLE script_outputs ADD COLUMN handler_id BIGINT;
ALTER TABLE script_outputs ADD COLUMN cause TEXT;
ALTER TABLE script_outputs ADD COLUMN status_code INTEGER;
ALTER TABLE script_outputs ADD COLUMN attempts INTEGER NOT NULL DEFAULT 1;
ALTER TABLE script_outputs ADD COLUMN duration_ms BIGINT;
CREATE INDEX script_outputs_target_seq ON script_outputs(handler, handler_id, seq);

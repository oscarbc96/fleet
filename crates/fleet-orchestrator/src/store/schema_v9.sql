ALTER TABLE runs ADD COLUMN host TEXT;
ALTER TABLE launches ADD COLUMN host TEXT;
CREATE INDEX runs_host ON runs(host);
CREATE TABLE hosts (name TEXT PRIMARY KEY, state TEXT NOT NULL, detail TEXT, version TEXT, link_major INTEGER, link_minor INTEGER, last_beat INTEGER, op_state TEXT, beat TEXT, drain INTEGER NOT NULL DEFAULT 0, down_since INTEGER, strand_notified_at INTEGER, updated_at INTEGER NOT NULL);
CREATE TABLE placed_runs (run_id INTEGER PRIMARY KEY, host TEXT NOT NULL, repo TEXT, branch TEXT, head_sha TEXT, host_cwd TEXT, rex_session TEXT, label TEXT, program_status TEXT, updated_at INTEGER NOT NULL);
CREATE TABLE link_runs (local_run INTEGER PRIMARY KEY, hub_run INTEGER NOT NULL UNIQUE);
CREATE TABLE link_launches (launch_id TEXT PRIMARY KEY, local_run INTEGER NOT NULL, hub_run INTEGER NOT NULL, hub_n INTEGER NOT NULL, spawned TEXT, stopped_at INTEGER);
CREATE TABLE link_outbox (seq INTEGER PRIMARY KEY, uuid TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, launch_id TEXT NOT NULL, body TEXT NOT NULL, created_at INTEGER NOT NULL)

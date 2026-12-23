-- A schema v8 database as fleet v0.5.2 (commit 174babf) leaves it: schema.sql and schema_v2..v8.sql
-- of that commit, then a few invented rows. The test replaces @ROOT@, @RUN_DIR@ and @NOW@.
CREATE TABLE projects (name TEXT PRIMARY KEY, root TEXT NOT NULL, adopted_at INTEGER);
CREATE TABLE runs (id INTEGER PRIMARY KEY, project TEXT NOT NULL, ticket TEXT NOT NULL, kind TEXT NOT NULL,
  attempt INTEGER NOT NULL, parent_run INTEGER, state TEXT NOT NULL, exec TEXT NOT NULL, runtime TEXT, persona TEXT,
  model TEXT, effort TEXT, cwd TEXT, run_dir TEXT NOT NULL, rex_session TEXT, priority INTEGER NOT NULL DEFAULT 0,
  enqueued_at INTEGER, waiting_reason TEXT, review_sha TEXT, verdict TEXT, created_at INTEGER, updated_at INTEGER,
  prog_state TEXT, prog_kind TEXT, prog_msg TEXT, prog_at INTEGER,
  UNIQUE(project, ticket, kind, attempt));
CREATE UNIQUE INDEX one_open_run ON runs(project, ticket, kind) WHERE state <> 'closed';
CREATE TABLE launches (id TEXT PRIMARY KEY, run_id INTEGER NOT NULL, n INTEGER NOT NULL,
  window_id TEXT, block_id TEXT, started_at INTEGER, ended_at INTEGER, verdict TEXT, messages INTEGER DEFAULT 0,
  tokens_in INTEGER, tokens_out INTEGER, tokens_cache_read INTEGER, tokens_cache_write INTEGER, account TEXT);
CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, project TEXT, run_id INTEGER, ticket TEXT,
  kind TEXT NOT NULL, judgment INTEGER NOT NULL, payload TEXT);
CREATE TABLE consumers (name TEXT PRIMARY KEY, cursor INTEGER NOT NULL DEFAULT 0, seen_at INTEGER);
CREATE TABLE outcomes (launch_id TEXT PRIMARY KEY, run_id INTEGER, ts INTEGER, project TEXT, ticket TEXT, runtime TEXT,
  persona TEXT, model TEXT, effort TEXT, started INTEGER, closed INTEGER, duration_s INTEGER, final_state TEXT,
  verdict TEXT, launches INTEGER, messages INTEGER, note TEXT, tokens TEXT);
CREATE TABLE review_items (id INTEGER PRIMARY KEY, project TEXT, run_id INTEGER, reason TEXT, text TEXT, created_at INTEGER, done_at INTEGER);
CREATE TABLE locks (name TEXT PRIMARY KEY, pid INTEGER, boot_id TEXT, holder TEXT, since INTEGER);
CREATE TABLE spool_applied (uuid TEXT PRIMARY KEY, applied_at INTEGER, result TEXT);
CREATE TABLE notified (run_id INTEGER, reason TEXT, ts INTEGER, PRIMARY KEY(run_id, reason));
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
ALTER TABLE runs ADD COLUMN pr INTEGER;
ALTER TABLE runs ADD COLUMN checks TEXT;
ALTER TABLE runs ADD COLUMN checks_sha TEXT;
ALTER TABLE runs ADD COLUMN ci_reruns INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN fix_rounds INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN merged_at INTEGER;
ALTER TABLE runs ADD COLUMN exec_host TEXT;
ALTER TABLE runs ADD COLUMN stalled_at INTEGER;
ALTER TABLE runs ADD COLUMN limited_until INTEGER;
ALTER TABLE runs ADD COLUMN fail_kind TEXT;
ALTER TABLE launches ADD COLUMN runtime TEXT;
ALTER TABLE launches ADD COLUMN model TEXT;
ALTER TABLE launches ADD COLUMN cause TEXT;
CREATE TABLE janitor_actions (id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, kind TEXT NOT NULL, path TEXT NOT NULL, bytes INTEGER NOT NULL, dry_run INTEGER NOT NULL, result TEXT NOT NULL);
CREATE TABLE ticket_mirror (project TEXT NOT NULL, id TEXT NOT NULL, title TEXT NOT NULL, state TEXT NOT NULL,
  labels TEXT NOT NULL, url TEXT NOT NULL, updated_at INTEGER, synced_at INTEGER NOT NULL, first_seen INTEGER NOT NULL,
  new_issue_at INTEGER, auto_fail_at INTEGER, PRIMARY KEY(project, id));
CREATE TABLE tracker_sync (project TEXT PRIMARY KEY, cursor TEXT, etag TEXT, last_ok INTEGER, last_err TEXT, next_at INTEGER,
  failures INTEGER NOT NULL DEFAULT 0);
CREATE TABLE tracker_outbox (id INTEGER PRIMARY KEY, project TEXT NOT NULL, ticket TEXT NOT NULL, op TEXT NOT NULL,
  payload TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, next_at INTEGER NOT NULL, done_at INTEGER, error TEXT);
ALTER TABLE review_items ADD COLUMN ticket TEXT;
ALTER TABLE review_items ADD COLUMN kind TEXT;
ALTER TABLE review_items ADD COLUMN url TEXT;
ALTER TABLE review_items ADD COLUMN title TEXT;
ALTER TABLE review_items ADD COLUMN note TEXT;
ALTER TABLE review_items ADD COLUMN state TEXT;
ALTER TABLE review_items ADD COLUMN review_note TEXT;
ALTER TABLE review_items ADD COLUMN updated_at INTEGER;
UPDATE review_items SET kind='decision', note=text, state=CASE WHEN done_at IS NULL THEN 'pending' ELSE 'reviewed' END,
  updated_at=COALESCE(done_at, created_at, 0), ticket=COALESCE((SELECT ticket FROM runs WHERE runs.id=review_items.run_id), ''),
  url='', title=COALESCE(reason, ''), review_note='';
CREATE TABLE notified_v5 (run_id INTEGER, reason TEXT, channel TEXT NOT NULL DEFAULT 'rex', ts INTEGER, PRIMARY KEY(run_id, reason, channel));
INSERT INTO notified_v5(run_id, reason, channel, ts) SELECT run_id, reason, 'rex', ts FROM notified;
DROP TABLE notified;
ALTER TABLE notified_v5 RENAME TO notified;
ALTER TABLE runs ADD COLUMN rounds INTEGER;
ALTER TABLE runs ADD COLUMN oc_session TEXT;
ALTER TABLE launches ADD COLUMN nudges INTEGER NOT NULL DEFAULT 0;
ALTER TABLE launches ADD COLUMN nudged_at INTEGER;
ALTER TABLE launches ADD COLUMN nudge_sig TEXT;
ALTER TABLE launches ADD COLUMN oc_base INTEGER;
ALTER TABLE launches ADD COLUMN plugin_seen_at INTEGER;
ALTER TABLE launches ADD COLUMN round INTEGER NOT NULL DEFAULT 0;
ALTER TABLE outcomes ADD COLUMN source TEXT;
CREATE TABLE imports (source TEXT NOT NULL, key TEXT NOT NULL, target TEXT, at INTEGER NOT NULL,
  PRIMARY KEY(source, key));
UPDATE review_items SET title = REPLACE(title, '-', '_') WHERE title = reason AND reason IN ('ready-to-merge', 'tracker-write-failed', 'failover-relaunch', 'holder-stalled', 'nudge-cap', 'manager-crash-loop', 'opencode-plugin');
UPDATE review_items SET reason = REPLACE(reason, '-', '_') WHERE reason IN ('ready-to-merge', 'tracker-write-failed', 'failover-relaunch', 'holder-stalled', 'nudge-cap', 'manager-crash-loop', 'opencode-plugin');
ALTER TABLE runs ADD COLUMN requires TEXT;
ALTER TABLE runs ADD COLUMN approvals INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN changes_requested INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN pr_rounds INTEGER NOT NULL DEFAULT 0;
CREATE TABLE pr_comments (
  run_id INTEGER NOT NULL, comment_id TEXT NOT NULL,
  kind TEXT NOT NULL, author TEXT NOT NULL, author_class TEXT NOT NULL,
  state TEXT NOT NULL,
  body TEXT NOT NULL, url TEXT, sha TEXT, created_at INTEGER NOT NULL, handled_at INTEGER,
  PRIMARY KEY (run_id, comment_id));
ALTER TABLE runs ADD COLUMN account TEXT;
ALTER TABLE runs ADD COLUMN switch_to TEXT;
ALTER TABLE launches ADD COLUMN claude_home TEXT;
ALTER TABLE launches ADD COLUMN session_id TEXT;
ALTER TABLE outcomes ADD COLUMN account TEXT;
CREATE TABLE account_state (name TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0, limited_until INTEGER, reason TEXT, updated_at INTEGER NOT NULL);
CREATE TABLE account_pins (scope TEXT PRIMARY KEY, account TEXT NOT NULL, updated_at INTEGER NOT NULL);
INSERT INTO projects(name, root, adopted_at) VALUES ('side-app', '@ROOT@', @NOW@);
INSERT INTO runs(id, project, ticket, kind, attempt, state, exec, runtime, persona, cwd, run_dir, rex_session,
  priority, enqueued_at, created_at, updated_at)
  VALUES (1, 'side-app', 'T-1', 'work', 1, 'running', 'local', 'claude', 'coder', '@ROOT@', '@RUN_DIR@', 'S-test',
  0, @NOW@, @NOW@, @NOW@);
INSERT INTO launches(id, run_id, n, window_id, block_id, started_at, messages, runtime)
  VALUES ('11111111-1111-4111-8111-111111111111', 1, 1, 'w1', 'b1', @NOW@, 0, 'claude');
PRAGMA user_version = 8;

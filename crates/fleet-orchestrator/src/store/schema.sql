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

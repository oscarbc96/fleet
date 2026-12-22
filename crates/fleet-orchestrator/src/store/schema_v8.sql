ALTER TABLE runs ADD COLUMN account TEXT;
ALTER TABLE runs ADD COLUMN switch_to TEXT;
ALTER TABLE launches ADD COLUMN claude_home TEXT;
ALTER TABLE launches ADD COLUMN session_id TEXT;
ALTER TABLE outcomes ADD COLUMN account TEXT;
CREATE TABLE account_state (name TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0, limited_until INTEGER, reason TEXT, updated_at INTEGER NOT NULL);
CREATE TABLE account_pins (scope TEXT PRIMARY KEY, account TEXT NOT NULL, updated_at INTEGER NOT NULL)

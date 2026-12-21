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
UPDATE review_items SET reason = REPLACE(reason, '-', '_') WHERE reason IN ('ready-to-merge', 'tracker-write-failed', 'failover-relaunch', 'holder-stalled', 'nudge-cap', 'manager-crash-loop', 'opencode-plugin')

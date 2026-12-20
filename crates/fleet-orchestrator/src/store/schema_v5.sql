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
ALTER TABLE notified_v5 RENAME TO notified

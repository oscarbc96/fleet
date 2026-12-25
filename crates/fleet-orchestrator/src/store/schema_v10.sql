ALTER TABLE runs ADD COLUMN manager TEXT;
ALTER TABLE events ADD COLUMN manager TEXT;
INSERT INTO consumers(name, cursor)
SELECT 'manager:' || p.project, m.cursor
FROM consumers m, (SELECT project FROM runs UNION SELECT project FROM events) p
WHERE m.name = 'manager' AND p.project <> ''
  AND NOT EXISTS (SELECT 1 FROM consumers c WHERE c.name = 'manager:' || p.project)

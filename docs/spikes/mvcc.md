# Spike: Turso MVCC at `=0.8.4`

Run with `cargo run -p fleet-orchestrator --example mvcc_spike -- all <empty-dir>`
(source: `crates/fleet-orchestrator/examples/mvcc_spike.rs`). Every db is a temp file holding the
v7 schema created by `TursoStore::open`.

Outcome: keep WAL.

## Result 2026-12-22

turso 0.8.4, macOS 26.7.1, debug build. Temp paths shortened to `<tmp>`.

```
MVCC_ENABLE: PASS PRAGMA journal_mode = 'mvcc' (no builder flag; 0.8.4 has no experimental_mvcc)
WRITE_ON_SWITCHING_CONNECTION: FAIL same connection: 100/100 rows before close, 0/100 after reopen
RO: FAIL cycles=1000 errors=1000 busy_or_locked=0 decreases=0 worst_lag=0 rows_written_during_run=746 first_error="open: database is readonly"
RO_WAL_BASELINE: INFO errors_free=no cycles=1000 errors=1 busy_or_locked=0 decreases=0 worst_lag=0 rows_written_during_run=496 first_error="open: I/O error: short read on WAL frame at offset 3625632: expected 4096 bytes, got 0"
CRASH: PASS rounds=20 last_printed=2806 max_id=2806
VACUUM: FAIL plain failed: run 1: open source: Locking error: Failed locking file '<tmp>/vacuum.db'. File is locked by another process; checkpoint failed: run 1: open source: Locking error: Failed locking file '<tmp>/vacuum.db'. File is locked by another process
VACUUM_NEEDS_CHECKPOINT: yes
CONVERT: PASS wal->mvcc->wal kept 100 rows; plain open read 100/100 rows, journal_mode=mvcc
DOWNGRADE_PLAIN_OPEN: yes
MIGRATE_IN_MVCC: yes
BEGIN_CONCURRENT: INFO a.insert=ok b.insert=ok a.commit=ok b.commit=ok rows_added=2
IMMEDIATE_IN_MVCC: yes
DECISION: wal
```

## Keys

- `MVCC_ENABLE: PRAGMA journal_mode = 'mvcc'` (no builder flag)
- `RO:` FAIL, every read-only open failed with `database is readonly`
- `RO_WAL_BASELINE:` 1 of 1000 cycles failed (short read on a WAL frame)
- `CRASH:` PASS, 20 of 20
- `VACUUM:` FAIL in the two-process harness only: the second read-write process cannot open the
  file. In-process `VACUUM INTO` passes (see Notes)
- `VACUUM_NEEDS_CHECKPOINT: yes` only follows the literal rule (plain failed, so the checkpoint
  variant ran and failed the same way); in-process, no checkpoint is needed
- `CONVERT:` PASS, only when no write happens on the connection that switched
- `DOWNGRADE_PLAIN_OPEN: yes`
- `MIGRATE_IN_MVCC: yes`
- `IMMEDIATE_IN_MVCC: yes`

## Notes

- Data loss: on the v7 schema, rows committed on the connection that ran
  `PRAGMA journal_mode = 'mvcc'` read back on that connection and are gone after reopen, with no
  error. It did not reproduce on a one-table db, and the cause is unknown. The example therefore
  switches, closes and reopens before writing, except in `WRITE_ON_SWITCHING_CONNECTION`.
- Read-only opens of an MVCC file fail with `database is readonly`, with no writer running, even
  after `PRAGMA wal_checkpoint(TRUNCATE)` leaves the logical log empty. They worked only right
  after the switch, so checkpointing is not a workaround.
- The `VACUUM` FAIL comes from the two-process harness and is not specific to MVCC: a second
  read-write open of a WAL db is refused too (`File is locked by another process`). In-process
  `VACUUM INTO`, as the daemon's backup does it, passes 10/10 under concurrent writes in both
  modes with `integrity_check` = `ok` (separate review probe, not part of the example).
- The WAL baseline short read affects `open_read_only` beside a live writer (doctor, CLI
  fallback), not backups. It is tracked separately.

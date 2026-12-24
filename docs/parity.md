# Parity table

Every bash behaviour the Rust rewrite must keep, with the bash source line (`bin/fleet:<line>` or `fleet-supervise:<line>`, from the frozen bash install) and the test in `crates/fleet-orchestrator/tests/parity.rs` that pins it. CI fails when the `fn pNN_` tests in `parity.rs` (helpers ending in `_gap` aside) are not exactly the 48 names in the last column.

| ID | Bullet | Bash source | Parity test |
|---|---|---|---|
| P01 | `init --auto` and `init k=v` (intended divergence: an unknown key exits 2, bash accepted it) | bin/fleet:125 | `p01_init_auto_and_keys` |
| P02 | `config` show, `--path`, `--project` | bin/fleet:172 | `p02_config_show_path_project` |
| P03 | `doctor` | bin/fleet:193 | `p03_doctor_full` |
| P04 | `health` | fleet-supervise:713 (`health`; the quiet-time rule is new in Rust) | `p04_health_quiet_time` |
| P05 | project naming | bin/fleet:96 | `p05_project_naming` |
| P06 | `manage DIR [SESSION]` / `--all` | bin/fleet:911,923 | `p06_manage_dir_and_all` |
| P07 | `spawn` incl. `--rounds`, `--heavy` | bin/fleet:325 | `p07_spawn_rounds_heavy_light` |
| P08 | `relaunch` (runtime switch picks its default model) | bin/fleet:541 | `p08_relaunch_overrides_default_model` |
| P09 | `stop` (intended divergence: Rust also closes the run as stopped, the tab stays; bash left the run open) | bin/fleet:566 | `p09_stop_one_ctrl_c` |
| P10 | `say` (live, dead, opencode, closed, queued) | bin/fleet:510 | `p10_say_all_routes` |
| P11 | inbox delivery | bin/fleet:434 | `p11_inbox_delivery` |
| P12 | `state` / `dir` / `peek` | bin/fleet:508,509 | `p12_state_dir_peek` |
| P13 | `close` (drops opencode `data/`) | bin/fleet:613 | `p13_close_drops_oc_data` |
| P14 | `prune` archive | bin/fleet:741 | `p14_prune_archives` |
| P15 | `drain [--project]` | bin/fleet:777,838 | `p15_drain_cli` |
| P16 | `ls` | bin/fleet:471 | `p16_ls` |
| P17 | `top [--all] [--json]` | bin/fleet:479,720 | `p17_top_json_managers` |
| P18 | `set` incl. `failed` | bin/fleet:656 | `p18_set_failed` |
| P19 | report gate | bin/fleet:656-664 | `p19_report_gate` |
| P20 | `ask` | bin/fleet:656 | `p20_ask_alias` |
| P21 | guards (hook and `op` shim) | fleet-guard:12,134,150; op-guard:6,14-35 | `p21_guard_hook_and_shim_agree` |
| P22 | log redaction | bin/fleet:608 | `p22_redaction_on_close` |
| P23 | opencode runtime | bin/fleet:325 | `p23_opencode_isolated_rounds` |
| P24 | capacity | bin/fleet:276 | `p24_capacity` |
| P25 | queue fair share | bin/fleet:777 | `p25_queue_fair_share` |
| P26 | IDLE / AUTO-* events, `drain.log` | bin/fleet:844,761 | `p26_idle_auto_and_drain_log` |
| P27 | build lock | buildlock:10 | `p27_build_lock` |
| P28 | worktree | wt-new:10-48 (spawn `--worktree`: bin/fleet:343-349) | `p28_worktree` |
| P29 | live binary upgrade (incl. rename) | n/a (Rust daemon only) | `p29_live_upgrade_across_rename` |
| P30 | progress signals (CPU, wait_re, worktree writes, hookless) | fleet-supervise:403 | `p30_progress_signals` |
| P31 | `holder_stalled` | fleet-supervise:436 | `p31_holder_stalled` |
| P32 | nudges and nudge cap | fleet-supervise:412 | `p32_nudge_and_cap` |
| P33 | sleep / boot reset | fleet-supervise:667 | `p33_sleep_boot_reset` |
| P34 | dead relaunch cap | fleet-supervise:386 | `p34_dead_relaunch_cap` |
| P35 | exit classes (network pause, Claude login) | fleet-supervise:142 | `p35_exit_classes` |
| P36 | refusal | fleet-supervise:219 | `p36_refusal_no_switch` |
| P37 | failover chain, relaunch retried | fleet-supervise:206,225 | `p37_failover_retry` |
| P38 | unwatched projects | fleet-supervise:560,578 | `p38_unseen_review_items` |
| P39 | power (battery hysteresis) | fleet-supervise:601 | `p39_battery_hysteresis` |
| P40 | close booking | bin/fleet:590,613 | `p40_close_booking_once` |
| P41 | verdicts relaunched / unverified | bin/fleet:615 | `p41_verdicts` |
| P42 | tokens (Claude and opencode) | bin/fleet:568,579 | `p42_tokens_both_runtimes` |
| P43 | `stats` | bin/fleet:634 | `p43_stats` |
| P44 | review queue | fleet-review:38 | `p44_review_queue` |
| P45 | ticket CLI | fleet-ticket:11 | `p45_ticket_cli` |
| P46 | `adopt` | n/a: bash has no `adopt`, new in Rust | `p46_adopt` |
| P47 | import runs, outcomes, review | n/a (bash state import) | `p47_import_state` |
| P48 | import project and global config | n/a (bash config import) | `p48_import_config` |

## Intended divergences

- P01: `fleet init k=v` with an unknown key exits 2 in Rust; bash wrote it anyway.
- P09: `fleet stop` also closes the run as stopped; the tab stays. Bash left the run open.
- P27: `fleet lock` queues: waiters get the two slots oldest first and print their position. The bash `buildlock` shares the slots but not the queue, so it can still overtake a waiter.
- P33: Rust has no boot check and emits no `time_reset` event. A sleep resets the timers, and so does a fleetd restart (the first pass after start resets them).
- P25: a queued review starts before other work of the same priority, ahead of fair share. Bash had no such rule.
- P40: matches bash since fix round 1. A second `fleet close` on a closed run exits 0 and prints `already closed`; no outcome is booked twice.

## Known gaps

Pinned by `#[ignore = "gap: ..."]` tests named `pNN_..._gap`, which CI does not count.

- P24: `fleet capacity --json` has no `recent_spawns`; that count lives only in fleetd memory and the CLI computes capacity without the daemon (`p24_capacity_recent_spawns_gap`).

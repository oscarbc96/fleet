//! Auto start pass: real store in a temp dir, fake clock, fake tracker, no Rex, no network.
mod autostart_fx;
mod fake_store;
mod queue_fx;
mod support;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use autostart_fx::{Fx, sample, t};
use fleet_orchestrator::autostart::{self, AutoOpts, AutoReport};
use fleet_orchestrator::config::{HostRole, TrackerBackend};
use fleet_orchestrator::events::IdleProbe;
use fleet_orchestrator::link::HostLink;
use fleet_orchestrator::link::wire::{Beat, OpState};
use fleet_orchestrator::paths::RunKind;
use fleet_orchestrator::placement::{HostState, WorkerHost};
use fleet_orchestrator::protocol::SubscribeParams;
use fleet_orchestrator::store::{MirrorTicket, Store};
use fleet_orchestrator::tracker::{FakeTracker, Ticket, TicketState};
use support::fake_link::FakeLink;

#[tokio::test]
async fn starts_oldest_ready_up_to_max() {
    let fx = Fx::new().await;
    fx.tracker.push_change(t("A-1", "do the A thing"));
    fx.mirror("B-2", "ready", 100).await;
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("C-3", "ready", 200).await;
    fx.mirror("D-4", "blocked", 900).await;
    let rep = fx.go().await;
    assert_eq!(
        rep.started,
        vec![
            "AUTO-STARTED A-1 :: title A-1".to_string(),
            "AUTO-STARTED C-3 :: title C-3".to_string()
        ]
    );
    assert!(rep.queued.is_empty() && rep.failed.is_empty());
    assert_eq!(fx.runs().await, vec!["A-1", "C-3"]);
    let run = fx
        .store
        .find_run("demo", "A-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    let brief =
        std::fs::read_to_string(std::path::Path::new(&run.run_dir).join("brief.md")).unwrap();
    assert!(brief.contains("do the A thing"), "{brief}");
    assert!(brief.contains("Branch: fleet/a-1"), "{brief}");
    let ev = fx.events("AUTO-STARTED").await;
    assert_eq!(ev.len(), 2);
    assert!(
        fx.store
            .meta_get("autostart.started_at.demo")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn todo_with_the_ready_label_is_not_ready() {
    // Linear backlog with the label, and a GitHub ticket whose status label maps to Todo:
    // the adapters store them as `todo`, and `tracker::is_ready` says no
    for backend in [TrackerBackend::Linear, TrackerBackend::Github] {
        let fx = Fx::with(backend, |c| c.tracker.backend = backend).await;
        let label = (fx.ctx.cfg_for)("demo").tracker.ready_label;
        fx.mirror_with("A-1", "todo", 10, &[&label]).await;
        fx.mirror_with("B-2", "todo", 20, &[&label, "status:blocked"])
            .await;
        let rep = fx.go().await;
        assert!(
            rep.started.is_empty() && rep.queued.is_empty(),
            "{backend:?}"
        );
        assert!(fx.runs().await.is_empty());
    }
}

#[derive(Default)]
struct Locking {
    invalidated: std::sync::Mutex<Vec<std::path::PathBuf>>,
    on_open: bool,
    tracker: Option<Arc<FakeTracker>>,
}

#[async_trait]
impl fleet_orchestrator::tracker::TrackerOpener for Locking {
    async fn open(
        &self,
        _: &fleet_orchestrator::config::TrackerCfg,
        _: &std::path::Path,
    ) -> Result<
        Arc<dyn fleet_orchestrator::tracker::Tracker>,
        fleet_orchestrator::tracker::TrackerError,
    > {
        if self.on_open {
            return Err(fleet_orchestrator::tracker::TrackerError::Auth(
                "bad".into(),
            ));
        }
        Ok(self.tracker.clone().unwrap())
    }

    fn invalidate(&self, root: &std::path::Path) {
        self.invalidated.lock().unwrap().push(root.to_path_buf());
    }
}

#[tokio::test]
async fn auth_error_invalidates_the_opener_and_still_starts() {
    for on_open in [true, false] {
        let fx = Fx::new().await;
        fx.mirror("A-1", "ready", 10).await;
        let tracker = Arc::new(FakeTracker::with(vec![t("A-1", "body")]));
        tracker.fail_next(fleet_orchestrator::tracker::TrackerError::Auth(
            "expired".into(),
        ));
        let opener = Locking {
            on_open,
            tracker: Some(tracker),
            ..Default::default()
        };
        let rep = autostart::pass(
            &fx.ctx,
            &opener,
            &sample(),
            &fx.recent,
            &fx.row,
            AutoOpts {
                dry_run: false,
                now_even_if_not_due: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            rep.started.len(),
            1,
            "a tracker outage never blocks the start"
        );
        assert_eq!(
            *opener.invalidated.lock().unwrap(),
            vec![fx.row.root.clone()]
        );
    }
}

#[tokio::test]
async fn wants_pass_only_when_enabled_and_due() {
    let fx = Fx::new().await;
    let due = AutoOpts::default();
    assert!(autostart::wants_pass(&fx.ctx, &fx.row, due).await.unwrap());
    fx.run(due).await;
    assert!(!autostart::wants_pass(&fx.ctx, &fx.row, due).await.unwrap());
    fx.clock.advance(Duration::from_secs(301));
    assert!(autostart::wants_pass(&fx.ctx, &fx.row, due).await.unwrap());
    let off = Fx::with(TrackerBackend::Github, |c| c.auto_start.enabled = false).await;
    assert!(
        !autostart::wants_pass(&off.ctx, &off.row, due)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn skips_when_project_has_queued_run() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.auto_start.max = 1).await;
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("B-2", "ready", 200).await;
    assert_eq!(fx.go().await.started.len(), 1);
    let rep = fx.go().await;
    assert_eq!(
        rep.skipped_reason.as_deref(),
        Some("project has a queued run")
    );
    assert_eq!(fx.runs().await, vec!["A-1"]);
}

#[tokio::test]
async fn skips_when_no_slot() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.capacity.hard_max = 0).await;
    fx.mirror("A-1", "ready", 300).await;
    let rep = fx.go().await;
    assert_eq!(rep.skipped_reason.as_deref(), Some("no free slot"));
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn skips_while_battery_no_spawn() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 300).await;
    fx.store
        .meta_set(
            fleet_orchestrator::queue::NO_SPAWN_KEY,
            "battery 19% (no spawn until AC or 25%)",
        )
        .await
        .unwrap();
    let rep = fx.go().await;
    assert_eq!(
        rep.skipped_reason.as_deref(),
        Some("battery 19% (no spawn until AC or 25%)")
    );
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn disabled_project_is_skipped() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.auto_start.enabled = false).await;
    fx.mirror("A-1", "ready", 300).await;
    let rep = fx.go().await;
    assert!(rep.skipped_reason.is_some());
    assert!(fx.runs().await.is_empty());
}

#[tokio::test]
async fn every_and_retry_after_respected() {
    let fx = Fx::new().await;
    let due = AutoOpts::default();
    // nothing ready: the pass still stamps the time it ran
    assert_eq!(fx.run(due).await, AutoReport::default());
    fx.mirror("A-1", "ready", 10).await;
    fx.clock.advance(Duration::from_secs(299));
    assert_eq!(fx.run(due).await.skipped_reason.as_deref(), Some("not due"));
    fx.clock.advance(Duration::from_secs(2));
    assert_eq!(fx.run(due).await.started.len(), 1);

    // a failed ticket waits out retry_after
    let fx = Fx::new().await;
    fx.mirror("bad id", "ready", 10).await;
    assert_eq!(fx.go().await.failed.len(), 1);
    fx.mirror("A-1", "ready", 5).await;
    fx.clock.advance(Duration::from_secs(3599));
    let rep = fx.go().await;
    assert_eq!(
        rep.started,
        vec!["AUTO-STARTED A-1 :: title A-1".to_string()]
    );
    assert!(
        rep.failed.is_empty(),
        "failed ticket must not be retried yet"
    );
    fx.clock.advance(Duration::from_secs(2));
    // A-1 now holds a queued run: drop it so the pass reaches the retry
    let run = fx
        .store
        .find_run("demo", "A-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    fx.store
        .transition(
            run.id,
            fleet_orchestrator::state::RunState::Closed,
            fleet_orchestrator::state::Cause::Cancel,
            None,
        )
        .await
        .unwrap();
    assert_eq!(fx.go().await.failed.len(), 1, "retried after retry_after");
}

#[tokio::test]
async fn closed_run_with_unchanged_ticket_is_not_taken_again() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 10).await;
    fx.touch("A-1", "ready", 1000).await;
    assert_eq!(fx.go().await.started.len(), 1);
    // the in_progress write failed: the mirror still says ready with the same updated_at
    fx.close_run("A-1").await;
    let rep = fx.go().await;
    assert!(rep.started.is_empty() && rep.queued.is_empty(), "{rep:?}");
    assert_eq!(fx.runs().await, ["A-1"]);
}

#[tokio::test]
async fn reopened_ticket_is_taken_again() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 10).await;
    fx.touch("A-1", "ready", 1000).await;
    assert_eq!(fx.go().await.started.len(), 1);
    fx.close_run("A-1").await;
    // the owner closes it, tracker sync sees that, then reopens it
    fx.touch("A-1", "done", 1500).await;
    fx.sync_saw_not_ready("A-1").await;
    fx.touch("A-1", "ready", 2000).await;
    let rep = fx.go().await;
    assert_eq!(rep.started.len() + rep.queued.len(), 1, "{rep:?}");
    let stamp = fx.store.meta_get("autostarted.demo.A-1").await.unwrap();
    assert!(
        stamp.as_deref().is_some_and(|s| s.starts_with("2000:")),
        "{stamp:?}"
    );
}

/// Mirror the ticket as the adapter reads it from the mocked tracker.
async fn mirror_from(fx: &Fx, t: &Ticket) {
    let at = fx.now();
    fx.store
        .upsert_mirror(MirrorTicket {
            project: "demo".into(),
            id: t.id.clone(),
            title: t.title.clone(),
            state: t.state.as_str().into(),
            labels: t.labels.clone(),
            url: t.url.clone(),
            updated_at: t.updated_at,
            synced_at: at,
            first_seen: at - 10,
            new_issue_at: None,
            auto_fail_at: None,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn own_pr_comment_does_not_rearm() {
    use fleet_orchestrator::tracker::Tracker;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    for jira in [false, true] {
        let s = MockServer::start().await;
        let (get_path, post_path, body_before, body_after, id): (String, String, _, _, &str) =
            if jira {
                let issue = |at: &str| {
                    serde_json::json!({"key":"DEMO-1","fields":{"summary":"s","labels":["fleet"],
                        "updated":at,"status":{"name":"To Do","statusCategory":{"key":"new"}}}})
                };
                (
                    "/rest/api/3/issue/DEMO-1".into(),
                    "/rest/api/3/issue/DEMO-1/comment".into(),
                    issue("2026-12-19T10:00:00.000+0000"),
                    issue("2026-12-19T10:05:00.000+0000"),
                    "DEMO-1",
                )
            } else {
                let issue = |at: &str| {
                    serde_json::json!({"number":7,"title":"s","state":"open","body":"",
                        "html_url":"https://github.com/example-org/demo/issues/7",
                        "labels":[{"name":"fleet"}],"updated_at":at})
                };
                (
                    "/repos/example-org/demo/issues/7".into(),
                    "/repos/example-org/demo/issues/7/comments".into(),
                    issue("2026-12-19T10:00:00Z"),
                    issue("2026-12-19T10:05:00Z"),
                    "GH-7",
                )
            };
        Mock::given(method("GET"))
            .and(path(get_path.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(body_before))
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path(post_path.as_str()))
            .respond_with(ResponseTemplate::new(201).set_body_json(serde_json::json!({"id": 1})))
            .expect(1)
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path(get_path.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(body_after))
            .mount(&s)
            .await;
        let tr: Box<dyn Tracker> = if jira {
            Box::new(fleet_orchestrator::tracker::JiraTracker::new(
                s.uri(),
                "DEMO".into(),
                "dev@example.com".into(),
                "tok".into(),
                "fleet".into(),
                Default::default(),
            ))
        } else {
            Box::new(
                fleet_orchestrator::tracker::github::GithubTracker::new(
                    fleet_orchestrator::forge::RepoRef {
                        owner: "example-org".into(),
                        name: "demo".into(),
                    },
                    "tok".into(),
                    "fleet".into(),
                    Some(s.uri()),
                )
                .unwrap(),
            )
        };
        let fx = Fx::new().await;
        let before = tr.get(id).await.unwrap();
        assert_eq!(before.state, TicketState::Ready);
        mirror_from(&fx, &before).await;
        assert_eq!(fx.go().await.started.len(), 1);
        fx.close_run(id).await;
        // fleet posts the PR link comment: the tracker bumps updated_at, nothing else moves
        tr.link_pr(id, "https://git.example/o/r/pull/9")
            .await
            .unwrap();
        let after = tr.get(id).await.unwrap();
        assert!(after.updated_at > before.updated_at);
        mirror_from(&fx, &after).await;
        let rep = fx.go().await;
        assert!(rep.started.is_empty() && rep.queued.is_empty(), "{rep:?}");
        assert_eq!(fx.runs().await, [id]);
    }
}

#[tokio::test]
async fn label_readded_rearms() {
    let fx = Fx::new().await;
    fx.mirror_with("A-1", "ready", 10, &["bug"]).await;
    fx.touch("A-1", "ready", 1000).await;
    assert_eq!(fx.go().await.started.len(), 1);
    fx.close_run("A-1").await;
    // same labels: no re-arm
    assert!(fx.go().await.started.is_empty());
    // the owner puts the ready label on again: the signature changes
    fx.set_labels("A-1", &["bug", "fleet"]).await;
    let rep = fx.go().await;
    assert_eq!(rep.started.len() + rep.queued.len(), 1, "{rep:?}");
}

#[tokio::test]
async fn legacy_stamp_value_upgraded_without_rearm() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 10).await;
    fx.touch("A-1", "ready", 1000).await;
    fx.store
        .meta_set("autostarted.demo.A-1", "1000")
        .await
        .unwrap();
    let rep = fx.go().await;
    assert!(rep.started.is_empty() && rep.queued.is_empty(), "{rep:?}");
    let stamp = fx.store.meta_get("autostarted.demo.A-1").await.unwrap();
    assert!(
        stamp.as_deref().is_some_and(|s| s.starts_with("1000:")),
        "{stamp:?}"
    );
    // a later bump of updated_at alone still does not re-arm
    fx.touch("A-1", "ready", 5000).await;
    assert!(fx.go().await.started.is_empty());
}

#[tokio::test]
async fn failed_spawn_sets_auto_fail_and_logs() {
    let fx = Fx::new().await;
    fx.mirror("bad id", "ready", 10).await;
    let rep = fx.go().await;
    assert_eq!(rep.failed.len(), 1);
    assert_eq!(rep.failed[0].0, "bad id");
    let row = fx
        .store
        .get_mirror("demo", "bad id")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.auto_fail_at, Some(fx.now()));
    let ev = fx.events("auto_start_failed").await;
    assert_eq!(ev.len(), 1);
    assert!(!ev[0].judgment);
    let line = fleet_orchestrator::events::format_line(&ev[0]);
    assert!(line.contains("bad id: invalid ticket id"), "{line}");
    assert!(
        fx.store
            .meta_get("autostart.started_at.demo")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn auto_started_ticket_never_new_issue() {
    let fx = Fx::new().await;
    fx.mirror("A-1", "ready", 10).await;
    fx.go().await;
    let row = fx.store.get_mirror("demo", "A-1").await.unwrap().unwrap();
    assert!(row.new_issue_at.is_some());
    assert!(
        !fx.store
            .mark_new_issue("demo", "A-1", fx.now())
            .await
            .unwrap()
    );
}

#[test]
fn brief_golden() {
    let tpl = include_str!("../templates/auto-brief.md");
    let tk = MirrorTicket {
        project: "demo".into(),
        id: "NEU-7".into(),
        title: "Fix the {thing}".into(),
        state: "ready".into(),
        labels: vec![],
        url: "https://example.test/NEU-7".into(),
        updated_at: None,
        synced_at: 0,
        first_seen: 0,
        new_issue_at: None,
        auto_fail_at: None,
    };
    let got = autostart::brief(
        tpl,
        &tk,
        "Body with {id} inside.",
        std::path::Path::new("/w/repo-wt-fleet-neu-7"),
        "fleet/neu-7",
    );
    let want = "\
# NEU-7: Fix the {thing}
Ticket: https://example.test/NEU-7   Worktree: /w/repo-wt-fleet-neu-7 (you may write here)   Branch: fleet/neu-7
Rules file: AGENTS.md or CLAUDE.md in the worktree if present

## Goal
Fix the {thing}

## Ticket
Body with {id} inside.

## Acceptance checks
Acceptance: as the ticket states; report per check.

## Limits
- PR: open as draft. Never merge, deploy or close the ticket.
- Secrets: 1Password only. Private data never goes into tests, fixtures, reports, tickets, commits or PRs.
";
    assert_eq!(got, want);
}

#[tokio::test]
async fn branch_is_lowercase_fleet_prefix() {
    assert_eq!(autostart::branch_for("NEU-12"), "fleet/neu-12");
    let fx = Fx::new().await;
    fx.mirror("NEU-12", "ready", 10).await;
    fx.go().await;
    let run = fx
        .store
        .find_run("demo", "NEU-12", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    let sf =
        std::fs::read_to_string(std::path::Path::new(&run.run_dir).join("spawn.json")).unwrap();
    assert!(sf.contains("\"branch\": \"fleet/neu-12\""), "{sf}");
}

struct Free;

#[async_trait]
impl IdleProbe for Free {
    async fn state(&self, _: &str) -> fleet_orchestrator::Result<(u32, u32)> {
        Ok((0, 3))
    }
}

#[tokio::test]
async fn idle_not_sent_after_start() {
    let fx = Fx::new().await;
    let (_rx, _acks) = fx.ctx.hub.subscribe(SubscribeParams {
        lanes: false,
        consumer: Some("manager:demo".into()),
        project: Some("demo".into()),
        judgment_only: true,
        tail: None,
        manager: None,
    });
    let every = Duration::from_secs(1800);
    fx.mirror("A-1", "ready", 10).await;
    fx.go().await;
    // the queued run would stop IDLE anyway: close it so only the start stamp holds it back
    let run = fx
        .store
        .find_run("demo", "A-1", RunKind::Work)
        .await
        .unwrap()
        .unwrap();
    fx.store
        .transition(
            run.id,
            fleet_orchestrator::state::RunState::Closed,
            fleet_orchestrator::state::Cause::Cancel,
            None,
        )
        .await
        .unwrap();
    fx.ctx.hub.idle_tick(&Free, every).await.unwrap();
    assert!(fx.events("IDLE").await.is_empty());
    fx.clock.advance(Duration::from_secs(1801));
    fx.ctx.hub.idle_tick(&Free, every).await.unwrap();
    assert_eq!(fx.events("IDLE").await.len(), 1);
}

#[tokio::test]
async fn dry_run_starts_nothing() {
    let fx = Fx::with(TrackerBackend::Github, |c| c.auto_start.enabled = false).await;
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("B-2", "ready", 200).await;
    let rep = fx
        .run(AutoOpts {
            dry_run: true,
            now_even_if_not_due: false,
        })
        .await;
    assert_eq!(rep.would, vec!["A-1 title A-1", "B-2 title B-2"]);
    assert!(rep.started.is_empty() && rep.queued.is_empty());
    assert!(fx.runs().await.is_empty());
    assert!(
        fx.store
            .meta_get("autostart.last.demo")
            .await
            .unwrap()
            .is_none()
    );
    assert!(fx.events("AUTO-STARTED").await.is_empty());
}

#[tokio::test]
async fn linear_backend_included() {
    let fx = Fx::with(TrackerBackend::Linear, |c| {
        c.tracker.backend = TrackerBackend::Linear
    })
    .await;
    fx.tracker.push_change(t("LIN-9", "linear body"));
    fx.mirror("LIN-9", "ready", 10).await;
    let rep = fx.go().await;
    assert_eq!(
        rep.started,
        vec!["AUTO-STARTED LIN-9 :: title LIN-9".to_string()]
    );
}

fn worker() -> WorkerHost {
    let mut cfg = queue_fx::vm_cfg(Some(4));
    cfg.name = "vm".into();
    cfg.role = HostRole::Worker;
    cfg.accept = vec!["*".into()];
    let mut s = queue_fx::sample(64.0, 0.0);
    s.ncpu = 16;
    WorkerHost {
        cfg,
        state: HostState::Up,
        draining: false,
        beat: Some(Beat {
            sample: s,
            live: vec![],
            lock_used: 0,
            lock_total: 2,
            op: OpState::Unlocked,
            accounts: vec![],
            runtimes: vec!["claude".into()],
            version: "0.6.0".into(),
            link: (1, 0),
        }),
        live: 0,
        light_live: 0,
        placed_since_beat: 0,
    }
}

#[tokio::test]
async fn autostart_uses_a_worker_when_the_hub_is_full() {
    let fx = Fx::with(TrackerBackend::Github, |c| {
        c.capacity.hard_max = 0;
        c.requires.hosts = Some(vec!["vm".into()]);
        c.machine.name = Some("mac".into());
    })
    .await;
    let link = FakeLink::new(vec![worker()]);
    assert!(fx.ctx.link.set(link as Arc<dyn HostLink>).is_ok());
    fx.mirror("A-1", "ready", 300).await;
    fx.mirror("B-2", "ready", 200).await;
    fx.store
        .meta_set(
            fleet_orchestrator::queue::NO_SPAWN_KEY,
            "battery 19% (no spawn until AC or 25%)",
        )
        .await
        .unwrap();
    let rep = fx.go().await;
    assert_eq!(rep.started, ["AUTO-STARTED A-1 :: title A-1"], "{rep:?}");
    assert_eq!(fx.runs().await, ["A-1"]);
}

/// A remote run takes no local slot, so it is reported as queued: its host decides when it starts.
#[tokio::test]
async fn a_remote_project_is_queued_not_started() {
    let fx = Fx::with(TrackerBackend::Github, |c| {
        c.exec = "remote:vm".parse().unwrap();
        c.hosts = vec![queue_fx::vm_cfg(None)];
        c.capacity.light_max = 0;
    })
    .await;
    fx.mirror("A-1", "ready", 300).await;
    let rep = fx.go().await;
    assert_eq!(rep.queued, ["AUTO-QUEUED A-1 :: title A-1"], "{rep:?}");
    assert!(rep.started.is_empty());
}

//! Hub-side data of a placed run (`placed_runs`).

use crate::Result;
use crate::forge::RepoRef;
use crate::store::{PlacedRow, RunRow, Store};

/// The row of the host the run is bound to; one left by an earlier host is `None`.
pub(crate) async fn row(store: &dyn Store, run: &RunRow) -> Result<Option<PlacedRow>> {
    let Some(host) = run.host.as_deref() else {
        return Ok(None);
    };
    Ok(store.placed(run.id).await?.filter(|p| p.host == host))
}

/// The GitHub repo of `owner/name`; anything else is `None`.
#[allow(dead_code)] // the checks and PR feedback of placed runs use it (M6a Task 10c)
pub(crate) fn repo(row: &PlacedRow) -> Option<RepoRef> {
    let name = row.repo.as_deref()?;
    if !is_repo(name) {
        return None;
    }
    // a `.git` suffix is stripped by the parse, so it no longer matches
    RepoRef::from_remote(&format!("https://github.com/{name}")).filter(|r| r.to_string() == name)
}

/// `owner/name` in GitHub's characters: no part is `.`, `..` or starts with `-`. Callers bound
/// the length.
pub(crate) fn is_repo(s: &str) -> bool {
    let part = |p: &str| {
        !matches!(p, "" | "." | "..")
            && !p.starts_with('-')
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    };
    s.split_once('/').is_some_and(|(o, n)| part(o) && part(n))
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::accounts::live_tokens;
    use crate::clock::FakeClock;
    use crate::config::{self, ExecLevel};
    use crate::notify::{Handoff, Notifier};
    use crate::paths::{Paths, RunKind};
    use crate::project::Project;
    use crate::protocol::WorktreeReq;
    use crate::review::{ReviewSource, source};
    use crate::rex::RexCli;
    use crate::spawn::{SpawnCtx, launch_tokens, live_launch};
    use crate::state::{Cause, RunState};
    use crate::store::turso::TursoStore;
    use crate::store::{NewLaunch, NewRun, RunId, Tokens};

    struct Quiet;

    impl Notifier for Quiet {
        fn notify(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }
        fn needs_owner(&self, _: &str, _: &str, _: &str, _: &str) -> Result<Handoff> {
            Ok(Handoff::Delivered)
        }
        fn clear(&self, _: &str, _: &str) -> Result<()> {
            Ok(())
        }
    }

    struct Fx {
        ctx: SpawnCtx,
        dir: tempfile::TempDir,
    }

    async fn fx() -> Fx {
        let dir = tempfile::tempdir().unwrap();
        let t = dir.path();
        let state = t.join("state").display().to_string();
        let home = t.join("home").display().to_string();
        let paths = Paths::from_lookup(|k| match k {
            "HOME" => Some(home.clone()),
            "FLEET_STATE_DIR" => Some(state.clone()),
            "FLEET_OPENCODE_BIN" => Some(format!("{state}/no-opencode")),
            _ => None,
        });
        let clock = Arc::new(FakeClock::new(
            jiff::Timestamp::from_second(1_800_000_000).unwrap(),
        ));
        let store = Arc::new(
            TursoStore::open(&t.join("fleet.db"), clock.clone())
                .await
                .unwrap(),
        );
        store
            .upsert_project(&Project {
                name: "side-app".into(),
                root: t.to_path_buf(),
            })
            .await
            .unwrap();
        let term =
            RexCli::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fake-rex"))
                .with_env("FAKE_REX_DIR", t.join("rex"));
        let ctx = SpawnCtx {
            store: store.clone(),
            term: Arc::new(term),
            notifier: Arc::new(Quiet),
            clock: clock.clone(),
            paths,
            cfg_for: Arc::new(|_| config::embedded_default().unwrap()),
            hub: crate::events::Hub::new(store, clock),
            trust_poll: Duration::from_millis(1),
            tracker_opener: Default::default(),
            run_locks: Default::default(),
            cswap: Default::default(),
            link: Default::default(),
        };
        Fx { ctx, dir }
    }

    impl Fx {
        /// The fake Rex sees a running process in `block`.
        fn alive(&self, block: &str) {
            let dir = self.dir.path().join("rex/alive");
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join(block), "").unwrap();
        }

        async fn run(
            &self,
            ticket: &str,
            kind: RunKind,
            parent: Option<RunId>,
            host: Option<&str>,
            cwd: Option<&Path>,
        ) -> RunRow {
            let id = self
                .ctx
                .store
                .insert_run(NewRun {
                    requires: Vec::new(),
                    project: "side-app".into(),
                    ticket: ticket.into(),
                    kind,
                    parent_run: parent,
                    exec: ExecLevel::Local,
                    exec_host: None,
                    runtime: Some("claude".into()),
                    persona: None,
                    model: None,
                    effort: None,
                    cwd: cwd.map(PathBuf::from),
                    run_dir: self.dir.path().join(ticket),
                    rex_session: Some("S-test".into()),
                    priority: 0,
                    review_sha: (kind == RunKind::Review).then(|| "0123456789abcdef".into()),
                    rounds: None,
                    oc_session: None,
                })
                .await
                .unwrap()
                .id;
            if host.is_some() {
                // placing clears the cwd, as in the queue
                assert!(self.ctx.store.place_run(id, host).await.unwrap());
            }
            self.ctx.store.get_run(id).await.unwrap()
        }
    }

    #[tokio::test]
    async fn local_helpers_ignore_host_launches() {
        let fx = fx().await;
        let run = fx.run("T-1", RunKind::Work, None, Some("vm"), None).await;
        fx.ctx
            .store
            .insert_launch(NewLaunch {
                id: "l1".into(),
                run_id: run.id,
                runtime: Some("claude".into()),
                host: Some("vm".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        // ids that also exist in the local terminal
        fx.alive("b1");
        fx.ctx
            .store
            .set_launch_rex("l1", Some("w1"), "b1")
            .await
            .unwrap();
        let launch = fx.ctx.store.latest_launch(run.id).await.unwrap().unwrap();

        assert_eq!(crate::ops::target(&fx.ctx, &run).await.unwrap(), None);
        assert_eq!(live_launch(&fx.ctx, &run).await.unwrap(), None);
        assert_eq!(launch_tokens(&fx.ctx, &run, &launch).await, None);
        let tokens = Tokens {
            input: 3,
            output: 4,
            ..Default::default()
        };
        fx.ctx.store.add_launch_tokens("l1", tokens).await.unwrap();
        let launch = fx.ctx.store.latest_launch(run.id).await.unwrap().unwrap();
        assert_eq!(launch_tokens(&fx.ctx, &run, &launch).await, Some(tokens));
        assert!(!fx.dir.path().join("rex/calls.log").exists());
    }

    #[tokio::test]
    async fn guards_follow_the_launch_not_the_run() {
        let fx = fx().await;
        let run = fx.run("T-1", RunKind::Work, None, Some("vm"), None).await;
        fx.ctx
            .store
            .insert_launch(NewLaunch {
                id: "l1".into(),
                run_id: run.id,
                runtime: Some("claude".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        fx.alive("b1");
        fx.ctx
            .store
            .set_launch_rex("l1", Some("w1"), "b1")
            .await
            .unwrap();
        let launch = fx.ctx.store.latest_launch(run.id).await.unwrap().unwrap();

        assert_eq!(
            crate::ops::target(&fx.ctx, &run).await.unwrap(),
            Some(("S-test".into(), launch.clone()))
        );
        assert_eq!(live_launch(&fx.ctx, &run).await.unwrap(), Some(launch));
    }

    #[tokio::test]
    async fn transcripts_count_for_hub_launches_only() {
        let fx = fx().await;
        let dir = fx.ctx.paths.claude_home.join("projects/p");
        std::fs::create_dir_all(&dir).unwrap();
        // the launch's host decides, not the run's: the third run is bound to `vm`, its launch is not
        for (ticket, id, bound, host) in [
            ("T-1", "h1", None, None),
            ("T-2", "v1", Some("vm"), Some("vm")),
            ("T-3", "h2", Some("vm"), None),
        ] {
            let run = fx.run(ticket, RunKind::Work, None, bound, None).await;
            fx.ctx
                .store
                .insert_launch(NewLaunch {
                    id: id.into(),
                    run_id: run.id,
                    runtime: Some("claude".into()),
                    host: host.map(str::to_owned),
                    ..Default::default()
                })
                .await
                .unwrap();
            std::fs::write(
                dir.join(format!("{id}.jsonl")),
                r#"{"message":{"id":"m1","usage":{"input_tokens":3,"output_tokens":4}}}"#,
            )
            .unwrap();
            let launch = fx.ctx.store.latest_launch(run.id).await.unwrap().unwrap();
            let read = launch_tokens(&fx.ctx, &run, &launch).await;
            let live = live_tokens(&*fx.ctx.store, &fx.ctx.paths, &launch)
                .await
                .unwrap();
            if host.is_none() {
                assert_eq!(read.map(|t| (t.input, t.output)), Some((3, 4)));
                assert_eq!(live, 7);
            } else {
                assert_eq!(read, None);
                assert_eq!(live, 0);
            }
        }
    }

    /// A verdict or an abandoned review closes the tab of a hub launch only, on a run bound to
    /// `vm` either way.
    #[tokio::test]
    async fn abandoning_a_placed_review_closes_no_local_tab() {
        for launch_host in [Some("vm"), None] {
            let fx = fx().await;
            let work = fx.run("T-1", RunKind::Work, None, Some("vm"), None).await;
            let review = fx
                .run("T-1", RunKind::Review, Some(work.id), Some("vm"), None)
                .await;
            assert!(fx.ctx.store.claim_queued(review.id).await.unwrap());
            fx.ctx
                .store
                .insert_launch(NewLaunch {
                    id: "r1".into(),
                    run_id: review.id,
                    host: launch_host.map(str::to_owned),
                    ..Default::default()
                })
                .await
                .unwrap();
            fx.ctx
                .store
                .set_launch_rex("r1", Some("w1"), "b1")
                .await
                .unwrap();
            fx.ctx
                .store
                .transition(review.id, RunState::Running, Cause::SpawnOk, None)
                .await
                .unwrap();
            crate::review::on_worker_working(&fx.ctx, work.id)
                .await
                .unwrap();
            let l = fx
                .ctx
                .store
                .latest_launch(review.id)
                .await
                .unwrap()
                .unwrap();
            assert!(l.ended_at.is_some());
            let calls =
                std::fs::read_to_string(fx.dir.path().join("rex/calls.log")).unwrap_or_default();
            assert_eq!(
                calls.contains("close_window"),
                launch_host.is_none(),
                "{calls}"
            );
        }
    }

    #[tokio::test]
    async fn review_source_by_location() {
        let fx = fx().await;
        let repo = fx.dir.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        for args in [
            &["init", "-q", "-b", "fix/thing"][..],
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@example.com",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "x",
            ],
        ] {
            let ok = std::process::Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(args)
                .status()
                .unwrap();
            assert!(ok.success());
        }
        let new_tree = |base: &str| {
            ReviewSource::Worktree(WorktreeReq {
                branch: "review/T-1-01234567".into(),
                base: Some(base.into()),
            })
        };
        let review = async |parent: &RunRow, host: Option<&str>| {
            let mut r = parent.clone();
            r.kind = RunKind::Review;
            r.parent_run = Some(parent.id);
            r.host = host.map(str::to_owned);
            r.review_sha = Some("0123456789abcdef".into());
            source(&fx.ctx, &r).await
        };

        let on_hub = fx.run("T-1", RunKind::Work, None, None, Some(&repo)).await;
        assert_eq!(
            review(&on_hub, None).await.unwrap(),
            ReviewSource::Cwd(repo.display().to_string())
        );
        assert_eq!(
            review(&on_hub, Some("vm")).await.unwrap(),
            new_tree("fix/thing")
        );

        let placed = fx.run("T-1b", RunKind::Work, None, Some("vm"), None).await;
        assert_eq!(
            review(&placed, Some("vm")).await.unwrap(),
            ReviewSource::Reuse(placed.id)
        );
        let unknown = "T-1b: the branch of its pull request is not known yet";
        for host in [None, Some("vm2")] {
            let e = review(&placed, host).await.unwrap_err();
            assert_eq!(e.to_string(), unknown);
        }
        let mut row = PlacedRow {
            run_id: placed.id,
            host: "vm".into(),
            repo: None,
            branch: Some("main".into()),
            head_sha: None,
            host_cwd: None,
            rex_session: None,
            label: None,
            program_status: None,
            updated_at: 1,
        };
        fx.ctx.store.upsert_placed(&row).await.unwrap();
        assert_eq!(
            review(&placed, None).await.unwrap_err().to_string(),
            unknown
        );
        row.branch = Some("fix/remote".into());
        fx.ctx.store.upsert_placed(&row).await.unwrap();
        let mut want = new_tree("fix/remote");
        if let ReviewSource::Worktree(w) = &mut want {
            w.branch = "review/T-1b-01234567".into();
        }
        assert_eq!(review(&placed, None).await.unwrap(), want);
        // a row left by an earlier host says nothing
        row.host = "vm2".into();
        fx.ctx.store.upsert_placed(&row).await.unwrap();
        assert_eq!(
            review(&placed, None).await.unwrap_err().to_string(),
            unknown
        );

        let mut orphan = on_hub.clone();
        orphan.parent_run = None;
        assert_eq!(
            source(&fx.ctx, &orphan).await.unwrap_err().to_string(),
            "T-1: the work run of this review is gone"
        );
    }

    #[test]
    fn repo_is_owner_and_name_only() {
        let row = |repo: &str| PlacedRow {
            run_id: 1,
            host: "vm".into(),
            repo: Some(repo.into()),
            branch: None,
            head_sha: None,
            host_cwd: None,
            rex_session: None,
            label: None,
            program_status: None,
            updated_at: 1,
        };
        for good in ["o/n", "o/.github", "a_b/.x", "o/n..m"] {
            assert_eq!(repo(&row(good)).unwrap().to_string(), good);
        }
        for bad in [
            "",
            "o",
            "o/n/x",
            "/o/n",
            "o/n.git",
            "git@example.com:o/n",
            "o/..",
            "o/.",
            "../n",
            "./n",
            "-o/n",
            "o/-n",
            "o/n?x",
            " o/n",
            "o/n ",
        ] {
            assert_eq!(repo(&row(bad)), None, "{bad}");
        }
    }
}

//! The doctor rig shared by `cli_m4` and `parity`: fake binaries, a Rex setup, a seed and fleetd.
#![allow(dead_code)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use crate::support::{self, TestEnv};

#[path = "../opencode_db/mod.rs"]
pub mod opencode_db;

pub struct Rig {
    pub env: TestEnv,
    pub stubs: PathBuf,
    pub rex_cfg: PathBuf,
    pub _d: Option<support::Fleetd>,
}

pub fn stub(dir: &Path, name: &str, body: &str) {
    let p = dir.join(name);
    fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
}

pub fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

impl Rig {
    /// Fake binaries, the Rex actions, the personas, the plugin, a seed with credentials and a running fleetd.
    pub fn healthy() -> Rig {
        let env = TestEnv::new();
        let t = env.temp.path().to_path_buf();
        let stubs = t.join("stubs");
        fs::create_dir_all(&stubs).unwrap();
        for n in ["rex", "claude", "git", "op", "gh"] {
            stub(&stubs, n, "exit 0");
        }
        stub(&stubs, "opencode", "echo 2.6.4");
        let rex_cfg = t.join("rexcfg");
        let rig_env = |cmd: &mut assert_cmd::Command| {
            cmd.env("FLEET_REX_CONFIG_DIR", &rex_cfg)
                .env("PATH", &stubs)
                .env("FLEET_REX_BIN", stubs.join("rex"));
        };
        let mut setup = env.fleet(&["setup", "rex"]);
        rig_env(&mut setup);
        setup.assert().success();
        let mut personas = env.fleet(&["setup", "personas"]);
        rig_env(&mut personas);
        personas.assert().success();
        let plugins = t.join("claude/plugins");
        fs::create_dir_all(&plugins).unwrap();
        fs::write(
            plugins.join("installed_plugins.json"),
            format!(
                r#"{{"version":2,"plugins":{{"fleet@fleet":[{{"version":"{}"}}]}}}}"#,
                env!("CARGO_PKG_VERSION")
            ),
        )
        .unwrap();
        // the seed
        let seed = t.join("state/opencode-kit/seed/opencode/opencode.db");
        fs::create_dir_all(seed.parent().unwrap()).unwrap();
        rt().block_on(async {
            let db = opencode_db::create(&seed).await;
            for sql in [
                "INSERT INTO account VALUES ('a','e','u','t','r',1,1,1)",
                "INSERT INTO account_state VALUES (1,'a','o')",
                "INSERT INTO control_account VALUES ('e','u','t','r',1,1,1,1)",
                "INSERT INTO credential VALUES ('c','i','l','v','x','y',1,1,1)",
            ] {
                opencode_db::exec(&db, sql).await;
            }
            db.finish().await;
        });
        let d = env.start_fleetd();
        Rig {
            env,
            stubs,
            rex_cfg,
            _d: Some(d),
        }
    }

    pub fn run(&self) -> (i32, String) {
        let mut cmd = self.env.fleet(&["doctor"]);
        cmd.env("FLEET_REX_CONFIG_DIR", &self.rex_cfg)
            .env("PATH", &self.stubs)
            .env("FLEET_REX_BIN", self.stubs.join("rex"))
            .env("FLEET_OP_BIN", self.stubs.join("op"))
            .env("FLEET_OPENCODE_BIN", self.stubs.join("opencode"))
            .env("REX_BLOCK", "block-1");
        let o = cmd.output().unwrap();
        (
            o.status.code().unwrap(),
            String::from_utf8_lossy(&o.stdout).into_owned(),
        )
    }

    pub fn config(&self, toml: &str) {
        let dir = self.env.temp.path().join("config");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("config.toml"), toml).unwrap();
    }
}

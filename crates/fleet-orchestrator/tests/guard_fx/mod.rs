//! The guard spec and template-file fakes shared by `guard` and `parity`.
#![allow(dead_code)]

use std::path::Path;

use fleet_orchestrator::config::ExecLevel;
use fleet_orchestrator::guard::GuardSpec;

pub fn spec(exec: ExecLevel, allow: &[&str]) -> GuardSpec {
    let cfg = fleet_orchestrator::config::embedded_default().unwrap();
    let block = cfg
        .guards
        .exec
        .get(&exec)
        .map(|g| g.block.clone())
        .unwrap_or_default();
    GuardSpec {
        exec,
        secrets_allow: allow.iter().map(|s| s.to_string()).collect(),
        secrets_closed: true,
        block,
        host: None,
    }
}

pub fn files(p: &Path) -> Option<String> {
    match p.to_str()? {
        "E" => Some("TOKEN=op://prod/a/b\n".into()),
        "T" => Some("x: op://dev/a/b\n".into()),
        _ => None,
    }
}

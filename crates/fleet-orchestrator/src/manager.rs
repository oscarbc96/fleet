//! Names of the managers of a project and of their event consumers.

use crate::{Error, Result};

/// Names the manager a session acts for.
pub const ENV: &str = "FLEET_MANAGER";
/// Accepted as input for "no name".
pub const DEFAULT: &str = "default";

const PREFIX: &str = "manager:";
const SHARED: &str = "@shared";

fn valid(name: &str) -> bool {
    name.len() <= 32
        && !name.starts_with('-')
        && !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// A checked name; [`DEFAULT`] is `None`.
pub fn parse(name: &str) -> Result<Option<String>> {
    if !valid(name) {
        return Err(Error::Other(format!(
            "invalid manager name {name:?}: use a-z, 0-9 and '-', at most 32 characters"
        )));
    }
    Ok((name != DEFAULT).then(|| name.to_owned()))
}

/// The manager a command acts for: the flag, then [`ENV`], then the default. A worker
/// (`FLEET_RUN` set) inherits the variable from its manager, so there only the flag counts.
/// Empty variables are unset.
pub fn resolve(flag: Option<&str>, env: impl Fn(&str) -> Option<String>) -> Result<Option<String>> {
    if let Some(name) = flag {
        return parse(name);
    }
    let var = |k: &str| env(k).filter(|v| !v.is_empty());
    match var(ENV) {
        Some(name) if var("FLEET_RUN").is_none() => parse(&name),
        _ => Ok(None),
    }
}

/// Consumer of the events of a project that belong to no named manager.
pub fn base_consumer(project: &str) -> String {
    format!("{PREFIX}{project}")
}

/// Consumer of the events of one named manager.
pub fn lane_consumer(project: &str, name: &str) -> String {
    format!("{PREFIX}{project}/{name}")
}

/// A named manager's own consumer of the events every manager of the project reads.
pub fn shared_consumer(project: &str, name: &str) -> String {
    format!("{PREFIX}{project}/{name}{SHARED}")
}

/// The parts of a manager's consumer name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Consumer<'a> {
    pub project: &'a str,
    pub name: Option<&'a str>,
    pub shared: bool,
}

/// `None` unless it starts with `manager:`. A project is a directory name and holds no `/`;
/// what follows one and is no manager name is read as part of the project.
pub fn parse_consumer(consumer: &str) -> Option<Consumer<'_>> {
    let rest = consumer.strip_prefix(PREFIX)?;
    if let Some((project, lane)) = rest.split_once('/') {
        let (name, shared) = match lane.strip_suffix(SHARED) {
            Some(name) => (name, true),
            None => (lane, false),
        };
        if valid(name) && name != DEFAULT {
            return Some(Consumer {
                project,
                name: Some(name),
                shared,
            });
        }
    }
    Some(Consumer {
        project: rest,
        name: None,
        shared: false,
    })
}

/// How messages name a manager.
pub fn label(name: Option<&str>) -> String {
    match name {
        Some(n) => format!("manager {n}"),
        None => "the default manager".into(),
    }
}

/// Whose rows a view shows; `Only(None)` is the default manager.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Scope {
    #[default]
    All,
    Only(Option<String>),
}

impl Scope {
    pub fn admits(&self, manager: Option<&str>) -> bool {
        match self {
            Scope::All => true,
            Scope::Only(own) => own.as_deref() == manager,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        let long = "a".repeat(32);
        for n in ["alpha", "a", "ui-2", "2", &long] {
            assert_eq!(parse(n).unwrap().as_deref(), Some(n));
        }
        assert_eq!(parse("default").unwrap(), None);
        let longer = "a".repeat(33);
        for n in ["", "Alpha", "-a", "a/b", "a@b", "a b", "a\n", "é", &longer] {
            assert!(parse(n).is_err(), "{n:?}");
        }
    }

    #[test]
    fn resolve_order() {
        let with = |flag: Option<&str>, vars: &[(&str, &str)]| {
            resolve(flag, |k| {
                vars.iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| (*v).to_owned())
            })
        };
        let alpha = (ENV, "alpha");
        let worker = ("FLEET_RUN", "/tmp/run");
        let name = |r: Result<Option<String>>| r.unwrap();
        assert_eq!(name(with(None, &[])), None);
        assert_eq!(name(with(None, &[alpha])).as_deref(), Some("alpha"));
        assert_eq!(name(with(Some("beta"), &[alpha])).as_deref(), Some("beta"));
        assert_eq!(name(with(Some("default"), &[alpha])), None);
        assert_eq!(name(with(None, &[(ENV, "")])), None);
        assert_eq!(name(with(None, &[worker, alpha])), None);
        assert_eq!(
            name(with(Some("beta"), &[worker, alpha])).as_deref(),
            Some("beta")
        );
        assert_eq!(
            with(None, &[(ENV, "Alpha")]).unwrap_err().to_string(),
            "invalid manager name \"Alpha\": use a-z, 0-9 and '-', at most 32 characters"
        );
        assert!(with(Some(""), &[alpha]).is_err());
    }

    #[test]
    fn consumers_round_trip() {
        let parts = |c: &str| {
            parse_consumer(c).map(|c| (c.project.to_owned(), c.name.map(str::to_owned), c.shared))
        };
        let (p, n) = ("side-app".to_owned(), Some("alpha".to_owned()));
        assert_eq!(base_consumer("side-app"), "manager:side-app");
        assert_eq!(lane_consumer("side-app", "alpha"), "manager:side-app/alpha");
        assert_eq!(
            shared_consumer("side-app", "alpha"),
            "manager:side-app/alpha@shared"
        );
        assert_eq!(parts(&base_consumer(&p)), Some((p.clone(), None, false)));
        assert_eq!(
            parts(&lane_consumer(&p, "alpha")),
            Some((p.clone(), n.clone(), false))
        );
        assert_eq!(parts(&shared_consumer(&p, "alpha")), Some((p, n, true)));
        assert_eq!(parts("dash"), None);
        assert_eq!(parts("look:12"), None);
        // a directory may hold `@shared` in its name
        assert_eq!(
            parts("manager:x@shared"),
            Some(("x@shared".into(), None, false))
        );
    }

    #[test]
    fn labels_and_scopes() {
        assert_eq!(label(Some("alpha")), "manager alpha");
        assert_eq!(label(None), "the default manager");
        let alpha = Scope::Only(Some("alpha".into()));
        for (scope, a, b, none) in [
            (Scope::All, true, true, true),
            (alpha, true, false, false),
            (Scope::Only(None), false, false, true),
        ] {
            assert_eq!(scope.admits(Some("alpha")), a);
            assert_eq!(scope.admits(Some("beta")), b);
            assert_eq!(scope.admits(None), none);
        }
    }
}

//! User-facing hints shared by the CLI, the event stream and the daemon.

/// Printed when a command needs fleetd and finds none. fleetd runs as a mise user service.
pub const NOT_RUNNING: &str =
    "fleetd is not running: run `mise bootstrap services apply` (or start fleetd)";

/// Updates the installed Claude plugin.
pub const PLUGIN_UPDATE: &str = "claude plugin update fleet@fleet";

/// Install the Claude plugin into a home, from a shell.
pub const PLUGIN_INSTALL: [&str; 2] = [
    "claude plugin marketplace add oscarbc96/fleet",
    "claude plugin install fleet@fleet",
];

/// Typed in a claude session of a cswap account: its profile has plugins of its own.
pub const CSWAP_PLUGIN_INSTALL: &str =
    "/plugin marketplace add oscarbc96/fleet and /plugin install fleet@fleet";

/// Printed when the daemon's protocol does not match the client's.
pub fn restart_fleetd() -> String {
    format!("restart fleetd: run `{} daemon restart`", crate::BIN_NAME)
}

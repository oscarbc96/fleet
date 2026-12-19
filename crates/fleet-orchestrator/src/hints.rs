//! User-facing hints shared by the CLI, the event stream and the daemon.

/// Printed when a command needs fleetd and finds none. fleetd runs as a mise user service.
pub const NOT_RUNNING: &str =
    "fleetd is not running: run `mise bootstrap services apply` (or start fleetd)";

/// Printed when the daemon's protocol does not match the client's.
pub fn restart_fleetd() -> String {
    format!("restart fleetd: run `{} daemon restart`", crate::BIN_NAME)
}

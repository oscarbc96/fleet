//! A closed stdout (`fleet ls | head`) ends a `fleet` command quietly.
//!
//! SIGPIPE stays ignored, as the Rust runtime sets it: restoring the default would also kill
//! `fleet` silently on a write to a gone socket or child. Instead the failed write unwinds to
//! [`guard`], so no signal disposition that a socket or a child process sees changes.

use std::io::{self, ErrorKind, Write};
use std::panic::{self, AssertUnwindSafe};

/// What a shell reports for a process ended by SIGPIPE (128 + 13).
pub const EXIT: i32 = 141;

/// The payload [`Stdout`] unwinds with.
struct Closed;

/// `print!` and `println!` panic with a message; [`Stdout`] unwinds with [`Closed`].
fn closed(payload: &(dyn std::any::Any + Send)) -> bool {
    payload.is::<Closed>()
        || payload.downcast_ref::<String>().is_some_and(|m| {
            m.starts_with("failed printing to stdout")
                && m.contains(&format!("(os error {})", libc::EPIPE))
        })
}

/// Run `f`; exit with [`EXIT`] and no message when it stopped on a closed stdout. Every other
/// panic is reported as before.
pub fn guard<T>(f: impl FnOnce() -> T) -> T {
    let report = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        if !closed(info.payload()) {
            report(info);
        }
    }));
    match panic::catch_unwind(AssertUnwindSafe(f)) {
        Ok(v) => v,
        Err(p) if closed(&*p) => std::process::exit(EXIT),
        Err(p) => panic::resume_unwind(p),
    }
}

fn unwind_if_closed<T>(r: io::Result<T>) -> io::Result<T> {
    match r {
        Err(e) if e.kind() == ErrorKind::BrokenPipe => panic::resume_unwind(Box::new(Closed)),
        r => r,
    }
}

/// Stdout for code that takes a writer and would report the broken pipe as its own error.
pub struct Stdout;

impl Write for Stdout {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        unwind_if_closed(io::stdout().write(buf))
    }

    fn flush(&mut self) -> io::Result<()> {
        unwind_if_closed(io::stdout().flush())
    }
}

/// A writer that drops what a closed pipe refuses, for a caller with cleanup still to do.
pub struct Discard<W>(pub W);

impl<W: Write> Write for Discard<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.0.write(buf) {
            Err(e) if e.kind() == ErrorKind::BrokenPipe => Ok(buf.len()),
            r => r,
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.0.flush() {
            Err(e) if e.kind() == ErrorKind::BrokenPipe => Ok(()),
            r => r,
        }
    }
}

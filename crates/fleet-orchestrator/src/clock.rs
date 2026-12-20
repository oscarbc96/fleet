use std::sync::Mutex;
use std::time::Duration;

use jiff::Timestamp;

pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
    fn boot_time(&self) -> Timestamp;
    /// A monotonic reading that does not advance while the machine sleeps. Compared with the
    /// wall clock it tells a real sleep from a slow tick. The default never shows a sleep.
    fn monotonic(&self) -> Duration {
        Duration::from_secs(self.now().as_second().max(0) as u64)
    }
}

pub struct SystemClock;

impl SystemClock {
    /// Boot time from an optional `FLEET_BOOT_TIME` override (epoch seconds),
    /// falling back to the kernel value.
    pub fn boot_time_with(override_secs: Option<&str>) -> Timestamp {
        if let Some(raw) = override_secs {
            match raw
                .trim()
                .parse::<i64>()
                .ok()
                .and_then(|n| Timestamp::from_second(n).ok())
            {
                Some(ts) => return ts,
                None => tracing::warn!(
                    value = raw,
                    "malformed FLEET_BOOT_TIME, using kernel boot time"
                ),
            }
        }
        kernel_boot_time().unwrap_or_else(|| {
            tracing::warn!("kern.boottime sysctl failed, falling back to the unix epoch");
            Timestamp::UNIX_EPOCH
        })
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        Timestamp::now()
    }

    fn boot_time(&self) -> Timestamp {
        Self::boot_time_with(std::env::var("FLEET_BOOT_TIME").ok().as_deref())
    }

    fn monotonic(&self) -> Duration {
        // `Instant` is CLOCK_UPTIME_RAW on macOS: it stops while the machine sleeps.
        static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        ORIGIN.get_or_init(std::time::Instant::now).elapsed()
    }
}

fn kernel_boot_time() -> Option<Timestamp> {
    let name = c"kern.boottime";
    let mut tv = libc::timeval {
        tv_sec: 0,
        tv_usec: 0,
    };
    let mut len = std::mem::size_of::<libc::timeval>();
    // SAFETY: name is NUL terminated; tv and len describe a valid writable buffer.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            (&raw mut tv).cast::<libc::c_void>(),
            &raw mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 {
        return None;
    }
    Timestamp::from_second(tv.tv_sec).ok()
}

pub struct FakeClock {
    now: Mutex<Timestamp>,
    mono: Mutex<Duration>,
    boot: Timestamp,
}

impl FakeClock {
    pub fn new(ts: Timestamp) -> Self {
        Self {
            now: Mutex::new(ts),
            mono: Mutex::new(Duration::ZERO),
            boot: ts,
        }
    }

    pub fn advance(&self, d: Duration) {
        let mut g = self.now.lock().unwrap();
        *g = g.checked_add(d).expect("fake clock overflow");
        *self.mono.lock().unwrap() += d;
    }

    /// The machine slept for `d`: the wall clock moves, the monotonic clock does not.
    pub fn sleep(&self, d: Duration) {
        let mut g = self.now.lock().unwrap();
        *g = g.checked_add(d).expect("fake clock overflow");
    }
}

impl Clock for FakeClock {
    fn now(&self) -> Timestamp {
        *self.now.lock().unwrap()
    }

    fn boot_time(&self) -> Timestamp {
        self.boot
    }

    fn monotonic(&self) -> Duration {
        *self.mono.lock().unwrap()
    }
}

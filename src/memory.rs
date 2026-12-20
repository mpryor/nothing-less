//! How much memory nless holds, against what the machine has left.
//!
//! Every line read is kept, so a stream that never ends fills the memory
//! in time.  The app takes a reading each second and tells the user while
//! there is still room to act: keep only the newest rows (`:limit`), clear
//! them (`:drop`), or stop reading for a while (`:pause`).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// One reading, in bytes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sample {
    /// What nless holds.
    pub used: u64,
    /// What it could still take: the memory the machine has free, or what
    /// is left of the limit it runs under (a container), if that is less.
    pub left: u64,
}

impl Sample {
    /// The part nless holds of all it could: what it holds, and what is left.
    pub fn share(&self) -> f64 {
        let all = self.used + self.left;
        if all == 0 { 0.0 } else { self.used as f64 / all as f64 }
    }
}

/// How full the memory is, as the user is told of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Fine,
    /// A warning is shown.
    Tight,
    /// The user is asked what to do.
    Critical,
    /// Reading stops, if the user has not said to carry on.
    Last,
}

pub const TIGHT: f64 = 0.75;
pub const CRITICAL: f64 = 0.90;
pub const LAST: f64 = 0.97;
/// A level is left only once the share is this far under where it starts:
/// a reading that goes up and down around it does not warn again and again.
const BACK: f64 = 0.05;
/// Less than this is never too much, whatever the machine has left: nless
/// is then not what fills it.
const SMALL: u64 = 64 << 20;
/// The time the growth is measured over.
const SPAN: Duration = Duration::from_secs(10);

fn level_of(share: f64, was: Level) -> Level {
    let at = |start: f64, level: Level| share >= if was >= level { start - BACK } else { start };
    if at(LAST, Level::Last) {
        Level::Last
    } else if at(CRITICAL, Level::Critical) {
        Level::Critical
    } else if at(TIGHT, Level::Tight) {
        Level::Tight
    } else {
        Level::Fine
    }
}

/// The readings of a run.
pub struct Monitor {
    pub last: Option<Sample>,
    /// (when, what nless held) over the last seconds.
    history: VecDeque<(Instant, u64)>,
    pub level: Level,
    /// The highest level the user has been told of since it was last fine.
    pub told: Level,
    /// The user said to carry on: nothing is asked and reading is not stopped.
    pub quiet: bool,
    /// The reading was stopped because the memory was full, and the user
    /// has not yet said what to do about it.
    pub stopped: bool,
    /// When the user was last told that the memory is getting short.
    pub warned: Option<Instant>,
}

impl Default for Monitor {
    fn default() -> Self {
        Monitor { last: None, history: VecDeque::new(), level: Level::Fine, told: Level::Fine, quiet: false, stopped: false, warned: None }
    }
}

impl Monitor {
    /// Take a reading in.  Returns the level when it is one the user has
    /// not been told of yet.
    pub fn take(&mut self, s: Sample, now: Instant) -> Option<Level> {
        self.last = Some(s);
        self.history.push_back((now, s.used));
        while self.history.front().is_some_and(|&(t, _)| now.duration_since(t) > SPAN) && self.history.len() > 2 {
            self.history.pop_front();
        }
        self.level = if s.used < SMALL { Level::Fine } else { level_of(s.share(), self.level) };
        if self.level == Level::Fine {
            self.told = Level::Fine;
        }
        if self.level > self.told {
            self.told = self.level;
            return Some(self.level);
        }
        None
    }

    /// Bytes a second that nless grows by, over the last seconds.
    pub fn rate(&self) -> f64 {
        let (Some(&(t0, a)), Some(&(t1, b))) = (self.history.front(), self.history.back()) else { return 0.0 };
        let secs = t1.duration_since(t0).as_secs_f64();
        if secs < 1.0 { 0.0 } else { (b as f64 - a as f64) / secs }
    }

    /// Seconds until nothing is left, growing as it does; None when it
    /// does not grow enough to say.
    pub fn seconds_left(&self) -> Option<f64> {
        let rate = self.rate();
        let s = self.last?;
        (rate > (1 << 20) as f64).then(|| s.left as f64 / rate)
    }
}

/// `1.5 GB`, `340 MB`: a size as a person reads it.
pub fn size(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut v = bytes as f64;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{bytes} B")
    } else if v >= 100.0 {
        format!("{v:.0} {}", UNITS[u])
    } else {
        format!("{v:.1} {}", UNITS[u])
    }
}

/// `40s`, `3m`, `2h`: a time left, roughly.
pub fn span(secs: f64) -> String {
    if secs < 90.0 {
        format!("{}s", secs.round().max(1.0) as u64)
    } else if secs < 5400.0 {
        format!("{}m", (secs / 60.0).round() as u64)
    } else {
        format!("{}h", (secs / 3600.0).round() as u64)
    }
}

/// A reading, or None where the system does not give one.
/// Have the allocator give back to the system what it holds and nothing
/// uses.  It keeps the memory of what was freed for a time, to hand it out
/// again, and gives it back as it goes on being asked for memory: after a
/// list was moved to grow, or lines were taken out, a reading can be much
/// over what is in use.
pub fn give_back() {
    // SAFETY: the call takes no pointers, and may be made on any thread.
    unsafe { mi_collect(true) }
}

unsafe extern "C" {
    /// Of mimalloc, which is the allocator (main.rs): the `mimalloc` crate
    /// links all of it and names only the calls an allocator has to have.
    fn mi_collect(force: bool);
}

/// `NLESS_MEMORY_BUDGET` (bytes) stands in for all the memory there is:
/// what is left is then no more than the rest of it.
pub fn sample() -> Option<Sample> {
    let mut s = os::sample()?;
    if let Some(budget) = std::env::var("NLESS_MEMORY_BUDGET").ok().and_then(|v| v.parse::<u64>().ok()) {
        s.left = s.left.min(budget.saturating_sub(s.used));
    }
    Some(s)
}

/// The processor time nless has taken so far, on all its threads.
#[cfg(unix)]
pub fn cpu_time() -> Option<Duration> {
    // SAFETY: the struct is plain numbers, filled by the call for this process.
    let u = unsafe {
        let mut u: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut u) != 0 {
            return None;
        }
        u
    };
    let of = |t: libc::timeval| Duration::new(t.tv_sec as u64, t.tv_usec as u32 * 1000);
    Some(of(u.ru_utime) + of(u.ru_stime))
}

#[cfg(not(unix))]
pub fn cpu_time() -> Option<Duration> {
    None
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod os {
    use super::Sample;

    /// The number of kB after `key` in a `/proc` file of `Key:   123 kB` lines.
    pub fn kb(text: &str, key: &str) -> Option<u64> {
        let line = text.lines().find(|l| l.strip_prefix(key).is_some_and(|r| r.starts_with(':')))?;
        line[key.len() + 1..].split_whitespace().next()?.parse().ok()
    }

    /// What is left of the memory limits the process runs under (cgroups):
    /// the least of them, None when there is none.
    pub fn group_left(cgroup: &str, root: &std::path::Path) -> Option<u64> {
        let read = |p: &std::path::Path| std::fs::read_to_string(p).ok();
        let number = |p: std::path::PathBuf| read(&p)?.trim().parse::<u64>().ok();
        let mut least: Option<u64> = None;
        for line in cgroup.lines() {
            let mut parts = line.splitn(3, ':');
            let (Some(_), Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next()) else { continue };
            let v2 = controllers.is_empty();
            if !v2 && !controllers.split(',').any(|c| c == "memory") {
                continue;
            }
            let base = if v2 { root.to_path_buf() } else { root.join("memory") };
            let (max, cur) = if v2 { ("memory.max", "memory.current") } else { ("memory.limit_in_bytes", "memory.usage_in_bytes") };
            // each group up to the root may set a limit of its own
            let mut dir = base.join(path.trim_start_matches('/'));
            loop {
                if let (Some(limit), Some(used)) = (number(dir.join(max)), number(dir.join(cur)))
                    // (no limit is `max`, or a number no machine has)
                    && limit < 1 << 60
                {
                    // cached files count as used, and are given up when the room is needed
                    let cache = read(&dir.join("memory.stat"))
                        .and_then(|s| {
                            s.lines().find_map(|l| l.strip_prefix("inactive_file ").and_then(|v| v.trim().parse::<u64>().ok()))
                        })
                        .unwrap_or(0);
                    let left = limit.saturating_sub(used.saturating_sub(cache));
                    least = Some(least.map_or(left, |l| l.min(left)));
                }
                if dir == base || !dir.pop() {
                    break;
                }
            }
        }
        least
    }

    pub fn sample() -> Option<Sample> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let used = kb(&status, "VmRSS")? * 1024;
        let info = std::fs::read_to_string("/proc/meminfo").ok()?;
        let mut left = kb(&info, "MemAvailable")? * 1024;
        if let Ok(cgroup) = std::fs::read_to_string("/proc/self/cgroup")
            && let Some(l) = group_left(&cgroup, std::path::Path::new("/sys/fs/cgroup"))
        {
            left = left.min(l);
        }
        Some(Sample { used, left })
    }
}

#[cfg(target_os = "macos")]
mod os {
    use super::Sample;

    /// A number the system keeps under `name`.
    fn sysctl<T: Default>(name: &std::ffi::CStr) -> Option<T> {
        let mut value = T::default();
        let mut len = std::mem::size_of::<T>();
        // SAFETY: `value` is `len` bytes that the call may fill, and `name` ends in a NUL.
        let rc = unsafe {
            libc::sysctlbyname(name.as_ptr(), &mut value as *mut T as *mut libc::c_void, &mut len, std::ptr::null_mut(), 0)
        };
        (rc == 0 && len == std::mem::size_of::<T>()).then_some(value)
    }

    pub fn sample() -> Option<Sample> {
        // SAFETY: the struct is plain numbers, filled by the call for this process.
        let used = unsafe {
            let mut info: libc::rusage_info_v2 = std::mem::zeroed();
            let rc = libc::proc_pid_rusage(libc::getpid(), libc::RUSAGE_INFO_V2, &mut info as *mut _ as *mut libc::rusage_info_t);
            if rc != 0 {
                return None;
            }
            info.ri_phys_footprint
        };
        let total: u64 = sysctl(c"hw.memsize")?;
        // the part of the memory the system counts as free to give out, in
        // percent: what its own memory pressure warnings go by
        let free: u32 = sysctl(c"kern.memorystatus_level")?;
        Some(Sample { used, left: total / 100 * free.min(100) as u64 })
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
mod os {
    pub fn sample() -> Option<super::Sample> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GB: u64 = 1 << 30;

    fn at(used: u64, left: u64) -> Sample {
        Sample { used, left }
    }

    #[test]
    fn each_level_is_told_once_as_the_memory_fills() {
        let mut m = Monitor::default();
        let t = Instant::now();
        assert_eq!(m.take(at(GB, 7 * GB), t), None);
        assert_eq!(m.take(at(6 * GB, 2 * GB), t), Some(Level::Tight));
        assert_eq!(m.take(at(6 * GB + 1, 2 * GB), t), None);
        assert_eq!(m.take(at(73 * GB / 10, 7 * GB / 10), t), Some(Level::Critical));
        assert_eq!(m.take(at(78 * GB / 10, 2 * GB / 10), t), Some(Level::Last));
        assert_eq!(m.take(at(79 * GB / 10, GB / 10), t), None);
    }

    #[test]
    fn a_level_is_told_again_only_after_the_memory_was_fine() {
        let mut m = Monitor::default();
        let t = Instant::now();
        assert_eq!(m.take(at(6 * GB, 2 * GB), t), Some(Level::Tight));
        // a little under where the warning starts: still tight
        assert_eq!(m.take(at(58 * GB / 10, 22 * GB / 10), t), None);
        assert_eq!(m.level, Level::Tight);
        assert_eq!(m.take(at(6 * GB, 2 * GB), t), None);
        // well under it: fine, and the next time is told
        assert_eq!(m.take(at(4 * GB, 4 * GB), t), None);
        assert_eq!(m.level, Level::Fine);
        assert_eq!(m.take(at(6 * GB, 2 * GB), t), Some(Level::Tight));
    }

    #[test]
    fn a_small_nless_on_a_full_machine_is_not_what_fills_it() {
        let mut m = Monitor::default();
        let t = Instant::now();
        // other programs hold the memory: nless holds little of what it could
        assert_eq!(m.take(at(GB / 5, GB), t), None);
        // and a few MB are never too much, however little is left
        assert_eq!(m.take(at(30 << 20, 1 << 20), t), None);
        assert_eq!(m.level, Level::Fine);
    }

    #[test]
    fn the_time_left_comes_from_the_growth_of_the_last_seconds() {
        let mut m = Monitor::default();
        let t = Instant::now();
        for k in 0..=5u64 {
            m.take(at(GB + k * 100 * (1 << 20), 4 * GB - k * 100 * (1 << 20)), t + Duration::from_secs(k));
        }
        let rate = m.rate();
        assert!((rate - 100.0 * (1 << 20) as f64).abs() < 1.0, "{rate}");
        let left = m.seconds_left().unwrap();
        assert!((left - 35.96).abs() < 0.1, "{left}");
        // readings older than the span are left out
        for k in 6..=30u64 {
            m.take(at(GB + 500 * (1 << 20), 3 * GB), t + Duration::from_secs(k));
        }
        assert_eq!(m.rate(), 0.0);
        assert_eq!(m.seconds_left(), None);
    }

    #[test]
    fn sizes_and_times_read_as_a_person_says_them() {
        assert_eq!(size(512), "512 B");
        assert_eq!(size(1536), "1.5 KB");
        assert_eq!(size(340 << 20), "340 MB");
        assert_eq!(size(GB * 3 / 2), "1.5 GB");
        assert_eq!((span(0.2), span(42.0), span(200.0), span(7200.0)), ("1s".into(), "42s".into(), "3m".into(), "2h".into()));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_reading_is_taken_on_linux() {
        let s = os::sample().unwrap();
        assert!(s.used > 1 << 20 && s.left > 0, "{s:?}");
        assert_eq!(os::kb("MemTotal:  100 kB\nMemAvailable:    42 kB\n", "MemAvailable"), Some(42));
        assert_eq!(os::kb("VmRSSx: 1 kB\nVmRSS:\t  7 kB\n", "VmRSS"), Some(7));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_least_room_of_the_groups_above_is_what_is_left() {
        let root = std::env::temp_dir().join(format!("nless-cgroup-{}", std::process::id()));
        let leaf = root.join("a/b");
        std::fs::create_dir_all(&leaf).unwrap();
        let put = |dir: &std::path::Path, max: &str, cur: &str| {
            std::fs::write(dir.join("memory.max"), max).unwrap();
            std::fs::write(dir.join("memory.current"), cur).unwrap();
        };
        // no limit on the group itself, one on the group above it
        put(&leaf, "max\n", "5000\n");
        put(&root.join("a"), "100000\n", "30000\n");
        std::fs::write(root.join("a/memory.stat"), "anon 1\ninactive_file 10000\nactive_file 5\n").unwrap();
        assert_eq!(os::group_left("0::/a/b\n", &root), Some(80000));
        // a limit of its own that leaves less
        put(&leaf, "6000\n", "5000\n");
        assert_eq!(os::group_left("0::/a/b\n", &root), Some(1000));
        // no group with a limit: nothing to say
        assert_eq!(os::group_left("0::/none\n", &root), None);
        std::fs::remove_dir_all(&root).unwrap();
    }
}

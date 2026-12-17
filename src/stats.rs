//! Counters, console output and the live status line.

use std::collections::VecDeque;
use std::fmt::Display;
use std::io::{IsTerminal, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

#[derive(Default)]
pub struct Stats {
    // what the source has
    pub dirs: AtomicU64,
    pub files: AtomicU64,
    pub symlinks: AtomicU64,
    // what we do about it
    pub new_files: AtomicU64,
    pub mod_files: AtomicU64,
    pub cont_files: AtomicU64,
    pub new_symlinks: AtomicU64,
    pub mod_symlinks: AtomicU64,
    pub del_files: AtomicU64,
    pub del_dirs: AtomicU64,
    pub del_symlinks: AtomicU64,
    pub old_not_removed: AtomicU64,
    // progress
    pub dirs_listed: AtomicU64,
    pub files_queued: AtomicU64,
    pub files_done: AtomicU64,
    pub bytes_planned: AtomicU64,
    pub bytes_done: AtomicU64,
    pub streams: AtomicU64,
    pub errors: AtomicU64,
    pub retries: AtomicU64,
    pub splits: AtomicU64,
    pub scan_done: AtomicBool,
    /// Bytes received by each transfer stream ("lane").
    pub lanes: Box<[AtomicU64]>,
    /// Streams allowed to take work; the live view lowers and raises it.
    pub lanes_on: AtomicUsize,
    /// Requests the server is sent at once while it refuses some (HTTP
    /// 429/503); 0 when there is no such limit.
    pub request_cap: AtomicUsize,
    pub paused: AtomicBool,
    resume: tokio::sync::Notify,
    /// When transfers last resumed after a pause, as `Instant` since `epoch`;
    /// silence before that is not a stall.
    resumed: Mutex<Option<Instant>>,
    /// Files finished since the live view last looked (only while it runs).
    pub finished: Mutex<Vec<Finished>>,
}

/// A finished file, placed in the job: its bytes are `[gofs, gofs + glen)` of the planned total.
pub struct Finished {
    pub gofs: u64,
    pub glen: u64,
    pub ok: bool,
    pub rel: String,
}

impl Stats {
    pub fn new(lanes: usize) -> Stats {
        Stats {
            lanes: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
            lanes_on: AtomicUsize::new(lanes),
            ..Default::default()
        }
    }

    /// Streams that may take work: those the live view leaves on, and no
    /// more than the requests a throttling server is sent at once (the rest
    /// would only wait for their turn holding a range).
    pub fn lanes_open(&self) -> usize {
        let on = self.lanes_on.load(Relaxed);
        match self.request_cap.load(Relaxed) {
            0 => on,
            cap => on.min(cap),
        }
    }

    pub fn set_paused(&self, on: bool) {
        self.paused.store(on, Release);
        if !on {
            *self.resumed.lock().unwrap() = Some(Instant::now());
            self.resume.notify_waiters();
        }
    }

    /// Time since transfers last resumed after a pause (None: never paused).
    pub fn since_resume(&self) -> Option<Duration> {
        self.resumed.lock().unwrap().map(|t| t.elapsed())
    }

    pub async fn wait_unpaused(&self) {
        loop {
            let resumed = self.resume.notified();
            tokio::pin!(resumed);
            resumed.as_mut().enable();
            if !self.paused.load(Acquire) {
                return;
            }
            resumed.await;
        }
    }
}

/// What a message is about; the live view gives each kind its own mark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ev {
    Error,
    Warn,
    Info,
    Retry,
    Split,
    Done,
}

pub struct Event {
    pub at: Instant,
    pub kind: Ev,
    pub text: String,
}

/// Messages kept for the live view between two frames.
const EVENTS_PENDING: usize = 2048;
/// Messages kept to print once the live view is gone.
const HELD_MAX: usize = 100_000;

#[derive(Default)]
struct Held {
    lines: Vec<String>,
    dropped: u64,
}

pub struct Console {
    tty: bool,
    pub quiet: bool,
    pub verbose: u8,
    status_shown: AtomicBool,
    lock: Mutex<()>,
    /// The live view owns the terminal: messages are collected instead of printed.
    live: AtomicBool,
    events: Mutex<VecDeque<Event>>,
    held: Mutex<Held>,
}

static GLOBAL: OnceLock<Arc<Console>> = OnceLock::new();

impl Console {
    pub fn new(quiet: bool, verbose: u8) -> Console {
        Console {
            tty: std::io::stderr().is_terminal(),
            quiet,
            verbose,
            status_shown: AtomicBool::new(false),
            lock: Mutex::new(()),
            live: AtomicBool::new(false),
            events: Mutex::new(VecDeque::new()),
            held: Mutex::new(Held::default()),
        }
    }

    /// Makes this console reachable from code that has no handle on it (ssh's stderr).
    pub fn install(self: &Arc<Self>) {
        let _ = GLOBAL.set(self.clone());
    }

    pub fn global() -> Option<&'static Console> {
        GLOBAL.get().map(|c| &**c)
    }

    pub fn progress_enabled(&self) -> bool {
        self.tty && !self.quiet
    }

    pub fn is_live(&self) -> bool {
        self.live.load(Acquire)
    }

    /// Hands the terminal to the live view (`true`) or takes it back (`false`),
    /// which returns the lines that would have been printed meanwhile.
    pub fn set_live(&self, on: bool) -> Vec<String> {
        let mut h = self.held.lock().unwrap();
        self.live.store(on, Release);
        if on {
            return Vec::new();
        }
        let mut lines = std::mem::take(&mut h.lines);
        if h.dropped > 0 {
            lines.push(format!("rorrim: ({} more messages not shown)", h.dropped));
            h.dropped = 0;
        }
        lines
    }

    /// Whether a message of this level is wanted anywhere (the live view takes them all).
    pub fn wants(&self, level: u8) -> bool {
        self.verbose >= level || self.is_live()
    }

    /// A message: printed when `verbose >= level` (errors and warnings use 0), and
    /// always shown in the live view, except chatter (`Info`) the user did not ask for.
    pub fn emit(&self, kind: Ev, level: u8, msg: impl Display) {
        let shown = self.verbose >= level;
        if !shown && !(kind != Ev::Info && self.is_live()) {
            return;
        }
        let text = msg.to_string();
        let line = || match kind {
            Ev::Error | Ev::Warn => format!("rorrim: {text}"),
            _ => text.clone(),
        };
        {
            let mut h = self.held.lock().unwrap();
            if self.is_live() {
                if shown {
                    if h.lines.len() < HELD_MAX {
                        h.lines.push(line());
                    } else {
                        h.dropped += 1;
                    }
                }
                drop(h);
                let mut q = self.events.lock().unwrap();
                if q.len() >= EVENTS_PENDING {
                    q.pop_front();
                }
                q.push_back(Event { at: Instant::now(), kind, text });
                return;
            }
        }
        if shown {
            self.log(line());
        }
    }

    pub fn drain_events(&self) -> Vec<Event> {
        self.events.lock().unwrap().drain(..).collect()
    }

    fn clear_locked(&self, err: &mut impl Write) {
        if self.status_shown.swap(false, Relaxed) {
            let _ = write!(err, "\r\x1b[2K");
        }
    }

    /// Message on stderr (warnings, errors, -v chatter).
    pub fn log(&self, msg: impl Display) {
        let _g = self.lock.lock().unwrap();
        let mut err = std::io::stderr().lock();
        self.clear_locked(&mut err);
        let _ = writeln!(err, "{msg}");
    }

    /// Line on stdout (dry-run plan, final summary).
    pub fn out(&self, msg: impl Display) {
        let _g = self.lock.lock().unwrap();
        let mut err = std::io::stderr().lock();
        self.clear_locked(&mut err);
        let _ = err.flush();
        drop(err);
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{msg}");
        let _ = out.flush();
    }

    pub fn status(&self, line: &str) {
        let _g = self.lock.lock().unwrap();
        let mut err = std::io::stderr().lock();
        let _ = write!(err, "\r\x1b[2K{line}");
        let _ = err.flush();
        self.status_shown.store(true, Relaxed);
    }

    pub fn clear_status(&self) {
        let _g = self.lock.lock().unwrap();
        let mut err = std::io::stderr().lock();
        self.clear_locked(&mut err);
        let _ = err.flush();
    }
}

pub fn human(n: u64) -> String {
    const U: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 { format!("{n} B") } else { format!("{v:.1} {}", U[i]) }
}

pub fn parse_size(s: &str) -> Option<u64> {
    let s = s.trim();
    let (num, mul) = match s.char_indices().find(|(_, c)| c.is_ascii_alphabetic()) {
        Some((i, _)) => {
            let m = match s[i..].to_ascii_lowercase().trim_end_matches(['b', 'i']) {
                "" => 1,
                "k" => 1u64 << 10,
                "m" => 1 << 20,
                "g" => 1 << 30,
                "t" => 1 << 40,
                _ => return None,
            };
            (&s[..i], m)
        }
        None => (s, 1),
    };
    num.trim().parse::<f64>().ok().map(|v| (v * mul as f64) as u64)
}

pub fn hms(secs: u64) -> String {
    let (h, m, s) = (secs / 3600, secs / 60 % 60, secs % 60);
    if h > 0 { format!("{h}:{m:02}:{s:02}") } else { format!("{m}:{s:02}") }
}

/// Renders the status line until `stop` is set.
pub async fn ticker(stats: Arc<Stats>, console: Arc<Console>, stop: Arc<AtomicBool>) {
    if !console.progress_enabled() {
        return;
    }
    let mut last = (Instant::now(), stats.bytes_done.load(Relaxed));
    let mut rate = 0.0f64;
    let mut iv = tokio::time::interval(Duration::from_millis(250));
    loop {
        iv.tick().await;
        if stop.load(Relaxed) {
            break;
        }
        let now = Instant::now();
        let done = stats.bytes_done.load(Relaxed);
        let dt = now.duration_since(last.0).as_secs_f64();
        if dt > 0.0 {
            let inst = (done.saturating_sub(last.1)) as f64 / dt;
            rate = if rate == 0.0 { inst } else { rate * 0.75 + inst * 0.25 };
        }
        last = (now, done);
        let planned = stats.bytes_planned.load(Relaxed);
        let scan_done = stats.scan_done.load(Relaxed);
        let mut line = String::new();
        if !scan_done {
            line.push_str(&format!(
                "scan {} dirs · {} files │ ",
                stats.dirs_listed.load(Relaxed),
                stats.files.load(Relaxed)
            ));
        }
        let pct = if planned > 0 { done.min(planned) * 100 / planned } else { 0 };
        line.push_str(&format!("{}/{} ({pct}%) · {}/s", human(done), human(planned), human(rate as u64)));
        if scan_done && rate > 1.0 && planned > done {
            line.push_str(&format!(" · ETA {}", hms(((planned - done) as f64 / rate) as u64)));
        }
        line.push_str(&format!(
            " │ {}/{} files · {} streams",
            stats.files_done.load(Relaxed),
            stats.files_queued.load(Relaxed),
            stats.streams.load(Relaxed)
        ));
        let errs = stats.errors.load(Relaxed);
        if errs > 0 {
            line.push_str(&format!(" · {errs} errors"));
        }
        console.status(&line);
    }
    console.clear_status();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(parse_size("4M"), Some(4 << 20));
        assert_eq!(parse_size("1.5k"), Some(1536));
        assert_eq!(parse_size("2GiB"), Some(2 << 30));
        assert_eq!(parse_size("123"), Some(123));
        assert_eq!(parse_size("1x"), None);
        assert_eq!(human(1536), "1.5 KiB");
    }
}

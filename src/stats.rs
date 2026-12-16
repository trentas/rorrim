//! Counters, console output and the live status line.

use std::fmt::Display;
use std::io::{IsTerminal, Write};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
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
    pub scan_done: AtomicBool,
}

pub struct Console {
    tty: bool,
    pub quiet: bool,
    pub verbose: u8,
    status_shown: AtomicBool,
    lock: Mutex<()>,
}

impl Console {
    pub fn new(quiet: bool, verbose: u8) -> Console {
        Console {
            tty: std::io::stderr().is_terminal(),
            quiet,
            verbose,
            status_shown: AtomicBool::new(false),
            lock: Mutex::new(()),
        }
    }

    pub fn progress_enabled(&self) -> bool {
        self.tty && !self.quiet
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

fn hms(secs: u64) -> String {
    let (h, m, s) = (secs / 3600, secs / 60 % 60, secs % 60);
    if h > 0 { format!("{h}:{m:02}:{s:02}") } else { format!("{m}:{s:02}") }
}

/// Renders the status line until `stop` is set.
pub async fn ticker(stats: std::sync::Arc<Stats>, console: std::sync::Arc<Console>, stop: std::sync::Arc<AtomicBool>) {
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

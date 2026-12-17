//! The mirror engine.
//!
//! * Directories are listed concurrently (remote and local side together) and
//!   compared as soon as each listing arrives, so transfers start while the
//!   scan is still running.
//! * Every file becomes one byte range ("chunk") on a shared queue served by
//!   `parallel` workers. When the queue runs dry, idle workers *steal* the
//!   second half of the largest running chunk, so the last big files of a
//!   mirror are still downloaded over all connections (dynamic pget).
//! * Split files carry an lftp-compatible `.lftp-pget-status` file, written
//!   before the new range starts and refreshed periodically, so `-c` can
//!   resume them after a crash or Ctrl-C (by rorrim or by lftp).

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File, FileTimes, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow};
use tokio::task::JoinSet;

use crate::backend::local::list_dir;
use crate::backend::{Backend, is_permanent, is_throttled, join_rel};
use crate::compare::{CmpOpts, FileAction, decide_file};
use crate::entry::{Entry, Kind};
use crate::filter::Filter;
use crate::pget;
use crate::sink::{Chunk, Sink, UNKNOWN_END};
use crate::stats::{Console, Ev, Finished, Stats, human};

pub struct Opts {
    pub cmp: CmpOpts,
    pub delete: bool,
    pub delete_excluded: bool,
    pub overwrite: bool,
    pub no_perms: bool,
    pub no_umask: bool,
    pub allow_suid: bool,
    pub no_symlinks: bool,
    pub no_recursion: bool,
    pub dry_run: bool,
    /// Concurrent transfer streams.
    pub parallel: usize,
    /// Max ranges per file (0 = no limit, 1 = never split).
    pub pget_n: usize,
    /// Never split off a range smaller than this.
    pub min_chunk: u64,
    pub scan_parallel: usize,
    /// Stop after this many errors (0 = never).
    pub max_errors: u64,
    pub retries: u32,
    pub filter: Filter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OpenMode {
    /// O_TRUNC (new file, or `--overwrite`).
    Truncate,
    /// unlink first, then create: lftp's "Removing old file".
    Replace,
    /// keep contents (`-c`).
    Keep,
}

/// A range whose data stopped coming for this long may be taken over whole
/// (only where the stalled read can be dropped).
const RESCUE_MS: u64 = 2000;

struct Chunks {
    list: Vec<Arc<Chunk>>,
    pending: usize,
    created: usize,
    finalized: bool,
}

struct FileState {
    rel: String,
    local: PathBuf,
    size: Option<u64>,
    /// This file's place in the job's planned bytes: `[gofs, gofs + glen)`.
    gofs: u64,
    glen: u64,
    mtime: Option<i64>,
    prec: i64,
    /// Exact mtime learned during the transfer (FTP MDTM), if consistent with the listing.
    exact_mtime: Mutex<Option<i64>>,
    mode: Option<u32>,
    open_mode: OpenMode,
    file: tokio::sync::Mutex<Option<Arc<File>>>,
    chunks: Mutex<Chunks>,
    segmented: AtomicBool,
    had_status: bool,
    failed: AtomicBool,
}

impl FileState {
    fn status_path(&self) -> PathBuf {
        status_path(&self.local)
    }

    /// Persists the unfinished ranges. Call with `chunks` locked.
    fn write_status(&self, c: &Chunks) -> io::Result<()> {
        let Some(size) = self.size else { return Ok(()) };
        let mut ranges: Vec<(u64, u64)> = c
            .list
            .iter()
            .filter(|k| !k.done.load(Acquire))
            .map(|k| (k.written.load(Acquire), k.end.load(Acquire).min(size)))
            .filter(|(p, l)| p < l)
            .collect();
        ranges.sort_unstable();
        fs::write(self.status_path(), pget::format(size, &ranges))
    }

    async fn open(&self) -> io::Result<Arc<File>> {
        let mut g = self.file.lock().await;
        if let Some(f) = g.as_ref() {
            return Ok(f.clone());
        }
        let (path, mode) = (self.local.clone(), self.open_mode);
        let stale_status = self.had_status.then(|| self.status_path());
        let f = tokio::task::spawn_blocking(move || -> io::Result<File> {
            let mut oo = OpenOptions::new();
            oo.write(true).create(true);
            if mode != OpenMode::Keep {
                if mode == OpenMode::Replace
                    && let Err(e) = fs::remove_file(&path)
                        && e.kind() != io::ErrorKind::NotFound {
                            return Err(e);
                        }
                if let Some(s) = stale_status {
                    let _ = fs::remove_file(s);
                }
                oo.truncate(true);
            }
            oo.open(&path)
        })
        .await
        .map_err(io::Error::other)??;
        let f = Arc::new(f);
        *g = Some(f.clone());
        Ok(f)
    }
}

fn status_path(p: &Path) -> PathBuf {
    let mut s = p.as_os_str().to_owned();
    s.push(pget::SUFFIX);
    PathBuf::from(s)
}

/// A byte range of a file in flight, as the live view sees it.
#[derive(Clone, Debug)]
pub struct ChunkView {
    pub start: u64,
    pub recv: u64,
    pub end: u64,
    pub lane: Option<usize>,
    pub running: bool,
    pub done: bool,
    pub rate: Option<f64>,
}

/// A file with at least one range being transferred.
#[derive(Clone, Debug)]
pub struct FileView {
    pub rel: String,
    pub size: Option<u64>,
    /// Where the file's planned bytes start in the job's total.
    pub gofs: u64,
    pub chunks: Vec<ChunkView>,
}

#[derive(Clone)]
struct Job {
    file: Arc<FileState>,
    chunk: Arc<Chunk>,
}

struct Ctx {
    opts: Opts,
    backend: Backend,
    stats: Arc<Stats>,
    console: Arc<Console>,
    active: Mutex<Vec<Job>>,
    segmented: Mutex<Vec<Arc<FileState>>>,
    umask: u32,
    abort: AtomicBool,
    /// Chunks queued or running. Workers may only exit when this is 0 and the queue is closed.
    jobs: AtomicUsize,
    /// Wakes idle workers when a new range starts running (something to steal).
    wake: tokio::sync::Notify,
    started: Instant,
    /// When the scan last queued a file, in ms since `started`.
    last_queued_ms: AtomicU64,
}

impl Ctx {
    fn error(&self, msg: impl std::fmt::Display) {
        let n = self.stats.errors.fetch_add(1, Relaxed) + 1;
        self.console.emit(Ev::Error, 0, msg);
        if self.opts.max_errors > 0 && n >= self.opts.max_errors && !self.abort.swap(true, AcqRel) {
            self.console.emit(Ev::Error, 0, "too many errors, stopping");
        }
    }

    fn warn(&self, msg: impl std::fmt::Display) {
        self.console.emit(Ev::Warn, 0, msg);
    }

    fn info(&self, level: u8, msg: impl std::fmt::Display) {
        self.console.emit(Ev::Info, level, msg);
    }

    /// Tells the live view where a finished file sits in the job.
    fn report_finished(&self, file: &FileState, ok: bool) {
        if self.console.is_live() {
            self.stats.finished.lock().unwrap().push(Finished { gofs: file.gofs, glen: file.glen, ok, rel: file.rel.clone() });
        }
    }

    fn wanted_mode(&self, m: Option<u32>) -> Option<u32> {
        if self.opts.no_perms {
            return None;
        }
        let mut m = m? & 0o7777;
        if !self.opts.allow_suid {
            m &= !0o6000;
        }
        if !self.opts.no_umask {
            m &= !self.umask;
        }
        Some(m)
    }

    fn save_all_status(&self) {
        let files: Vec<_> = self.segmented.lock().unwrap().clone();
        for f in files {
            let c = f.chunks.lock().unwrap();
            if !c.finalized {
                let _ = f.write_status(&c);
            }
        }
    }

    /// While the scan runs, how many seconds of work a split may take: enough
    /// that a split's own cost stays small (1/16), and longer the longer the
    /// scan has gone without finding a file. None once the scan is done, or when
    /// `--use-pget-n` caps the segments (small pieces would use them up).
    fn scan_piece(&self) -> Option<f64> {
        if self.stats.scan_done.load(Acquire) || self.opts.pget_n > 0 {
            return None;
        }
        let now = self.started.elapsed().as_millis() as u64;
        let quiet = now.saturating_sub(self.last_queued_ms.load(Relaxed)) as f64 / 1000.0;
        Some((16.0 * self.backend.split_cost()).max(1.0).max(quiet / 2.0))
    }

    /// Splits the largest running range in two and returns the upper half.
    fn steal(&self) -> Option<Job> {
        let o = &self.opts;
        if o.pget_n == 1 || o.dry_run || !self.backend.supports_ranges() {
            return None;
        }
        // Idle workers wake together and tend to pick the same victim: whoever
        // loses the race picks again instead of halving the winner's half.
        for _ in 0..8 {
            match self.try_steal() {
                Steal::Got(j) => return Some(j),
                Steal::Nothing => return None,
                Steal::Raced => continue,
            }
        }
        None
    }

    fn try_steal(&self) -> Steal {
        let o = &self.opts;
        let min = o.min_chunk.max(64 * 1024);
        let min_eta = 4.0 * self.backend.split_cost();
        // Ranges whose data stopped coming can be taken over whole, the stalled
        // request dropped: else the job waits out the stall, up to the timeout.
        let calm = |d: Option<Duration>| d.is_none_or(|d| d.as_millis() as u64 >= RESCUE_MS);
        let rescue = self.backend.can_abandon()
            && calm(self.stats.since_resume())
            && calm(self.backend.calm())
            && self.backend.request_cap().is_none();
        let cand = {
            let active = self.active.lock().unwrap();
            let rates: Vec<f64> = active.iter().filter_map(|j| j.chunk.rate()).collect();
            let avg = (!rates.is_empty()).then(|| rates.iter().sum::<f64>() / rates.len() as f64);
            active
                .iter()
                .filter_map(|j| {
                    let end = j.chunk.end.load(Acquire);
                    if end == UNKNOWN_END {
                        return None;
                    }
                    let rem = end.saturating_sub(j.chunk.recv.load(Acquire));
                    let stuck = rescue && rem > 0 && j.chunk.quiet_ms().is_some_and(|q| q >= RESCUE_MS);
                    if rem < 2 * min && !stuck {
                        return None;
                    }
                    // Time this range still needs at its own rate (or the average one).
                    let eta = match j.chunk.rate().or(avg) {
                        Some(r) if r > 0.0 => rem as f64 / r,
                        _ => f64::INFINITY,
                    };
                    (stuck || eta >= min_eta).then(|| (stuck, eta, rem, end, j.clone()))
                })
                .max_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)).then(a.2.cmp(&b.2)))
                .map(|(stuck, _, _, end, j)| (end, stuck, j, avg))
        };
        let Some((seen_end, stuck, cand, avg)) = cand else { return Steal::Nothing };
        let c = cand.file.chunks.lock().unwrap();
        if c.finalized || cand.chunk.done.load(Acquire) {
            return Steal::Raced;
        }
        // A takeover replaces a stream instead of adding one: not capped.
        if !stuck && o.pget_n > 0 && c.created >= o.pget_n {
            return Steal::Nothing;
        }
        let recv = cand.chunk.recv.load(Acquire);
        if stuck {
            if recv >= seen_end || cand.chunk.end.compare_exchange(seen_end, recv, AcqRel, Acquire).is_err() {
                return Steal::Raced;
            }
            return self.split_off(&cand, c, recv, seen_end, true);
        }
        if seen_end.saturating_sub(recv) < 2 * min {
            return Steal::Raced;
        }
        // Cut so both sides finish together: the victim keeps a share in
        // proportion to its rate against a typical stream's. A stalled victim
        // keeps almost nothing; with no rates yet, halves.
        let rem = seen_end - recv;
        let keep = match (cand.chunk.rate(), avg) {
            (Some(v), Some(t)) if v + t > 0.0 => (v / (v + t)).clamp(0.0, 0.75),
            _ => 0.5,
        };
        let mut keep = ((rem as f64 * keep) as u64).clamp(min, rem - min);
        if let Some(secs) = self.scan_piece() {
            // The scan may still find files, and they would wait behind long
            // ranges: take only a short piece off the end, and come back soon.
            // With no rate known yet, a few minimum chunks: waiting would idle the stream.
            let piece = avg.filter(|&r| r > 0.0).map_or(4 * min, |r| ((r * secs) as u64).max(min));
            keep = keep.max(rem.saturating_sub(piece));
        }
        let mid = (recv + keep + 0xFFFF) & !0xFFFF;
        if mid >= seen_end || cand.chunk.end.compare_exchange(seen_end, mid, AcqRel, Acquire).is_err() {
            return Steal::Raced;
        }
        self.split_off(&cand, c, mid, seen_end, false)
    }

    /// Registers `[mid, end)`, just cut from `cand`'s range, as a new job.
    fn split_off(&self, cand: &Job, mut c: std::sync::MutexGuard<'_, Chunks>, mid: u64, end: u64, takeover: bool) -> Steal {
        let nc = Arc::new(Chunk::new(mid, end));
        self.jobs.fetch_add(1, AcqRel);
        c.list.push(nc.clone());
        c.pending += 1;
        c.created += 1;
        let first = !cand.file.segmented.swap(true, AcqRel);
        // Must hit the disk before the new range writes anything past the old EOF.
        if let Err(e) = cand.file.write_status(&c) {
            self.warn(format!("{}: cannot write status file: {e}", cand.file.rel));
        }
        drop(c);
        if first {
            self.segmented.lock().unwrap().push(cand.file.clone());
        }
        self.stats.splits.fetch_add(1, Relaxed);
        if takeover {
            cand.chunk.cut();
            if self.console.wants(1) {
                let quiet = cand.chunk.quiet_ms().unwrap_or(0) as f64 / 1000.0;
                let msg = format!("Taking over `{}' at {} ({} left): no data for {quiet:.1}s", cand.file.rel, human(mid), human(end - mid));
                self.console.emit(Ev::Split, 1, msg);
            }
        } else if self.console.wants(3) {
            let victim = cand.chunk.rate().map(|r| format!(", victim at {}/s", human(r as u64))).unwrap_or_default();
            let msg = format!("Splitting `{}' at {} ({} left{victim})", cand.file.rel, human(mid), human(end - mid));
            self.console.emit(Ev::Split, 3, msg);
        }
        Steal::Got(Job { file: cand.file.clone(), chunk: nc })
    }
}

enum Steal {
    Got(Job),
    Nothing,
    /// The chosen victim changed under us: choose again.
    Raced,
}

struct Scan {
    queue: VecDeque<String>,
    deletes: Vec<(PathBuf, String, Kind)>,
    dirs: Vec<(PathBuf, Option<i64>, Option<u32>)>,
}

type Listing = (String, Result<Vec<Entry>>, io::Result<Vec<Entry>>);

pub struct Engine {
    ctx: Arc<Ctx>,
    target: PathBuf,
}

fn file_times(secs: i64) -> FileTimes {
    let t = if secs >= 0 { UNIX_EPOCH + Duration::from_secs(secs as u64) } else { UNIX_EPOCH - Duration::from_secs(secs.unsigned_abs()) };
    FileTimes::new().set_accessed(t).set_modified(t)
}

/// Refusals (HTTP 429/503) one request may get before it fails: generous,
/// as each one waits as long as the server asks.
fn throttle_limit(ctx: &Ctx) -> u32 {
    (4 * ctx.opts.retries).max(8)
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis((500 * attempt as u64).min(10_000))
}

impl Engine {
    pub fn new(opts: Opts, backend: Backend, target: PathBuf, stats: Arc<Stats>, console: Arc<Console>) -> Engine {
        let umask = unsafe {
            let m = libc::umask(0o022);
            libc::umask(m);
            m as u32
        };
        let ctx = Ctx {
            opts,
            backend,
            stats,
            console,
            active: Mutex::new(Vec::new()),
            segmented: Mutex::new(Vec::new()),
            umask,
            abort: AtomicBool::new(false),
            jobs: AtomicUsize::new(0),
            wake: tokio::sync::Notify::new(),
            started: Instant::now(),
            last_queued_ms: AtomicU64::new(0),
        };
        Engine { ctx: Arc::new(ctx), target }
    }

    pub fn describe_source(&self) -> String {
        self.ctx.backend.describe()
    }

    /// The files being transferred right now, with every range of each.
    pub fn snapshot(&self) -> Vec<FileView> {
        let active: Vec<Job> = self.ctx.active.lock().unwrap().clone();
        let running: HashSet<*const Chunk> = active.iter().map(|j| Arc::as_ptr(&j.chunk)).collect();
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for j in &active {
            if !seen.insert(Arc::as_ptr(&j.file)) {
                continue;
            }
            let chunks = j.file.chunks.lock().unwrap();
            let chunks = chunks
                .list
                .iter()
                .map(|k| ChunkView {
                    start: k.start,
                    recv: k.recv.load(Acquire),
                    end: k.end.load(Acquire),
                    lane: k.lane(),
                    running: running.contains(&Arc::as_ptr(k)),
                    done: k.done.load(Acquire),
                    rate: k.rate(),
                })
                .collect();
            let f = &j.file;
            out.push(FileView { rel: f.rel.clone(), size: f.size, gofs: f.gofs, chunks });
        }
        out
    }

    /// Flushes resume information for split files (call on Ctrl-C).
    pub fn save_all_status(&self) {
        self.ctx.save_all_status();
    }

    fn local_path(&self, rel: &str) -> PathBuf {
        if rel.is_empty() { self.target.clone() } else { self.target.join(rel) }
    }

    pub async fn run(&self) -> Result<()> {
        let ctx = &self.ctx;
        let o = &ctx.opts;
        if !o.dry_run {
            fs::create_dir_all(&self.target).with_context(|| format!("cannot create {}", self.target.display()))?;
        }
        ctx.stats.dirs.fetch_add(1, Relaxed);

        let (tx, rx) = async_channel::unbounded::<Job>();
        let mut workers = JoinSet::new();
        if !o.dry_run {
            for lane in 0..o.parallel {
                workers.spawn(worker(ctx.clone(), rx.clone(), lane));
            }
        }
        drop(rx);
        let saver = tokio::spawn({
            let ctx = ctx.clone();
            async move {
                let mut iv = tokio::time::interval(Duration::from_secs(2));
                loop {
                    iv.tick().await;
                    ctx.save_all_status();
                }
            }
        });

        let governor = tokio::spawn(governor(ctx.clone()));

        let mut scan = Scan { queue: VecDeque::from([String::new()]), deletes: Vec::new(), dirs: Vec::new() };
        let mut listing: JoinSet<Listing> = JoinSet::new();
        loop {
            while listing.len() < o.scan_parallel && !ctx.abort.load(Relaxed) {
                let Some(rel) = scan.queue.pop_front() else { break };
                let (ctx2, lpath) = (ctx.clone(), self.local_path(&rel));
                listing.spawn(async move {
                    let remote = list_with_retry(&ctx2, &rel).await;
                    let local = match &remote {
                        Ok(_) => tokio::task::spawn_blocking(move || list_dir(&lpath, false))
                            .await
                            .unwrap_or_else(|e| Err(io::Error::other(e))),
                        Err(_) => Ok(Vec::new()),
                    };
                    (rel, remote, local)
                });
            }
            let Some(res) = listing.join_next().await else { break };
            let (rel, remote, local) = res?;
            ctx.stats.dirs_listed.fetch_add(1, Relaxed);
            let remote = match remote {
                Ok(v) => v,
                Err(e) if rel.is_empty() => return Err(e.context("cannot list the source directory")),
                Err(e) => {
                    ctx.error(format!("{rel}: {e:#}"));
                    continue;
                }
            };
            let local = match local {
                Ok(v) => v,
                Err(e) => {
                    ctx.error(format!("{}: {e}", self.local_path(&rel).display()));
                    continue;
                }
            };
            self.process(&rel, remote, local, &tx, &mut scan);
        }
        ctx.stats.scan_done.store(true, Release);
        drop(tx);
        while workers.join_next().await.is_some() {}
        saver.abort();
        governor.abort();

        if o.dry_run || ctx.abort.load(Relaxed) {
            return Ok(());
        }
        for (path, trel, kind) in &scan.deletes {
            let r = if *kind == Kind::Dir { fs::remove_dir_all(path) } else { fs::remove_file(path) };
            match r {
                Ok(()) => ctx.info(1, format!("Removing old {} `{trel}'", if *kind == Kind::Dir { "directory" } else { "file" })),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => ctx.error(format!("cannot remove {}: {e}", path.display())),
            }
        }
        // Directory times and modes last (writing inside a directory changes its mtime), deepest first.
        for (path, mtime, mode) in scan.dirs.iter().rev() {
            if let Some(m) = mtime {
                let _ = File::open(path).and_then(|d| d.set_times(file_times(*m)));
            }
            if let Some(m) = ctx.wanted_mode(*mode) {
                let _ = fs::set_permissions(path, Permissions::from_mode(m));
            }
        }
        Ok(())
    }

    fn process(&self, rel: &str, remote: Vec<Entry>, local: Vec<Entry>, tx: &async_channel::Sender<Job>, scan: &mut Scan) {
        let o = &self.ctx.opts;
        let dir = self.local_path(rel);
        let mut statuses = HashSet::new();
        let mut lmap: HashMap<String, Entry> = HashMap::with_capacity(local.len());
        for e in local {
            if let Some(base) = e.name.strip_suffix(pget::SUFFIX)
                && e.kind == Kind::File {
                    statuses.insert(base.to_string());
                    continue;
                }
            lmap.insert(e.name.clone(), e);
        }
        for s in remote {
            if s.name.is_empty() || s.name == "." || s.name == ".." || s.name.contains('/') || s.name.ends_with(pget::SUFFIX) {
                continue;
            }
            let srel = join_rel(rel, &s.name);
            if !o.filter.allows(&srel, s.is_dir()) {
                self.ctx.info(3, format!("Skipping excluded `{srel}'"));
                continue;
            }
            let t = lmap.remove(&s.name);
            let lpath = dir.join(&s.name);
            match &s.kind {
                Kind::Dir => self.handle_dir(&s, t, srel, lpath, scan),
                Kind::Symlink(target) => self.handle_symlink(target, t, &srel, &lpath),
                Kind::File => {
                    let has_status = statuses.contains(&s.name);
                    self.handle_file(&s, t, srel, lpath, has_status, tx)
                }
                Kind::Other => {}
            }
        }
        let st = &self.ctx.stats;
        for (name, t) in lmap {
            let trel = join_rel(rel, &name);
            let excluded = !o.filter.allows(&trel, t.is_dir());
            if if excluded { o.delete_excluded } else { o.delete } {
                match t.kind {
                    Kind::Dir => st.del_dirs.fetch_add(1, Relaxed),
                    Kind::Symlink(_) => st.del_symlinks.fetch_add(1, Relaxed),
                    _ => st.del_files.fetch_add(1, Relaxed),
                };
                if o.dry_run {
                    self.ctx.console.out(format!("rm {}{trel}", if t.is_dir() { "-r " } else { "" }));
                } else {
                    scan.deletes.push((dir.join(&name), trel, t.kind));
                }
            } else if !excluded {
                st.old_not_removed.fetch_add(1, Relaxed);
                self.ctx.info(2, format!("Old {} `{trel}' is not removed", if t.is_dir() { "directory" } else { "file" }));
            }
        }
    }

    fn handle_dir(&self, s: &Entry, t: Option<Entry>, srel: String, lpath: PathBuf, scan: &mut Scan) {
        let (ctx, o) = (&self.ctx, &self.ctx.opts);
        ctx.stats.dirs.fetch_add(1, Relaxed);
        if o.no_recursion {
            return;
        }
        match &t {
            Some(t) if t.kind == Kind::Dir => {
                // Make sure we can write into it (a previous run may have applied 0555).
                if let Some(m) = t.mode
                    && m & 0o700 != 0o700 && !o.dry_run {
                        let _ = fs::set_permissions(&lpath, Permissions::from_mode(m | 0o700));
                    }
            }
            other => {
                if other.is_some() {
                    if o.dry_run {
                        ctx.console.out(format!("rm {srel}"));
                    } else if let Err(e) = fs::remove_file(&lpath) {
                        ctx.error(format!("cannot remove {}: {e}", lpath.display()));
                        return;
                    }
                }
                if o.dry_run {
                    ctx.console.out(format!("mkdir {srel}"));
                } else if let Err(e) = fs::create_dir(&lpath)
                    && e.kind() != io::ErrorKind::AlreadyExists {
                        ctx.error(format!("cannot create {}: {e}", lpath.display()));
                        return;
                    }
                ctx.info(2, format!("Making directory `{srel}'"));
            }
        }
        scan.queue.push_back(srel);
        scan.dirs.push((lpath, s.mtime, s.mode));
    }

    fn handle_symlink(&self, target: &str, t: Option<Entry>, srel: &str, lpath: &Path) {
        let (ctx, o, st) = (&self.ctx, &self.ctx.opts, &self.ctx.stats);
        st.symlinks.fetch_add(1, Relaxed);
        if o.no_symlinks {
            return;
        }
        match &t {
            Some(t) if t.kind == Kind::Symlink(target.to_string()) => return,
            Some(t) if t.kind == Kind::Dir => {
                if !o.delete {
                    ctx.warn(format!("`{srel}' is a directory here; not replacing it with a symlink (use -e)"));
                    return;
                }
                if o.dry_run {
                    ctx.console.out(format!("rm -r {srel}"));
                } else if let Err(e) = fs::remove_dir_all(lpath) {
                    ctx.error(format!("cannot remove {}: {e}", lpath.display()));
                    return;
                }
                st.mod_symlinks.fetch_add(1, Relaxed);
            }
            Some(_) => {
                if !o.dry_run
                    && let Err(e) = fs::remove_file(lpath) {
                        ctx.error(format!("cannot remove {}: {e}", lpath.display()));
                        return;
                    }
                st.mod_symlinks.fetch_add(1, Relaxed);
            }
            None => {
                st.new_symlinks.fetch_add(1, Relaxed);
            }
        }
        if o.dry_run {
            ctx.console.out(format!("ln -s {target} {srel}"));
        } else if let Err(e) = std::os::unix::fs::symlink(target, lpath) {
            ctx.error(format!("cannot create symlink {}: {e}", lpath.display()));
        } else {
            ctx.info(1, format!("Making symbolic link `{srel}' to `{target}'"));
        }
    }

    fn handle_file(&self, s: &Entry, t: Option<Entry>, srel: String, lpath: PathBuf, has_status: bool, tx: &async_channel::Sender<Job>) {
        let (ctx, o, st) = (&self.ctx, &self.ctx.opts, &self.ctx.stats);
        st.files.fetch_add(1, Relaxed);
        let mut t = t;
        if t.as_ref().is_some_and(|t| t.kind == Kind::Dir) {
            if !o.delete {
                ctx.warn(format!("`{srel}' is a directory here; not replacing it with a file (use -e)"));
                return;
            }
            if o.dry_run {
                ctx.console.out(format!("rm -r {srel}"));
            } else if let Err(e) = fs::remove_dir_all(&lpath) {
                ctx.error(format!("cannot remove {}: {e}", lpath.display()));
                return;
            }
            t = None;
        }
        let mut action = decide_file(s, t.as_ref(), &o.cmp);
        let size = s.size;
        let whole = (0, size.unwrap_or(UNKNOWN_END));
        let mut ranges = vec![whole];
        if action == FileAction::Continue {
            let local_size = t.as_ref().and_then(|t| t.size).unwrap_or(0);
            ranges = vec![(local_size, size.unwrap_or(UNKNOWN_END))];
            if has_status {
                // lftp/rorrim pget status: resume exactly the missing ranges.
                let plan = fs::read_to_string(status_path(&lpath))
                    .ok()
                    .and_then(|txt| pget::parse(&txt))
                    .and_then(|stt| stt.plan(size.unwrap_or(stt.size)));
                match plan {
                    Some(r) => ranges = r,
                    None => {
                        action = FileAction::Replace;
                        ranges = vec![whole];
                    }
                }
            }
        }
        let (open_mode, label) = match action {
            FileAction::Skip => {
                // lftp syncs permissions of unchanged files too.
                if let (Some(want), Some(t)) = (ctx.wanted_mode(s.mode), &t)
                    && t.mode.is_some_and(|m| m != want) && t.kind == Kind::File && !o.dry_run {
                        let _ = fs::set_permissions(&lpath, Permissions::from_mode(want));
                    }
                return;
            }
            FileAction::Fresh => {
                st.new_files.fetch_add(1, Relaxed);
                (OpenMode::Truncate, "new".to_string())
            }
            FileAction::Replace => {
                st.mod_files.fetch_add(1, Relaxed);
                (if o.overwrite { OpenMode::Truncate } else { OpenMode::Replace }, "modified".to_string())
            }
            FileAction::Continue => {
                st.mod_files.fetch_add(1, Relaxed);
                st.cont_files.fetch_add(1, Relaxed);
                let have = size.map(|sz| sz - ranges.iter().map(|r| r.1.min(sz) - r.0.min(sz)).sum::<u64>()).unwrap_or(ranges[0].0);
                (OpenMode::Keep, format!("continue, have {}", human(have)))
            }
        };
        if ranges.is_empty() {
            let at = size.unwrap_or(0);
            ranges.push((at, at));
        }
        let planned: u64 = ranges.iter().filter(|r| r.1 != UNKNOWN_END).map(|r| r.1 - r.0).sum();
        let gofs = st.bytes_planned.fetch_add(planned, Relaxed);
        st.files_queued.fetch_add(1, Relaxed);
        ctx.last_queued_ms.store(ctx.started.elapsed().as_millis() as u64, Relaxed);
        let sz = size.map(human).unwrap_or_else(|| "?".into());
        if o.dry_run {
            let c = if open_mode == OpenMode::Keep { "-c " } else { "" };
            ctx.console.out(format!("get {c}{srel}  ({sz}, {label})"));
            return;
        }
        ctx.info(2, format!("Queueing `{srel}' ({sz}, {label})"));
        let chunks: Vec<Arc<Chunk>> = ranges.iter().map(|&(a, b)| Arc::new(Chunk::new(a, b))).collect();
        let segmented = chunks.len() > 1 || (has_status && open_mode == OpenMode::Keep);
        let fs_ = Arc::new(FileState {
            rel: srel,
            local: lpath,
            size,
            gofs,
            glen: planned,
            mtime: s.mtime,
            prec: s.prec,
            exact_mtime: Mutex::new(None),
            mode: s.mode,
            open_mode,
            file: tokio::sync::Mutex::new(None),
            chunks: Mutex::new(Chunks { list: chunks.clone(), pending: chunks.len(), created: chunks.len(), finalized: false }),
            segmented: AtomicBool::new(segmented),
            had_status: has_status,
            failed: AtomicBool::new(false),
        });
        if segmented {
            ctx.segmented.lock().unwrap().push(fs_.clone());
        }
        for c in chunks {
            ctx.jobs.fetch_add(1, AcqRel);
            let _ = tx.try_send(Job { file: fs_.clone(), chunk: c });
        }
    }
}

async fn list_with_retry(ctx: &Ctx, rel: &str) -> Result<Vec<Entry>> {
    let (mut attempt, mut refused) = (0, 0);
    loop {
        match ctx.backend.list(rel).await {
            Ok(v) => return Ok(v),
            Err(e) if is_throttled(&e) && refused < throttle_limit(ctx) => {
                // The backend waits as long as the server asked before the next try.
                refused += 1;
                ctx.stats.retries.fetch_add(1, Relaxed);
                ctx.console.emit(Ev::Retry, 2, format!("listing `{rel}': {e:#}"));
            }
            Err(e) if !is_permanent(&e) && attempt < ctx.opts.retries => {
                attempt += 1;
                ctx.stats.retries.fetch_add(1, Relaxed);
                ctx.console.emit(Ev::Retry, 1, format!("listing `{rel}': {e:#}; retrying"));
                tokio::time::sleep(backoff(attempt)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Adapts how many requests go out at once to a server that refuses some
/// (HTTP 429/503); listings count too. At each wave of refusals the cap drops
/// to the most the server answered at once just before: its own limit, when
/// it has one. A server that refuses many requests while answering as many as
/// the cap limits something else (a request rate): the cap then drops by a
/// quarter; a few such refusals are a race at its limit, and only wait. After
/// a calm spell the cap grows by a quarter at a time, and goes once past
/// --parallel; the calm needed doubles each time growing gets refused, so a
/// server with a fixed limit is rarely probed.
async fn governor(ctx: Arc<Ctx>) {
    /// Refusals within this of a cut answer requests sent before it: one wave.
    const WAVE: Duration = Duration::from_secs(2);
    /// Calm needed before growing (doubles up to MAX_CALM), and the pace of growth.
    const CALM: Duration = Duration::from_secs(20);
    const MAX_CALM: Duration = Duration::from_secs(300);
    const STEP: Duration = Duration::from_secs(5);
    if !matches!(ctx.backend, Backend::Http(_)) {
        return;
    }
    let max = ctx.opts.parallel;
    let (mut seen, mut calm) = (0u64, CALM);
    // Per tick over the last WAVE: the most requests answered at once, and
    // the refusals so far.
    let mut ticks: VecDeque<(usize, u64)> = VecDeque::new();
    let (mut last_refusal, mut last_cut, mut last_grow): (Option<Instant>, Option<Instant>, Option<Instant>) = (None, None, None);
    let mut iv = tokio::time::interval(Duration::from_millis(250));
    loop {
        iv.tick().await;
        let now = Instant::now();
        // Without a cap, listings come on top of the --parallel streams.
        let capped = ctx.backend.request_cap();
        let cap = capped.unwrap_or(usize::MAX);
        let since = |t: Option<Instant>, d: Duration| t.is_none_or(|t| now - t >= d);
        let events = ctx.backend.throttle_events();
        ticks.push_back((ctx.backend.take_serving_peak(), ctx.backend.refusals()));
        if ticks.len() > 9 {
            ticks.pop_front();
        }
        if events != seen {
            seen = events;
            last_refusal = Some(now);
            if since(last_cut, WAVE) {
                let load = ticks.iter().map(|t| t.0).max().unwrap_or(0);
                let refused = ticks.back().map_or(0, |t| t.1) - ticks.front().map_or(0, |t| t.1);
                let n = if (1..cap).contains(&load) {
                    load.min(max)
                } else if refused as usize * 4 > cap.min(max) {
                    let c = cap.min(max);
                    c - (c / 4).max(1)
                } else {
                    cap
                }
                .max(1);
                if n < cap {
                    // Refused soon after growing: that size is too much, probe less often.
                    if !since(last_grow, calm + STEP) {
                        calm = (calm * 2).min(MAX_CALM);
                    }
                    ctx.backend.set_request_cap(Some(n));
                    ctx.stats.request_cap.store(n, Relaxed);
                    last_cut = Some(now);
                    ctx.warn(format!("the server is refusing requests (HTTP 429/503): {n} at a time"));
                }
            }
        } else if capped.is_some() && last_refusal.is_some_and(|t| now - t >= calm) && since(last_grow, STEP) && since(last_cut, STEP) {
            let n = (cap + (cap / 4).max(1)).min(max + 1);
            let lifted = n > max;
            ctx.backend.set_request_cap((!lifted).then_some(n));
            ctx.stats.request_cap.store(if lifted { 0 } else { n }, Relaxed);
            last_grow = Some(now);
            if lifted {
                calm = CALM;
                ctx.info(1, format!("the server accepts requests again: back to {max} at a time"));
            }
        }
    }
}

async fn worker(ctx: Arc<Ctx>, rx: async_channel::Receiver<Job>, lane: usize) {
    loop {
        if ctx.abort.load(Relaxed) {
            return;
        }
        if ctx.stats.paused.load(Relaxed) {
            ctx.stats.wait_unpaused().await;
            continue;
        }
        if lane >= ctx.stats.lanes_open() {
            // Parked (live view, or a throttling server): wait to be let back in, or for the end.
            if rx.is_closed() && rx.is_empty() && ctx.jobs.load(Acquire) == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        // Register for wake-ups before looking, so a range that starts meanwhile is not missed.
        let woken = ctx.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        let job = match rx.try_recv() {
            Ok(j) => j,
            Err(_) => match ctx.steal() {
                Some(j) => j,
                None if rx.is_closed() && rx.is_empty() => {
                    if ctx.jobs.load(Acquire) == 0 {
                        return;
                    }
                    tokio::select! {
                        _ = &mut woken => {}
                        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                    }
                    continue;
                }
                None => {
                    tokio::select! {
                        r = rx.recv() => match r { Ok(j) => j, Err(_) => continue },
                        _ = &mut woken => continue,
                        _ = tokio::time::sleep(Duration::from_millis(100)) => continue,
                    }
                }
            },
        };
        run_job(&ctx, job, lane).await;
    }
}

async fn run_job(ctx: &Arc<Ctx>, job: Job, lane: usize) {
    ctx.stats.streams.fetch_add(1, Relaxed);
    job.chunk.set_lane(lane);
    let res = transfer(ctx, &job, lane).await;
    ctx.stats.streams.fetch_sub(1, Relaxed);
    ctx.active.lock().unwrap().retain(|j| !Arc::ptr_eq(&j.chunk, &job.chunk));
    let last = {
        let mut c = job.file.chunks.lock().unwrap();
        if res.is_ok() {
            job.chunk.done.store(true, Release);
        }
        c.pending -= 1;
        c.pending == 0
    };
    if let Err(e) = res
        && !job.file.failed.swap(true, AcqRel) {
            ctx.error(format!("{}: {e:#}", job.file.rel));
        }
    if last {
        finalize(ctx, &job.file).await;
    }
    ctx.jobs.fetch_sub(1, AcqRel);
}

async fn transfer(ctx: &Arc<Ctx>, job: &Job, lane: usize) -> Result<()> {
    let f = job.file.open().await.with_context(|| format!("cannot open {}", job.file.local.display()))?;
    if job.chunk.recv.load(Acquire) >= job.chunk.end.load(Acquire) {
        return Ok(());
    }
    // Only now may others split this range (the file exists, any stale status is gone).
    ctx.active.lock().unwrap().push(job.clone());
    ctx.wake.notify_waiters();
    let mut sink = Sink::new(f, job.chunk.clone(), ctx.stats.clone(), lane);
    let (mut attempt, mut refused) = (0, 0);
    loop {
        if sink.pos() >= sink.end() {
            // Taken over by another stream while waiting to retry.
            break;
        }
        let before = sink.pos();
        let want_mtime = job.file.prec > 0 && job.file.mtime.is_some();
        let r = tokio::select! {
            r = ctx.backend.read_range(&job.file.rel, job.file.size, want_mtime, &mut sink) => r,
            // Another stream took the range over: drop the stalled request.
            _ = job.chunk.cut_off() => Ok(None),
        };
        let r = r.and_then(|exact| {
            // Use the server's exact time only if it agrees with the listing (same timezone).
            if let (Some(x), Some(m)) = (exact, job.file.mtime)
                && (x - m).abs() <= job.file.prec {
                    *job.file.exact_mtime.lock().unwrap() = Some(x);
                }
            let end = sink.end();
            if sink.pos() >= end || end == UNKNOWN_END || Some(end) == job.file.size {
                // At the real end of file a short read means the file shrank: keep what exists.
                Ok(())
            } else {
                Err(anyhow!("premature end of data at offset {} (expected {end})", sink.pos()))
            }
        });
        if sink.pos() > before {
            (attempt, refused) = (0, 0);
        }
        match r {
            Ok(()) => break,
            Err(_) if sink.pos() >= sink.end() => break,
            Err(e) if is_throttled(&e) && refused < throttle_limit(ctx) => {
                // The backend waits as long as the server asked before the next try.
                refused += 1;
                ctx.stats.retries.fetch_add(1, Relaxed);
                ctx.console.emit(Ev::Retry, 2, format!("{}: {e:#}", job.file.rel));
            }
            Err(e) if !is_permanent(&e) => {
                attempt += 1;
                if attempt > ctx.opts.retries {
                    let _ = sink.finish().await;
                    return Err(e);
                }
                ctx.stats.retries.fetch_add(1, Relaxed);
                ctx.console.emit(Ev::Retry, 1, format!("{}: {e:#}; retrying at {}", job.file.rel, sink.pos()));
                tokio::select! {
                    _ = tokio::time::sleep(backoff(attempt)) => {}
                    _ = job.chunk.cut_off() => {}
                }
            }
            Err(e) => {
                let _ = sink.finish().await;
                return Err(e);
            }
        }
    }
    sink.finish().await?;
    Ok(())
}

async fn finalize(ctx: &Arc<Ctx>, file: &Arc<FileState>) {
    let f = file.file.lock().await.take();
    let failed = file.failed.load(Acquire);
    let segmented = file.segmented.load(Acquire);
    {
        let mut c = file.chunks.lock().unwrap();
        if failed && segmented {
            let _ = file.write_status(&c);
        }
        c.finalized = true;
    }
    if segmented {
        ctx.segmented.lock().unwrap().retain(|x| !Arc::ptr_eq(x, file));
    }
    if failed {
        ctx.report_finished(file, false);
        return;
    }
    let Some(f) = f else {
        ctx.report_finished(file, false);
        return;
    };
    let mtime = file.exact_mtime.lock().unwrap().or(file.mtime);
    let mode = ctx.wanted_mode(file.mode);
    let status = (segmented || file.had_status).then(|| file.status_path());
    let r = tokio::task::spawn_blocking(move || -> io::Result<()> {
        if let Some(m) = mtime {
            f.set_times(file_times(m))?;
        }
        if let Some(m) = mode {
            f.set_permissions(Permissions::from_mode(m))?;
        }
        drop(f);
        if let Some(s) = status
            && let Err(e) = fs::remove_file(&s)
                && e.kind() != io::ErrorKind::NotFound {
                    return Err(e);
                }
        Ok(())
    })
    .await;
    match r {
        Ok(Ok(())) => ctx.report_finished(file, true),
        Ok(Err(e)) => {
            ctx.report_finished(file, false);
            ctx.error(format!("{}: {e}", file.rel));
        }
        Err(e) => {
            ctx.report_finished(file, false);
            ctx.error(format!("{}: {e}", file.rel));
        }
    }
    ctx.stats.files_done.fetch_add(1, Relaxed);
    if ctx.console.wants(1) {
        ctx.console.emit(Ev::Done, 1, format!("Transferred `{}' ({})", file.rel, file.size.map(human).unwrap_or_default()));
    }
}

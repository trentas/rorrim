//! What the live view knows: sampled from the engine a dozen times a second,
//! with enough history for the charts.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crate::engine::{Engine, FileView};
use crate::sink::UNKNOWN_END;
use crate::stats::{Console, Event, Stats};

/// One column of the throughput chart and the stream heat map.
pub const COLUMN: Duration = Duration::from_millis(500);
const KEEP_COLUMNS: usize = 600;
const KEEP_EVENTS: usize = 400;
/// A finished file stays on screen this long, fading.
pub const GHOST: Duration = Duration::from_millis(1500);
/// A file that left the streams with ranges still queued stays this long.
const LIMBO: Duration = Duration::from_secs(3);
/// How long the cut of a stolen range flashes.
pub const FLASH: Duration = Duration::from_millis(900);
/// How long freshly finished bytes glow in the mirror map.
pub const GLOW: Duration = Duration::from_millis(1600);

pub struct Info {
    pub source: String,
    pub target: String,
    pub version: &'static str,
}

/// What one stream did during one column.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum LaneCell {
    /// Parked with `-`.
    Off,
    Idle,
    /// Has a range but no data yet (connecting, opening, waiting for the server).
    Warm,
    /// Has a range and got nothing for over a second.
    Stall,
    /// Everything was paused.
    Paused,
    /// Bytes per second.
    Rate(f32),
}

pub struct Row {
    pub file: FileView,
    pub since: Instant,
    /// When it left the streams.
    pub gone: Option<Instant>,
    /// Finished: ok or failed.
    pub outcome: Option<bool>,
}

impl Row {
    pub fn active(&self) -> bool {
        self.gone.is_none()
    }
}

pub struct Flash {
    pub rel: String,
    pub at: u64,
    pub when: Instant,
}

pub struct Model {
    pub info: Info,
    pub lanes: usize,
    pub t0: Instant,
    pub now: Instant,

    pub done: u64,
    pub planned: u64,
    pub files: u64,
    pub files_queued: u64,
    pub files_done: u64,
    pub dirs: u64,
    pub dirs_listed: u64,
    pub errors: u64,
    pub retries: u64,
    pub splits: u64,
    pub streams: u64,
    pub scan_done: bool,
    pub paused: bool,
    pub lanes_on: usize,
    /// Streams taking work: lanes_on, or fewer while the server throttles.
    pub lanes_open: usize,
    /// Requests the server is sent at once, when it refuses some (else None).
    pub throttled: Option<usize>,

    samples: VecDeque<(Instant, u64)>,
    /// Bytes/s over the last second, five seconds and thirty seconds.
    pub rate: f64,
    pub rate_short: f64,
    pub rate_long: f64,
    pub peak: f64,
    /// `rate` once per column.
    pub chart: VecDeque<f64>,
    next_col: Instant,
    last_col: Instant,
    pub spectro: VecDeque<Vec<LaneCell>>,
    lane_prev: Vec<u64>,
    /// Recent best single-stream rate, decaying, to scale the heat map.
    pub lane_peak: f64,
    /// Bytes/s for every second of the run, for the receipt.
    pub per_sec: Vec<f64>,
    sec_mark: (Instant, u64),

    pub rows: Vec<Row>,
    pub flashes: Vec<Flash>,
    /// Finished parts of the job: start → (end, ok), coalesced.
    pub done_set: BTreeMap<u64, (u64, bool)>,
    /// Recently finished parts, for the glow: (start, end, when).
    pub fresh: VecDeque<(u64, u64, Instant)>,
    recent: HashMap<String, (bool, Instant)>,
    pub events: VecDeque<Event>,

    /// The logo flips from `rorrim` to `mirror` in two steps: (flipped, since).
    pub brand: [(bool, Instant); 2],
    pub help: bool,
    pub toast: Option<(String, Instant)>,
    pub quit_armed: Option<Instant>,
    pub quitting: bool,
}

impl Model {
    pub fn new(info: Info, lanes: usize) -> Model {
        let now = Instant::now();
        Model {
            info,
            lanes,
            t0: now,
            now,
            done: 0,
            planned: 0,
            files: 0,
            files_queued: 0,
            files_done: 0,
            dirs: 0,
            dirs_listed: 0,
            errors: 0,
            retries: 0,
            splits: 0,
            streams: 0,
            scan_done: false,
            paused: false,
            lanes_on: lanes,
            lanes_open: lanes,
            throttled: None,
            samples: VecDeque::new(),
            rate: 0.0,
            rate_short: 0.0,
            rate_long: 0.0,
            peak: 0.0,
            chart: VecDeque::new(),
            next_col: now + COLUMN,
            last_col: now,
            spectro: VecDeque::new(),
            lane_prev: vec![0; lanes],
            lane_peak: 1.0,
            per_sec: Vec::new(),
            sec_mark: (now, 0),
            rows: Vec::new(),
            flashes: Vec::new(),
            done_set: BTreeMap::new(),
            fresh: VecDeque::new(),
            recent: HashMap::new(),
            events: VecDeque::new(),
            brand: [(false, now.checked_sub(Duration::from_secs(9)).unwrap_or(now)); 2],
            help: false,
            toast: None,
            quit_armed: None,
            quitting: false,
        }
    }

    pub fn toast(&mut self, msg: impl Into<String>) {
        self.toast = Some((msg.into(), Instant::now()));
    }

    pub fn sample(&mut self, st: &Stats, con: &Console, eng: &Engine) {
        let now = Instant::now();
        self.now = now;
        let g = |a: &AtomicU64| a.load(Relaxed);
        self.done = g(&st.bytes_done);
        self.planned = g(&st.bytes_planned);
        self.files = g(&st.files);
        self.files_queued = g(&st.files_queued);
        self.files_done = g(&st.files_done);
        self.dirs = g(&st.dirs);
        self.dirs_listed = g(&st.dirs_listed);
        self.errors = g(&st.errors);
        self.retries = g(&st.retries);
        self.splits = g(&st.splits);
        self.streams = g(&st.streams);
        self.scan_done = st.scan_done.load(Relaxed);
        self.paused = st.paused.load(Relaxed);
        self.lanes_on = st.lanes_on.load(Relaxed);
        self.lanes_open = st.lanes_open();
        self.throttled = Some(st.request_cap.load(Relaxed)).filter(|&c| c > 0);

        self.samples.push_back((now, self.done));
        while self.samples.len() > 2 && now.duration_since(self.samples[0].0) > Duration::from_secs(31) {
            self.samples.pop_front();
        }
        self.rate = self.rate_over(1.0);
        self.rate_short = self.rate_over(5.0);
        self.rate_long = self.rate_over(30.0);
        if now.duration_since(self.t0) > Duration::from_secs(2) {
            self.peak = self.peak.max(self.rate);
        }

        let finished = std::mem::take(&mut *st.finished.lock().unwrap());
        for f in finished {
            if f.glen > 0 {
                insert_interval(&mut self.done_set, f.gofs, f.gofs + f.glen, f.ok);
                self.fresh.push_back((f.gofs, f.gofs + f.glen, now));
            }
            self.recent.insert(f.rel, (f.ok, now));
        }
        self.recent.retain(|_, v| now.duration_since(v.1) < Duration::from_secs(10));
        while self.fresh.front().is_some_and(|f| now.duration_since(f.2) > GLOW) {
            self.fresh.pop_front();
        }

        self.events.extend(con.drain_events());
        while self.events.len() > KEEP_EVENTS {
            self.events.pop_front();
        }

        self.update_rows(eng.snapshot(), now);

        if now >= self.next_col {
            let dt = now.duration_since(self.last_col).as_secs_f64().max(1e-3);
            self.chart.push_back(self.rate);
            self.push_lanes(st, dt);
            self.last_col = now;
            // After a suspend, start over instead of catching up.
            self.next_col = if self.next_col + COLUMN < now { now + COLUMN } else { self.next_col + COLUMN };
            while self.chart.len() > KEEP_COLUMNS {
                self.chart.pop_front();
            }
            while self.spectro.len() > KEEP_COLUMNS {
                self.spectro.pop_front();
            }
        }
        let el = now.duration_since(self.sec_mark.0).as_secs_f64();
        if el >= 1.0 {
            self.per_sec.push(self.done.saturating_sub(self.sec_mark.1) as f64 / el);
            self.sec_mark = (now, self.done);
        }

        let frac = self.fraction();
        for (i, at) in [0.4, 0.8].into_iter().enumerate() {
            let want = self.scan_done && frac >= at;
            if want != self.brand[i].0 {
                self.brand[i] = (want, now);
            }
        }
    }

    /// Bytes/s over about the last `secs` seconds.
    fn rate_over(&self, secs: f64) -> f64 {
        let Some(&(tn, bn)) = self.samples.back() else { return 0.0 };
        let cut = tn.checked_sub(Duration::from_secs_f64(secs)).unwrap_or(tn);
        let i = self.samples.partition_point(|s| s.0 < cut).saturating_sub(1);
        let (t0, b0) = self.samples[i];
        let dt = tn.duration_since(t0).as_secs_f64();
        if dt < 0.05 { 0.0 } else { bn.saturating_sub(b0) as f64 / dt }
    }

    pub fn fraction(&self) -> f64 {
        if self.planned == 0 { 0.0 } else { (self.done as f64 / self.planned as f64).min(1.0) }
    }

    /// Seconds to go: (best guess, low, high). The guess blends the last 5 s and
    /// the last 30 s; the range is what either alone would say.
    pub fn eta(&self) -> Option<(f64, f64, f64)> {
        let rem = self.planned.saturating_sub(self.done) as f64;
        if rem <= 0.0 {
            return Some((0.0, 0.0, 0.0));
        }
        if self.paused {
            return None;
        }
        let (a, b) = (self.rate_short, self.rate_long);
        let blend = match (a >= 1.0, b >= 1.0) {
            (true, true) => 0.5 * (a + b),
            (true, false) => a,
            (false, true) => b,
            (false, false) => return None,
        };
        let mid = rem / blend;
        let lo = rem / a.max(b);
        let hi = rem / a.min(b).max(1.0);
        Some((mid, lo, hi))
    }

    fn push_lanes(&mut self, st: &Stats, dt: f64) {
        let n = st.lanes.len().min(self.lane_prev.len());
        // Per stream: no range (None), or its range's rate (None = no data yet).
        let mut state: Vec<Option<Option<f64>>> = vec![None; n];
        for r in self.rows.iter().filter(|r| r.active()) {
            for c in r.file.chunks.iter().filter(|c| c.running) {
                if let Some(l) = c.lane.filter(|&l| l < n) {
                    state[l] = Some(c.rate);
                }
            }
        }
        let mut col = Vec::with_capacity(n);
        let mut top = 0.0f64;
        for (i, s) in state.into_iter().enumerate() {
            let b = st.lanes[i].load(Relaxed);
            let d = b.saturating_sub(self.lane_prev[i]);
            self.lane_prev[i] = b;
            let r = d as f64 / dt;
            top = top.max(r);
            col.push(match s {
                _ if d > 0 => LaneCell::Rate(r as f32),
                _ if self.paused => LaneCell::Paused,
                None if i >= self.lanes_open => LaneCell::Off,
                None => LaneCell::Idle,
                Some(None) => LaneCell::Warm,
                Some(Some(0.0)) => LaneCell::Stall,
                Some(Some(_)) => LaneCell::Rate(0.0),
            });
        }
        self.lane_peak = (self.lane_peak * 0.99).max(top).max(1.0);
        self.spectro.push_back(col);
    }

    /// Keeps rows in the order files first appeared; finished ones linger, fading.
    fn update_rows(&mut self, snap: Vec<FileView>, now: Instant) {
        let mut fresh: HashMap<String, FileView> = snap.into_iter().map(|f| (f.rel.clone(), f)).collect();
        for row in &mut self.rows {
            match fresh.remove(&row.file.rel) {
                Some(f) => {
                    if row.active() {
                        for c in &f.chunks {
                            if c.start > 0 && !row.file.chunks.iter().any(|o| o.start == c.start) {
                                self.flashes.push(Flash { rel: f.rel.clone(), at: c.start, when: now });
                            }
                        }
                    }
                    row.file = f;
                    row.gone = None;
                    row.outcome = None;
                }
                None => {
                    if row.gone.is_none() {
                        row.gone = Some(now);
                    }
                    if row.outcome.is_none()
                        && let Some(&(ok, _)) = self.recent.get(&row.file.rel) {
                            row.outcome = Some(ok);
                            row.gone = Some(now);
                        }
                }
            }
        }
        self.rows.retain(|r| match (r.gone, r.outcome) {
            (None, _) => true,
            (Some(g), Some(_)) => now.duration_since(g) < GHOST,
            (Some(g), None) => now.duration_since(g) < LIMBO,
        });
        let mut new: Vec<FileView> = fresh.into_values().collect();
        new.sort_by_key(|f| f.gofs);
        self.rows.extend(new.into_iter().map(|file| Row { file, since: now, gone: None, outcome: None }));
        self.flashes.retain(|f| now.duration_since(f.when) < FLASH);
    }

    pub fn receipt(&mut self) -> super::Receipt {
        let el = self.now.duration_since(self.sec_mark.0).as_secs_f64();
        if el >= 0.25 {
            self.per_sec.push(self.done.saturating_sub(self.sec_mark.1) as f64 / el);
        }
        super::Receipt { per_sec: std::mem::take(&mut self.per_sec), peak: self.peak }
    }
}

/// What a file still needs and has: (remaining bytes, bytes on disk, ranges
/// running, bytes/s once known).
pub fn file_progress(f: &FileView) -> (u64, u64, usize, Option<f64>) {
    let mut rem = 0;
    let mut running = 0;
    let mut rate: Option<f64> = None;
    for c in &f.chunks {
        if !c.done && c.end != UNKNOWN_END {
            rem += c.end.saturating_sub(c.recv);
        }
        if c.running {
            running += 1;
            if let Some(r) = c.rate {
                rate = Some(rate.unwrap_or(0.0) + r);
            }
        }
    }
    let have = match f.size {
        Some(s) => s.saturating_sub(rem),
        None => f.chunks.iter().map(|c| c.recv - c.start).sum(),
    };
    (rem, have, running, rate)
}

/// Adds `[s, e)` to a set of disjoint intervals, merging neighbors of the same kind.
fn insert_interval(set: &mut BTreeMap<u64, (u64, bool)>, mut s: u64, mut e: u64, ok: bool) {
    if let Some((&ps, &(pe, pok))) = set.range(..=s).next_back()
        && pok == ok && pe >= s {
            s = ps;
            e = e.max(pe);
            set.remove(&ps);
        }
    while let Some((&ns, &(ne, nok))) = set.range(s..).next() {
        if ns > e || nok != ok {
            break;
        }
        e = e.max(ne);
        set.remove(&ns);
    }
    set.insert(s, (e, ok));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intervals_coalesce() {
        let mut s = BTreeMap::new();
        insert_interval(&mut s, 10, 20, true);
        insert_interval(&mut s, 30, 40, true);
        insert_interval(&mut s, 20, 30, true);
        assert_eq!(s.into_iter().collect::<Vec<_>>(), vec![(10, (40, true))]);
        let mut s = BTreeMap::new();
        insert_interval(&mut s, 0, 10, true);
        insert_interval(&mut s, 10, 20, false);
        insert_interval(&mut s, 20, 30, true);
        assert_eq!(s.len(), 3);
    }
}

//! Where downloaded bytes go: a byte range ("chunk") of a local file, written with
//! positioned writes so several connections can fill one file at once.
//!
//! The chunk's `end` is atomic: an idle worker may *steal* the second half of a
//! running chunk by lowering `end`; the owner notices on its next write and stops.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};

use tokio::task::JoinHandle;

use crate::stats::Stats;

pub const UNKNOWN_END: u64 = u64::MAX;
const BUF: usize = 1 << 20;

#[derive(Debug)]
pub struct Chunk {
    /// Where this range began (only the live view cares).
    pub start: u64,
    /// The stream working on it, `usize::MAX` before one picks it up.
    lane: AtomicUsize,
    /// Bytes received from the network up to here (drives stealing and progress).
    pub recv: AtomicU64,
    /// Bytes durably handed to the kernel up to here (drives the status file).
    pub written: AtomicU64,
    /// Exclusive end, or `UNKNOWN_END` to read until EOF.
    pub end: AtomicU64,
    pub done: AtomicBool,
    /// When the first bytes arrived (and the offset after them), to estimate the rate.
    started: OnceLock<(Instant, u64)>,
    /// Milliseconds after `started` of the latest write: detects stalled streams.
    last_ms: AtomicU64,
    /// Fired when another stream takes this whole range over.
    cut: tokio::sync::Notify,
}

/// A stream that delivered nothing for this long counts as stalled.
const STALL_MS: u64 = 1000;

impl Chunk {
    pub fn new(start: u64, end: u64) -> Chunk {
        Chunk {
            start,
            lane: AtomicUsize::new(usize::MAX),
            recv: AtomicU64::new(start),
            written: AtomicU64::new(start),
            end: AtomicU64::new(end),
            done: AtomicBool::new(false),
            started: OnceLock::new(),
            last_ms: AtomicU64::new(0),
            cut: tokio::sync::Notify::new(),
        }
    }

    /// Milliseconds since the last bytes arrived; None before the first ones.
    pub fn quiet_ms(&self) -> Option<u64> {
        let (t0, _) = self.started.get()?;
        Some((t0.elapsed().as_millis() as u64).saturating_sub(self.last_ms.load(Relaxed)))
    }

    /// Tells the stream on this range that another one took it over.
    pub fn cut(&self) {
        self.cut.notify_one();
    }

    /// Resolves once another stream has taken this range over.
    pub async fn cut_off(&self) {
        self.cut.notified().await
    }

    pub fn lane(&self) -> Option<usize> {
        Some(self.lane.load(Relaxed)).filter(|&l| l != usize::MAX)
    }

    pub fn set_lane(&self, lane: usize) {
        self.lane.store(lane, Relaxed);
    }

    /// Bytes/s since data started flowing for this range. None until enough
    /// arrived to tell: connection setup is not part of the rate.
    pub fn rate(&self) -> Option<f64> {
        let (t0, p0) = self.started.get()?;
        let el = t0.elapsed();
        if el.as_millis() as u64 > self.last_ms.load(Relaxed) + STALL_MS {
            return Some(0.0);
        }
        let dt = el.as_secs_f64();
        let got = self.recv.load(Acquire).saturating_sub(*p0);
        (dt >= 0.2 && got >= 1 << 20).then(|| got as f64 / dt)
    }
}

pub struct Sink {
    file: Arc<File>,
    chunk: Arc<Chunk>,
    stats: Arc<Stats>,
    lane: usize,
    pos: u64,
    buf: Vec<u8>,
    buf_off: u64,
    spare: Option<Vec<u8>>,
    inflight: Option<JoinHandle<io::Result<(Vec<u8>, u64)>>>,
}

impl Sink {
    pub fn new(file: Arc<File>, chunk: Arc<Chunk>, stats: Arc<Stats>, lane: usize) -> Sink {
        let pos = chunk.recv.load(Acquire);
        Sink { file, chunk, stats, lane, pos, buf: Vec::with_capacity(BUF), buf_off: pos, spare: None, inflight: None }
    }

    /// Next offset this sink expects.
    pub fn pos(&self) -> u64 {
        self.pos
    }

    /// Current exclusive end (`UNKNOWN_END` = until EOF). May shrink at any time.
    pub fn end(&self) -> u64 {
        self.chunk.end.load(Acquire)
    }

    /// Accepts bytes at `pos()`. Returns `false` once the range is complete;
    /// the caller should stop reading (bytes past the end are dropped).
    pub async fn write(&mut self, data: &[u8]) -> io::Result<bool> {
        if self.stats.paused.load(Relaxed) {
            self.stats.wait_unpaused().await;
        }
        let end = self.end();
        if self.pos >= end {
            return Ok(false);
        }
        let n = (data.len() as u64).min(end - self.pos) as usize;
        if n == 0 {
            return Ok(true);
        }
        if self.buf.is_empty() {
            self.buf_off = self.pos;
        }
        self.buf.extend_from_slice(&data[..n]);
        self.pos += n as u64;
        self.chunk.recv.store(self.pos, Release);
        match self.chunk.started.get() {
            Some((t0, _)) => self.chunk.last_ms.store(t0.elapsed().as_millis() as u64, Relaxed),
            None => {
                let _ = self.chunk.started.set((Instant::now(), self.pos));
            }
        }
        self.stats.bytes_done.fetch_add(n as u64, Relaxed);
        if let Some(l) = self.stats.lanes.get(self.lane) {
            l.fetch_add(n as u64, Relaxed);
        }
        if self.buf.len() >= BUF {
            self.flush().await?;
        }
        Ok(self.pos < end)
    }

    async fn wait_inflight(&mut self) -> io::Result<()> {
        // Awaited in place: if the read is dropped meanwhile (a stalled stream
        // cut off), the write stays tracked and `finish` still waits for it.
        if let Some(h) = self.inflight.as_mut() {
            let r = h.await;
            self.inflight = None;
            let (mut b, upto) = r.map_err(io::Error::other)??;
            b.clear();
            self.spare = Some(b);
            self.chunk.written.fetch_max(upto, AcqRel);
        }
        Ok(())
    }

    async fn flush(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        // Keep one write in flight while the network keeps filling the other buffer.
        self.wait_inflight().await?;
        let next = self.spare.take().unwrap_or_else(|| Vec::with_capacity(BUF));
        let buf = std::mem::replace(&mut self.buf, next);
        let off = self.buf_off;
        let file = self.file.clone();
        self.inflight = Some(tokio::task::spawn_blocking(move || {
            file.write_all_at(&buf, off)?;
            let upto = off + buf.len() as u64;
            Ok((buf, upto))
        }));
        Ok(())
    }

    /// Flushes everything; must be called before the chunk is considered done.
    pub async fn finish(&mut self) -> io::Result<()> {
        self.flush().await?;
        self.wait_inflight().await
    }
}

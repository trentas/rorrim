//! HTTP(S) directory indexes (Apache, nginx, lighttpd, python -m http.server, ...):
//! links are parsed from the HTML. Sizes and dates come from the index itself when
//! it gives exact sizes (nginx's default), else from parallel HEAD requests. Files
//! are fetched with Range requests.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow};
use futures_util::{StreamExt, stream};
use percent_encoding::percent_decode_str;
use regex::Regex;
use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, HeaderMap, LAST_MODIFIED, RANGE, RETRY_AFTER};
use reqwest::{Method, StatusCode};
use url::Url;

use super::{BackendOpts, Throttled, is_throttled, join_rel, permanent};
use crate::entry::{Entry, Kind, month_from_name, timegm};
use crate::location::Location;
use crate::sink::{Sink, UNKNOWN_END};

pub struct HttpBackend {
    client: reqwest::Client,
    base: Url,
    user: Option<String>,
    pass: Option<String>,
    ranges: AtomicBool,
    parallel: usize,
    /// Index and HEAD requests in flight, across all listings: the scan lists
    /// many directories at once, and each may need a HEAD per file.
    meta: tokio::sync::Semaphore,
    /// What the server's 429s and 503s asked of every request.
    hold: Mutex<Hold>,
    throttle_events: AtomicU64,
    refusals: AtomicU64,
    /// Requests the server accepted and is still answering, and the most of
    /// them at once since last asked: what it takes, when it limits that.
    serving: AtomicUsize,
    serving_peak: AtomicUsize,
    /// Every request takes a place here first: lowered while the server
    /// refuses requests, so that it is sent only as many as it answers.
    gate: Gate,
}

/// At most `cap` requests in flight (no limit until the server refuses some).
struct Gate {
    /// (in flight, cap)
    state: Mutex<(usize, usize)>,
    freed: tokio::sync::Notify,
}

struct Pass<'a>(&'a Gate);

impl Gate {
    fn new(cap: usize) -> Gate {
        Gate { state: Mutex::new((0, cap.max(1))), freed: tokio::sync::Notify::new() }
    }

    async fn enter(&self) -> Pass<'_> {
        loop {
            let freed = self.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            {
                let mut s = self.state.lock().unwrap();
                if s.0 < s.1 {
                    s.0 += 1;
                    return Pass(self);
                }
            }
            freed.await;
        }
    }

    fn cap(&self) -> usize {
        self.state.lock().unwrap().1
    }

    fn set_cap(&self, n: usize) {
        self.state.lock().unwrap().1 = n.max(1);
        self.freed.notify_waiters();
    }
}

impl Drop for Pass<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().0 -= 1;
        self.0.freed.notify_one();
    }
}

/// Counts a request the server accepted while it is being answered.
struct Serving<'a>(&'a HttpBackend);

impl<'a> Serving<'a> {
    fn new(h: &'a HttpBackend) -> Serving<'a> {
        let n = h.serving.fetch_add(1, Relaxed) + 1;
        h.serving_peak.fetch_max(n, Relaxed);
        Serving(h)
    }
}

impl Drop for Serving<'_> {
    fn drop(&mut self) {
        self.0.serving.fetch_sub(1, Relaxed);
    }
}

/// Longest wait a Retry-After is followed for.
const MAX_HOLD: Duration = Duration::from_secs(300);
/// Longest wait between tries when the server gives no Retry-After.
const MAX_BACKOFF: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Hold {
    /// No request goes out before this.
    until: Option<Instant>,
    /// Refusals in a row, without a success since: doubles the wait when the
    /// server does not say how long.
    streak: u32,
}

fn is_throttle(st: StatusCode) -> bool {
    matches!(st, StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE)
}

/// Retry-After: seconds, or an HTTP date.
fn retry_after(h: &HeaderMap) -> Option<Duration> {
    let v = h.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(s) = v.parse::<u64>() {
        return Some(Duration::from_secs(s));
    }
    let t = httpdate::parse_http_date(v).ok()?;
    Some(t.duration_since(SystemTime::now()).unwrap_or(Duration::ZERO))
}

/// Up to 1/4 of `d` (at most 1 s), so held requests do not all go at once.
fn jitter(d: Duration) -> Duration {
    let n = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |t| t.subsec_nanos()) as u64;
    let x = n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
    d.min(Duration::from_secs(4)).mul_f64((x % 1000) as f64 / 4000.0)
}

fn http_err(status: StatusCode, what: &str) -> anyhow::Error {
    let m = format!("{what}: HTTP {status}");
    if matches!(status.as_u16(), 401 | 403 | 404 | 410) { permanent(m) } else { anyhow!(m) }
}

impl HttpBackend {
    pub fn new(loc: &Location, o: &BackendOpts) -> Result<HttpBackend> {
        let mut b = reqwest::Client::builder()
            .user_agent(concat!("rorrim/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(o.timeout)
            .read_timeout(o.timeout)
            .pool_max_idle_per_host(o.parallel * 2)
            // One TCP connection per stream. HTTP/2 would carry every stream
            // over a single connection, back to one flow's speed: what
            // parallel streams exist to get past.
            .http1_only()
            .tcp_nodelay(true);
        if o.insecure {
            b = b.danger_accept_invalid_certs(true);
        }
        let mut base = loc.url.clone().ok_or_else(|| anyhow!("missing URL"))?;
        let _ = base.set_username("");
        let _ = base.set_password(None);
        Ok(HttpBackend {
            client: b.build()?,
            base,
            user: loc.user.clone(),
            pass: loc.pass.clone(),
            ranges: AtomicBool::new(true),
            parallel: o.parallel.max(4),
            meta: tokio::sync::Semaphore::new(o.parallel.max(4)),
            hold: Mutex::new(Hold::default()),
            throttle_events: AtomicU64::new(0),
            refusals: AtomicU64::new(0),
            serving: AtomicUsize::new(0),
            serving_peak: AtomicUsize::new(0),
            gate: Gate::new(usize::MAX),
        })
    }

    pub fn throttle_events(&self) -> u64 {
        self.throttle_events.load(Relaxed)
    }

    pub fn refusals(&self) -> u64 {
        self.refusals.load(Relaxed)
    }

    /// The most accepted requests the server answered at once since the last call.
    pub fn take_serving_peak(&self) -> usize {
        self.serving_peak.swap(self.serving.load(Relaxed), Relaxed)
    }

    pub fn calm(&self) -> Option<Duration> {
        let until = self.hold.lock().unwrap().until?;
        Some(Instant::now().saturating_duration_since(until))
    }

    /// Requests sent at once, when limited.
    pub fn request_cap(&self) -> Option<usize> {
        Some(self.gate.cap()).filter(|&c| c != usize::MAX)
    }

    pub fn set_request_cap(&self, cap: Option<usize>) {
        self.gate.set_cap(cap.unwrap_or(usize::MAX));
    }

    /// Waits for a place to send a request: after the server's last refusal
    /// allows one, and within the cap. A refused request waits out of the
    /// gate, holding no place in it.
    async fn turn(&self) -> Pass<'_> {
        loop {
            loop {
                let Some(until) = self.hold.lock().unwrap().until else { break };
                let now = Instant::now();
                if until <= now {
                    break;
                }
                let wait = until - now;
                tokio::time::sleep(wait + jitter(wait)).await;
            }
            let pass = self.gate.enter().await;
            if self.hold.lock().unwrap().until.is_none_or(|t| t <= Instant::now()) {
                return pass;
            }
        }
    }

    /// Records a 429/503 and returns the error for it. Refusals of requests
    /// sent before the current hold began belong to it and do not lengthen it.
    fn throttled(&self, st: StatusCode, h: &HeaderMap, what: &str) -> anyhow::Error {
        self.refusals.fetch_add(1, Relaxed);
        let asked = retry_after(h);
        let now = Instant::now();
        let mut hold = self.hold.lock().unwrap();
        let fresh = hold.until.is_none_or(|t| t <= now);
        if fresh {
            hold.streak += 1;
            self.throttle_events.fetch_add(1, Relaxed);
        }
        let wait = match asked {
            Some(d) => d.clamp(Duration::from_millis(200), MAX_HOLD),
            None => (Duration::from_secs(1) * (1 << (hold.streak.max(1) - 1).min(6))).min(MAX_BACKOFF),
        };
        if fresh || hold.until.is_some_and(|t| t < now + wait) {
            hold.until = Some(now + wait);
        }
        anyhow::Error::new(Throttled(format!("{what}: HTTP {st}, waiting {:.0}s", wait.as_secs_f64().max(1.0))))
    }

    /// A request went through: the server is taking them again.
    fn accepted(&self) {
        let mut hold = self.hold.lock().unwrap();
        if hold.streak > 0 && hold.until.is_none_or(|t| t <= Instant::now()) {
            hold.streak = 0;
        }
    }

    pub fn describe(&self) -> String {
        self.base.to_string()
    }

    pub fn supports_ranges(&self) -> bool {
        self.ranges.load(Relaxed)
    }

    fn url(&self, rel: &str, dir: bool) -> Url {
        let mut u = self.base.clone();
        if let Ok(mut segs) = u.path_segments_mut() {
            segs.pop_if_empty();
            for s in rel.split('/').filter(|s| !s.is_empty()) {
                segs.push(s);
            }
            if dir {
                segs.push("");
            }
        }
        u
    }

    fn req(&self, m: Method, u: Url) -> reqwest::RequestBuilder {
        let r = self.client.request(m, u);
        match &self.user {
            Some(user) => r.basic_auth(user, self.pass.as_ref()),
            None => r,
        }
    }

    pub async fn list(&self, rel: &str) -> Result<Vec<Entry>> {
        let url = self.url(rel, true);
        let (final_url, body) = {
            // Released before the HEADs below, which take their own.
            let _turn = self.meta.acquire().await?;
            let _pass = self.turn().await;
            let resp = self.req(Method::GET, url.clone()).send().await?;
            if is_throttle(resp.status()) {
                return Err(self.throttled(resp.status(), resp.headers(), url.as_str()));
            }
            if !resp.status().is_success() {
                return Err(http_err(resp.status(), url.as_str()));
            }
            self.accepted();
            let _serving = Serving::new(self);
            (resp.url().clone(), resp.text().await?)
        };
        let names = parse_index(&body, &final_url);
        let entries = stream::iter(names)
            .map(|(name, is_dir, row)| async move {
                if is_dir {
                    return Ok(Entry::new(name, Kind::Dir));
                }
                let mut e = Entry::new(name, Kind::File);
                if let Some((size, mtime)) = row {
                    // Exact size, minute precision: the GET's Last-Modified refines it.
                    e.size = Some(size);
                    e.mtime = Some(mtime);
                    e.prec = 30;
                    return Ok(e);
                }
                // A refusal fails the listing (to be retried): a size missing
                // because the server was busy would look like a changed file.
                let (size, mtime) = match self.head(self.url(&join_rel(rel, &e.name), false)).await {
                    Ok(v) => v,
                    Err(err) if is_throttled(&err) => return Err(err),
                    Err(_) => (None, None),
                };
                e.size = size;
                e.mtime = mtime;
                Ok(e)
            })
            .buffer_unordered(self.parallel)
            .collect::<Vec<_>>()
            .await;
        entries.into_iter().collect()
    }

    async fn head(&self, url: Url) -> Result<(Option<u64>, Option<i64>)> {
        let _turn = self.meta.acquire().await?;
        let _pass = self.turn().await;
        let r = self.req(Method::HEAD, url.clone()).send().await?;
        if is_throttle(r.status()) {
            return Err(self.throttled(r.status(), r.headers(), url.as_str()));
        }
        let hdr = |r: &reqwest::Response, h| r.headers().get(h).and_then(|v| v.to_str().ok()).map(str::to_string);
        let mtime = |r: &reqwest::Response| {
            hdr(r, LAST_MODIFIED)
                .and_then(|v| httpdate::parse_http_date(&v).ok())
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
        };
        if r.status().is_success() {
            self.accepted();
            let len = hdr(&r, CONTENT_LENGTH).and_then(|v| v.parse().ok());
            return Ok((len, mtime(&r)));
        }
        // Some servers reject HEAD: ask for one byte instead.
        let r = self.req(Method::GET, url.clone()).header(RANGE, "bytes=0-0").send().await?;
        if is_throttle(r.status()) {
            return Err(self.throttled(r.status(), r.headers(), url.as_str()));
        }
        if r.status().is_success() {
            self.accepted();
        }
        let len = if r.status() == StatusCode::PARTIAL_CONTENT {
            hdr(&r, CONTENT_RANGE).and_then(|v| v.rsplit('/').next().and_then(|t| t.parse().ok()))
        } else {
            None
        };
        Ok((len, mtime(&r)))
    }

    /// Returns the response's Last-Modified when `want_mtime`.
    pub async fn read_range(&self, rel: &str, size: Option<u64>, want_mtime: bool, sink: &mut Sink) -> Result<Option<i64>> {
        let url = self.url(rel, false);
        let (off, end) = (sink.pos(), sink.end());
        let to_eof = end == UNKNOWN_END || Some(end) == size;
        let ranged = off > 0 || !to_eof;
        let mut rb = self.req(Method::GET, url.clone());
        if ranged {
            let spec = if to_eof { format!("bytes={off}-") } else { format!("bytes={off}-{}", end - 1) };
            rb = rb.header(RANGE, spec);
        }
        let _pass = self.turn().await;
        let resp = rb.send().await?;
        let st = resp.status();
        if is_throttle(st) {
            return Err(self.throttled(st, resp.headers(), url.as_str()));
        }
        let mtime = want_mtime
            .then(|| resp.headers().get(LAST_MODIFIED))
            .flatten()
            .and_then(|v| httpdate::parse_http_date(v.to_str().ok()?).ok())
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64);
        let mut skip = 0u64;
        if st == StatusCode::RANGE_NOT_SATISFIABLE {
            return Ok(None);
        } else if st == StatusCode::OK && ranged {
            // Server ignores Range: stop splitting files, and skip what we already have.
            self.ranges.store(false, Relaxed);
            skip = off;
        } else if !st.is_success() {
            return Err(http_err(st, url.as_str()));
        }
        self.accepted();
        let _serving = Serving::new(self);
        let mut body = resp.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk?;
            let mut c = &chunk[..];
            if skip > 0 {
                let k = (skip as usize).min(c.len());
                c = &c[k..];
                skip -= k as u64;
                if c.is_empty() {
                    continue;
                }
            }
            if !sink.write(c).await? {
                break;
            }
        }
        Ok(mtime)
    }
}

fn unescape(s: &str) -> String {
    s.replace("&amp;", "&").replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&#39;", "'")
}

/// `(size, mtime)` from the rest of an nginx autoindex row after `</a>`:
/// `16-Dec-2026 10:22    123456`. Only exact byte sizes are accepted (Apache
/// prints `1.2K`); nginx prints GMT unless `autoindex_localtime` is on.
fn parse_row(rest: &str) -> Option<(u64, i64)> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"(?i)^</a>\s*(\d{1,2})-([a-z]{3})-(\d{4})\s+(\d{2}):(\d{2})\s+(\d+)\s*(?:\r?\n|$)").unwrap()
    });
    let c = re.captures(rest)?;
    let n = |i: usize| c[i].parse::<u32>().ok();
    let mon = month_from_name(&c[2])?;
    let (d, y, h, mi) = (n(1)?, c[3].parse::<i64>().ok()?, n(4)?, n(5)?);
    Some((c[6].parse().ok()?, timegm(y, mon, d, h, mi, 30)))
}

/// `(decoded name, is_dir, row)`: `row` is the exact size and minute-precision
/// time when the index has them.
pub type IndexEntry = (String, bool, Option<(u64, i64)>);

/// Direct children linked from an index page.
pub fn parse_index(html: &str, base: &Url) -> Vec<IndexEntry> {
    static RE: OnceLock<Regex> = OnceLock::new();
    static LABEL: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r#"(?is)<a\s[^>]*?href\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+))[^>]*>"#).unwrap());
    let label = LABEL.get_or_init(|| Regex::new(r"(?is)^[^<]*").unwrap());
    let dir = base.path();
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for cap in re.captures_iter(html) {
        let href = unescape(cap.get(1).or(cap.get(2)).or(cap.get(3)).map(|m| m.as_str()).unwrap_or(""));
        if href.is_empty() || href.starts_with(['?', '#']) || href.contains(':') && !href.contains("://") {
            continue;
        }
        let Ok(u) = base.join(&href) else { continue };
        if u.scheme() != base.scheme() || u.host_str() != base.host_str() || u.port_or_known_default() != base.port_or_known_default() {
            continue;
        }
        let Some(rest) = u.path().strip_prefix(dir) else { continue };
        let (seg, is_dir) = match rest.strip_suffix('/') {
            Some(s) => (s, true),
            None => (rest, false),
        };
        if seg.is_empty() || seg.contains('/') {
            continue;
        }
        let name = percent_decode_str(seg).decode_utf8_lossy().into_owned();
        if name == "." || name == ".." || name.contains('/') {
            continue;
        }
        if seen.insert(name.clone()) {
            let after = &html[cap.get(0).unwrap().end()..];
            let row = label.find(after).and_then(|m| parse_row(&after[m.end()..])).filter(|_| !is_dir);
            out.push((name, is_dir, row));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backend() -> HttpBackend {
        let o = BackendOpts {
            parallel: 4,
            connections: None,
            insecure: false,
            dereference: false,
            timeout: Duration::from_secs(5),
            ssh_program: String::new(),
            ssh_opts: Vec::new(),
            verbose: 0,
        };
        HttpBackend::new(&crate::location::parse_source("http://h/").unwrap(), &o).unwrap()
    }

    fn headers(retry_after: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(RETRY_AFTER, retry_after.parse().unwrap());
        h
    }

    #[test]
    fn retry_after_seconds_or_date() {
        assert_eq!(retry_after(&headers("7")), Some(Duration::from_secs(7)));
        assert_eq!(retry_after(&headers(" 0 ")), Some(Duration::ZERO));
        let later = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(90));
        let d = retry_after(&headers(&later)).unwrap();
        assert!(d > Duration::from_secs(85) && d <= Duration::from_secs(90), "{d:?}");
        let past = httpdate::fmt_http_date(SystemTime::now() - Duration::from_secs(90));
        assert_eq!(retry_after(&headers(&past)), Some(Duration::ZERO));
        assert_eq!(retry_after(&headers("soon")), None);
        assert_eq!(retry_after(&HeaderMap::new()), None);
        for _ in 0..50 {
            assert!(jitter(Duration::from_secs(8)) <= Duration::from_secs(1));
            assert!(jitter(Duration::from_millis(400)) <= Duration::from_millis(100));
        }
    }

    #[test]
    fn refusals_hold_every_request() {
        fn wait(b: &HttpBackend, e: anyhow::Error) -> Duration {
            assert!(is_throttled(&e));
            b.hold.lock().unwrap().until.unwrap() - Instant::now()
        }
        let b = backend();
        // As long as asked, within bounds.
        let w = wait(&b, b.throttled(StatusCode::TOO_MANY_REQUESTS, &headers("30"), "x"));
        assert!(w > Duration::from_secs(29) && w <= Duration::from_secs(30), "{w:?}");
        // A refusal of a request sent before the hold does not shorten it, nor count again.
        let w = wait(&b, b.throttled(StatusCode::SERVICE_UNAVAILABLE, &headers("1"), "x"));
        assert!(w > Duration::from_secs(29), "{w:?}");
        assert_eq!(b.throttle_events(), 1);
        assert_eq!(b.refusals(), 2);
        assert_eq!(b.calm(), Some(Duration::ZERO));
        assert!(wait(&b, b.throttled(StatusCode::TOO_MANY_REQUESTS, &headers("100000"), "x")) <= MAX_HOLD);

        // Without Retry-After: doubles at each new refusal, until one goes through.
        let b = backend();
        let mut last = Duration::ZERO;
        for i in 0..3 {
            let w = wait(&b, b.throttled(StatusCode::TOO_MANY_REQUESTS, &HeaderMap::new(), "x"));
            assert!(w > last && w <= Duration::from_secs(1 << i), "{i}: {w:?}");
            last = w;
            b.hold.lock().unwrap().until = Some(Instant::now());
        }
        b.accepted();
        let w = wait(&b, b.throttled(StatusCode::TOO_MANY_REQUESTS, &HeaderMap::new(), "x"));
        assert!(w <= Duration::from_secs(1), "{w:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gate_caps_requests_in_flight() {
        use futures_util::FutureExt;
        let g = Gate::new(usize::MAX);
        let a = g.enter().await;
        g.set_cap(1);
        let mut waiting = Box::pin(g.enter());
        assert!(waiting.as_mut().now_or_never().is_none());
        drop(a);
        let b = waiting.await;
        assert_eq!(g.state.lock().unwrap().0, 1);
        let mut third = Box::pin(g.enter());
        assert!(third.as_mut().now_or_never().is_none());
        g.set_cap(2);
        let _c = third.await;
        drop(b);
        assert_eq!(g.state.lock().unwrap().0, 1);
    }

    #[test]
    fn nginx_and_apache_indexes() {
        let base = Url::parse("http://h/pub/").unwrap();
        let html = r#"<html><body><h1>Index of /pub/</h1><hr><pre><a href="../">../</a>
<a href="sub%20dir/">sub dir/</a>   16-Dec-2026 10:00   -
<a href="file.iso">file.iso</a>     16-Dec-2026 10:00   1234
<a href="?C=N;O=D">Name</a> <a href="/pub/a&amp;b.txt">a&amp;b.txt</a>
<a href="http://elsewhere/x">x</a> <a href="/other/y">y</a> <a href='file.iso'>dup</a>
<a href="mailto:x@y">mail</a> <A HREF=plain.txt>plain</A>"#;
        let v = parse_index(html, &base);
        let names: Vec<_> = v.iter().map(|(n, d, _)| (n.as_str(), *d)).collect();
        assert_eq!(names, vec![("sub dir", true), ("file.iso", false), ("a&b.txt", false), ("plain.txt", false)]);
        // 2026-12-16 10:00:30 GMT (minute precision, centered).
        assert_eq!(v[1].2, Some((1234, 1797415230)));
        assert_eq!(v[0].2, None);
        assert_eq!(v[2].2, None);
    }

    #[test]
    fn apache_sizes_are_not_exact() {
        let base = Url::parse("http://h/").unwrap();
        let html = r#"<a href="f.iso">f.iso</a>   2026-12-16 10:00  1.2K"#;
        assert_eq!(parse_index(html, &base)[0].2, None);
    }
}

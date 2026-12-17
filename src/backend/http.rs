//! HTTP(S) directory indexes (Apache, nginx, lighttpd, python -m http.server, ...):
//! links are parsed from the HTML. Sizes and dates come from the index itself when
//! it gives exact sizes (nginx's default), else from parallel HEAD requests. Files
//! are fetched with Range requests.

use std::collections::HashSet;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::UNIX_EPOCH;

use anyhow::{Result, anyhow};
use futures_util::{StreamExt, stream};
use percent_encoding::percent_decode_str;
use regex::Regex;
use reqwest::header::{CONTENT_LENGTH, CONTENT_RANGE, LAST_MODIFIED, RANGE};
use reqwest::{Method, StatusCode};
use url::Url;

use super::{BackendOpts, join_rel, permanent};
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
        })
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
            let resp = self.req(Method::GET, url.clone()).send().await?;
            if !resp.status().is_success() {
                return Err(http_err(resp.status(), url.as_str()));
            }
            (resp.url().clone(), resp.text().await?)
        };
        let names = parse_index(&body, &final_url);
        let entries = stream::iter(names)
            .map(|(name, is_dir, row)| async move {
                if is_dir {
                    return Entry::new(name, Kind::Dir);
                }
                let mut e = Entry::new(name, Kind::File);
                if let Some((size, mtime)) = row {
                    // Exact size, minute precision: the GET's Last-Modified refines it.
                    e.size = Some(size);
                    e.mtime = Some(mtime);
                    e.prec = 30;
                    return e;
                }
                let (size, mtime) = self.head(self.url(&join_rel(rel, &e.name), false)).await.unwrap_or((None, None));
                e.size = size;
                e.mtime = mtime;
                e
            })
            .buffer_unordered(self.parallel)
            .collect::<Vec<_>>()
            .await;
        Ok(entries)
    }

    async fn head(&self, url: Url) -> Result<(Option<u64>, Option<i64>)> {
        let _turn = self.meta.acquire().await?;
        let r = self.req(Method::HEAD, url.clone()).send().await?;
        let hdr = |r: &reqwest::Response, h| r.headers().get(h).and_then(|v| v.to_str().ok()).map(str::to_string);
        let mtime = |r: &reqwest::Response| {
            hdr(r, LAST_MODIFIED)
                .and_then(|v| httpdate::parse_http_date(&v).ok())
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
        };
        if r.status().is_success() {
            let len = hdr(&r, CONTENT_LENGTH).and_then(|v| v.parse().ok());
            return Ok((len, mtime(&r)));
        }
        // Some servers reject HEAD: ask for one byte instead.
        let r = self.req(Method::GET, url).header(RANGE, "bytes=0-0").send().await?;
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
        let resp = rb.send().await?;
        let st = resp.status();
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

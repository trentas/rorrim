//! FTP / FTPS client: MLSD (exact times) or `LIST` parsing (lftp precision rules),
//! EPSV/PASV, REST ranges with ABOR for segmented downloads, explicit and
//! implicit TLS with session reuse on data connections.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

use super::{BackendOpts, is_permanent, permanent};
use crate::entry::{Entry, Kind, civil_from_days, month_from_name, now_secs, parse_ftp_timeval, timegm};
use crate::location::{Location, Scheme};
use crate::pool::{Grant, HIGH, LOW, Pool};
use crate::sink::Sink;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send + Sync {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + Sync> Stream for T {}
type BoxStream = Box<dyn Stream>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tls {
    None,
    Explicit,
    Implicit,
}

struct Cfg {
    host: String,
    port: u16,
    user: String,
    pass: String,
    tls: Tls,
    connector: Option<TlsConnector>,
    server_name: ServerName<'static>,
    timeout: Duration,
}

#[derive(Debug, Clone, Copy)]
struct Feats {
    mlsd: bool,
    rest: bool,
    mdtm: bool,
    utf8: bool,
}

#[derive(Debug)]
struct Reply {
    code: u16,
    text: String,
}

impl std::fmt::Display for Reply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.text.trim())
    }
}

/// The server refused a new connection because of a per-user/IP limit.
#[derive(Debug)]
struct TooMany(String);

impl std::fmt::Display for TooMany {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "too many connections: {}", self.0)
    }
}

impl std::error::Error for TooMany {}

fn is_too_many(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<TooMany>())
}

fn looks_like_limit(r: &Reply) -> bool {
    let t = r.text.to_ascii_lowercase();
    r.code == 421 || t.contains("too many") || t.contains("maximum") || t.contains("max connection")
}

struct FtpConn {
    cfg: Arc<Cfg>,
    ctrl: BufReader<BoxStream>,
    peer: IpAddr,
    prot_p: bool,
    epsv: bool,
    /// EPSV worked on this connection: later commands may be pipelined behind it.
    epsv_proven: bool,
    list_a: bool,
}

impl FtpConn {
    async fn connect(cfg: &Arc<Cfg>) -> Result<(FtpConn, Feats, String)> {
        let tcp = timeout(cfg.timeout, TcpStream::connect((cfg.host.as_str(), cfg.port)))
            .await
            .map_err(|_| anyhow!("connect to {}:{} timed out", cfg.host, cfg.port))?
            .with_context(|| format!("connect to {}:{}", cfg.host, cfg.port))?;
        tcp.set_nodelay(true)?;
        let peer = tcp.peer_addr()?.ip();
        let stream: BoxStream = if cfg.tls == Tls::Implicit {
            Box::new(cfg.connector.as_ref().unwrap().connect(cfg.server_name.clone(), tcp).await.context("TLS handshake")?)
        } else {
            Box::new(tcp)
        };
        let mut c = FtpConn { cfg: cfg.clone(), ctrl: BufReader::new(stream), peer, prot_p: false, epsv: true, epsv_proven: false, list_a: true };
        let mut r = c.reply().await?;
        while r.code == 120 {
            r = c.reply().await?;
        }
        if r.code == 421 {
            return Err(TooMany(r.text).into());
        }
        if r.code != 220 {
            bail!("unexpected greeting: {r}");
        }
        if cfg.tls == Tls::Explicit {
            let r = c.cmd("AUTH TLS").await?;
            if r.code != 234 {
                return Err(permanent(format!("server refused AUTH TLS: {r}")));
            }
            let placeholder: BoxStream = Box::new(tokio::io::duplex(1).0);
            let inner = std::mem::replace(&mut c.ctrl, BufReader::new(placeholder)).into_inner();
            let tls = cfg.connector.as_ref().unwrap().connect(cfg.server_name.clone(), inner).await.context("TLS handshake")?;
            c.ctrl = BufReader::new(Box::new(tls));
        }
        let r = c.cmd(&format!("USER {}", cfg.user)).await?;
        let r = if r.code == 331 || r.code == 332 { c.cmd(&format!("PASS {}", cfg.pass)).await? } else { r };
        if r.code != 230 && r.code != 202 {
            if looks_like_limit(&r) {
                return Err(TooMany(r.text).into());
            }
            return Err(permanent(format!("login failed: {r}")));
        }
        if cfg.tls != Tls::None {
            c.cmd("PBSZ 0").await?;
            let r = c.cmd("PROT P").await?;
            if r.code != 200 {
                return Err(permanent(format!("server refused PROT P: {r}")));
            }
            c.prot_p = true;
        }
        let mut f = Feats { mlsd: false, rest: true, mdtm: false, utf8: false };
        let r = c.cmd("FEAT").await?;
        if r.code == 211 {
            f.rest = false;
            for line in r.text.lines().skip(1) {
                let l = line.trim().to_ascii_uppercase();
                f.mlsd |= l.starts_with("MLST") || l.starts_with("MLSD");
                f.rest |= l.starts_with("REST STREAM");
                f.mdtm |= l == "MDTM";
                f.utf8 |= l == "UTF8";
            }
        }
        if f.utf8 {
            c.cmd("OPTS UTF8 ON").await?;
        }
        let r = c.cmd("TYPE I").await?;
        if r.code != 200 {
            bail!("TYPE I failed: {r}");
        }
        let r = c.cmd("PWD").await?;
        let home = r.text.split('"').nth(1).filter(|_| r.code == 257).unwrap_or("/").replace("\"\"", "\"");
        Ok((c, f, home))
    }

    async fn read_line(&mut self) -> Result<String> {
        let mut buf = Vec::with_capacity(128);
        if self.ctrl.read_until(b'\n', &mut buf).await? == 0 {
            bail!("connection closed by server");
        }
        while buf.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
            buf.pop();
        }
        Ok(String::from_utf8_lossy(&buf).into_owned())
    }

    async fn reply(&mut self) -> Result<Reply> {
        let t = self.cfg.timeout;
        timeout(t, async {
            let first = self.read_line().await?;
            let code: u16 = first.get(..3).and_then(|c| c.parse().ok()).ok_or_else(|| anyhow!("bad reply `{first}'"))?;
            let mut text = first.clone();
            if first.as_bytes().get(3) == Some(&b'-') {
                let term = format!("{} ", &first[..3]);
                loop {
                    let l = self.read_line().await?;
                    text.push('\n');
                    text.push_str(&l);
                    if l.starts_with(&term) {
                        break;
                    }
                }
            }
            Ok(Reply { code, text })
        })
        .await
        .map_err(|_| anyhow!("timed out waiting for the server"))?
    }

    async fn send(&mut self, line: &str) -> Result<()> {
        let s = self.ctrl.get_mut();
        s.write_all(format!("{line}\r\n").as_bytes()).await?;
        s.flush().await?;
        Ok(())
    }

    async fn cmd(&mut self, line: &str) -> Result<Reply> {
        self.send(line).await?;
        self.reply().await
    }

    /// Passive data connection. The address in PASV replies is ignored (NAT
    /// breaks it constantly); the control connection's peer is used instead.
    async fn open_data(&mut self) -> Result<TcpStream> {
        let mut port = None;
        if self.epsv {
            let r = self.cmd("EPSV").await?;
            port = (r.code == 229).then(|| parse_epsv(&r.text)).flatten();
            self.epsv = port.is_some();
            self.epsv_proven = self.epsv;
        }
        let port = match port {
            Some(p) => p,
            None => {
                let r = self.cmd("PASV").await?;
                if r.code != 227 {
                    bail!("PASV failed: {r}");
                }
                parse_pasv(&r.text).ok_or_else(|| anyhow!("cannot parse PASV reply: {r}"))?
            }
        };
        let tcp = timeout(self.cfg.timeout, TcpStream::connect((self.peer, port)))
            .await
            .map_err(|_| anyhow!("data connection timed out"))??;
        Ok(tcp)
    }

    /// Opens a passive data connection and issues `cmd` (RETR, MLSD, LIST) for it.
    /// Once EPSV is known to work, `EPSV`, `cmd` and an optional `extra` command
    /// leave in a single write: one round trip per file instead of three.
    /// Returns the data connection (None if `cmd` was refused), `cmd`'s reply,
    /// and whether `extra` was sent (its reply comes after the transfer's).
    async fn data_cmd(&mut self, cmd: &str, extra: Option<&str>) -> Result<(Option<TcpStream>, Reply, bool)> {
        if self.epsv && self.epsv_proven {
            let mut batch = format!("EPSV\r\n{cmd}\r\n");
            if let Some(x) = extra {
                batch.push_str(x);
                batch.push_str("\r\n");
            }
            let s = self.ctrl.get_mut();
            s.write_all(batch.as_bytes()).await?;
            s.flush().await?;
            let r = self.reply().await?;
            let Some(port) = (r.code == 229).then(|| parse_epsv(&r.text)).flatten() else {
                // Out of sync from here on: let the caller drop this connection.
                bail!("EPSV failed: {r}");
            };
            let tcp = timeout(self.cfg.timeout, TcpStream::connect((self.peer, port)))
                .await
                .map_err(|_| anyhow!("data connection timed out"))??;
            let r = self.reply().await?;
            let ok = r.code == 125 || r.code == 150;
            return Ok((ok.then_some(tcp), r, extra.is_some()));
        }
        let tcp = self.open_data().await?;
        let r = self.cmd(cmd).await?;
        let ok = r.code == 125 || r.code == 150;
        Ok((ok.then_some(tcp), r, false))
    }

    /// Reads a whole listing from `data`, then the final reply.
    async fn read_listing(&mut self, data: TcpStream, what: &str) -> Result<String> {
        let mut s = self.wrap_data(data).await?;
        let mut out = Vec::new();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = self.read_data(&mut s, &mut buf).await?;
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }
        drop(s);
        let r = self.reply().await?;
        if r.code >= 400 {
            bail!("{what}: {r}");
        }
        Ok(String::from_utf8_lossy(&out).into_owned())
    }

    async fn wrap_data(&self, tcp: TcpStream) -> Result<BoxStream> {
        if self.prot_p {
            let c = self.cfg.connector.as_ref().unwrap();
            Ok(Box::new(c.connect(self.cfg.server_name.clone(), tcp).await.context("data TLS handshake")?))
        } else {
            Ok(Box::new(tcp))
        }
    }

    async fn read_data(&self, s: &mut BoxStream, buf: &mut [u8]) -> Result<usize> {
        match timeout(self.cfg.timeout, s.read(buf)).await {
            Ok(Ok(n)) => Ok(n),
            // TLS peers that skip close_notify
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(0),
            Ok(Err(e)) => Err(e.into()),
            Err(_) => bail!("data connection stalled"),
        }
    }

    async fn list(&mut self, dir: &str, mlsd: bool) -> Result<Vec<Entry>> {
        let refused = |r: &Reply| {
            let m = format!("{dir}: {r}");
            if r.code >= 500 { permanent(m) } else { anyhow!(m) }
        };
        if mlsd {
            // MLSD takes a path and does no globbing: no CWD round trip.
            let (data, r, _) = self.data_cmd(&format!("MLSD {dir}"), None).await?;
            let data = data.ok_or_else(|| refused(&r))?;
            let text = self.read_listing(data, dir).await?;
            return Ok(text.lines().filter_map(parse_mlsd).collect());
        }
        // LIST arguments get globbed by some servers: list the cwd instead.
        let r = self.cmd(&format!("CWD {dir}")).await?;
        if r.code != 250 {
            return Err(refused(&r));
        }
        loop {
            let c = if self.list_a { "LIST -a" } else { "LIST" };
            let (data, r, _) = self.data_cmd(c, None).await?;
            match data {
                Some(data) => {
                    let text = self.read_listing(data, dir).await?;
                    let now = now_secs();
                    return Ok(text.lines().filter_map(|l| parse_list(l, now)).collect());
                }
                None if self.list_a => self.list_a = false,
                None => return Err(refused(&r)),
            }
        }
    }

    /// Returns the exact mtime (MDTM) when `want_mtime` and the whole file was read.
    async fn retr(&mut self, path: &str, size: Option<u64>, sink: &mut Sink, rest: bool, want_mtime: bool) -> Result<Option<i64>> {
        let off = sink.pos();
        if off > 0 && !rest {
            return Err(permanent("server does not support REST: cannot resume or split"));
        }
        let mdtm = format!("MDTM {path}");
        let (data, r, mdtm_sent) = if off == 0 {
            self.data_cmd(&format!("RETR {path}"), want_mtime.then_some(mdtm.as_str())).await?
        } else {
            // REST must directly precede RETR and must not fail: no pipelining here.
            let data = self.open_data().await?;
            let r = self.cmd(&format!("REST {off}")).await?;
            if r.code != 350 {
                return Err(permanent(format!("REST failed: {r}")));
            }
            let r = self.cmd(&format!("RETR {path}")).await?;
            ((r.code == 125 || r.code == 150).then_some(data), r, false)
        };
        let Some(data) = data else {
            if mdtm_sent {
                self.reply().await?;
            }
            let m = format!("{path}: {r}");
            return Err(if r.code >= 500 { permanent(m) } else { anyhow!(m) });
        };
        let mut s = self.wrap_data(data).await?;
        let mut buf = vec![0u8; 256 * 1024];
        let mut aborted = false;
        let mut overflow = 0u64;
        loop {
            let n = self.read_data(&mut s, &mut buf).await?;
            if n == 0 {
                break;
            }
            if overflow > 0 || !sink.write(&buf[..n]).await? {
                // Our range is complete. At the end of the file just drain to EOF;
                // in the middle (a split range) abort the transfer.
                if size == Some(sink.pos()) && overflow < (1 << 20) {
                    overflow += 1;
                    continue;
                }
                aborted = true;
                break;
            }
        }
        drop(s);
        if aborted {
            self.abort().await?;
            return Ok(None);
        }
        let r = self.reply().await?;
        let mt = if mdtm_sent {
            Some(self.reply().await?)
        } else if want_mtime && r.code < 400 {
            Some(self.cmd(&mdtm).await?)
        } else {
            None
        };
        if r.code >= 400 {
            bail!("{path}: {r}");
        }
        Ok(mt.filter(|m| m.code == 213).and_then(|m| m.text.get(4..).and_then(|t| parse_ftp_timeval(t.trim()))))
    }

    /// ABOR after closing the data connection, then NOOP as a barrier: every
    /// reply before NOOP's 200 (426, 225, 226 in whatever order) is discarded.
    async fn abort(&mut self) -> Result<()> {
        self.send("ABOR").await?;
        self.send("NOOP").await?;
        loop {
            let r = self.reply().await?;
            if r.code == 200 {
                return Ok(());
            }
            if r.code == 421 {
                bail!("server closed the connection after ABOR");
            }
        }
    }
}

fn parse_epsv(t: &str) -> Option<u16> {
    let s = t.find("(|||")? + 4;
    let e = t[s..].find('|')?;
    t[s..s + e].parse().ok()
}

fn parse_pasv(t: &str) -> Option<u16> {
    let body = t.get(3..)?;
    let nums: Vec<u32> = body
        .split(|c: char| !c.is_ascii_digit() && c != ',')
        .find(|s| s.split(',').filter(|x| !x.is_empty()).count() == 6)?
        .split(',')
        .map(|x| x.parse().ok())
        .collect::<Option<_>>()?;
    let p = nums[4] * 256 + nums[5];
    u16::try_from(p).ok()
}

pub fn parse_mlsd(line: &str) -> Option<Entry> {
    let (facts, name) = line.split_once(' ')?;
    if name.is_empty() || name == "." || name == ".." {
        return None;
    }
    let mut e = Entry::new(name, Kind::Other);
    for f in facts.split(';') {
        let Some((k, v)) = f.split_once('=') else { continue };
        match k.to_ascii_lowercase().as_str() {
            "type" => {
                let lv = v.to_ascii_lowercase();
                e.kind = match lv.as_str() {
                    "file" => Kind::File,
                    "dir" => Kind::Dir,
                    "cdir" | "pdir" => return None,
                    _ if lv.starts_with("os.unix=slink") || lv.starts_with("os.unix=symlink") => {
                        Kind::Symlink(v.split_once(':').map(|x| x.1.to_string()).unwrap_or_default())
                    }
                    _ => Kind::Other,
                };
            }
            "size" | "sizd" => e.size = v.parse().ok(),
            "modify" => e.mtime = parse_ftp_timeval(v),
            "unix.mode" => e.mode = u32::from_str_radix(v.trim_start_matches("0o"), 8).ok().map(|m| m & 0o7777),
            _ => {}
        }
    }
    if e.kind != Kind::File {
        e.size = None;
    }
    if let Kind::Symlink(t) = &e.kind
        && t.is_empty() {
            e.kind = Kind::Other;
        }
    Some(e)
}

fn tokens(line: &str) -> Vec<(usize, &str)> {
    let mut v = Vec::new();
    let mut start = None;
    for (i, c) in line.char_indices() {
        match (c.is_whitespace(), start) {
            (false, None) => start = Some(i),
            (true, Some(s)) => {
                v.push((s, &line[s..i]));
                start = None;
            }
            _ => {}
        }
    }
    if let Some(s) = start {
        v.push((s, &line[s..]));
    }
    v
}

fn mode_from_ls(p: &str) -> Option<u32> {
    let b = p.as_bytes();
    if b.len() < 10 {
        return None;
    }
    let mut m = 0u32;
    let bit = |i: usize, c: u8, v: u32| if b[i] == c { v } else { 0 };
    m |= bit(1, b'r', 0o400) | bit(2, b'w', 0o200) | bit(4, b'r', 0o040) | bit(5, b'w', 0o020);
    m |= bit(7, b'r', 0o004) | bit(8, b'w', 0o002);
    for (i, x, s) in [(3usize, 0o100u32, 0o4000u32), (6, 0o010, 0o2000), (9, 0o001, 0o1000)] {
        match b[i] {
            b'x' => m |= x,
            b's' | b't' => m |= x | s,
            b'S' | b'T' => m |= s,
            _ => {}
        }
    }
    Some(m)
}

/// Unix `ls -l` and DOS/IIS listing lines, with lftp's timestamp precision:
/// `HH:MM` → seconds = 30, prec 30s; year only → 12:00, prec 12h. Times are
/// taken as GMT (lftp's `ftp:timezone` default).
pub fn parse_list(line: &str, now: i64) -> Option<Entry> {
    let line = line.trim_end_matches('\r');
    if line.is_empty() || line.starts_with("total ") {
        return None;
    }
    if let Some(e) = parse_dos(line) {
        return Some(e);
    }
    let t = tokens(line);
    for i in 2..t.len().saturating_sub(2) {
        let Some(mon) = month_from_name(t[i].1) else { continue };
        let Ok(day) = t[i + 1].1.parse::<u32>() else { continue };
        if !(1..=31).contains(&day) {
            continue;
        }
        let Ok(size) = t[i - 1].1.parse::<u64>() else { continue };
        let ty = t[i + 2].1;
        let (mtime, prec) = if let Some((h, m)) = ty.split_once(':') {
            let (Ok(h), Ok(m)) = (h.parse::<u32>(), m.parse::<u32>()) else { continue };
            let (cy, _, _) = civil_from_days(now.div_euclid(86400));
            let mut ts = timegm(cy, mon, day, h, m, 30);
            if ts > now + 2 * 86400 {
                ts = timegm(cy - 1, mon, day, h, m, 30);
            }
            (ts, 30)
        } else {
            let Ok(y) = ty.parse::<i64>() else { continue };
            (timegm(y, mon, day, 12, 0, 0), 12 * 3600)
        };
        let name_at = t[i + 2].0 + ty.len() + 1;
        let mut name = line.get(name_at..)?.to_string();
        let perms = t[0].1;
        let kind = match perms.as_bytes()[0] {
            b'd' => Kind::Dir,
            b'-' => Kind::File,
            b'l' => {
                let (n, target) = name.split_once(" -> ")?;
                let target = target.to_string();
                name = n.to_string();
                Kind::Symlink(target)
            }
            _ => Kind::Other,
        };
        if name.is_empty() || name == "." || name == ".." {
            return None;
        }
        let mut e = Entry::new(name, kind);
        e.size = (e.kind == Kind::File).then_some(size);
        e.mtime = Some(mtime);
        e.prec = prec;
        e.mode = mode_from_ls(perms);
        return Some(e);
    }
    None
}

fn parse_dos(line: &str) -> Option<Entry> {
    let t = tokens(line);
    if t.len() < 4 {
        return None;
    }
    let d: Vec<&str> = t[0].1.split('-').collect();
    if d.len() != 3 || !d.iter().all(|x| !x.is_empty() && x.bytes().all(|b| b.is_ascii_digit())) {
        return None;
    }
    let (mo, day, mut y): (u32, u32, i64) = (d[0].parse().ok()?, d[1].parse().ok()?, d[2].parse().ok()?);
    if y < 100 {
        y += if y < 70 { 2000 } else { 1900 };
    }
    let tm = t[1].1.to_ascii_uppercase();
    let (hm, pm) = if let Some(x) = tm.strip_suffix("PM") { (x, true) } else { (tm.strip_suffix("AM").unwrap_or(&tm), false) };
    let (h, m) = hm.split_once(':')?;
    let (mut h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
    if pm && h < 12 {
        h += 12;
    } else if !pm && tm.ends_with("AM") && h == 12 {
        h = 0;
    }
    let name = line.get(t[3].0..)?.to_string();
    let (kind, size) = if t[2].1.eq_ignore_ascii_case("<DIR>") { (Kind::Dir, None) } else { (Kind::File, t[2].1.parse().ok()) };
    if name == "." || name == ".." {
        return None;
    }
    let mut e = Entry::new(name, kind);
    e.size = size;
    e.mtime = Some(timegm(y, mo, day, h, m, 30));
    e.prec = 30;
    Some(e)
}

struct Lease<'a> {
    pool: &'a Pool<FtpConn>,
    conn: Option<FtpConn>,
}

impl Lease<'_> {
    fn c(&mut self) -> &mut FtpConn {
        self.conn.as_mut().unwrap()
    }

    fn broken(mut self) {
        self.conn = None;
        self.pool.discard();
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            self.pool.put(c);
        }
    }
}

pub struct FtpBackend {
    cfg: Arc<Cfg>,
    pool: Pool<FtpConn>,
    feats: Feats,
    root: String,
}

impl FtpBackend {
    pub async fn connect(loc: &Location, o: &BackendOpts) -> Result<FtpBackend> {
        let tls = match loc.scheme {
            Scheme::Ftpes => Tls::Explicit,
            Scheme::Ftps => Tls::Implicit,
            _ => Tls::None,
        };
        let port = loc.port.unwrap_or(if tls == Tls::Implicit { 990 } else { 21 });
        let connector = (tls != Tls::None).then(|| TlsConnector::from(crate::tls::client_config(o.insecure)));
        let server_name = ServerName::try_from(loc.host.clone()).map_err(|e| anyhow!("bad host name: {e}"))?;
        let user = loc.user.clone().unwrap_or_else(|| "anonymous".into());
        let pass = loc.pass.clone().unwrap_or_else(|| if user == "anonymous" || user == "ftp" { "rorrim@".into() } else { String::new() });
        let cfg = Arc::new(Cfg { host: loc.host.clone(), port, user, pass, tls, connector, server_name, timeout: o.timeout });
        let (conn, feats, home) = FtpConn::connect(&cfg).await?;
        let root = if loc.path.starts_with('/') {
            loc.path.clone()
        } else if loc.path.is_empty() {
            home
        } else {
            format!("{}/{}", home.trim_end_matches('/'), loc.path)
        };
        // One more than the transfer streams, so directory listings never wait long.
        let pool = Pool::new(o.connections.unwrap_or(o.parallel + 1));
        match pool.get(HIGH).await {
            Grant::Open => pool.put(conn),
            Grant::Conn(_) => unreachable!(),
        }
        Ok(FtpBackend { cfg, pool, feats, root })
    }

    pub fn describe(&self) -> String {
        let s = match self.cfg.tls {
            Tls::None => "ftp",
            Tls::Explicit => "ftpes",
            Tls::Implicit => "ftps",
        };
        format!(
            "{s}://{}{} (up to {} connections, {}{})",
            self.cfg.host,
            self.root,
            self.pool.max(),
            if self.feats.mlsd { "MLSD" } else { "LIST" },
            if self.feats.rest { ", REST" } else { ", no REST" }
        )
    }

    pub fn supports_ranges(&self) -> bool {
        self.feats.rest
    }

    fn path(&self, rel: &str) -> String {
        if rel.is_empty() {
            self.root.clone()
        } else if self.root.ends_with('/') {
            format!("{}{rel}", self.root)
        } else {
            format!("{}/{rel}", self.root)
        }
    }

    async fn acquire(&self, prio: usize) -> Result<Lease<'_>> {
        let mut refused = 0;
        loop {
            match self.pool.get(prio).await {
                Grant::Conn(c) => return Ok(Lease { pool: &self.pool, conn: Some(c) }),
                Grant::Open => match FtpConn::connect(&self.cfg).await {
                    Ok((c, _, _)) => return Ok(Lease { pool: &self.pool, conn: Some(c) }),
                    Err(e) if is_too_many(&e) => {
                        if !self.pool.discard_and_shrink() {
                            refused += 1;
                            if refused > 5 {
                                return Err(e);
                            }
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                    }
                    Err(e) => {
                        self.pool.discard();
                        return Err(e);
                    }
                },
            }
        }
    }

    pub async fn list(&self, rel: &str) -> Result<Vec<Entry>> {
        let mut l = self.acquire(HIGH).await?;
        let r = l.c().list(&self.path(rel), self.feats.mlsd).await;
        if matches!(&r, Err(e) if !is_permanent(e)) {
            l.broken();
        }
        r
    }

    pub async fn read_range(&self, rel: &str, size: Option<u64>, want_mtime: bool, sink: &mut Sink) -> Result<Option<i64>> {
        let mut l = self.acquire(LOW).await?;
        let r = l.c().retr(&self.path(rel), size, sink, self.feats.rest, want_mtime && self.feats.mdtm).await;
        if matches!(&r, Err(e) if !is_permanent(e)) {
            l.broken();
        }
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mlsd() {
        let e = parse_mlsd("type=file;size=1234;modify=20261216102345;UNIX.mode=0644; my file.iso").unwrap();
        assert_eq!((e.name.as_str(), e.kind.clone(), e.size, e.mtime, e.mode), ("my file.iso", Kind::File, Some(1234), Some(1_797_416_625), Some(0o644)));
        assert!(parse_mlsd("type=cdir;modify=20261216102345; .").is_none());
        let d = parse_mlsd("type=dir;modify=20261216102345; sub").unwrap();
        assert_eq!(d.kind, Kind::Dir);
        let l = parse_mlsd("type=OS.unix=slink:/etc/target;modify=20261216102345; lnk").unwrap();
        assert_eq!(l.kind, Kind::Symlink("/etc/target".into()));
    }

    #[test]
    fn unix_list() {
        let now = timegm(2026, 12, 16, 12, 0, 0);
        let e = parse_list("-rw-r--r--    1 ftp      ftp        123456 Dec 16 10:23 name with  spaces.txt", now).unwrap();
        assert_eq!(e.name, "name with  spaces.txt");
        assert_eq!(e.size, Some(123456));
        assert_eq!(e.mtime, Some(timegm(2026, 12, 16, 10, 23, 30)));
        assert_eq!(e.prec, 30);
        assert_eq!(e.mode, Some(0o644));
        // future date → last year
        let e = parse_list("-rw-r--r-- 1 a b 1 Dec 30 10:23 x", now).unwrap();
        assert_eq!(e.mtime, Some(timegm(2025, 12, 30, 10, 23, 30)));
        let e = parse_list("drwxr-sr-x 2 a b 4096 Jan  5  2024 dir", now).unwrap();
        assert_eq!((e.kind.clone(), e.mtime, e.prec, e.mode), (Kind::Dir, Some(timegm(2024, 1, 5, 12, 0, 0)), 43200, Some(0o2755)));
        let e = parse_list("lrwxrwxrwx 1 a b 11 Dec 16 10:23 link -> target dir", now).unwrap();
        assert_eq!((e.name.as_str(), e.kind.clone()), ("link", Kind::Symlink("target dir".into())));
        // no group column
        let e = parse_list("-rw-r--r-- 1 owner 77 Mar  1 09:00 f", now).unwrap();
        assert_eq!(e.size, Some(77));
        assert!(parse_list("total 12", now).is_none());
    }

    #[test]
    fn dos_list() {
        let e = parse_list("12-16-26  10:23PM            12345 report final.pdf", 0).unwrap();
        assert_eq!((e.name.as_str(), e.size, e.mtime), ("report final.pdf", Some(12345), Some(timegm(2026, 12, 16, 22, 23, 30))));
        let d = parse_list("12-16-26  10:23AM       <DIR>          sub", 0).unwrap();
        assert_eq!(d.kind, Kind::Dir);
    }

    #[test]
    fn pasv() {
        assert_eq!(parse_pasv("227 Entering Passive Mode (10,0,0,5,195,80)."), Some(195 * 256 + 80));
        assert_eq!(parse_pasv("227 =10,0,0,5,4,1"), Some(1025));
        assert_eq!(parse_epsv("229 Entering Extended Passive Mode (|||50123|)"), Some(50123));
    }
}

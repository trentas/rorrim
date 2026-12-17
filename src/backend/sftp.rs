//! SFTP v3 client over `ssh -s host sftp` (like lftp: your ssh config, agent,
//! keys, known_hosts and ProxyJump all just work).
//!
//! Speed comes from: requests multiplexed by id over each connection (many files
//! and directory reads in flight at once), deep read pipelining with the server's
//! maximum read size (`limits@openssh.com`, 255 KiB on OpenSSH vs lftp's 32 KiB),
//! and several ssh connections so one TCP window/cipher thread is not the cap.

use std::collections::{HashMap, VecDeque};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, anyhow, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::future::join_all;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot};

use super::{BackendOpts, permanent};
use crate::entry::{Entry, Kind};
use crate::location::Location;
use crate::sink::Sink;
use crate::stats::{Console, Ev};

const FXP_INIT: u8 = 1;
const FXP_VERSION: u8 = 2;
const FXP_OPEN: u8 = 3;
const FXP_CLOSE: u8 = 4;
const FXP_READ: u8 = 5;
const FXP_OPENDIR: u8 = 11;
const FXP_READDIR: u8 = 12;
const FXP_STAT: u8 = 17;
const FXP_READLINK: u8 = 19;
const FXP_EXTENDED: u8 = 200;
const FXP_STATUS: u8 = 101;
const FXP_HANDLE: u8 = 102;
const FXP_DATA: u8 = 103;
const FXP_NAME: u8 = 104;
const FXP_ATTRS: u8 = 105;
const FXP_EXTENDED_REPLY: u8 = 201;

const FX_EOF: u32 = 1;
const FX_NO_SUCH_FILE: u32 = 2;
const FX_PERMISSION_DENIED: u32 = 3;

const ATTR_SIZE: u32 = 0x1;
const ATTR_UIDGID: u32 = 0x2;
const ATTR_PERMISSIONS: u32 = 0x4;
const ATTR_ACMODTIME: u32 = 0x8;
const ATTR_EXTENDED: u32 = 0x8000_0000;

/// Outstanding READ requests per stream.
const READ_WINDOW: usize = 16;
/// Outstanding READDIR requests per listing.
const READDIR_WINDOW: usize = 4;
/// How often a stream checks whether a less loaded connection appeared.
const REBALANCE_EVERY: u64 = 8 << 20;

#[derive(Debug, PartialEq, Eq)]
enum ReadEnd {
    Done,
    /// Stopped early to move to a less loaded connection.
    Yield,
}

struct Packet {
    typ: u8,
    body: Bytes,
}

fn get_u32(b: &mut Bytes) -> Result<u32> {
    if b.remaining() < 4 {
        bail!("sftp: truncated packet");
    }
    Ok(b.get_u32())
}

fn get_u64(b: &mut Bytes) -> Result<u64> {
    if b.remaining() < 8 {
        bail!("sftp: truncated packet");
    }
    Ok(b.get_u64())
}

fn get_str(b: &mut Bytes) -> Result<Bytes> {
    let n = get_u32(b)? as usize;
    if b.remaining() < n {
        bail!("sftp: truncated packet");
    }
    Ok(b.split_to(n))
}

fn put_str(b: &mut BytesMut, s: &[u8]) {
    b.put_u32(s.len() as u32);
    b.put_slice(s);
}

#[derive(Default)]
struct Attrs {
    size: Option<u64>,
    perm: Option<u32>,
    mtime: Option<i64>,
}

fn get_attrs(b: &mut Bytes) -> Result<Attrs> {
    let flags = get_u32(b)?;
    let mut a = Attrs::default();
    if flags & ATTR_SIZE != 0 {
        a.size = Some(get_u64(b)?);
    }
    if flags & ATTR_UIDGID != 0 {
        get_u32(b)?;
        get_u32(b)?;
    }
    if flags & ATTR_PERMISSIONS != 0 {
        a.perm = Some(get_u32(b)?);
    }
    if flags & ATTR_ACMODTIME != 0 {
        get_u32(b)?;
        a.mtime = Some(get_u32(b)? as i64);
    }
    if flags & ATTR_EXTENDED != 0 {
        for _ in 0..get_u32(b)? {
            get_str(b)?;
            get_str(b)?;
        }
    }
    Ok(a)
}

fn status_err(mut body: Bytes, what: &str) -> anyhow::Error {
    let code = get_u32(&mut body).unwrap_or(4);
    let msg = get_str(&mut body).map(|m| String::from_utf8_lossy(&m).into_owned()).unwrap_or_default();
    let msg = if msg.is_empty() { format!("sftp status {code}") } else { msg };
    let m = format!("{what}: {msg}");
    if code == FX_NO_SUCH_FILE || code == FX_PERMISSION_DENIED { permanent(m) } else { anyhow!(m) }
}

fn status_code(body: &Bytes) -> u32 {
    let mut b = body.clone();
    get_u32(&mut b).unwrap_or(u32::MAX)
}

fn kind_of(perm: Option<u32>, longname: &[u8]) -> Kind {
    match perm.map(|p| p & 0o170000) {
        Some(0o040000) => Kind::Dir,
        Some(0o100000) => Kind::File,
        Some(0o120000) => Kind::Symlink(String::new()),
        Some(_) => Kind::Other,
        None => match longname.first() {
            Some(b'd') => Kind::Dir,
            Some(b'l') => Kind::Symlink(String::new()),
            _ => Kind::File,
        },
    }
}

fn apply_attrs(e: &mut Entry, a: &Attrs) {
    e.size = if e.kind == Kind::File { a.size } else { None };
    e.mtime = a.mtime;
    e.prec = 0;
    e.mode = a.perm.map(|p| p & 0o7777);
}

#[derive(Debug, Clone)]
pub struct SshCfg {
    program: String,
    host: String,
    port: Option<u16>,
    user: Option<String>,
    pass: Option<String>,
    opts: Vec<String>,
}

struct Pending {
    map: HashMap<u32, oneshot::Sender<Packet>>,
    dead: bool,
}

pub struct SftpConn {
    tx: mpsc::UnboundedSender<Bytes>,
    pending: Arc<Mutex<Pending>>,
    next_id: AtomicU32,
    load: AtomicUsize,
    max_read: u32,
    dead: Arc<AtomicBool>,
    _child: Mutex<Child>,
}

impl SftpConn {
    async fn spawn(cfg: &SshCfg, batch: bool) -> Result<SftpConn> {
        let mut cmd = Command::new(&cfg.program);
        cmd.args(["-x", "-a", "-oClearAllForwardings=yes", "-oServerAliveInterval=15"]);
        if let Some(p) = cfg.port {
            cmd.arg("-p").arg(p.to_string());
        }
        if let Some(u) = &cfg.user {
            cmd.arg("-l").arg(u);
        }
        for o in &cfg.opts {
            cmd.arg(format!("-o{o}"));
        }
        if let Some(pass) = &cfg.pass {
            // ssh asks us (re-invoked as SSH_ASKPASS) for the password: no tty needed.
            cmd.env("SSH_ASKPASS", std::env::current_exe()?)
                .env("SSH_ASKPASS_REQUIRE", "force")
                .env("RORRIM_ASKPASS", "1")
                .env("RORRIM_ASKPASS_SECRET", pass)
                .env("DISPLAY", std::env::var("DISPLAY").unwrap_or_else(|_| ":0".into()));
            cmd.arg("-oNumberOfPasswordPrompts=1");
        } else if batch {
            cmd.arg("-oBatchMode=yes");
        }
        cmd.arg("-s").arg("--").arg(&cfg.host).arg("sftp");
        cmd.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true);
        let mut child = cmd.spawn().with_context(|| format!("cannot run `{}'", cfg.program))?;
        let stderr = SshStderr::start(child.stderr.take().unwrap());
        let stdin = child.stdin.take().unwrap();
        let rd = BufReader::with_capacity(1 << 20, child.stdout.take().unwrap());
        match Self::handshake(cfg, child, stdin, rd).await {
            Ok(conn) => {
                stderr.connected();
                Ok(conn)
            }
            Err(e) => Err(stderr.explain(e).await),
        }
    }

    async fn handshake(cfg: &SshCfg, child: Child, mut stdin: ChildStdin, mut rd: BufReader<ChildStdout>) -> Result<SftpConn> {

        stdin.write_all(&[0, 0, 0, 5, FXP_INIT, 0, 0, 0, 3]).await?;
        stdin.flush().await?;
        let len = rd.read_u32().await.map_err(|_| anyhow!("ssh connection to {} failed", cfg.host))? as usize;
        if !(5..=1 << 18).contains(&len) {
            bail!("sftp: unexpected greeting from {} (does the remote shell print text on login?)", cfg.host);
        }
        let mut body = vec![0u8; len];
        rd.read_exact(&mut body).await?;
        let mut b = Bytes::from(body);
        if b.get_u8() != FXP_VERSION {
            bail!("sftp: protocol error in greeting");
        }
        get_u32(&mut b)?;
        let mut has_limits = false;
        while b.has_remaining() {
            let name = get_str(&mut b)?;
            get_str(&mut b)?;
            has_limits |= &name[..] == b"limits@openssh.com";
        }

        let pending = Arc::new(Mutex::new(Pending { map: HashMap::new(), dead: false }));
        let dead = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(reader(rd, pending.clone(), dead.clone()));
        tokio::spawn(writer(stdin, rx));
        let mut conn = SftpConn {
            tx,
            pending,
            next_id: AtomicU32::new(1),
            load: AtomicUsize::new(0),
            max_read: 64 * 1024,
            dead,
            _child: Mutex::new(child),
        };
        if has_limits {
            let mut p = conn.req(FXP_EXTENDED, |b| put_str(b, b"limits@openssh.com")).await?;
            if p.typ == FXP_EXTENDED_REPLY {
                let _max_packet = get_u64(&mut p.body)?;
                let max_read = get_u64(&mut p.body)?;
                if max_read > 0 {
                    conn.max_read = max_read.clamp(32 * 1024, 4 << 20) as u32;
                }
            }
        }
        Ok(conn)
    }

    fn is_dead(&self) -> bool {
        self.dead.load(Acquire)
    }

    fn send(&self, typ: u8, body: impl FnOnce(&mut BytesMut)) -> Result<oneshot::Receiver<Packet>> {
        let id = self.next_id.fetch_add(1, Relaxed);
        let (otx, orx) = oneshot::channel();
        {
            let mut p = self.pending.lock().unwrap();
            if p.dead {
                bail!("sftp connection closed");
            }
            p.map.insert(id, otx);
        }
        let mut b = BytesMut::with_capacity(64);
        b.put_u32(0);
        b.put_u8(typ);
        b.put_u32(id);
        body(&mut b);
        let len = (b.len() - 4) as u32;
        b[..4].copy_from_slice(&len.to_be_bytes());
        self.tx.send(b.freeze()).map_err(|_| anyhow!("sftp connection closed"))?;
        Ok(orx)
    }

    async fn req(&self, typ: u8, body: impl FnOnce(&mut BytesMut)) -> Result<Packet> {
        recv(self.send(typ, body)?).await
    }

    fn close(&self, handle: &Bytes) {
        let _ = self.send(FXP_CLOSE, |b| put_str(b, handle));
    }

    fn send_read(&self, h: &Bytes, off: u64, len: u32) -> Result<oneshot::Receiver<Packet>> {
        self.send(FXP_READ, |b| {
            put_str(b, h);
            b.put_u64(off);
            b.put_u32(len);
        })
    }

    async fn list(&self, path: &str, deref: bool) -> Result<Vec<Entry>> {
        let mut p = self.req(FXP_OPENDIR, |b| put_str(b, path.as_bytes())).await?;
        let handle = match p.typ {
            FXP_HANDLE => get_str(&mut p.body)?,
            FXP_STATUS => return Err(status_err(p.body, path)),
            t => bail!("sftp: unexpected reply {t} to OPENDIR"),
        };
        let mut out = Vec::new();
        let mut q = VecDeque::new();
        let mut eof = false;
        let mut result = Ok(());
        for _ in 0..READDIR_WINDOW {
            q.push_back(self.send(FXP_READDIR, |b| put_str(b, &handle))?);
        }
        while let Some(rx) = q.pop_front() {
            let mut p = recv(rx).await?;
            match p.typ {
                FXP_NAME => {
                    for _ in 0..get_u32(&mut p.body)? {
                        let name = get_str(&mut p.body)?;
                        let long = get_str(&mut p.body)?;
                        let a = get_attrs(&mut p.body)?;
                        if &name[..] == b"." || &name[..] == b".." {
                            continue;
                        }
                        let mut e = Entry::new(String::from_utf8_lossy(&name).into_owned(), kind_of(a.perm, &long));
                        apply_attrs(&mut e, &a);
                        out.push(e);
                    }
                    if !eof {
                        q.push_back(self.send(FXP_READDIR, |b| put_str(b, &handle))?);
                    }
                }
                FXP_STATUS => {
                    if status_code(&p.body) != FX_EOF && result.is_ok() {
                        result = Err(status_err(p.body, path));
                    }
                    eof = true;
                }
                t => bail!("sftp: unexpected reply {t} to READDIR"),
            }
        }
        self.close(&handle);
        result?;

        // Symlinks: read their targets (or follow them with -L), all in parallel.
        let links: Vec<usize> = (0..out.len()).filter(|&i| matches!(out[i].kind, Kind::Symlink(_))).collect();
        let futs = links.iter().map(|&i| {
            let full = if path == "." { out[i].name.clone() } else { format!("{}/{}", path.trim_end_matches('/'), out[i].name) };
            async move { (i, self.resolve_link(&full, deref).await) }
        });
        for (i, r) in join_all(futs).await {
            match r {
                Ok(Resolved::Target(t)) => out[i].kind = Kind::Symlink(t),
                Ok(Resolved::Followed(kind, a)) => {
                    out[i].kind = kind;
                    apply_attrs(&mut out[i], &a);
                }
                Err(_) => out[i].kind = Kind::Other,
            }
        }
        Ok(out)
    }

    async fn resolve_link(&self, full: &str, deref: bool) -> Result<Resolved> {
        if deref {
            let mut p = self.req(FXP_STAT, |b| put_str(b, full.as_bytes())).await?;
            if p.typ == FXP_ATTRS {
                let a = get_attrs(&mut p.body)?;
                let kind = kind_of(a.perm, b"-");
                if kind == Kind::Dir || kind == Kind::File {
                    return Ok(Resolved::Followed(kind, a));
                }
            }
        }
        let mut p = self.req(FXP_READLINK, |b| put_str(b, full.as_bytes())).await?;
        match p.typ {
            FXP_NAME if get_u32(&mut p.body)? >= 1 => {
                Ok(Resolved::Target(String::from_utf8_lossy(&get_str(&mut p.body)?).into_owned()))
            }
            FXP_STATUS => Err(status_err(p.body, full)),
            t => bail!("sftp: unexpected reply {t} to READLINK"),
        }
    }

    async fn read_file(&self, path: &str, sink: &mut Sink, should_yield: &(dyn Fn() -> bool + Sync)) -> Result<ReadEnd> {
        let mut p = self
            .req(FXP_OPEN, |b| {
                put_str(b, path.as_bytes());
                b.put_u32(1); // SSH_FXF_READ
                b.put_u32(0); // no attrs
            })
            .await?;
        let handle = match p.typ {
            FXP_HANDLE => get_str(&mut p.body)?,
            FXP_STATUS => return Err(status_err(p.body, path)),
            t => bail!("sftp: unexpected reply {t} to OPEN"),
        };
        let r = self.read_handle(&handle, path, sink, should_yield).await;
        self.close(&handle);
        r
    }

    async fn read_handle(&self, h: &Bytes, path: &str, sink: &mut Sink, should_yield: &(dyn Fn() -> bool + Sync)) -> Result<ReadEnd> {
        let max = self.max_read as u64;
        let mut q: VecDeque<(u64, u32, oneshot::Receiver<Packet>)> = VecDeque::with_capacity(READ_WINDOW + 1);
        let mut next = sink.pos();
        let mut since_check = 0u64;
        let mut yielding = false;
        loop {
            let end = sink.end();
            while !yielding && q.len() < READ_WINDOW && next < end {
                let len = (end - next).min(max) as u32;
                q.push_back((next, len, self.send_read(h, next, len)?));
                next += len as u64;
            }
            let Some((off, len, rx)) = q.pop_front() else {
                return Ok(if yielding && sink.pos() < sink.end() { ReadEnd::Yield } else { ReadEnd::Done });
            };
            let mut p = recv(rx).await?;
            match p.typ {
                FXP_DATA => {
                    let data = get_str(&mut p.body)?;
                    if off != sink.pos() {
                        bail!("sftp: out-of-order data for {path}");
                    }
                    let got = data.len() as u64;
                    if got == 0 || !sink.write(&data).await? {
                        return Ok(ReadEnd::Done);
                    }
                    since_check += got;
                    if since_check >= REBALANCE_EVERY {
                        since_check = 0;
                        // Drain what is in flight, then continue elsewhere.
                        yielding |= should_yield();
                    }
                    if got < len as u64 {
                        // Short read: fetch the rest of this request before anything queued after it.
                        let (roff, rlen) = (off + got, len - got as u32);
                        q.push_front((roff, rlen, self.send_read(h, roff, rlen)?));
                    }
                }
                FXP_STATUS if status_code(&p.body) == FX_EOF => return Ok(ReadEnd::Done),
                FXP_STATUS => return Err(status_err(p.body, path)),
                t => bail!("sftp: unexpected reply {t} to READ"),
            }
        }
    }
}

/// ssh's own messages. Held back during the handshake, where they explain a
/// failure; afterwards passed to the console, so they never scribble over the
/// live view.
struct SshStderr {
    state: Arc<Mutex<(bool, Vec<String>)>>,
    task: tokio::task::JoinHandle<()>,
}

impl SshStderr {
    fn start(err: ChildStderr) -> SshStderr {
        let state = Arc::new(Mutex::new((false, Vec::new())));
        let st = state.clone();
        let task = tokio::spawn(async move {
            let mut lines = BufReader::new(err).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = line.trim_end().to_string();
                if line.is_empty() {
                    continue;
                }
                let mut g = st.lock().unwrap();
                if g.0 {
                    drop(g);
                    say(&line);
                } else {
                    g.1.push(line);
                }
            }
        });
        SshStderr { state, task }
    }

    fn connected(&self) {
        let held = {
            let mut g = self.state.lock().unwrap();
            g.0 = true;
            std::mem::take(&mut g.1)
        };
        for line in held {
            say(&line);
        }
    }

    async fn explain(self, e: anyhow::Error) -> anyhow::Error {
        // ssh prints why it gave up, then exits: let it finish.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.task).await;
        let lines = std::mem::take(&mut self.state.lock().unwrap().1);
        if lines.is_empty() { e } else { anyhow!("{e:#}: {}", lines.join("; ")) }
    }
}

fn say(line: &str) {
    match Console::global() {
        Some(c) => c.emit(Ev::Warn, 0, format!("ssh: {line}")),
        None => eprintln!("{line}"),
    }
}

enum Resolved {
    Target(String),
    Followed(Kind, Attrs),
}

async fn recv(rx: oneshot::Receiver<Packet>) -> Result<Packet> {
    rx.await.map_err(|_| anyhow!("sftp connection closed"))
}

async fn reader(mut rd: BufReader<ChildStdout>, pending: Arc<Mutex<Pending>>, dead: Arc<AtomicBool>) {
    loop {
        let Ok(len) = rd.read_u32().await else { break };
        let len = len as usize;
        if !(5..=1 << 24).contains(&len) {
            break;
        }
        let mut buf = BytesMut::with_capacity(len);
        let mut lim = (&mut rd).take(len as u64);
        let mut ok = true;
        while buf.len() < len {
            match lim.read_buf(&mut buf).await {
                Ok(0) | Err(_) => {
                    ok = false;
                    break;
                }
                Ok(_) => {}
            }
        }
        if !ok {
            break;
        }
        let mut b = buf.freeze();
        let typ = b.get_u8();
        let id = b.get_u32();
        let tx = pending.lock().unwrap().map.remove(&id);
        if let Some(tx) = tx {
            let _ = tx.send(Packet { typ, body: b });
        }
    }
    let mut p = pending.lock().unwrap();
    p.dead = true;
    dead.store(true, Release);
    p.map.clear();
}

async fn writer(stdin: ChildStdin, mut rx: mpsc::UnboundedReceiver<Bytes>) {
    let mut w = BufWriter::with_capacity(1 << 16, stdin);
    while let Some(b) = rx.recv().await {
        if w.write_all(&b).await.is_err() {
            return;
        }
        while let Ok(b) = rx.try_recv() {
            if w.write_all(&b).await.is_err() {
                return;
            }
        }
        if w.flush().await.is_err() {
            return;
        }
    }
}

struct LoadGuard(Arc<SftpConn>);

impl Drop for LoadGuard {
    fn drop(&mut self) {
        self.0.load.fetch_sub(1, Relaxed);
    }
}

pub struct SftpBackend {
    cfg: Arc<SshCfg>,
    root: String,
    conns: Arc<Mutex<Vec<Arc<SftpConn>>>>,
    max_conns: Arc<AtomicUsize>,
    spawning: Arc<AtomicUsize>,
    deref: bool,
    verbose: u8,
}

impl SftpBackend {
    pub async fn connect(loc: &Location, o: &BackendOpts) -> Result<SftpBackend> {
        let cfg = SshCfg {
            program: o.ssh_program.clone(),
            host: loc.host.clone(),
            port: loc.port,
            user: loc.user.clone(),
            pass: loc.pass.clone(),
            opts: o.ssh_opts.clone(),
        };
        let first = SftpConn::spawn(&cfg, false).await?;
        let max = o.connections.unwrap_or(8).max(1);
        Ok(SftpBackend {
            cfg: Arc::new(cfg),
            root: loc.path.clone(),
            conns: Arc::new(Mutex::new(vec![Arc::new(first)])),
            max_conns: Arc::new(AtomicUsize::new(max)),
            spawning: Arc::new(AtomicUsize::new(0)),
            deref: o.dereference,
            verbose: o.verbose,
        })
    }

    pub fn describe(&self) -> String {
        let c = self.conns.lock().unwrap();
        let mr = c.first().map(|c| c.max_read).unwrap_or(0);
        format!("sftp://{} (up to {} ssh connections, {} KiB reads)", self.cfg.host, self.max_conns.load(Relaxed), mr / 1024)
    }

    fn path(&self, rel: &str) -> String {
        match (self.root.is_empty(), rel.is_empty()) {
            (true, true) => ".".into(),
            (true, false) => rel.into(),
            (false, true) => self.root.clone(),
            (false, false) if self.root.ends_with('/') => format!("{}{rel}", self.root),
            (false, false) => format!("{}/{rel}", self.root),
        }
    }

    /// Least-loaded live connection; opens more in the background while all are busy.
    async fn pick(&self) -> Result<LoadGuard> {
        loop {
            let (best, need_more) = {
                let mut c = self.conns.lock().unwrap();
                c.retain(|x| !x.is_dead());
                let best = c.iter().min_by_key(|x| x.load.load(Relaxed)).cloned();
                let busy = best.as_ref().is_none_or(|b| b.load.load(Relaxed) > 0);
                let grow = busy && c.len() + self.spawning.load(Relaxed) < self.max_conns.load(Relaxed);
                (best, grow)
            };
            if need_more {
                self.grow(best.is_none());
            }
            if let Some(b) = best {
                b.load.fetch_add(1, Relaxed);
                return Ok(LoadGuard(b));
            }
            // No live connection: open one right here.
            if self.spawning.load(Relaxed) == 0 {
                let c = Arc::new(SftpConn::spawn(&self.cfg, true).await?);
                self.conns.lock().unwrap().push(c);
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
    }

    fn grow(&self, urgent: bool) {
        if urgent {
            return;
        }
        self.spawning.fetch_add(1, Relaxed);
        let (cfg, conns, spawning, max, verbose) =
            (self.cfg.clone(), self.conns.clone(), self.spawning.clone(), self.max_conns.clone(), self.verbose);
        tokio::spawn(async move {
            match SftpConn::spawn(&cfg, true).await {
                Ok(c) => conns.lock().unwrap().push(Arc::new(c)),
                Err(e) => {
                    // Stop growing: keep what we have.
                    let have = conns.lock().unwrap().len().max(1);
                    max.store(have, Relaxed);
                    if verbose > 0
                        && let Some(c) = Console::global() {
                            c.emit(Ev::Warn, 1, format!("extra ssh connection failed ({e:#}); continuing with {have}"));
                        }
                }
            }
            spawning.fetch_sub(1, Relaxed);
        });
    }

    pub async fn list(&self, rel: &str) -> Result<Vec<Entry>> {
        let c = self.pick().await?;
        c.0.list(&self.path(rel), self.deref).await
    }

    pub async fn read_range(&self, rel: &str, sink: &mut Sink) -> Result<()> {
        let path = self.path(rel);
        loop {
            let c = self.pick().await?;
            let cur = c.0.clone();
            let better_elsewhere = || self.better_than(&cur);
            if c.0.read_file(&path, sink, &better_elsewhere).await? == ReadEnd::Done {
                return Ok(());
            }
        }
    }

    /// Another live connection carries at least two streams fewer than `cur`.
    fn better_than(&self, cur: &Arc<SftpConn>) -> bool {
        let mine = cur.load.load(Relaxed);
        let conns = self.conns.lock().unwrap();
        conns.iter().any(|x| !Arc::ptr_eq(x, cur) && !x.is_dead() && x.load.load(Relaxed) + 1 < mine)
    }
}

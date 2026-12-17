//! Sources a mirror can read from. The engine speaks in paths relative to the
//! mirror root ("" is the root itself); each backend maps them to its own world.

pub mod ftp;
pub mod http;
pub mod local;
pub mod sftp;

use std::fmt;

use anyhow::Result;

use crate::entry::Entry;
use crate::location::{Location, Scheme};
use crate::sink::Sink;

/// Errors that retrying will not fix (missing file, permission denied, ...).
#[derive(Debug)]
pub struct Permanent(pub String);

impl fmt::Display for Permanent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Permanent {}

pub fn permanent(msg: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(Permanent(msg.into()))
}

pub fn is_permanent(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Permanent>())
}

/// The server asked to slow down (HTTP 429 or 503). Retried without using
/// up --retries: the backend holds requests back as long as it was asked.
#[derive(Debug)]
pub struct Throttled(pub String);

impl fmt::Display for Throttled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Throttled {}

pub fn is_throttled(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Throttled>())
}

#[derive(Debug, Clone)]
pub struct BackendOpts {
    pub parallel: usize,
    pub connections: Option<usize>,
    pub insecure: bool,
    pub dereference: bool,
    pub timeout: std::time::Duration,
    pub ssh_program: String,
    pub ssh_opts: Vec<String>,
    pub verbose: u8,
}

pub enum Backend {
    Local(local::LocalBackend),
    Sftp(sftp::SftpBackend),
    Ftp(ftp::FtpBackend),
    Http(http::HttpBackend),
}

impl Backend {
    /// Connects (and authenticates) once, so bad credentials fail fast.
    pub async fn connect(loc: &Location, o: &BackendOpts) -> Result<Backend> {
        Ok(match loc.scheme {
            Scheme::Local => Backend::Local(local::LocalBackend::new(loc, o)?),
            Scheme::Sftp => Backend::Sftp(sftp::SftpBackend::connect(loc, o).await?),
            Scheme::Ftp | Scheme::Ftpes | Scheme::Ftps => Backend::Ftp(ftp::FtpBackend::connect(loc, o).await?),
            Scheme::Http => Backend::Http(http::HttpBackend::new(loc, o)?),
        })
    }

    pub async fn list(&self, rel: &str) -> Result<Vec<Entry>> {
        match self {
            Backend::Local(b) => b.list(rel).await,
            Backend::Sftp(b) => b.list(rel).await,
            Backend::Ftp(b) => b.list(rel).await,
            Backend::Http(b) => b.list(rel).await,
        }
    }

    /// Reads `[sink.pos(), sink.end())` of `rel` into the sink. Returns `Ok` at
    /// EOF or once the sink is full; the caller checks how far it got.
    /// `want_mtime`: the listing time was imprecise, report the exact one if cheap.
    pub async fn read_range(&self, rel: &str, size: Option<u64>, want_mtime: bool, sink: &mut Sink) -> Result<Option<i64>> {
        match self {
            Backend::Local(b) => b.read_range(rel, sink).await.map(|_| None),
            Backend::Sftp(b) => b.read_range(rel, sink).await.map(|_| None),
            Backend::Ftp(b) => b.read_range(rel, size, want_mtime, sink).await,
            Backend::Http(b) => b.read_range(rel, size, want_mtime, sink).await,
        }
    }

    /// Whether a file can be fetched in several byte ranges at once.
    pub fn supports_ranges(&self) -> bool {
        match self {
            Backend::Local(_) | Backend::Sftp(_) => true,
            Backend::Ftp(b) => b.supports_ranges(),
            Backend::Http(b) => b.supports_ranges(),
        }
    }

    /// Whether a read may be dropped half way without harming what it ran
    /// on: an HTTP response just closes its connection, but an FTP data
    /// transfer or SFTP handle would leave its session out of step.
    pub fn can_abandon(&self) -> bool {
        matches!(self, Backend::Http(_))
    }

    /// Requests sent at once, when limited because the server refused some.
    pub fn request_cap(&self) -> Option<usize> {
        match self {
            Backend::Http(b) => b.request_cap(),
            _ => None,
        }
    }

    pub fn set_request_cap(&self, cap: Option<usize>) {
        if let Backend::Http(b) = self {
            b.set_request_cap(cap);
        }
    }

    /// How many times the server started refusing requests (HTTP 429/503).
    pub fn throttle_events(&self) -> u64 {
        match self {
            Backend::Http(b) => b.throttle_events(),
            _ => 0,
        }
    }

    /// Requests the server refused (HTTP 429/503), counting each one.
    pub fn refusals(&self) -> u64 {
        match self {
            Backend::Http(b) => b.refusals(),
            _ => 0,
        }
    }

    /// The most requests the server answered at once since the last call.
    pub fn take_serving_peak(&self) -> usize {
        match self {
            Backend::Http(b) => b.take_serving_peak(),
            _ => 0,
        }
    }

    /// How long requests have run freely since the server last held them
    /// back (zero while it does); None if it never did.
    pub fn calm(&self) -> Option<std::time::Duration> {
        match self {
            Backend::Http(b) => b.calm(),
            _ => None,
        }
    }

    /// Rough seconds lost when a range is split off (new request, connection,
    /// TCP slow start, ABOR...). Splitting only pays when the victim still has
    /// several times this left to run.
    pub fn split_cost(&self) -> f64 {
        match self {
            Backend::Local(_) => 0.0,
            Backend::Sftp(_) => 0.05,
            Backend::Http(_) => 0.2,
            Backend::Ftp(_) => 0.5,
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Backend::Local(b) => format!("local {}", b.root.display()),
            Backend::Sftp(b) => b.describe(),
            Backend::Ftp(b) => b.describe(),
            Backend::Http(b) => b.describe(),
        }
    }
}

pub fn join_rel(base: &str, name: &str) -> String {
    if base.is_empty() { name.to_string() } else { format!("{base}/{name}") }
}

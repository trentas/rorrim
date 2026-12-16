//! Local filesystem: used for local→local mirrors and to list the target side.

use std::fs;
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};

use super::{BackendOpts, permanent};
use crate::entry::{Entry, Kind};
use crate::location::Location;
use crate::sink::{Sink, UNKNOWN_END};

pub struct LocalBackend {
    pub root: PathBuf,
    deref: bool,
}

impl LocalBackend {
    pub fn new(loc: &Location, o: &BackendOpts) -> Result<LocalBackend> {
        let root = PathBuf::from(if loc.path.is_empty() { "." } else { &loc.path });
        let md = fs::metadata(&root).with_context(|| format!("{}", root.display()))?;
        if !md.is_dir() {
            anyhow::bail!("{} is not a directory", root.display());
        }
        Ok(LocalBackend { root, deref: o.dereference })
    }

    fn path(&self, rel: &str) -> PathBuf {
        if rel.is_empty() { self.root.clone() } else { self.root.join(rel) }
    }

    pub async fn list(&self, rel: &str) -> Result<Vec<Entry>> {
        let p = self.path(rel);
        let deref = self.deref;
        tokio::task::spawn_blocking(move || list_dir(&p, deref)).await?.map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound || e.kind() == io::ErrorKind::PermissionDenied {
                permanent(e.to_string())
            } else {
                e.into()
            }
        })
    }

    pub async fn read_range(&self, rel: &str, sink: &mut Sink) -> Result<()> {
        let p = self.path(rel);
        let f = Arc::new(tokio::task::spawn_blocking(move || fs::File::open(p)).await?.map_err(|e| permanent(e.to_string()))?);
        let mut buf = vec![0u8; 1 << 20];
        loop {
            let end = sink.end();
            let pos = sink.pos();
            if pos >= end {
                return Ok(());
            }
            let want = if end == UNKNOWN_END { buf.len() } else { (end - pos).min(buf.len() as u64) as usize };
            let f2 = f.clone();
            let (b, n) = tokio::task::spawn_blocking(move || {
                let mut b = buf;
                let r = f2.read_at(&mut b[..want], pos);
                (b, r)
            })
            .await?;
            buf = b;
            let n = n?;
            if n == 0 || !sink.write(&buf[..n]).await? {
                return Ok(());
            }
        }
    }
}

fn entry_from(name: String, md: &fs::Metadata, path: &Path) -> Entry {
    let ft = md.file_type();
    let kind = if ft.is_dir() {
        Kind::Dir
    } else if ft.is_file() {
        Kind::File
    } else if ft.is_symlink() {
        Kind::Symlink(fs::read_link(path).map(|t| t.to_string_lossy().into_owned()).unwrap_or_default())
    } else {
        Kind::Other
    };
    Entry {
        name,
        size: (kind == Kind::File).then_some(md.len()),
        mtime: Some(md.mtime()),
        prec: 0,
        mode: Some(md.mode() & 0o7777),
        kind,
    }
}

/// Lists a local directory without following symlinks (unless `deref`).
/// A missing directory lists as empty.
pub fn list_dir(dir: &Path, deref: bool) -> io::Result<Vec<Entry>> {
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for de in rd {
        let de = de?;
        let Ok(name) = de.file_name().into_string() else { continue };
        let path = de.path();
        let md = match if deref { fs::metadata(&path).or_else(|_| fs::symlink_metadata(&path)) } else { fs::symlink_metadata(&path) } {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        out.push(entry_from(name, &md, &path));
    }
    Ok(out)
}

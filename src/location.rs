//! Parsing of the source argument and the target-directory rules (lftp's, plus
//! wget's host directory instead of the current one).

use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};
use percent_encoding::percent_decode_str;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    Local,
    Sftp,
    /// Plain FTP.
    Ftp,
    /// FTP with explicit TLS (AUTH TLS), FileZilla's `ftpes://`.
    Ftpes,
    /// FTP with implicit TLS (port 990), lftp's `ftps://`.
    Ftps,
    Http,
}

#[derive(Debug, Clone)]
pub struct Location {
    pub scheme: Scheme,
    pub host: String,
    pub port: Option<u16>,
    pub user: Option<String>,
    pub pass: Option<String>,
    /// Decoded remote path. Empty means "login/home directory". Absolute paths
    /// start with `/`; `sftp://host/~/x` gives the home-relative `x`.
    pub path: String,
    /// For http(s): the directory URL (always ends with `/`).
    pub url: Option<Url>,
}

fn decode(s: &str) -> String {
    percent_decode_str(s).decode_utf8_lossy().into_owned()
}

pub fn parse_source(arg: &str) -> Result<Location> {
    let is_url = arg.contains("://");
    if !is_url {
        return Ok(Location {
            scheme: Scheme::Local,
            host: String::new(),
            port: None,
            user: None,
            pass: None,
            path: arg.to_string(),
            url: None,
        });
    }
    let url = Url::parse(arg).with_context(|| format!("invalid URL `{arg}'"))?;
    let scheme = match url.scheme() {
        "sftp" | "ssh" => Scheme::Sftp,
        "ftp" => Scheme::Ftp,
        "ftpes" => Scheme::Ftpes,
        "ftps" => Scheme::Ftps,
        "http" | "https" => Scheme::Http,
        "file" => Scheme::Local,
        s => bail!("unsupported scheme `{s}' (use sftp, ftp, ftpes, ftps, http, https or file)"),
    };
    let user = (!url.username().is_empty()).then(|| decode(url.username()));
    let pass = url.password().map(decode);
    let raw_path = decode(url.path());
    if scheme == Scheme::Local {
        return Ok(Location { scheme, host: String::new(), port: None, user, pass, path: raw_path, url: None });
    }
    let host = url.host_str().context("URL has no host")?.trim_matches(['[', ']']).to_string();
    let mut dir_url = None;
    let path = if scheme == Scheme::Http {
        let mut u = url.clone();
        if !u.path().ends_with('/') {
            let p = format!("{}/", u.path());
            u.set_path(&p);
        }
        u.set_query(None);
        u.set_fragment(None);
        dir_url = Some(u);
        raw_path
    } else if raw_path.is_empty() || raw_path == "/" || raw_path == "/~" || raw_path == "/~/" {
        String::new()
    } else if let Some(rest) = raw_path.strip_prefix("/~/") {
        rest.trim_end_matches('/').to_string()
    } else if raw_path.len() > 1 {
        let p = raw_path.trim_end_matches('/');
        if p.is_empty() { "/".to_string() } else { p.to_string() }
    } else {
        raw_path
    };
    Ok(Location { scheme, host, port: url.port(), user, pass, path, url: dir_url })
}

/// Last path component, or "." when there is none (home, `/`, `.`, ...).
pub fn basename(path: &str) -> String {
    let t = path.trim_end_matches('/');
    let b = t.rsplit('/').next().unwrap_or("");
    match b {
        "" | "." | ".." | "~" => ".".to_string(),
        b => b.to_string(),
    }
}

/// lftp: "If the target directory is omitted, base name of the source directory
/// is used. [...] If the target directory ends with a slash (except the root
/// directory) then base name of the source directory is appended."
///
/// Unlike lftp, a remote source is never poured into the current directory:
/// when these rules lead there, the target is wget's `host/path` below it.
pub fn resolve_target(src: &Location, target: Option<&str>) -> PathBuf {
    let base = basename(&src.path);
    let t = match target {
        None => PathBuf::from(base),
        Some(t) if t.len() > 1 && t.ends_with('/') && base != "." => PathBuf::from(t).join(base),
        Some(t) => PathBuf::from(t),
    };
    if t.components().all(|c| c == Component::CurDir) { host_dir(src).unwrap_or(t) } else { t }
}

/// The directory `wget -m` saves to: `host[:port]/path`, the port only when it
/// is not the scheme's default. The remote path is kept so that mirrors of two
/// directories of a host do not mix (`-e` would delete one another's files).
/// `None` for local sources.
pub fn host_dir(src: &Location) -> Option<PathBuf> {
    let default_port = match src.scheme {
        Scheme::Local => return None,
        Scheme::Sftp => Some(22),
        Scheme::Ftp | Scheme::Ftpes => Some(21),
        Scheme::Ftps => Some(990),
        // The URL parser has already dropped 80 and 443.
        Scheme::Http => None,
    };
    let host = match src.port {
        Some(p) if Some(p) != default_port => format!("{}:{p}", src.host),
        _ => src.host.clone(),
    };
    // An encoded `..%2F` survives URL parsing: keep only plain names, so the
    // result stays below the current directory.
    let plain = |c: &Component| matches!(c, Component::Normal(_));
    Some(Path::new(&host).components().chain(Path::new(&src.path).components()).filter(plain).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sftp_paths() {
        let l = parse_source("sftp://bob:p%40ss@seedbox.example:2222/home/bob/dl/").unwrap();
        assert_eq!(l.scheme, Scheme::Sftp);
        assert_eq!(l.user.as_deref(), Some("bob"));
        assert_eq!(l.pass.as_deref(), Some("p@ss"));
        assert_eq!(l.port, Some(2222));
        assert_eq!(l.path, "/home/bob/dl");
        assert_eq!(parse_source("sftp://h").unwrap().path, "");
        assert_eq!(parse_source("sftp://h/~/dl").unwrap().path, "dl");
        assert_eq!(parse_source("ftp://h/a%20b").unwrap().path, "/a b");
    }

    #[test]
    fn http_dir_url() {
        let l = parse_source("https://mirror.example/pub/linux?x=1").unwrap();
        assert_eq!(l.url.unwrap().as_str(), "https://mirror.example/pub/linux/");
    }

    #[test]
    fn target_rules() {
        let l = |p: &str| parse_source(p).unwrap();
        // mirror -c .  → current directory
        assert_eq!(resolve_target(&l("."), None), PathBuf::from("."));
        assert_eq!(resolve_target(&l("sftp://h/a/b"), None), PathBuf::from("b"));
        assert_eq!(resolve_target(&l("sftp://h/a/b"), Some("dl/")), PathBuf::from("dl/b"));
        assert_eq!(resolve_target(&l("sftp://h/a/b"), Some("/")), PathBuf::from("/"));
    }

    #[test]
    fn current_directory_becomes_host_directory() {
        let t = |src: &str, target: Option<&str>| resolve_target(&parse_source(src).unwrap(), target);
        for (src, want) in [
            ("sftp://bob@seedbox.example/home/bob/done", "seedbox.example/home/bob/done"),
            ("sftp://h/~/dl/", "h/dl"),
            ("sftp://h", "h"),
            ("https://mirror.example/debian/pool/", "mirror.example/debian/pool"),
            ("ftp://h/a%20b", "h/a b"),
            // The port only when it is not the default one, as in wget.
            ("http://h:8080/x/", "h:8080/x"),
            ("https://h:443/x/", "h/x"),
            ("sftp://h:22/x", "h/x"),
            ("sftp://h:2222/x", "h:2222/x"),
            ("ftpes://h:21/x", "h/x"),
            ("ftps://h:990/x", "h/x"),
            // Never above the current directory.
            ("sftp://h/..%2F..%2Fetc", "h/etc"),
        ] {
            assert_eq!(t(src, Some(".")), PathBuf::from(want), "{src}");
        }
        // No target and no base name to use: that is the current directory too.
        assert_eq!(t("https://h/", None), PathBuf::from("h"));
        assert_eq!(t("sftp://h/", Some("./")), PathBuf::from("h"));
        // A directory that was named is used as it is.
        assert_eq!(t("https://h/a/", Some("dl")), PathBuf::from("dl"));
        assert_eq!(t("https://h/a/", Some("..")), PathBuf::from(".."));
        assert_eq!(t("https://h/a/", Some("/data")), PathBuf::from("/data"));
        // Local sources have no host.
        assert_eq!(t("/a/b", Some(".")), PathBuf::from("."));
        assert_eq!(t("file:///a/b", Some(".")), PathBuf::from("."));
    }
}

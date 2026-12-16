//! Parsing of the source argument and lftp's target-directory rules.

use std::path::PathBuf;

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
pub fn resolve_target(src: &Location, target: Option<&str>) -> PathBuf {
    let base = basename(&src.path);
    match target {
        None => PathBuf::from(base),
        Some(t) if t.len() > 1 && t.ends_with('/') && base != "." => PathBuf::from(t).join(base),
        Some(t) => PathBuf::from(t),
    }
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
        assert_eq!(resolve_target(&l("sftp://h/a/b"), Some(".")), PathBuf::from("."));
        assert_eq!(resolve_target(&l("sftp://h/a/b"), Some("dl/")), PathBuf::from("dl/b"));
        assert_eq!(resolve_target(&l("sftp://h"), None), PathBuf::from("."));
        assert_eq!(resolve_target(&l("sftp://h/a/b"), Some("/")), PathBuf::from("/"));
    }
}

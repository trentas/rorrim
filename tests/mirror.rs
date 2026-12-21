//! End-to-end tests through the real binary, local → local.

use std::fs::{self, File, FileTimes};
use std::os::unix::fs::{MetadataExt, symlink};
use std::path::Path;
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn data(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E3779B97F4A7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn set_mtime(p: &Path, secs: u64) {
    let t = UNIX_EPOCH + Duration::from_secs(secs);
    File::options().write(true).open(p).unwrap().set_times(FileTimes::new().set_modified(t).set_accessed(t)).unwrap();
}

fn rorrim(args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_rorrim")).args(args).output().unwrap();
    let s = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    (out.status.success(), s)
}

/// src tree: a.txt, empty, sub/b.bin (3 MiB), sub/deep/c.txt, big.bin (40 MiB), link -> a.txt
fn make_src(root: &Path) {
    fs::create_dir_all(root.join("sub/deep")).unwrap();
    fs::write(root.join("a.txt"), b"hello").unwrap();
    fs::write(root.join("empty"), b"").unwrap();
    fs::write(root.join("sub/b.bin"), data(3 << 20, 1)).unwrap();
    fs::write(root.join("sub/deep/c.txt"), b"deep").unwrap();
    fs::write(root.join("big.bin"), data(40 << 20, 2)).unwrap();
    symlink("a.txt", root.join("link")).unwrap();
    for (i, f) in ["a.txt", "empty", "sub/b.bin", "sub/deep/c.txt", "big.bin"].iter().enumerate() {
        set_mtime(&root.join(f), 1_700_000_000 + i as u64 * 1000);
    }
}

fn assert_same_tree(a: &Path, b: &Path) {
    for f in ["a.txt", "empty", "sub/b.bin", "sub/deep/c.txt", "big.bin"] {
        let (x, y) = (a.join(f), b.join(f));
        assert_eq!(fs::read(&x).unwrap(), fs::read(&y).unwrap(), "content of {f}");
        assert_eq!(fs::metadata(&x).unwrap().mtime(), fs::metadata(&y).unwrap().mtime(), "mtime of {f}");
    }
    assert_eq!(fs::read_link(b.join("link")).unwrap(), Path::new("a.txt"));
    assert!(!b.join("big.bin.lftp-pget-status").exists());
}

#[test]
fn full_mirror_then_noop() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    // Tiny min-chunk so the 40 MiB file gets split across workers.
    let (ok, out) = rorrim(&["-c", "--min-chunk", "1M", "-P", "8", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("New: 5 files, 1 symlink"), "{out}");
    assert_same_tree(&src, &dst);

    let (ok, out) = rorrim(&["-c", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("Transferred 0 B"), "{out}");
    assert!(!out.contains("New:") && !out.contains("Modified:"), "{out}");
}

#[test]
fn default_target_is_basename() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("src");
    make_src(&src);
    let work = t.path().join("work");
    fs::create_dir(&work).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_rorrim")).args(["-q", src.to_str().unwrap()]).current_dir(&work).output().unwrap();
    assert!(out.status.success());
    assert_same_tree(&src, &work.join("src"));
}

#[test]
fn current_directory_gets_a_host_directory() {
    let t = tempfile::tempdir().unwrap();
    let body = data(1000, 5);
    let (port, _) = throttling_http_server(vec![("f.bin".into(), body.clone())], 64);
    let url = format!("http://127.0.0.1:{port}/");
    let host = format!("127.0.0.1:{port}");
    for (i, args) in [vec!["-c", "-e", &url, "."], vec!["-c", "-e", &url]].into_iter().enumerate() {
        let work = t.path().join(i.to_string());
        fs::create_dir(&work).unwrap();
        fs::write(work.join("mine.txt"), b"keep").unwrap();
        for run in ["Transferred 1000 B", "Transferred 0 B"] {
            let out = Command::new(env!("CARGO_BIN_EXE_rorrim")).args(&args).current_dir(&work).output().unwrap();
            let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
            assert!(out.status.success() && stdout.contains(run), "{stdout}{stderr}");
            assert!(stderr.contains(&format!("mirroring into {host}")), "{stderr}");
        }
        assert_eq!(fs::read(work.join(&host).join("f.bin")).unwrap(), body);
        // Nothing else appeared in the current directory, and -e left it alone.
        let mut names: Vec<_> = fs::read_dir(&work).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        names.sort();
        assert_eq!(names, [host.as_str(), "mine.txt"]);
    }
}

#[test]
fn continue_partial_file() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    assert!(rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]).0);

    // Simulate an interrupted download: half the bytes, mtime = "now".
    let full = fs::read(src.join("sub/b.bin")).unwrap();
    fs::write(dst.join("sub/b.bin"), &full[..full.len() / 2]).unwrap();
    let (ok, out) = rorrim(&["-c", "--use-pget-n", "1", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("(1 continued)"), "{out}");
    assert!(out.contains("Transferred 1.5 MiB"), "{out}");
    assert_same_tree(&src, &dst);
}

#[test]
fn partial_without_continue_is_redownloaded() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    assert!(rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]).0);
    let full = fs::read(src.join("sub/b.bin")).unwrap();
    fs::write(dst.join("sub/b.bin"), &full[..1000]).unwrap();
    let (ok, out) = rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("Transferred 3.0 MiB"), "{out}");
    assert_same_tree(&src, &dst);
}

#[test]
fn changed_remote_is_not_spliced() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    assert!(rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]).0);
    // Local partial is older than the (changed) remote file: -c must not resume.
    fs::write(dst.join("sub/b.bin"), b"stale").unwrap();
    set_mtime(&dst.join("sub/b.bin"), 1_600_000_000);
    let (ok, out) = rorrim(&["-c", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(!out.contains("continued"), "{out}");
    assert_same_tree(&src, &dst);
}

#[test]
fn resume_from_pget_status_file() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    assert!(rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]).0);

    // An lftp-style interrupted pget: two holes, described by the status file.
    let big = dst.join("big.bin");
    let mut bytes = fs::read(&big).unwrap();
    let size = bytes.len();
    for b in &mut bytes[1_000_000..5_000_000] {
        *b = 0;
    }
    for b in &mut bytes[30_000_000..size] {
        *b = 0;
    }
    fs::write(&big, &bytes).unwrap();
    fs::write(
        dst.join("big.bin.lftp-pget-status"),
        format!("size={size}\n0.pos=1000000\n0.limit=5000000\n1.pos=30000000\n1.limit={size}\n"),
    )
    .unwrap();
    let (ok, out) = rorrim(&["-c", "--min-chunk", "1M", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("(1 continued)"), "{out}");
    let expect = 4_000_000 + (size - 30_000_000);
    assert!(out.contains(&format!("Transferred {}", human(expect as u64))), "{out}");
    assert_same_tree(&src, &dst);
}

fn human(n: u64) -> String {
    let mut v = n as f64;
    let mut i = 0;
    let u = ["B", "KiB", "MiB", "GiB"];
    while v >= 1024.0 && i < 3 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 { format!("{n} B") } else { format!("{v:.1} {}", u[i]) }
}

#[test]
fn delete_and_excludes() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    fs::write(src.join("skip.tmp"), b"x").unwrap();
    fs::create_dir_all(dst.join("old/dir")).unwrap();
    fs::write(dst.join("old/dir/f"), b"x").unwrap();
    fs::write(dst.join("stale.txt"), b"x").unwrap();
    fs::write(dst.join("keep.tmp"), b"x").unwrap();

    // Without -e nothing is deleted.
    let (ok, out) = rorrim(&["-X", "*.tmp", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(dst.join("stale.txt").exists() && dst.join("old").exists());
    assert!(!dst.join("skip.tmp").exists(), "excluded file was copied");

    // With -e extraneous files go, excluded ones stay.
    let (ok, out) = rorrim(&["-e", "-X", "*.tmp", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("Removed: 1 directory, 1 file"), "{out}");
    assert!(!dst.join("stale.txt").exists() && !dst.join("old").exists());
    assert!(dst.join("keep.tmp").exists());

    // --delete-excluded removes those too.
    let (ok, _) = rorrim(&["-e", "--delete-excluded", "-X", "*.tmp", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok);
    assert!(!dst.join("keep.tmp").exists());
    assert_same_tree(&src, &dst);
}

#[test]
fn include_only() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    let (ok, out) = rorrim(&["-I", "*.txt", "-I", "*/", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(dst.join("a.txt").exists() && dst.join("sub/deep/c.txt").exists());
    assert!(!dst.join("big.bin").exists() && !dst.join("sub/b.bin").exists());
}

#[test]
fn dry_run_changes_nothing() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    let (ok, out) = rorrim(&["-c", "--dry-run", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("get big.bin  (40.0 MiB, new)"), "{out}");
    assert!(out.contains("mkdir sub/deep"), "{out}");
    assert!(out.contains("ln -s a.txt link"), "{out}");
    assert!(!dst.exists());
}

#[test]
fn file_replaced_by_dir_and_back() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    fs::create_dir_all(&dst).unwrap();
    fs::write(dst.join("sub"), b"i am a file").unwrap(); // a file where the source has a dir
    fs::create_dir_all(dst.join("a.txt/x")).unwrap(); // a dir where the source has a file
    let (ok, out) = rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(dst.join("sub/b.bin").exists());
    assert!(dst.join("a.txt").is_dir(), "dir must survive without -e");
    let (ok, out) = rorrim(&["-e", src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert_same_tree(&src, &dst);
}

#[test]
fn permissions_follow_source() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    make_src(&src);
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(src.join("a.txt"), fs::Permissions::from_mode(0o640)).unwrap();
    assert!(rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]).0);
    assert_eq!(fs::metadata(dst.join("a.txt")).unwrap().mode() & 0o777, 0o640);
    // and are synced on later runs without re-downloading
    fs::set_permissions(src.join("a.txt"), fs::Permissions::from_mode(0o600)).unwrap();
    let (ok, out) = rorrim(&[src.to_str().unwrap(), dst.to_str().unwrap()]);
    assert!(ok && out.contains("Transferred 0 B"), "{out}");
    assert_eq!(fs::metadata(dst.join("a.txt")).unwrap().mode() & 0o777, 0o600);
    let _ = SystemTime::now();
}

/// A tiny HTTP/1.1 server for one file, `f.bin`. Its first GET of the file
/// sends 256 KiB and then goes silent for 30 s, like a stalled connection.
fn stalling_http_server(body: Vec<u8>) -> u16 {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (body, stalled) = (Arc::new(body), Arc::new(AtomicBool::new(false)));
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut conn) = conn else { continue };
            let (body, stalled) = (body.clone(), stalled.clone());
            std::thread::spawn(move || {
                let mut rd = BufReader::new(conn.try_clone().unwrap());
                let (mut line, mut range) = (String::new(), None);
                rd.read_line(&mut line).unwrap();
                let path = line.split(' ').nth(1).unwrap_or("/").to_string();
                loop {
                    let mut h = String::new();
                    if rd.read_line(&mut h).unwrap() <= 2 {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("range: bytes=") {
                        let (a, b) = v.trim().split_once('-').unwrap();
                        range = Some((a.parse::<usize>().unwrap(), b.parse::<usize>().ok()));
                    }
                }
                if path == "/" {
                    let page = format!("<html><body><pre><a href=\"f.bin\">f.bin</a>    14-Nov-2023 22:13    {}\n</pre></body></html>", body.len());
                    let _ = write!(conn, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{page}", page.len());
                    return;
                }
                let (a, b) = range.map_or((0, body.len() - 1), |(a, b)| (a, b.unwrap_or(body.len() - 1)));
                let _ = write!(
                    conn,
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {a}-{b}/{}\r\nLast-Modified: Tue, 14 Nov 2023 22:13:20 GMT\r\nConnection: close\r\n\r\n",
                    b - a + 1,
                    body.len()
                );
                if !stalled.swap(true, Ordering::SeqCst) {
                    let _ = conn.write_all(&body[a..(a + (256 << 10)).min(b + 1)]);
                    let _ = conn.flush();
                    std::thread::sleep(Duration::from_secs(30));
                    return;
                }
                let _ = conn.write_all(&body[a..=b]);
            });
        }
    });
    port
}

#[test]
fn http_stalled_range_is_taken_over() {
    let t = tempfile::tempdir().unwrap();
    let dst = t.path().join("dst");
    let body = data(8 << 20, 3);
    let port = stalling_http_server(body.clone());
    let started = std::time::Instant::now();
    let url = format!("http://127.0.0.1:{port}/");
    let (ok, out) = rorrim(&["-v", "-P", "2", &url, dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    assert!(out.contains("Taking over `f.bin'"), "{out}");
    assert!(started.elapsed() < Duration::from_secs(20), "waited out the stall: {:?}\n{out}", started.elapsed());
    assert_eq!(fs::read(dst.join("f.bin")).unwrap(), body);
    assert!(!dst.join("f.bin.lftp-pget-status").exists());
}

/// Serves `files` (name, body) and answers 429 to any request beyond `limit`
/// in flight. Returns the port and the counts of requests refused, and of the
/// most in flight at once.
fn throttling_http_server(files: Vec<(String, Vec<u8>)>, limit: usize) -> (u16, std::sync::Arc<[std::sync::atomic::AtomicUsize; 2]>) {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::{Arc, Mutex};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let files = Arc::new(files);
    let inflight = Arc::new(Mutex::new(0usize));
    let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let ret = counts.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut conn) = conn else { continue };
            let (files, inflight, counts) = (files.clone(), inflight.clone(), counts.clone());
            std::thread::spawn(move || {
                let mut rd = BufReader::new(conn.try_clone().unwrap());
                let (mut line, mut range) = (String::new(), None);
                rd.read_line(&mut line).unwrap();
                let path = line.split(' ').nth(1).unwrap_or("/").to_string();
                loop {
                    let mut h = String::new();
                    if rd.read_line(&mut h).unwrap() <= 2 {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("range: bytes=") {
                        let (a, b) = v.trim().split_once('-').unwrap();
                        range = Some((a.parse::<usize>().unwrap(), b.parse::<usize>().ok()));
                    }
                }
                {
                    let mut n = inflight.lock().unwrap();
                    if *n >= limit {
                        counts[0].fetch_add(1, SeqCst);
                        let _ = write!(conn, "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                        return;
                    }
                    *n += 1;
                    counts[1].fetch_max(*n, SeqCst);
                }
                if path == "/" {
                    let mut page = String::from("<html><body><pre>");
                    for (name, body) in files.iter() {
                        page += &format!("<a href=\"{name}\">{name}</a>    14-Nov-2023 22:13    {}\n", body.len());
                    }
                    page += "</pre></body></html>";
                    let _ = write!(conn, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{page}", page.len());
                } else if let Some((_, body)) = files.iter().find(|(n, _)| path[1..] == *n) {
                    let (a, b) = range.map_or((0, body.len() - 1), |(a, b)| (a, b.unwrap_or(body.len() - 1)));
                    let _ = write!(
                        conn,
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {a}-{b}/{}\r\nLast-Modified: Tue, 14 Nov 2023 22:13:20 GMT\r\nConnection: close\r\n\r\n",
                        b - a + 1,
                        body.len()
                    );
                    // Slow enough for requests to overlap.
                    for piece in body[a..=b].chunks(64 << 10) {
                        if conn.write_all(piece).is_err() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                } else {
                    let _ = write!(conn, "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                }
                let _ = conn.flush();
                *inflight.lock().unwrap() -= 1;
            });
        }
    });
    (port, ret)
}

#[test]
fn http_throttled_mirror_slows_down_and_completes() {
    let t = tempfile::tempdir().unwrap();
    let dst = t.path().join("dst");
    let mut files: Vec<(String, Vec<u8>)> = (0..24).map(|i| (format!("s{i:02}.bin"), data(200_000 + i * 1000, i as u64))).collect();
    files.push(("big.bin".into(), data(6 << 20, 99)));
    let (port, counts) = throttling_http_server(files.clone(), 3);
    let url = format!("http://127.0.0.1:{port}/");
    let (ok, out) = rorrim(&["-P", "8", &url, dst.to_str().unwrap()]);
    assert!(ok, "{out}");
    let refused = counts[0].load(std::sync::atomic::Ordering::SeqCst);
    assert!(refused > 0, "the server never refused: {out}");
    assert!(out.contains("the server is refusing requests"), "{out}");
    assert!(!out.contains("Too Many Requests"), "a refusal became an error: {out}");
    for (name, body) in &files {
        assert_eq!(&fs::read(dst.join(name)).unwrap(), body, "{name}");
        assert!(!dst.join(format!("{name}.lftp-pget-status")).exists());
    }
}

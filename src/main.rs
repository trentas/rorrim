mod backend;
mod compare;
mod engine;
mod entry;
mod filter;
mod location;
mod pget;
mod pool;
mod sink;
mod stats;
mod tls;
mod tui;

use std::io::IsTerminal;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{ArgAction, CommandFactory, FromArgMatches, Parser};

use backend::{Backend, BackendOpts};
use compare::CmpOpts;
use engine::{Engine, Opts};
use filter::{Filter, PatternSpec};
use location::Scheme;
use stats::{Console, Stats, human};

const EXAMPLES: &str = "\
Examples:
  rorrim -c sftp://user@seedbox/home/user/done .    into ./seedbox/home/user/done
  rorrim -c -P 16 ftpes://user:pass@host/pub/iso    into ./iso, explicit FTPS
  rorrim -c -e https://mirror.example/debian/pool/ dl/
  rorrim -c --dry-run sftp://host/data .            show what would happen
  rorrim -c -X '*.part' -x '^tmp/' sftp://host/x .  exclude by glob / regex

Without TARGET the base name of the source is used (like lftp). A remote source
is not mirrored straight into the current directory: `.`, or no TARGET and no
base name, means ./HOST/PATH (like wget). To fill the current directory itself,
name it: \"$PWD\". Paths in ftp:// and sftp:// URLs are absolute; use
sftp://host/~/dir for a home-relative one.";

/// Absurdly fast mirroring of a remote directory, compatible with lftp's `mirror`.
#[derive(Parser, Debug)]
#[command(name = "rorrim", version, after_help = EXAMPLES, max_term_width = 100)]
struct Cli {
    /// sftp://, ftp://, ftpes:// (explicit TLS), ftps:// (implicit TLS), http(s)://, file:// or a local path
    source: String,
    /// Local target directory; `.` means ./HOST/PATH [default: base name of SOURCE]
    target: Option<String>,

    /// Continue a mirror job: resume partial files (lftp -c)
    #[arg(short = 'c', long = "continue")]
    cont: bool,
    /// Delete local files that are not present at the source
    #[arg(short = 'e', long)]
    delete: bool,
    /// Also delete local files that are excluded by patterns
    #[arg(long)]
    delete_excluded: bool,
    /// Only download files newer than local ones (-c won't work)
    #[arg(short = 'n', long)]
    only_newer: bool,
    /// Only download files missing locally
    #[arg(long)]
    only_missing: bool,
    /// Only download files that already exist locally
    #[arg(long)]
    only_existing: bool,
    /// Ignore modification times when comparing
    #[arg(long)]
    ignore_time: bool,
    /// Ignore sizes when comparing
    #[arg(long)]
    ignore_size: bool,
    /// Download every file, even unchanged ones
    #[arg(long)]
    transfer_all: bool,
    /// Overwrite changed files in place instead of removing them first
    #[arg(long, overrides_with = "no_overwrite")]
    overwrite: bool,
    /// Remove changed files before downloading (default)
    #[arg(long)]
    no_overwrite: bool,

    /// Don't set file permissions
    #[arg(short = 'p', long)]
    no_perms: bool,
    /// Don't apply the umask to permissions
    #[arg(long)]
    no_umask: bool,
    /// Keep setuid/setgid bits
    #[arg(short = 's', long)]
    allow_suid: bool,
    /// Don't create symbolic links
    #[arg(long)]
    no_symlinks: bool,
    /// Download symbolic links as the files they point to (sftp, local)
    #[arg(short = 'L', long)]
    dereference: bool,
    /// Don't go into subdirectories
    #[arg(short = 'r', long)]
    no_recursion: bool,

    /// Include matching paths (regex); patterns apply in command-line order
    #[arg(short = 'i', long, value_name = "RX")]
    include: Vec<String>,
    /// Exclude matching paths (regex)
    #[arg(short = 'x', long, value_name = "RX")]
    exclude: Vec<String>,
    /// Include matching paths (glob; without `/` it matches the file name)
    #[arg(short = 'I', long, value_name = "GP")]
    include_glob: Vec<String>,
    /// Exclude matching paths (glob; `dir/` matches directories only)
    #[arg(short = 'X', long, value_name = "GP")]
    exclude_glob: Vec<String>,
    /// Don't apply lftp's default exclusion of `.in.*` and `.nfs*`
    #[arg(long)]
    no_default_exclude: bool,

    /// Concurrent transfer streams [default: 32 sftp/http, 16 ftp, 8 local]
    #[arg(short = 'P', long, value_name = "N")]
    parallel: Option<usize>,
    /// Max segments per file; 1 = never split, 0 = no limit
    #[arg(long = "use-pget-n", value_name = "N", default_value_t = 0)]
    pget_n: usize,
    /// Don't split off segments smaller than this
    #[arg(long, value_name = "SIZE", default_value = "1M")]
    min_chunk: String,
    /// Max connections to the server [default: 8 ssh sessions; parallel+1 for ftp]
    #[arg(long, value_name = "N")]
    connections: Option<usize>,
    /// Concurrent directory listings
    #[arg(long, value_name = "N")]
    scan_parallel: Option<usize>,

    /// Show what would be done, change nothing (lftp --dry-run/--just-print)
    #[arg(long = "dry-run", visible_alias = "just-print")]
    dry_run: bool,
    /// More output (-v files, -vv decisions, -vvv everything)
    #[arg(short = 'v', long, action = ArgAction::Count)]
    verbose: u8,
    /// No progress line
    #[arg(short = 'q', long)]
    quiet: bool,
    /// A one-line status instead of the full-screen live view
    #[arg(long)]
    no_tui: bool,
    /// Stop after N errors
    #[arg(long, value_name = "N", default_value_t = 0)]
    max_errors: u64,
    /// Retries per transfer/listing on transient errors
    #[arg(long, value_name = "N", default_value_t = 5)]
    retries: u32,
    /// Network timeout in seconds
    #[arg(long, value_name = "SECS", default_value_t = 60)]
    timeout: u64,

    /// Login as USER (lftp -u); the password may follow after a comma
    #[arg(short = 'u', long, value_name = "USER[,PASS]")]
    user: Option<String>,
    /// Accept invalid TLS certificates
    #[arg(short = 'k', long)]
    insecure: bool,
    /// Extra ssh option, e.g. -o Port=2222 -o Ciphers=aes128-gcm@openssh.com
    #[arg(short = 'o', long = "ssh-opt", value_name = "OPT")]
    ssh_opt: Vec<String>,
    /// ssh program to run for sftp
    #[arg(long, value_name = "PROG", default_value = "ssh")]
    ssh_program: String,
}

fn ordered_patterns(m: &clap::ArgMatches) -> Vec<PatternSpec> {
    let mut v: Vec<(usize, PatternSpec)> = Vec::new();
    for (id, include, glob) in [("include", true, false), ("exclude", false, false), ("include_glob", true, true), ("exclude_glob", false, true)] {
        if let (Some(vals), Some(idx)) = (m.get_many::<String>(id), m.indices_of(id)) {
            for (text, i) in vals.zip(idx) {
                v.push((i, PatternSpec { include, glob, text: text.clone() }));
            }
        }
    }
    v.sort_by_key(|(i, _)| *i);
    v.into_iter().map(|(_, p)| p).collect()
}

fn main() -> ExitCode {
    // Re-invoked by ssh as SSH_ASKPASS: hand over the password and leave.
    if std::env::var_os("RORRIM_ASKPASS").is_some_and(|v| v == "1") {
        if let Ok(p) = std::env::var("RORRIM_ASKPASS_SECRET") {
            println!("{p}");
            return ExitCode::SUCCESS;
        }
        return ExitCode::FAILURE;
    }
    let matches = Cli::command().get_matches();
    let cli = match Cli::from_arg_matches(&matches) {
        Ok(c) => c,
        Err(e) => e.exit(),
    };
    let patterns = ordered_patterns(&matches);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("tokio runtime");
    match rt.block_on(run(cli, patterns)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("rorrim: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli, patterns: Vec<PatternSpec>) -> Result<ExitCode> {
    let mut loc = location::parse_source(&cli.source)?;
    if let Some(u) = &cli.user {
        let (user, pass) = match u.split_once(',') {
            Some((a, b)) => (a.to_string(), Some(b.to_string())),
            None => (u.clone(), None),
        };
        loc.user = Some(user);
        if pass.is_some() {
            loc.pass = pass;
        }
    }
    if loc.pass.is_none()
        && let Ok(p) = std::env::var("RORRIM_PASSWORD") {
            loc.pass = Some(p);
        }
    if cli.only_newer && cli.cont {
        eprintln!("rorrim: warning: -c has no effect with --only-newer (as in lftp)");
    }
    let target = location::resolve_target(&loc, cli.target.as_deref());
    let parallel = cli.parallel.unwrap_or(match loc.scheme {
        // SFTP streams are multiplexed over a few ssh sessions; HTTP/1.1
        // connections are cheap for servers. FTP servers often cap per-IP logins.
        Scheme::Sftp | Scheme::Http => 32,
        Scheme::Local => 8,
        _ => 16,
    });
    if parallel == 0 {
        bail!("--parallel must be at least 1");
    }
    let min_chunk = stats::parse_size(&cli.min_chunk).context("bad --min-chunk")?;
    // HTTP bounds index and HEAD requests together (to `parallel`), so
    // listings need no lower limit of their own.
    let scan_parallel = cli.scan_parallel.unwrap_or(match loc.scheme {
        Scheme::Ftp | Scheme::Ftpes | Scheme::Ftps => parallel + 1,
        _ => parallel.max(16),
    });

    let console = Arc::new(Console::new(cli.quiet, cli.verbose));
    console.install();
    let stats = Arc::new(Stats::new(parallel));
    let bopts = BackendOpts {
        parallel,
        connections: cli.connections,
        insecure: cli.insecure,
        dereference: cli.dereference,
        timeout: Duration::from_secs(cli.timeout.max(1)),
        ssh_program: cli.ssh_program.clone(),
        ssh_opts: cli.ssh_opt.clone(),
        verbose: cli.verbose,
    };
    let backend = Backend::connect(&loc, &bopts).await?;
    let opts = Opts {
        cmp: CmpOpts {
            ignore_time: cli.ignore_time,
            ignore_size: cli.ignore_size,
            only_newer: cli.only_newer,
            only_missing: cli.only_missing,
            only_existing: cli.only_existing,
            transfer_all: cli.transfer_all,
            cont: cli.cont,
        },
        delete: cli.delete,
        delete_excluded: cli.delete_excluded,
        overwrite: cli.overwrite,
        no_perms: cli.no_perms,
        no_umask: cli.no_umask,
        allow_suid: cli.allow_suid,
        no_symlinks: cli.no_symlinks,
        no_recursion: cli.no_recursion,
        dry_run: cli.dry_run,
        parallel,
        pget_n: cli.pget_n,
        min_chunk,
        scan_parallel,
        max_errors: cli.max_errors,
        retries: cli.retries,
        filter: Filter::new(&patterns, !cli.no_default_exclude)?,
    };
    let engine = Arc::new(Engine::new(opts, backend, target.clone(), stats.clone(), console.clone()));
    if cli.verbose > 0 {
        console.log(format!("rorrim: {} → {} ({parallel} streams)", engine.describe_source(), target.display()));
    } else if !cli.quiet && location::host_dir(&loc).as_ref() == Some(&target) {
        console.log(format!("rorrim: mirroring into {}", target.display()));
    }

    let started = Instant::now();
    let stop = Arc::new(AtomicBool::new(false));
    let quit = Arc::new(tokio::sync::Notify::new());
    let want_live = !cli.no_tui && !cli.dry_run && console.progress_enabled() && tui::supported();
    let mut live: Option<tui::Tui> = None;
    let mut ticker = None;
    if !want_live {
        ticker = Some(tokio::spawn(stats::ticker(stats.clone(), console.clone(), stop.clone())));
    }
    // The live view opens only once the run has lasted a moment: an instant
    // mirror should not flash the whole screen.
    let opening = tokio::time::sleep(Duration::from_millis(300));
    tokio::pin!(opening);
    let mut pending_open = want_live;
    let run = engine.run();
    tokio::pin!(run);
    let result = loop {
        tokio::select! {
            r = &mut run => break Some(r),
            _ = tokio::signal::ctrl_c() => break None,
            _ = quit.notified() => break None,
            _ = &mut opening, if pending_open => {
                pending_open = false;
                let info = tui::Info {
                    source: engine.describe_source(),
                    target: target.display().to_string(),
                    version: env!("CARGO_PKG_VERSION"),
                };
                live = tui::Tui::start(info, stats.clone(), console.clone(), engine.clone(), quit.clone()).ok();
                if live.is_none() {
                    ticker = Some(tokio::spawn(stats::ticker(stats.clone(), console.clone(), stop.clone())));
                }
            }
        }
    };
    let took = started.elapsed();
    stop.store(true, Relaxed);
    let had_live = live.is_some();
    let Some(result) = result else {
        engine.save_all_status();
        drop(live.map(tui::Tui::finish));
        flush_held(&console, had_live);
        console.clear_status();
        eprintln!("\nrorrim: interrupted; run again with -c to resume");
        return Ok(ExitCode::from(130));
    };
    if let Some(t) = ticker {
        let _ = t.await;
    }
    let receipt = live.and_then(tui::Tui::finish);
    flush_held(&console, had_live);
    result?;
    print_summary(&console, &stats, took, cli.dry_run);
    if let Some(line) = receipt.and_then(|r| r.line(&stats, parallel, std::io::stdout().is_terminal())) {
        console.out(line);
    }
    Ok(if stats.errors.load(Relaxed) > 0 { ExitCode::FAILURE } else { ExitCode::SUCCESS })
}

/// Prints what was logged while the live view had the terminal.
fn flush_held(console: &Console, had_live: bool) {
    if had_live {
        for line in console.set_live(false) {
            eprintln!("{line}");
        }
    }
}

fn print_summary(console: &Console, s: &Stats, took: Duration, dry: bool) {
    let g = |a: &std::sync::atomic::AtomicU64| a.load(Relaxed);
    let plural = |n: u64, w: &str| format!("{n} {w}{}", if n == 1 { "" } else { "s" });
    let dirs = |n: u64| format!("{n} director{}", if n == 1 { "y" } else { "ies" });
    if console.quiet && g(&s.errors) == 0 {
        return;
    }
    console.out(format!(
        "Total: {}, {}, {}",
        dirs(g(&s.dirs)),
        plural(g(&s.files), "file"),
        plural(g(&s.symlinks), "symlink")
    ));
    if g(&s.new_files) + g(&s.new_symlinks) > 0 {
        console.out(format!("New: {}, {}", plural(g(&s.new_files), "file"), plural(g(&s.new_symlinks), "symlink")));
    }
    if g(&s.mod_files) + g(&s.mod_symlinks) > 0 {
        let cont = if g(&s.cont_files) > 0 { format!(" ({} continued)", g(&s.cont_files)) } else { String::new() };
        console.out(format!("Modified: {}{cont}, {}", plural(g(&s.mod_files), "file"), plural(g(&s.mod_symlinks), "symlink")));
    }
    let del = g(&s.del_dirs) + g(&s.del_files) + g(&s.del_symlinks);
    if del > 0 {
        console.out(format!(
            "{}: {}, {}, {}",
            if dry { "To be removed" } else { "Removed" },
            dirs(g(&s.del_dirs)),
            plural(g(&s.del_files), "file"),
            plural(g(&s.del_symlinks), "symlink")
        ));
    }
    if dry {
        console.out(format!("Would transfer {}", human(g(&s.bytes_planned))));
    } else {
        let bytes = g(&s.bytes_done);
        let secs = took.as_secs_f64().max(1e-3);
        console.out(format!("Transferred {} in {:.2}s ({}/s)", human(bytes), secs, human((bytes as f64 / secs) as u64)));
    }
    if g(&s.errors) > 0 {
        console.out(format!("{} errors", g(&s.errors)));
    }
}

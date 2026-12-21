# rorrim

[![CI](https://github.com/trentas/rorrim/actions/workflows/ci.yml/badge.svg)](https://github.com/trentas/rorrim/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

`mirror` spelled backwards. An absurdly fast re-implementation of lftp's
`mirror -c` in Rust, for SFTP, FTP/FTPS, HTTP(S) and local sources.
Install it with `brew install trentas/tap/rorrim` on macOS or Linux, or see
[Install](#install).

```sh
rorrim -c sftp://user@seedbox/home/user/done .      # into ./seedbox/home/user/done
rorrim -c ftpes://user:pass@host/pub/iso            # into ./iso (explicit TLS)
rorrim -c -e https://mirror.example/debian/pool/ dl/
rorrim -c --dry-run sftp://host/data .
```

It keeps lftp's decision rules (what counts as "same", when a partial file is
continued, what `-e` deletes, include/exclude semantics) and its on-disk resume
format (`.lftp-pget-status`), so you can interrupt rorrim and finish with lftp,
or the other way round. The protocol and scheduling layers are new and built for
throughput.

![rorrim's live view, mirroring 467 MiB over HTTP with 32 streams](docs/live-view.png)

## Install

rorrim runs on macOS and Linux. It relies on Unix file APIs, so Windows is not
supported.

### Homebrew (macOS and Linux)

```sh
brew install trentas/tap/rorrim
brew upgrade rorrim               # later, to get a new release
```

The cask lives in [trentas/homebrew-tap](https://github.com/trentas/homebrew-tap)
and installs the prebuilt binary of the latest release, so no Rust toolchain is
needed. It is updated with every release.

### Prebuilt binaries

Each [release](https://github.com/trentas/rorrim/releases) has archives for
macOS (Apple silicon and Intel) and Linux (x86_64 and arm64), with a
`SHA256SUMS` file. The Linux binaries need glibc 2.30 or newer: Ubuntu 20.04,
Debian 11, RHEL 9 and later. To fetch the latest one on Linux:

```sh
v=$(curl -fsSLo /dev/null -w '%{url_effective}' https://github.com/trentas/rorrim/releases/latest); v=${v##*/v}
arch=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
curl -fsSL "https://github.com/trentas/rorrim/releases/download/v$v/rorrim-$v-linux-$arch.tar.gz" | tar xz rorrim
sudo install rorrim /usr/local/bin/
```

On macOS, use `darwin` instead of `linux`. The binaries are not signed, so one
downloaded with a browser needs `xattr -d com.apple.quarantine rorrim` before it
runs. Homebrew does that for you.

### From source

With Rust 1.88 or newer:

```sh
cargo install --locked --git https://github.com/trentas/rorrim
```

Or from a clone: `./configure && make && sudo make install`. See
[Build and install](#build-and-install) for the packages each distribution needs.

## How `lftp mirror -c .` works

Read from `MirrorJob.cc`, `FileSet.cc` and `pgetJob.cc` (lftp 4.9):

* **Source and target.** `mirror [opts] [source [target]]`: the source is
  remote and the target is local. A missing target means the base name of the
  source. `.` means the current directory. If the target ends in `/`, the
  source's base name is appended. So `mirror -c .` mirrors the remote cwd into
  the local cwd.
* **Comparison** (`FileInfo::SameAs`). Directories are never "same", so they
  are always recursed. Symlinks are compared by target. Files are compared by
  mtime within the coarser precision of the two sides (`ts_prec`: 0 for
  exact times, 30 s for `ls` lines with `HH:MM`, 12 h for year-only lines),
  then by size. `--ignore-time` and `--ignore-size` drop one test each.
  `--only-newer` ignores both when the source is older. `--only-missing`
  treats any existing file as same.
* **`-c` (continue).** A differing file is *resumed* instead of re-downloaded
  when the local file is a regular file, `remote.mtime + prec < local.mtime - prec`,
  and `remote.size >= local.size`. A partial download keeps the mtime of the
  moment it was interrupted, while a finished one gets the remote mtime. A
  file that is newer locally and not bigger is therefore treated as partial. If
  the remote changed after the partial was written (remote newer), it is *not*
  resumed, because the two versions would be spliced together.
* **Otherwise** the old file is removed, then downloaded again. `--overwrite`
  truncates it in place instead. After the download the local mtime (and
  permissions, minus umask and suid bits) is set from the remote.
* **Segmented downloads (pget)** write `<file>.lftp-pget-status`:
  `size=N` plus `i.pos=`/`i.limit=` per unfinished range. `-c` resumes exactly
  those ranges.
* **`-e`** deletes local entries missing at the source. This happens after the
  transfers, and never deletes entries excluded by patterns unless
  `--delete-excluded` is given.
* **Patterns**: the last matching `-i/-x/-I/-X` wins. When nothing matches, the
  path is included only if the first pattern is an exclude. Directories are
  matched with a trailing `/`. `mirror:exclude-regex` defaults to
  `(^|/)(\.in\.|\.nfs)`.

## Why it is fast

| | lftp | rorrim |
|---|---|---|
| Parallelism | `-P 1`, one file per connection | 32 streams for sftp/http, 16 for ftp, 8 local |
| Large files | `--use-pget-n`, fixed split decided up front | **work stealing**: an idle stream takes over part of the range with the longest time left (rate measured per range), until the end of the job. The cut is proportional to speed, so both sides finish together: a stalled stream gives up almost all of its range. It does not split when the rest would finish sooner than a new connection could start. While the scan is still finding files, a stream takes only a short piece (a few seconds of work) and comes back, so files found later do not wait behind long ranges |
| SFTP reads | 32 KiB × 16 in flight per file | server max (255 KiB on OpenSSH via `limits@openssh.com`) × 16, requests multiplexed by id |
| SFTP connections | one per transfer | up to 8 ssh sessions shared by every stream, opened on demand. Streams move to a less loaded session as soon as one appears |
| Directory scan | sequential per job | many listings in flight, local and remote listed together. HTTP: sizes and dates from the index when exact (nginx), `HEAD` only otherwise |
| Pipeline | scan dir, transfer, next dir | transfers start as soon as the first listing is compared |
| Writes | sequential | positioned `pwrite` with double buffering off the async threads |
| FTP round trips | `PASV`, `RETR`, then `MDTM` one at a time | `EPSV` + `RETR` + `MDTM` in one write; `MLSD <path>` without `CWD` |
| FTP | — | EPSV/PASV ignoring NATed addresses, REST+ABOR ranges, adapts to "too many connections" |
| Stalled connections | wait for `net:timeout` | HTTP: once a range's data has stopped for 2 s and a stream is idle, that stream takes the whole rest of the range and the stalled request is dropped, instead of waiting for the timeout (60 s) |
| HTTP connections | HTTP/1.1 | HTTP/1.1, one TCP connection per stream. HTTP/2 would put every stream on one connection and cap the job at one flow's speed: 20× slower over a link limited per connection, 3× at 100 ms RTT |
| Busy servers (HTTP 429, 503) | retried like any error, `--retries` times | the server's `Retry-After` is followed (seconds or date, up to 5 min; else 1 s doubling to 60 s), by every request at once. The number of requests sent at once, listings included, drops to the most the server answered at once before refusing, and grows again once it has stopped refusing. These waits do not use up `--retries`: a request fails after 4 × `--retries` refusals (at least 8) |

## Benchmarks

lftp 4.9.3 against rorrim with default options, both on macOS. The servers run
in local containers with 20 ms of netem delay (about 25 ms RTT): OpenSSH
(atmoz/sftp), vsftpd (LIST only, minute timestamps) and nginx autoindex. The
data is 1 GiB (4 × 256 MiB) and 500 files of 1–64 KiB in 10 directories. Each
time is the median of 3 interleaved runs (5 for FTP 1 GiB). Every run was
checked byte for byte against the source.

| Case | lftp `mirror -c` | lftp, tuned | rorrim `-c` | vs lftp | vs tuned |
|---|---:|---:|---:|---:|---:|
| SFTP, 1 GiB | 64.33 s | 8.11 s ¹ | **5.86 s** | 11× | 1.4× |
| SFTP, 500 files | 42.94 s | 3.90 s ² | **1.76 s** | 24× | 2.2× |
| SFTP, re-run, nothing changed | 2.08 s | | **0.74 s** | 2.8× | |
| FTP, 1 GiB ³ | 13.82 s | 2.53 s ¹ | **1.76 s** | 7.9× | 1.4× |
| FTP, 500 files | 81.18 s | 6.62 s ² | **5.01 s** | 16× | 1.3× |
| FTP, re-run, nothing changed | 14.82 s | | **0.81 s** | 18× | |
| HTTP, 1 GiB | 8.90 s | 2.71 s ¹ | **1.83 s** | 4.9× | 1.5× |
| HTTP, 500 files | 15.53 s | 1.18 s ² | **0.69 s** | 22× | 1.7× |

¹ `-P4 --use-pget-n=4`  ² `-P16`  ³ This link was noisy: lftp tuned ranged
from 1.68 to 10.67 s and rorrim from 1.62 to 3.34 s.

The FTP re-run gap comes from lftp asking `MDTM` for every file when `LIST`
times are imprecise. rorrim compares within the listing's precision and stores
the exact time at download.

## Options

Same names as lftp's `mirror` where they exist:

```
-c, --continue          resume partial files            -e, --delete           delete extraneous local files
-n, --only-newer        only newer files                --delete-excluded      also delete excluded ones
    --only-missing      only files missing locally      --only-existing        only files that exist locally
    --ignore-time       compare size only               --ignore-size          compare time only
    --transfer-all      transfer everything             --overwrite            truncate instead of unlink
-p, --no-perms          don't set permissions           --no-umask             don't apply umask
-s, --allow-suid        keep setuid/setgid              --no-symlinks          skip symlinks
-L, --dereference       follow symlinks (sftp, local)   -r, --no-recursion     don't descend
-i/-x RX                include/exclude regex           -I/-X GP               include/exclude glob
-P, --parallel N        concurrent streams              --use-pget-n N         max segments per file (1 = off)
    --min-chunk SIZE    smallest split (default 1M)     --connections N        server connections
    --dry-run           print the plan (= --just-print) -v/-vv/-vvv            more detail
-u USER[,PASS]          login                           -k, --insecure         accept any TLS certificate
-o, --ssh-opt OPT       extra ssh -o option             --ssh-program PROG     ssh binary
-q, --quiet             no progress output              --no-tui               status line, not the live view
```

URLs: `sftp://`, `ftp://`, `ftpes://` (AUTH TLS), `ftps://` (implicit TLS,
port 990), `http://`, `https://`, `file://` or a plain path. Paths are absolute;
`sftp://host/~/dir` is relative to the home directory. Passwords can come from
the URL, `-u user,pass` or `RORRIM_PASSWORD`. For SFTP, rorrim runs your `ssh`,
so keys, agent, `~/.ssh/config` and ProxyJump work. A password is handed to ssh
through `SSH_ASKPASS`, so no tty is needed.

### Where the files go

| Target | `sftp://host/pub/iso` goes to |
|---|---|
| none | `./iso` (as lftp) |
| `dl` | `dl` |
| `dl/` | `dl/iso` (as lftp) |
| `.` | `./host/pub/iso` (as `wget -m`) |
| `"$PWD"` | the current directory itself |

A remote source is never poured into the current directory unless you name it.
Where lftp's rules would do that (`.`, or no target and a source with no base
name, like `https://host/`), rorrim creates the host's directory, with the remote
path inside, and prints where it is mirroring to. The port is part of the name
when it is not the default one: `host:8080/pub/iso`. Local sources have no host,
so `rorrim /some/dir .` does fill the current directory.

## Live view

On a terminal, rorrim shows a full-screen live view (on stderr) once a run has
lasted a moment, as in the screenshot above. It is built around what rorrim
does differently:

* **In flight**: one bar per file, each part painted in the color of the
  stream fetching it, with a bright head where that stream is writing. When an
  idle stream steals part of a range, a flash marks the cut and a new head
  appears there. Parts that were already on disk (`-c`) have their own shade.
* **Streams**: a heat map with one row per stream and time flowing right.
  Brighter means faster; red is a stream that got nothing for over a second,
  gray-blue one waiting for its first bytes, amber a pause.
* **Mirror map**: the whole job, one pixel per slice of the planned bytes, in
  the order files were found. Finished bytes settle into teal after a brief
  glow, and running ranges show in their stream's color.
* `server throttling: N at a time` in the title bar while a server that
  refused requests (HTTP 429/503) is sent fewer at once.
* The rate in large digits, a progress bar whose end is hatched while the scan
  is still finding files, an ETA with the range the last 5 and 30 seconds
  give, and the expected finish time. The `rorrim` in the corner turns into
  `mirror` as the job completes.

| Key | |
|---|---|
| `space` | pause or resume every transfer |
| `+` `-` | more or fewer streams (1 to `-P`), while it runs |
| `q` `q` | quit; resume files are written, `rorrim -c` resumes |
| `ctrl-c` | quit at once (resume files written too) |
| `ctrl-z` | suspend |
| `?` | help |

Messages (errors, warnings, `-v` output) are collected while the view is up
and printed when it closes, followed by the usual summary and a sparkline of
the run's throughput. `--no-tui` gives the one-line status instead, and
nothing changes when stderr is not a terminal. The view draws from its own
thread at about 12 frames per second. In my tests it used about 1% of one CPU
core and made no measurable difference to transfer time.

## Differences from lftp

* The target `.` means `./host/path`, as in wget, not the current directory (see
  [Where the files go](#where-the-files-go)). To continue a mirror that lftp
  made with `mirror -c .`, use `"$PWD"` as the target.
* `-P` counts streams rather than files. Large files are split automatically:
  `--use-pget-n 1` turns that off.
* FTP LIST-only servers (vsftpd): after each download rorrim asks `MDTM` for
  the exact time. It is used only when it agrees with the listing, so servers
  that list in local time stay self-consistent.
* The local side of a mirror is always the target. Reverse mirroring
  (`-R`, upload) is not implemented yet.

## Build and install

You need Rust 1.88 or newer and a C toolchain: rustc links through `cc`, and
`ring` (used for TLS) compiles some C and assembly. OpenSSL is not needed,
because TLS uses rustls with Mozilla's root certificates built in.

### Packages on Debian and Ubuntu

Pick the line for your release. `apt-cache policy rustc` shows which Rust apt
offers, and `./configure` tells you which case you are in.

**Ubuntu 26.04, Debian testing**, or any release whose `rustc` is 1.88 or newer.
Everything comes from apt:

```sh
sudo apt install make gcc libc6-dev ca-certificates rustc cargo openssh-client
```

**Debian 13 (Rust 1.85), Ubuntu 24.04 (1.75)** and older releases have a Rust
that is too old. Install the rest from apt and Rust with rustup:

```sh
sudo apt install make gcc libc6-dev ca-certificates curl openssh-client
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
. "$HOME/.cargo/env"
```

| Package | Needed for |
|---|---|
| `make` | the Makefile |
| `gcc`, `libc6-dev` | linking, and the C parts of `ring` (`build-essential` also covers them) |
| `rustc`, `cargo` | compiling, when apt's version is 1.88 or newer (otherwise rustup) |
| `ca-certificates` | cargo downloading crates over HTTPS |
| `curl` | only to install rustup |
| `openssh-client` | only at run time, for `sftp://`: rorrim runs `ssh` |

### Build

```sh
./configure          # optional: checks the tools; --prefix=DIR (default /usr/local)
make                 # builds target/release/rorrim
sudo make install    # copies it to /usr/local/bin
```

`./configure` checks for make, cargo, rustc (version included), a working C
compiler and ssh. When something is missing it prints the package to install.
`make install` does not rebuild if `make` has already run, so root does not need
Rust. Other targets: `make check` runs the tests, `make uninstall` removes the
binary, `make clean` removes `target/` (and `dist/`), and `make distclean` also removes
`config.mk`. Without `./configure`, pass the variables to make, for example
`make install PREFIX=$HOME/.local`. `DESTDIR` works for staged installs. The
first `make` downloads the crates: with a vendored or pre-fetched set, use
`make CARGOFLAGS="--locked --offline"`.

Plain cargo works too: `cargo build --release` and `cargo test` (unit tests
plus end-to-end tests through the binary).

### Troubleshooting

* **`cargo not found` or `rustc ... is too old`**: install the packages for your
  release above. After rustup, `./configure` finds `~/.cargo/bin` even before
  the shell's `PATH` includes it.
* **`make: warning: Clock skew detected`**, or `configure` reports sources dated
  in the future: the clock is behind the files' dates. This is common in a VM
  after a suspend, or with a tree copied with its dates (`scp -p`, `rsync -t`).
  make then rebuilds on every run, so `sudo make install` would run cargo as
  root. Fix the clock with `sudo chronyc makestep` (or
  `sudo timedatectl set-ntp true`), then run `make` again.
* **A tree copied from another machine**: run `make clean` first. A `target/`
  built on another OS or architecture is of no use, and it can take more than a
  GiB.

## Contributing

Bug reports and pull requests are welcome. Before sending a change, run
`make check` (or `cargo test`) and `cargo clippy --all-targets`. The tests
start their own HTTP servers on localhost and need no network access.
Performance changes are easiest to review with numbers: interleaved runs of
the old and new binary against the same server, as in the benchmarks above.

Releases: set the new version in `Cargo.toml`, merge, then tag and push it
(`git tag -a v0.2.0 -m 'rorrim 0.2.0' && git push origin v0.2.0`). CI builds
the archives, publishes the GitHub release and updates the Homebrew cask in
[trentas/homebrew-tap](https://github.com/trentas/homebrew-tap). `make snapshot`
builds the same archives locally without publishing anything.

## License

MIT, see [LICENSE](LICENSE). rorrim is an independent project, not affiliated
with lftp.

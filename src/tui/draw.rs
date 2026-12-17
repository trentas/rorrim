//! Painting one frame of the live view.

use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ratatui::Frame;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Clear, Widget};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::color::{self as k, Rgb, c, heat, lane, mix, vivid};
use super::model::{COLUMN, FLASH, GHOST, GLOW, LaneCell, Model, Row, file_progress};
use crate::engine::{ChunkView, FileView};
use crate::sink::UNKNOWN_END;
use crate::stats::{Ev, Event, hms, human};

type Seg = (String, Style);

fn seg(s: impl Into<String>, style: Style) -> Seg {
    (s.into(), style)
}

fn st(fg: Rgb) -> Style {
    Style::new().fg(c(fg))
}

fn bold(fg: Rgb) -> Style {
    st(fg).add_modifier(Modifier::BOLD)
}

/// Bold and never muted: for what says "paused".
fn loud(fg: Rgb) -> Style {
    Style::new().fg(vivid(fg)).add_modifier(Modifier::BOLD)
}

fn px(b: &mut Buffer, x: u16, y: u16, ch: char, fg: Rgb, bg: Option<Rgb>) {
    if let Some(cell) = b.cell_mut((x, y)) {
        cell.set_char(ch).set_fg(c(fg));
        if let Some(bg) = bg {
            cell.set_bg(c(bg));
        }
    }
}

/// Writes styled pieces from `x`, never at or past `max_x`; returns where it stopped.
fn put(b: &mut Buffer, mut x: u16, y: u16, max_x: u16, parts: &[Seg]) -> u16 {
    for (s, style) in parts {
        if x >= max_x {
            break;
        }
        x = b.set_stringn(x, y, s, (max_x - x) as usize, *style).0;
    }
    x
}

fn wid(parts: &[Seg]) -> u16 {
    parts.iter().map(|p| p.0.width()).sum::<usize>().min(u16::MAX as usize) as u16
}

fn center(b: &mut Buffer, r: Rect, msg: &str, col: Rgb) {
    let x = r.x + r.width.saturating_sub(msg.width() as u16) / 2;
    b.set_stringn(x, r.y + r.height / 2, msg, r.width as usize, st(col));
}

/// Shortens `s` to `w` columns by cutting the middle, keeping more of the end
/// (where the file name is).
fn ellipsize(s: &str, w: usize) -> String {
    if s.width() <= w {
        return s.to_string();
    }
    if w <= 1 {
        return "…".chars().take(w).collect();
    }
    let keep = w - 1;
    let (head, tail) = (keep / 3, keep - keep / 3);
    let mut a = String::new();
    let mut aw = 0;
    for ch in s.chars() {
        let cw = ch.width().unwrap_or(0);
        if aw + cw > head {
            break;
        }
        a.push(ch);
        aw += cw;
    }
    let mut z: Vec<char> = Vec::new();
    let mut zw = 0;
    for ch in s.chars().rev() {
        let cw = ch.width().unwrap_or(0);
        if zw + cw > tail {
            break;
        }
        z.push(ch);
        zw += cw;
    }
    a.push('…');
    a.extend(z.into_iter().rev());
    a
}

fn grp(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

/// Compact size for axes and tight spots: 500M, 1.5G.
fn short(v: f64) -> String {
    const U: [&str; 6] = ["", "K", "M", "G", "T", "P"];
    let (mut v, mut i) = (v.max(0.0), 0);
    while v >= 1024.0 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if v >= 10.0 || v.fract() < 0.05 { format!("{v:.0}{}", U[i]) } else { format!("{v:.1}{}", U[i]) }
}

/// A rate as three significant digits and its unit: ("412", "MiB/s").
fn split_rate(r: f64) -> (String, &'static str) {
    const U: [&str; 6] = ["B/s", "KiB/s", "MiB/s", "GiB/s", "TiB/s", "PiB/s"];
    let (mut v, mut i) = (r.max(0.0), 0);
    while v >= 999.5 && i < U.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    let s = if i == 0 || v >= 99.95 {
        format!("{v:.0}")
    } else if v >= 9.995 {
        format!("{v:.1}")
    } else {
        format!("{v:.2}")
    };
    (s, U[i])
}

/// Local wall-clock time `after` seconds from now, as HH:MM.
fn clock(after: f64) -> String {
    let at = SystemTime::now() + Duration::from_secs_f64(after.clamp(0.0, 1e8));
    let secs = at.duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0) as libc::time_t;
    // SAFETY: localtime_r only writes into the struct it is given.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    unsafe { libc::localtime_r(&secs, &mut tm) };
    format!("{:02}:{:02}", tm.tm_hour, tm.tm_min)
}

/// The mirror's glint: a soft highlight that sweeps across every few seconds.
fn glint(m: &Model, x: f32, span: f32) -> f32 {
    let t = m.now.duration_since(m.t0).as_secs_f32() % 6.0;
    if t > 2.2 {
        return 0.0;
    }
    let gx = t / 2.2 * (span + 16.0) - 8.0;
    0.55 * (-((x - gx) / 2.6).powi(2)).exp()
}

fn panel(b: &mut Buffer, r: Rect, title: &str, extra: &str) -> Rect {
    let mut t = vec![Span::styled(format!(" {title} "), bold(k::TEXT))];
    if !extra.is_empty() {
        t.push(Span::styled(format!("{extra} "), st(k::DIM)));
    }
    let blk = Block::bordered().border_type(BorderType::Rounded).border_style(st(k::BORDER)).title(Line::from(t));
    let inner = blk.inner(r);
    blk.render(r, b);
    inner
}

fn split(r: Rect, pct: u16) -> (Rect, Rect) {
    let lw = r.width * pct / 100;
    (Rect::new(r.x, r.y, lw, r.height), Rect::new(r.x + lw, r.y, r.width - lw, r.height))
}

pub fn frame(f: &mut Frame, m: &Model) {
    k::MUTED.store(m.paused, Relaxed);
    let area = f.area();
    let b = f.buffer_mut();
    if area.width < 60 || area.height < 14 {
        tiny(b, area, m);
        return;
    }
    header(b, Rect::new(0, 0, area.width, 1), m);
    hero(b, Rect::new(1, 1, area.width - 2, 3), m);
    footer(b, Rect::new(0, area.height - 1, area.width, 1), m);

    let body = Rect::new(0, 4, area.width, area.height - 5);
    let bh = body.height;
    let mut mid = if bh >= 18 { (bh * 32 / 100).clamp(7, 13) } else { 0 };
    let mut ev = if bh >= 12 { (bh * 20 / 100).clamp(4, 9) } else { 0 };
    if bh < mid + ev + 6 {
        mid = 0;
    }
    if bh < mid + ev + 6 {
        ev = 0;
    }
    let low = bh - mid - ev;
    let mut y = body.y;
    if mid > 0 {
        let r = Rect::new(0, y, area.width, mid);
        if area.width >= 90 {
            let (l, rr) = split(r, 58);
            chart(b, l, m);
            streams(b, rr, m);
        } else {
            chart(b, r, m);
        }
        y += mid;
    }
    let r = Rect::new(0, y, area.width, low);
    if area.width >= 110 {
        let (l, rr) = split(r, 60);
        inflight(b, l, m);
        field(b, rr, m);
    } else {
        inflight(b, r, m);
    }
    y += low;
    if ev > 0 {
        events(b, Rect::new(0, y, area.width, ev), m);
    }
    if m.help {
        help(b, area);
    }
}

fn tiny(b: &mut Buffer, area: Rect, m: &Model) {
    let line = format!(
        "rorrim  {} / {}  {:.0}%  {}/s",
        human(m.done),
        human(m.planned),
        m.fraction() * 100.0,
        human(m.rate as u64)
    );
    let mid = area.height / 2;
    center(b, Rect::new(0, mid.saturating_sub(1), area.width, 1), &line, k::TEXT);
    center(b, Rect::new(0, mid + 1, area.width, 1), "enlarge the terminal for the live view", k::FAINT);
}

// ── header ────────────────────────────────────────────────────────────────

const FROM: [char; 6] = ['r', 'o', 'r', 'r', 'i', 'm'];
const TO: [char; 6] = ['m', 'i', 'r', 'r', 'o', 'r'];
/// Letters flip in mirrored pairs: the outer ones first, then the inner ones.
const PAIR: [Option<usize>; 6] = [Some(0), Some(1), None, None, Some(1), Some(0)];

fn header(b: &mut Buffer, r: Rect, m: &Model) {
    let mut x = r.x + 1;
    for i in 0..6 {
        let ch = match PAIR[i] {
            None => FROM[i],
            Some(p) => {
                let (on, since) = m.brand[p];
                let (now, before) = if on { (TO[i], FROM[i]) } else { (FROM[i], TO[i]) };
                // A split-flap turn: top half, bottom half, new letter.
                match m.now.duration_since(since).as_millis() / 90 {
                    0 => before,
                    1 => '▀',
                    2 => '▄',
                    _ => now,
                }
            }
        };
        let col = mix(mix(k::ACCENT, k::BLUE, i as f32 / 5.0), k::WHITE, glint(m, i as f32 * 3.0, 18.0));
        px(b, x, r.y, ch, col, None);
        if let Some(cell) = b.cell_mut((x, r.y)) {
            cell.set_style(Style::new().add_modifier(Modifier::BOLD));
        }
        x += 1;
    }
    x += 3;

    let mut right: Vec<Seg> = Vec::new();
    if m.paused {
        let on = (m.now.duration_since(m.t0).as_millis() / 600).is_multiple_of(2);
        right.push(seg("▌▌ paused", if on { loud(k::WARN) } else { bold(k::DIM) }));
        right.push(seg("  ·  ", st(k::FAINT)));
    }
    if let Some(cap) = m.throttled {
        let label = if r.width >= 110 { format!("server throttling: {cap} at a time") } else { format!("throttled: {cap}") };
        right.push(seg(label, bold(k::WARN)));
        right.push(seg("  ·  ", st(k::FAINT)));
    }
    right.push(seg(m.lanes_on.to_string(), bold(k::TEXT)));
    right.push(seg(format!("/{} streams", m.lanes), st(k::DIM)));
    right.push(seg("  ·  ", st(k::FAINT)));
    right.push(seg(hms(m.now.duration_since(m.t0).as_secs()), bold(k::TEXT)));
    let rx = r.right().saturating_sub(wid(&right) + 1);
    put(b, rx, r.y, r.right(), &right);

    let room = rx.saturating_sub(x + 2) as usize;
    let (sw0, tw0) = (m.info.source.width(), m.info.target.width());
    let tw = if sw0 + 5 + tw0 <= room { tw0 } else { tw0.min(room / 3) };
    let sw = room.saturating_sub(tw + 5).min(sw0);
    put(
        b,
        x,
        r.y,
        rx.saturating_sub(1),
        &[
            seg(ellipsize(&m.info.source, sw), st(k::TEXT)),
            seg("  →  ", bold(k::ACCENT)),
            seg(ellipsize(&m.info.target, tw), st(k::TEXT)),
        ],
    );
}

// ── hero: big rate, progress, ETA, pipeline ───────────────────────────────

const FONT: [(char, [u8; 5]); 10] = [
    ('0', [0b111, 0b101, 0b101, 0b101, 0b111]),
    ('1', [0b010, 0b110, 0b010, 0b010, 0b111]),
    ('2', [0b111, 0b001, 0b111, 0b100, 0b111]),
    ('3', [0b111, 0b001, 0b011, 0b001, 0b111]),
    ('4', [0b101, 0b101, 0b111, 0b001, 0b001]),
    ('5', [0b111, 0b100, 0b111, 0b001, 0b111]),
    ('6', [0b111, 0b100, 0b111, 0b101, 0b111]),
    ('7', [0b111, 0b001, 0b001, 0b010, 0b010]),
    ('8', [0b111, 0b101, 0b111, 0b101, 0b111]),
    ('9', [0b111, 0b101, 0b111, 0b001, 0b111]),
];

fn glyph(ch: char) -> Option<(usize, [u8; 5])> {
    if ch == '.' {
        return Some((1, [0, 0, 0, 0, 1]));
    }
    FONT.iter().find(|g| g.0 == ch).map(|g| (3, g.1))
}

/// `s` in 3×5-pixel digits drawn with half blocks over three rows. Returns the
/// width; draws only when `draw`.
fn big(b: &mut Buffer, x: u16, y: u16, s: &str, m: &Model, draw: bool) -> u16 {
    let mut cx = x;
    for ch in s.chars() {
        let Some((w, rows)) = glyph(ch) else { continue };
        if draw {
            for col in 0..w {
                let bit = |r: usize| rows[r] >> (w - 1 - col) & 1 == 1;
                // Bottom-aligned: row 0 holds pixel row 0 in its lower half.
                let cells = [(false, bit(0)), (bit(1), bit(2)), (bit(3), bit(4))];
                for (ty, (top, bot)) in cells.into_iter().enumerate() {
                    let ch = match (top, bot) {
                        (true, true) => '█',
                        (true, false) => '▀',
                        (false, true) => '▄',
                        _ => continue,
                    };
                    let base = [mix(k::ACCENT, k::WHITE, 0.3), k::ACCENT, mix(k::ACCENT, k::DEEP, 0.45)][ty];
                    let xx = cx + col as u16;
                    px(b, xx, y + ty as u16, ch, mix(base, k::WHITE, glint(m, xx as f32, 40.0)), None);
                }
            }
        }
        cx += w as u16 + 1;
    }
    cx - x
}

fn hero(b: &mut Buffer, r: Rect, m: &Model) {
    const DIGITS: u16 = 15;
    let ux = r.x + 2 + DIGITS;
    let (num, unit) = split_rate(m.rate);
    if m.paused {
        // A big pause sign where the rate was.
        for dy in 0..3 {
            for dx in [7, 8, 11, 12] {
                if let Some(cell) = b.cell_mut((r.x + dx, r.y + dy)) {
                    cell.set_char('█').set_fg(vivid(k::WARN));
                }
            }
        }
    } else {
        let w = big(b, 0, 0, &num, m, false);
        big(b, r.x + 1 + DIGITS.saturating_sub(w), r.y, &num, m, true);
    }
    let el = m.now.duration_since(m.t0).as_secs_f64().max(1e-3);
    put(b, ux, r.y, r.right(), &[seg("avg ", st(k::FAINT)), seg(short(m.done as f64 / el), st(k::DIM))]);
    put(b, ux, r.y + 1, r.right(), &[seg("▲ ", st(k::FAINT)), seg(short(m.peak), st(k::DIM))]);
    let unit = if m.paused { seg("paused", loud(k::WARN)) } else { seg(unit, bold(k::TEXT)) };
    put(b, ux, r.y + 2, r.right(), &[unit]);
    let bx = ux + 10;
    if bx + 24 >= r.right() {
        return;
    }
    let row = Rect::new(bx, r.y, r.right() - bx, 1);
    progress(b, row, m);
    metrics(b, Rect { y: r.y + 1, ..row }, m);
    pipeline(b, Rect { y: r.y + 2, ..row }, m);
}

const EIGHTHS: [char; 8] = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];

fn progress(b: &mut Buffer, r: Rect, m: &Model) {
    let bw = r.width.saturating_sub(8);
    let frac = m.fraction();
    let fill = frac * bw as f64;
    let full = fill.floor() as u16;
    let part = ((fill - full as f64) * 8.0) as usize;
    let tick = (m.now.duration_since(m.t0).as_millis() / 140) as i64;
    for i in 0..bw {
        let x = r.x + i;
        let base = mix(k::DEEP, k::ACCENT, i as f32 / bw.max(1) as f32);
        let col = mix(base, k::WHITE, glint(m, i as f32, bw as f32));
        if i < full {
            px(b, x, r.y, '█', col, Some(k::TROUGH));
        } else if i == full && part > 0 {
            px(b, x, r.y, EIGHTHS[part], col, Some(k::TROUGH));
        } else if !m.scan_done && (i as i64 - tick).rem_euclid(4) == 0 {
            // Still scanning: the end of the bar is not known yet.
            px(b, x, r.y, '╱', k::FAINT, Some(k::TROUGH));
        } else {
            px(b, x, r.y, ' ', k::TROUGH, Some(k::TROUGH));
        }
    }
    put(b, r.x + bw + 1, r.y, r.right(), &[seg(format!("{:>5.1}%", frac * 100.0), bold(k::BRIGHT))]);
}

fn metrics(b: &mut Buffer, r: Rect, m: &Model) {
    let sep = || seg("  ·  ", st(k::FAINT));
    let at_least = if m.scan_done { "" } else { "≥" };
    let mut v = vec![
        seg(human(m.done), bold(k::BRIGHT)),
        seg(" of ", st(k::DIM)),
        seg(format!("{at_least}{}", human(m.planned)), st(k::TEXT)),
        sep(),
    ];
    let finishing = m.scan_done && m.done >= m.planned;
    match m.eta() {
        _ if finishing => v.push(seg("finishing", st(k::OK))),
        _ if m.paused => v.push(seg("paused · space resumes", loud(k::WARN))),
        None => v.extend([seg("ETA ", st(k::DIM)), seg("—", st(k::TEXT))]),
        Some((mid, lo, hi)) => {
            v.push(seg("ETA ", st(k::DIM)));
            v.push(seg(format!("{at_least}{}", hms(mid as u64)), bold(k::BRIGHT)));
            if mid >= 5.0 && hi - lo > 0.15 * mid && hi < 50.0 * mid {
                v.push(seg(format!(" ({}–{})", hms(lo as u64), hms(hi as u64)), st(k::DIM)));
            }
            if m.scan_done && (30.0..86400.0).contains(&mid) {
                v.push(seg("  done ", st(k::FAINT)));
                v.push(seg(format!("≈{}", clock(mid)), st(k::TEXT)));
            }
        }
    }
    v.push(sep());
    v.push(seg(grp(m.files_done), bold(k::TEXT)));
    v.push(seg(format!("/{} files", grp(m.files_queued)), st(k::DIM)));
    put(b, r.x, r.y, r.right(), &v);
}

const SPIN: [char; 10] = ['⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'];

fn pipeline(b: &mut Buffer, r: Rect, m: &Model) {
    let ms = m.now.duration_since(m.t0).as_millis() as u64;
    let active = m.rows.iter().filter(|r| r.active()).count() as u64;
    let queued = m.files_queued.saturating_sub(m.files_done + active);
    let moving = !m.paused && !(m.scan_done && m.files_done >= m.files_queued);
    let mut v: Vec<Seg> = Vec::new();
    // A dot travels down each link while work flows.
    let link = |v: &mut Vec<Seg>, i: u64| {
        v.push(seg(" ", st(k::FAINT)));
        let p = (ms / 120 + 3 - i % 3) % 3;
        for j in 0..3 {
            if moving && j == p {
                v.push(seg("•", st(k::ACCENT)));
            } else {
                v.push(seg("─", st(k::FAINT)));
            }
        }
        v.push(seg(" ", st(k::FAINT)));
    };
    if m.scan_done {
        v.push(seg("✓ ", st(k::OK)));
    } else {
        v.push(seg(format!("{} ", SPIN[(ms / 80) as usize % SPIN.len()]), st(k::ACCENT)));
    }
    v.push(seg("scan ", st(k::DIM)));
    v.push(seg(grp(m.dirs_listed), st(k::TEXT)));
    v.push(seg(if m.scan_done { " dirs".to_string() } else { format!("/{} dirs", grp(m.dirs)) }, st(k::DIM)));
    link(&mut v, 0);
    v.push(seg(grp(m.files), st(k::TEXT)));
    v.push(seg(" seen", st(k::DIM)));
    link(&mut v, 1);
    v.push(seg(grp(queued), st(k::TEXT)));
    v.push(seg(" queued", st(k::DIM)));
    link(&mut v, 2);
    v.push(seg(grp(m.streams), st(k::TEXT)));
    v.push(seg(" streaming", st(k::DIM)));
    link(&mut v, 3);
    v.push(seg(grp(m.files_done), st(k::TEXT)));
    v.push(seg(" done", st(k::DIM)));

    let hue = |n: u64, col: Rgb| st(if n > 0 { col } else { k::FAINT });
    let counters = vec![
        seg("↻ ", hue(m.retries, k::WARN)),
        seg(grp(m.retries), hue(m.retries, k::WARN)),
        seg("  ✂ ", hue(m.splits, k::SPLIT)),
        seg(grp(m.splits), hue(m.splits, k::SPLIT)),
        seg("  ✗ ", hue(m.errors, k::ERR)),
        seg(grp(m.errors), hue(m.errors, k::ERR)),
    ];
    let rx = r.right().saturating_sub(wid(&counters));
    let end = put(b, r.x, r.y, rx.saturating_sub(2), &v);
    if end + 2 <= rx {
        put(b, rx, r.y, r.right(), &counters);
    }
}

// ── throughput chart ──────────────────────────────────────────────────────

/// The next round number at or above `v`, in binary units: 1, 2, 2.5 or 5 × 10ⁿ.
fn nice_ceil(v: f64) -> f64 {
    let mut unit = 1.0;
    while v / unit >= 1024.0 {
        unit *= 1024.0;
    }
    let x = v / unit;
    let e = 10f64.powf(x.log10().floor());
    let n = [1.0, 2.0, 2.5, 5.0, 10.0].into_iter().find(|&n| x / e <= n).unwrap_or(10.0);
    n * e * unit
}

/// The shortest time span the charts show, in columns.
const MIN_SPAN: usize = 60;

fn chart(b: &mut Buffer, r: Rect, m: &Model) {
    const LW: u16 = 6;
    let (iw, ih) = (r.width.saturating_sub(2), r.height.saturating_sub(2));
    if iw <= LW + 4 || ih < 2 {
        panel(b, r, "throughput", "");
        return;
    }
    let pw = iw - LW;
    let need = pw as usize * 2;
    let n = m.chart.len();
    // Early on, stretch what there is over the width (at least 30 s); later, scroll.
    let span = n.clamp(MIN_SPAN, need.max(MIN_SPAN));
    let pts: Vec<Option<f64>> = (0..need)
        .map(|i| {
            let back = span - i * span / need;
            (back <= n).then(|| m.chart[n - back])
        })
        .collect();
    let (sum, cnt, max) = pts.iter().flatten().fold((0.0, 0, 0.0f64), |(s, c, mx), &v| (s + v, c + 1, mx.max(v)));
    let avg = if cnt > 0 { sum / cnt as f64 } else { 0.0 };
    let top = nice_ceil(max.max(m.rate).max(1024.0) * 1.05);
    let window = (span as f64 * COLUMN.as_secs_f64()) as u64;
    let mut extra = format!("last {} · avg {}/s", hms(window), human(avg as u64));
    if m.peak > 0.0 {
        extra += &format!(" · peak {}/s", human(m.peak as u64));
    }
    let inner = panel(b, r, "throughput", &extra);

    let dots = ih as usize * 4;
    let height = |v: f64| if v <= 0.0 { 0 } else { ((v / top * dots as f64).round() as usize).clamp(1, dots) };
    let avg_row = (avg > 0.0).then(|| ih as usize - 1 - ((avg / top * ih as f64) as usize).min(ih as usize - 1));
    for cx in 0..pw {
        let a = pts[2 * cx as usize].map(height);
        let z = pts[2 * cx as usize + 1].map(height);
        for cy in 0..ih {
            let rb = (ih - 1 - cy) as usize;
            let mut bits = 0u8;
            for j in 0..4 {
                let lvl = rb * 4 + (3 - j);
                if a.is_some_and(|h| lvl < h) {
                    bits |= [0x01, 0x02, 0x04, 0x40][j];
                }
                if z.is_some_and(|h| lvl < h) {
                    bits |= [0x08, 0x10, 0x20, 0x80][j];
                }
            }
            let (x, y) = (inner.x + LW + cx, inner.y + cy);
            if bits != 0 {
                let t = (rb as f32 + 0.5) / ih as f32;
                let mut col = mix(Rgb(34, 86, 150), k::ACCENT, t);
                if t > 0.75 {
                    col = mix(col, k::WHITE, (t - 0.75) * 1.2);
                }
                if cx + 2 >= pw {
                    col = mix(col, k::WHITE, 0.25);
                }
                px(b, x, y, char::from_u32(0x2800 + bits as u32).unwrap_or(' '), col, None);
            } else if avg_row == Some(cy as usize) && a.is_some() {
                px(b, x, y, '┄', k::FAINT, None);
            }
        }
    }
    for cy in 0..ih {
        px(b, inner.x + LW - 1, inner.y + cy, '│', k::BORDER, None);
    }
    let mut label = |cy: u16, v: f64| {
        b.set_stringn(inner.x, inner.y + cy, format!("{:>5}", short(v)), 5, st(k::DIM));
        px(b, inner.x + LW - 1, inner.y + cy, '┤', k::BORDER, None);
    };
    label(0, top);
    if ih >= 4 {
        label(ih / 2, top * (ih - ih / 2) as f64 / ih as f64);
    }
    label(ih - 1, 0.0);
}

// ── streams heat map ──────────────────────────────────────────────────────

fn cell_rgb(cell: LaneCell, peak: f64) -> Rgb {
    match cell {
        LaneCell::Off => k::PARKED,
        LaneCell::Idle => k::VOID,
        LaneCell::Warm => k::WARM,
        LaneCell::Stall => k::STALL,
        LaneCell::Paused => k::PAUSED,
        LaneCell::Rate(r) => heat(((r as f64 / peak).clamp(0.0, 1.0) as f32).powf(0.6)),
    }
}

/// Several streams drawn as one pixel: their mean rate, else their worst state.
fn merge(cells: &[LaneCell]) -> LaneCell {
    let (mut sum, mut n) = (0.0f32, 0);
    let (mut stall, mut paused, mut warm, mut idle) = (false, false, false, false);
    for &c in cells {
        match c {
            LaneCell::Rate(r) => {
                sum += r;
                n += 1;
            }
            LaneCell::Stall => stall = true,
            LaneCell::Paused => paused = true,
            LaneCell::Warm => warm = true,
            LaneCell::Idle => idle = true,
            LaneCell::Off => {}
        }
    }
    if n > 0 {
        LaneCell::Rate(sum / n as f32)
    } else if stall {
        LaneCell::Stall
    } else if paused {
        LaneCell::Paused
    } else if warm {
        LaneCell::Warm
    } else if idle {
        LaneCell::Idle
    } else {
        LaneCell::Off
    }
}

fn streams(b: &mut Buffer, r: Rect, m: &Model) {
    let n = m.lanes;
    let (mut busy, mut stalled) = (0, 0);
    for c in m.spectro.back().into_iter().flatten() {
        match c {
            LaneCell::Rate(_) | LaneCell::Warm => busy += 1,
            LaneCell::Stall => {
                busy += 1;
                stalled += 1;
            }
            _ => {}
        }
    }
    let mut extra = format!("{busy} busy");
    if stalled > 0 {
        extra += &format!(" · {stalled} stalled");
    }
    if m.lanes_open < m.lanes_on {
        extra += &format!(" · {} held back", m.lanes_on - m.lanes_open);
    }
    if m.lanes_on < n {
        extra += &format!(" · {} parked", n - m.lanes_on);
    }
    let inner = panel(b, r, "streams", &extra);
    if inner.width < 10 || inner.height < 2 || n == 0 {
        return;
    }
    let legend = inner.height >= 5;
    let rows = (inner.height - legend as u16) as usize;
    let per = n.div_ceil(rows * 2).max(1);
    let groups = n.div_ceil(per);
    let used = groups.div_ceil(2);
    let lx = inner.x + 5;
    let tw = inner.width.saturating_sub(5) as usize;
    let len = m.spectro.len();
    let span = len.clamp(MIN_SPAN / 2, tw.max(MIN_SPAN / 2));
    let cols: Vec<Option<&Vec<LaneCell>>> = (0..tw)
        .map(|i| {
            let back = span - i * span / tw;
            (back <= len).then(|| &m.spectro[len - back])
        })
        .collect();
    let group = |col: &[LaneCell], g: usize| {
        let a = g * per;
        let e = (a + per).min(col.len());
        if a >= e { LaneCell::Off } else { merge(&col[a..e]) }
    };
    for row in 0..used {
        let y = inner.y + row as u16;
        let (ga, gb) = (row * 2, row * 2 + 1);
        b.set_stringn(inner.x, y, format!("{:>3}", ga * per + 1), 3, st(k::FAINT));
        px(b, inner.x + 3, y, '▀', lane(ga * per), (gb < groups).then(|| lane(gb * per)));
        for (ci, col) in cols.iter().enumerate() {
            let Some(col) = col else { continue };
            let top = cell_rgb(group(col, ga), m.lane_peak);
            let bot = (gb < groups).then(|| cell_rgb(group(col, gb), m.lane_peak));
            px(b, lx + ci as u16, y, '▀', top, bot);
        }
    }
    if legend {
        let y = inner.y + inner.height - 1;
        let mut x = inner.x + 1;
        for (col, name) in [(k::VOID, " idle "), (k::WARM, " wait "), (k::STALL, " stall "), (k::PAUSED, " pause ")] {
            px(b, x, y, '█', col, None);
            x = put(b, x + 1, y, inner.right(), &[seg(name, st(k::DIM))]);
        }
        for i in 0..8 {
            px(b, x + i, y, '█', heat(i as f32 / 7.0), None);
        }
        put(b, x + 9, y, inner.right(), &[seg(format!("{}/s per stream", short(m.lane_peak)), st(k::DIM))]);
    }
}

// ── files in flight ───────────────────────────────────────────────────────

fn inflight(b: &mut Buffer, r: Rect, m: &Model) {
    let active: Vec<usize> = (0..m.rows.len()).filter(|&i| m.rows[i].active()).collect();
    let ranges: usize = active.iter().map(|&i| m.rows[i].file.chunks.iter().filter(|c| c.running).count()).sum();
    let extra = if active.is_empty() { String::new() } else { format!("{} files · {ranges} ranges", active.len()) };
    let inner = panel(b, r, "in flight", &extra);
    if inner.width < 24 || inner.height == 0 {
        return;
    }
    if m.rows.is_empty() {
        let msg = if m.paused {
            "paused"
        } else if !m.scan_done {
            "scanning…"
        } else if m.files_done >= m.files_queued {
            "all done"
        } else {
            "waiting for a stream…"
        };
        center(b, inner, msg, k::DIM);
        return;
    }
    let h = inner.height as usize;
    let per = if active.len() * 3 <= h && inner.width >= 40 {
        3
    } else if active.len() * 2 <= h && inner.width >= 40 {
        2
    } else {
        1
    };
    let cap = (h / per).max(1);
    let mut keep = vec![true; m.rows.len()];
    let mut count = m.rows.len();
    let mut ghosts: Vec<usize> = (0..m.rows.len()).filter(|&i| !m.rows[i].active()).collect();
    ghosts.sort_by_key(|&i| m.rows[i].gone);
    for i in ghosts {
        if count <= cap {
            break;
        }
        keep[i] = false;
        count -= 1;
    }
    let (mut hidden, mut hidden_rem) = (0usize, 0u64);
    if count > cap {
        // Too many to list: show the ones with the most left to fetch.
        let mut act = active.clone();
        act.sort_by_key(|&i| std::cmp::Reverse(file_progress(&m.rows[i].file).0));
        for &i in act.iter().skip(cap - 1) {
            keep[i] = false;
            hidden += 1;
            hidden_rem += file_progress(&m.rows[i].file).0;
        }
    }
    let mut y = inner.y;
    for (i, row) in m.rows.iter().enumerate() {
        if !keep[i] {
            continue;
        }
        if per >= 2 {
            row_two(b, inner.x, y, inner.width, row, m);
            if per == 3 {
                bar(b, inner.x + 1, y + 2, inner.width.saturating_sub(2), row, m);
            }
        } else {
            row_one(b, inner.x, y, inner.width, row, m);
        }
        y += per as u16;
    }
    if hidden > 0 {
        let msg = format!("+ {hidden} more in flight · {} to go", human(hidden_rem));
        put(b, inner.x + 1, inner.y + inner.height - 1, inner.right(), &[seg(msg, st(k::DIM))]);
    }
}

fn row_icon(row: &Row) -> (char, Rgb) {
    match (row.active(), row.outcome) {
        (true, _) => {
            let l = row.file.chunks.iter().find(|c| c.running).and_then(|c| c.lane);
            ('▸', l.map(lane).unwrap_or(k::DIM))
        }
        (false, Some(true)) => ('✓', k::OK),
        (false, Some(false)) => ('✗', k::ERR),
        (false, None) => ('…', k::FAINT),
    }
}

fn row_stats(row: &Row, m: &Model, compact: bool) -> Vec<Seg> {
    let f = &row.file;
    let (rem, have, running, rate) = file_progress(f);
    match (row.active(), row.outcome) {
        (false, Some(true)) => {
            let took = row.gone.unwrap_or(m.now).duration_since(row.since).as_secs().max(1);
            vec![seg(f.size.map(human).unwrap_or_default(), st(k::OK)), seg(format!(" in {}", hms(took)), st(k::DIM))]
        }
        (false, Some(false)) => vec![seg("failed", bold(k::ERR))],
        (false, None) => vec![seg("waiting for a stream", st(k::FAINT))],
        _ => {
            let mut v = Vec::new();
            if let Some(s) = f.size.filter(|&s| s > 0) {
                v.push(seg(format!("{:>3}%", have * 100 / s), bold(k::TEXT)));
            }
            if !compact {
                let size = f.size.map(human).unwrap_or_else(|| "?".into());
                v.push(seg(format!("  {} / {size}", human(have)), st(k::DIM)));
            }
            v.push(seg(format!("  ×{running:<2}"), st(if running > 1 { k::SPLIT } else { k::DIM })));
            let r = rate.map_or_else(|| "…".to_string(), |r| format!("{}/s", short(r)));
            v.push(seg(format!(" {r:>7}"), st(if rate.is_some() { k::TEXT } else { k::FAINT })));
            if let Some(r) = rate.filter(|&r| !compact && r > 1.0 && rem > 0) {
                v.push(seg(format!("  {:>5}", hms((rem as f64 / r) as u64)), st(k::DIM)));
            }
            v
        }
    }
}

fn row_two(b: &mut Buffer, x: u16, y: u16, w: u16, row: &Row, m: &Model) {
    let (icon, col) = row_icon(row);
    let mut stats = row_stats(row, m, false);
    if (w as usize) < wid(&stats) as usize + 28 {
        stats = row_stats(row, m, true);
    }
    let sw = wid(&stats);
    let nw = (w as usize).saturating_sub(sw as usize + 6);
    let name = if row.active() { k::TEXT } else { k::DIM };
    put(b, x + 1, y, x + w, &[seg(format!("{icon} "), bold(col)), seg(ellipsize(&row.file.rel, nw), st(name))]);
    put(b, (x + w).saturating_sub(sw + 1), y, x + w, &stats);
    bar(b, x + 1, y + 1, w.saturating_sub(2), row, m);
}

fn row_one(b: &mut Buffer, x: u16, y: u16, w: u16, row: &Row, m: &Model) {
    const SW: u16 = 22;
    let (icon, col) = row_icon(row);
    let nw = (w as usize * 36 / 100).clamp(12, 48);
    let name = if row.active() { k::TEXT } else { k::DIM };
    put(b, x + 1, y, x + w, &[seg(format!("{icon} "), bold(col)), seg(ellipsize(&row.file.rel, nw), st(name))]);
    let bx = x + 4 + nw as u16;
    let bw = w.saturating_sub(4 + nw as u16 + SW + 2);
    bar(b, bx, y, bw, row, m);
    put(b, bx + bw + 1, y, x + w, &row_stats(row, m, true));
}

/// A file's bytes at two pixels per cell (`▌` with different fore- and background).
fn bar(b: &mut Buffer, x: u16, y: u16, w: u16, row: &Row, m: &Model) {
    if w == 0 {
        return;
    }
    let mut pix = vec![k::TROUGH; w as usize * 2];
    match row.outcome {
        Some(true) => {
            let age = row.gone.map_or(0.0, |g| m.now.duration_since(g).as_secs_f32() / GHOST.as_secs_f32());
            pix.fill(mix(mix(k::OK, k::WHITE, (0.4 - age).max(0.0)), k::TROUGH, age * 0.85));
        }
        Some(false) => {
            paint(&mut pix, &row.file, m);
            pix.iter_mut().for_each(|p| *p = mix(*p, k::ERR, 0.6));
        }
        None => {
            paint(&mut pix, &row.file, m);
            if !row.active() {
                pix.iter_mut().for_each(|p| *p = mix(*p, k::TROUGH, 0.55));
            }
        }
    }
    for i in 0..w as usize {
        px(b, x + i as u16, y, '▌', pix[2 * i], Some(pix[2 * i + 1]));
    }
}

/// Calls `f(pixel, bytes)` for each pixel that `[s, e)` overlaps.
fn spread(s: u64, e: u64, bpp: f64, n: usize, mut f: impl FnMut(usize, f64)) {
    if e <= s || bpp <= 0.0 {
        return;
    }
    let (s, e) = (s as f64, e as f64);
    let p0 = (s / bpp) as usize;
    let p1 = ((e / bpp).ceil() as usize).min(n);
    for p in p0..p1 {
        let a = p as f64 * bpp;
        let ov = e.min(a + bpp) - s.max(a);
        if ov > 0.0 {
            f(p, ov);
        }
    }
}

/// Paints a file: each part in the color of the stream that fetched it, a bright
/// head where a stream is writing, a flash where a range was just split off.
fn paint(pix: &mut [Rgb], f: &FileView, m: &Model) {
    let n = pix.len();
    let Some(size) = f.size.filter(|&s| s > 0) else {
        comet(pix, m);
        return;
    };
    let bpp = size as f64 / n as f64;
    let mut fetched = vec![0f64; n];
    let mut who: Vec<(Option<usize>, f64)> = vec![(None, 0.0); n];
    let mut remain = vec![0f64; n];
    for ch in &f.chunks {
        let end = ch.end.min(size);
        let recv = ch.recv.min(end);
        spread(ch.start, recv, bpp, n, |p, ov| {
            fetched[p] += ov;
            if ov > who[p].1 {
                who[p] = (ch.lane, ov);
            }
        });
        spread(recv, end, bpp, n, |p, ov| remain[p] += ov);
    }
    for p in 0..n {
        let len = bpp.min(size as f64 - p as f64 * bpp).max(1e-9);
        let had = (len - fetched[p] - remain[p]).max(0.0);
        let done = ((fetched[p] + had) / len).clamp(0.0, 1.0) as f32;
        let base = if fetched[p] >= had { who[p].0.map_or(k::DONE, |l| mix(lane(l), k::VOID, 0.3)) } else { k::HAD };
        pix[p] = mix(k::TROUGH, base, done);
    }
    let pulse = ((m.now.duration_since(m.t0).as_secs_f32() * 5.0).sin() * 0.5 + 0.5) * 0.25;
    for ch in f.chunks.iter().filter(|c| c.running && c.recv < c.end.min(size)) {
        let p = ((ch.recv as f64 / bpp) as usize).min(n - 1);
        pix[p] = mix(ch.lane.map_or(k::BRIGHT, lane), k::WHITE, 0.3 + pulse);
    }
    for fl in m.flashes.iter().filter(|fl| fl.rel == f.rel) {
        let age = m.now.duration_since(fl.when).as_secs_f32() / FLASH.as_secs_f32();
        let p = ((fl.at as f64 / bpp) as usize).min(n - 1);
        pix[p] = mix(k::WHITE, k::SPLIT, age);
        if p > 0 {
            pix[p - 1] = mix(pix[p - 1], k::SPLIT, 1.0 - age);
        }
    }
}

/// Size unknown: a comet runs along the bar.
fn comet(pix: &mut [Rgb], m: &Model) {
    let n = pix.len() as f32;
    let head = (m.now.duration_since(m.t0).as_secs_f32() * 0.5).fract() * n;
    for (p, c) in pix.iter_mut().enumerate() {
        let d = head - p as f32;
        if (0.0..12.0).contains(&d) {
            *c = mix(k::TROUGH, k::ACCENT, 1.0 - d / 12.0);
        }
    }
}

// ── mirror map ────────────────────────────────────────────────────────────

fn field(b: &mut Buffer, r: Rect, m: &Model) {
    let (iw, ih) = (r.width.saturating_sub(2) as usize, r.height.saturating_sub(2) as usize);
    let n = iw * ih * 2;
    let total = m.planned;
    let bpp = if n > 0 { total as f64 / n as f64 } else { 0.0 };
    let extra = if total > 0 && n > 0 { format!("▪ = {}", human(bpp.max(1.0) as u64)) } else { String::new() };
    let inner = panel(b, r, "mirror map", &extra);
    if n == 0 {
        return;
    }
    if total == 0 {
        center(b, inner, if m.scan_done { "nothing to transfer" } else { "waiting for the first files…" }, k::DIM);
        return;
    }
    let mut done = vec![0f32; n];
    let mut fail = vec![0f32; n];
    let mut glow = vec![0f32; n];
    let mut lcov = vec![0f32; n];
    let mut lbest = vec![0f32; n];
    let mut lid = vec![usize::MAX; n];
    let add = |v: &mut Vec<f32>, s: u64, e: u64| spread(s, e, bpp, n, |p, ov| v[p] = (v[p] + (ov / bpp) as f32).min(1.0));
    for (&s, &(e, ok)) in &m.done_set {
        add(if ok { &mut done } else { &mut fail }, s, e);
    }
    let mut heads = Vec::new();
    for row in m.rows.iter().filter(|r| r.outcome.is_none()) {
        let f = &row.file;
        let mut ch: Vec<&ChunkView> = f.chunks.iter().filter(|c| c.end != UNKNOWN_END).collect();
        ch.sort_by_key(|c| c.start);
        // The file's planned bytes, range after range, from its place in the job.
        let mut off = f.gofs;
        for c in ch {
            let len = c.end.saturating_sub(c.start);
            let got = c.recv.min(c.end).saturating_sub(c.start);
            if c.done {
                add(&mut done, off, off + len);
            } else {
                let l = c.lane.unwrap_or(usize::MAX);
                spread(off, off + got, bpp, n, |p, ov| {
                    let ov = (ov / bpp) as f32;
                    if ov > lbest[p] {
                        lbest[p] = ov;
                        lid[p] = l;
                    }
                    lcov[p] = (lcov[p] + ov).min(1.0);
                });
                if c.running && got < len {
                    heads.push((off + got, l));
                }
            }
            off += len;
        }
    }
    for &(s, e, when) in &m.fresh {
        let t = 1.0 - m.now.duration_since(when).as_secs_f32() / GLOW.as_secs_f32();
        if t > 0.0 {
            spread(s, e, bpp, n, |p, _| glow[p] = glow[p].max(t));
        }
    }
    let mut pix: Vec<Rgb> = (0..n)
        .map(|p| {
            let mut col = mix(k::VOID, k::DONE, done[p]);
            if lcov[p] > 0.0 {
                let lc = if lid[p] == usize::MAX { k::DONE } else { mix(lane(lid[p]), k::VOID, 0.25) };
                col = mix(col, lc, lcov[p]);
            }
            col = mix(col, k::ERR, fail[p]);
            mix(col, k::GLOW, glow[p] * 0.85)
        })
        .collect();
    for (g, l) in heads {
        let p = ((g as f64 / bpp) as usize).min(n - 1);
        pix[p] = mix(if l == usize::MAX { k::BRIGHT } else { lane(l) }, k::WHITE, 0.45);
    }
    for cy in 0..ih {
        for cx in 0..iw {
            let (top, bot) = (pix[2 * cy * iw + cx], pix[(2 * cy + 1) * iw + cx]);
            px(b, inner.x + cx as u16, inner.y + cy as u16, '▀', top, Some(bot));
        }
    }
}

// ── events, footer, help ──────────────────────────────────────────────────

fn events(b: &mut Buffer, r: Rect, m: &Model) {
    let extra = if m.errors > 0 { format!("{} errors", grp(m.errors)) } else { String::new() };
    let inner = panel(b, r, "events", &extra);
    let h = inner.height as usize;
    if h == 0 {
        return;
    }
    if m.events.is_empty() {
        center(b, inner, "nothing to report yet · press ? for help", k::FAINT);
        return;
    }
    // The tail, with the latest errors kept in view above it.
    let older = m.events.len().saturating_sub(h);
    let mut pinned: Vec<&Event> = m.events.iter().take(older).filter(|e| e.kind == Ev::Error).rev().take(h / 2).collect();
    pinned.reverse();
    let tail = m.events.iter().skip(m.events.len().saturating_sub(h - pinned.len()));
    for (i, e) in pinned.into_iter().chain(tail).enumerate() {
        event_line(b, inner.x + 1, inner.y + i as u16, inner.right(), e, m);
    }
}

fn event_line(b: &mut Buffer, x: u16, y: u16, max_x: u16, e: &Event, m: &Model) {
    let (icon, col, text_col) = match e.kind {
        Ev::Error => ('✗', k::ERR, k::ERR),
        Ev::Warn => ('!', k::WARN, k::WARN),
        Ev::Info => ('·', k::DIM, k::DIM),
        Ev::Retry => ('↻', k::WARN, k::TEXT),
        Ev::Split => ('✂', k::SPLIT, k::TEXT),
        Ev::Done => ('✓', k::OK, k::TEXT),
    };
    let text = match e.kind {
        Ev::Done => e.text.strip_prefix("Transferred ").unwrap_or(&e.text),
        Ev::Split => e.text.strip_prefix("Splitting ").unwrap_or(&e.text),
        _ => &e.text,
    }
    .replace('\n', " ");
    let t = e.at.saturating_duration_since(m.t0).as_secs();
    let mut v = vec![seg(format!("{:>5} ", hms(t)), st(k::FAINT)), seg(format!("{icon} "), bold(col))];
    // lftp quotes paths `like this'; here the path stands out instead.
    match text.find('`').and_then(|a| text[a + 1..].find('\'').map(|b| (a, a + 1 + b))) {
        Some((a, z)) if text_col == k::TEXT => {
            v.push(seg(&text[..a], st(k::DIM)));
            v.push(seg(&text[a + 1..z], st(k::TEXT)));
            v.push(seg(&text[z + 1..], st(k::DIM)));
        }
        _ => v.push(seg(text, st(text_col))),
    }
    put(b, x, y, max_x, &v);
}

fn footer(b: &mut Buffer, r: Rect, m: &Model) {
    let cap = Style::new().fg(c(k::BRIGHT)).bg(c(k::BORDER)).add_modifier(Modifier::BOLD);
    let key = |s: &str| seg(format!(" {s} "), cap);
    let v = vec![
        seg(" ", st(k::DIM)),
        key("space"),
        seg(if m.paused { " resume   " } else { " pause   " }, st(k::DIM)),
        key("+ −"),
        seg(" streams   ", st(k::DIM)),
        key("?"),
        seg(" help   ", st(k::DIM)),
        key("q"),
        seg(" quit", st(k::DIM)),
    ];
    let end = put(b, r.x, r.y, r.right(), &v);
    let toast = m.toast.as_ref().filter(|(_, at)| m.now.duration_since(*at) < Duration::from_millis(2500));
    let right = if m.quitting {
        vec![seg("saving resume state…", loud(k::WARN))]
    } else if let Some((t, _)) = toast {
        vec![seg(t.clone(), bold(k::ACCENT))]
    } else {
        vec![seg(format!("rorrim {}", m.info.version), st(k::FAINT))]
    };
    let rx = r.right().saturating_sub(wid(&right) + 1);
    if rx > end + 1 {
        put(b, rx, r.y, r.right(), &right);
    }
}

fn help(b: &mut Buffer, area: Rect) {
    const LINES: [(&str, &str); 14] = [
        ("space", "pause / resume every transfer"),
        ("+  −", "more / fewer streams, while it runs"),
        ("q q", "quit; state is saved and rorrim -c resumes"),
        ("ctrl-c", "quit right away (state saved too)"),
        ("ctrl-z", "suspend"),
        ("?  esc", "close this help"),
        ("", ""),
        ("in flight", "one bar per file, each part painted in the color"),
        ("", "of the stream fetching it; a flash marks a steal"),
        ("streams", "one row per stream, time flowing right:"),
        ("", "brighter is faster, red stalled, dark idle"),
        ("mirror map", "the whole job, one pixel per slice of bytes, in"),
        ("", "the order files were found; it glows as they land"),
        ("✂ ↻ ✗", "ranges split off, retries, errors"),
    ];
    let w = 66.min(area.width.saturating_sub(2));
    let h = (LINES.len() as u16 + 4).min(area.height.saturating_sub(2));
    let r = Rect::new((area.width - w) / 2, (area.height - h) / 2, w, h);
    Clear.render(r, b);
    let inner = panel(b, r, "rorrim · live view", "");
    for (i, (key, what)) in LINES.iter().enumerate() {
        let y = inner.y + 1 + i as u16;
        if y >= inner.bottom() {
            break;
        }
        put(b, inner.x + 2, y, inner.right(), &[seg(format!("{key:<12}"), bold(k::ACCENT)), seg(*what, st(k::TEXT))]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        assert_eq!(split_rate(412.0 * 1048576.0), ("412".into(), "MiB/s"));
        assert_eq!(split_rate(41.3 * 1048576.0), ("41.3".into(), "MiB/s"));
        assert_eq!(split_rate(1000.0 * 1048576.0), ("0.98".into(), "GiB/s"));
        assert_eq!(split_rate(12.0), ("12".into(), "B/s"));
        assert_eq!(grp(1234567), "1,234,567");
        assert_eq!(grp(12), "12");
        assert_eq!(short(1536.0 * 1048576.0), "1.5G");
        assert_eq!(nice_ceil(3.3 * 1048576.0), 5.0 * 1048576.0);
        assert_eq!(nice_ceil(700.0), 1000.0);
        assert_eq!(ellipsize("pool/main/linux-image.deb", 12), "poo…mage.deb");
        assert_eq!(ellipsize("short", 12), "short");
    }

    #[test]
    fn spread_covers_exactly() {
        let mut got = vec![0.0; 4];
        spread(5, 25, 10.0, 4, |p, ov| got[p] += ov);
        assert_eq!(got, vec![5.0, 10.0, 5.0, 0.0]);
    }
}

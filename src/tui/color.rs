//! One palette for the live view. True color where the terminal has it, the
//! nearest of the 256 xterm colors elsewhere, and washed out while paused.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use ratatui::style::Color;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rgb(pub u8, pub u8, pub u8);

pub const TEXT: Rgb = Rgb(200, 206, 222);
pub const BRIGHT: Rgb = Rgb(242, 246, 255);
pub const DIM: Rgb = Rgb(118, 126, 150);
pub const FAINT: Rgb = Rgb(70, 77, 99);
pub const BORDER: Rgb = Rgb(54, 61, 82);
pub const TROUGH: Rgb = Rgb(31, 35, 49);
pub const VOID: Rgb = Rgb(23, 26, 37);
pub const ACCENT: Rgb = Rgb(94, 234, 212);
pub const DEEP: Rgb = Rgb(20, 104, 124);
pub const BLUE: Rgb = Rgb(122, 162, 247);
pub const SPLIT: Rgb = Rgb(232, 121, 249);
pub const WARN: Rgb = Rgb(250, 189, 47);
pub const ERR: Rgb = Rgb(247, 98, 108);
pub const OK: Rgb = Rgb(120, 220, 150);
/// Finished bytes in the mirror map.
pub const DONE: Rgb = Rgb(30, 106, 116);
/// Bytes that were already on disk (a resumed file).
pub const HAD: Rgb = Rgb(64, 98, 92);
pub const GLOW: Rgb = Rgb(196, 255, 242);
pub const STALL: Rgb = Rgb(150, 36, 52);
pub const WARM: Rgb = Rgb(60, 66, 92);
pub const PARKED: Rgb = Rgb(40, 34, 54);
pub const PAUSED: Rgb = Rgb(84, 66, 22);
pub const WHITE: Rgb = Rgb(255, 255, 255);

/// Set while transfers are paused: every color is drawn as a muted gray.
pub static MUTED: AtomicBool = AtomicBool::new(false);

pub fn truecolor() -> bool {
    static TC: OnceLock<bool> = OnceLock::new();
    *TC.get_or_init(|| {
        let env = |k| std::env::var(k).unwrap_or_default().to_ascii_lowercase();
        let ct = env("COLORTERM");
        if ct.contains("truecolor") || ct.contains("24bit") {
            return true;
        }
        let prog = env("TERM_PROGRAM");
        if prog == "apple_terminal" {
            return false;
        }
        if ["iterm.app", "wezterm", "vscode", "ghostty", "hyper", "tabby", "rio", "warpterminal"].contains(&prog.as_str()) {
            return true;
        }
        let term = env("TERM");
        ["direct", "kitty", "alacritty", "foot", "ghostty", "wezterm"].iter().any(|t| term.contains(t))
    })
}

pub fn c(x: Rgb) -> Color {
    let x = if MUTED.load(Relaxed) { muted(x) } else { x };
    if truecolor() { Color::Rgb(x.0, x.1, x.2) } else { Color::Indexed(ansi256(x)) }
}

/// Like `c`, but never muted: what must stand out while paused.
pub fn vivid(x: Rgb) -> Color {
    if truecolor() { Color::Rgb(x.0, x.1, x.2) } else { Color::Indexed(ansi256(x)) }
}

fn muted(x: Rgb) -> Rgb {
    let l = ((0.30 * x.0 as f32 + 0.59 * x.1 as f32 + 0.11 * x.2 as f32) * 0.8) as u8;
    mix(x, Rgb(l, l, l), 0.85)
}

/// Nearest xterm-256 color: the 6×6×6 cube or the gray ramp, whichever is closer.
pub fn ansi256(Rgb(r, g, b): Rgb) -> u8 {
    const LV: [u8; 6] = [0, 95, 135, 175, 215, 255];
    let q = |v: u8| -> usize {
        if v < 48 {
            0
        } else if v < 115 {
            1
        } else {
            ((v as usize - 35) / 40).min(5)
        }
    };
    let dist = |x: (u8, u8, u8)| {
        let d = |a: u8, b: u8| (a as i32 - b as i32).pow(2);
        d(x.0, r) + d(x.1, g) + d(x.2, b)
    };
    let (qr, qg, qb) = (q(r), q(g), q(b));
    let cube = dist((LV[qr], LV[qg], LV[qb]));
    let avg = (r as u32 + g as u32 + b as u32) / 3;
    let gi = (avg.saturating_sub(3) / 10).min(23) as u8;
    let gv = 8 + 10 * gi;
    if dist((gv, gv, gv)) < cube { 232 + gi } else { 16 + 36 * qr as u8 + 6 * qg as u8 + qb as u8 }
}

pub fn mix(a: Rgb, b: Rgb, t: f32) -> Rgb {
    let t = t.clamp(0.0, 1.0);
    let f = |x: u8, y: u8| (x as f32 + (y as f32 - x as f32) * t).round() as u8;
    Rgb(f(a.0, b.0), f(a.1, b.1), f(a.2, b.2))
}

fn hsl(h: f32, s: f32, l: f32) -> Rgb {
    let c = (1.0 - (2.0 * l - 1.0).abs()) * s;
    let hp = h / 60.0;
    let x = c * (1.0 - (hp % 2.0 - 1.0).abs());
    let (r, g, b) = match hp as u32 {
        0 => (c, x, 0.0),
        1 => (x, c, 0.0),
        2 => (0.0, c, x),
        3 => (0.0, x, c),
        4 => (x, 0.0, c),
        _ => (c, 0.0, x),
    };
    let m = l - c / 2.0;
    let f = |v: f32| ((v + m) * 255.0).round().clamp(0.0, 255.0) as u8;
    Rgb(f(r), f(g), f(b))
}

/// The color of transfer stream `i`, the same in every panel (golden-angle hues).
pub fn lane(i: usize) -> Rgb {
    hsl((195.0 + i as f32 * 137.508) % 360.0, 0.72, 0.66)
}

/// Throughput heat: navy, blue, cyan, mint, white.
pub fn heat(t: f32) -> Rgb {
    const STOPS: [(f32, Rgb); 6] = [
        (0.0, Rgb(26, 34, 58)),
        (0.2, Rgb(28, 62, 118)),
        (0.45, Rgb(36, 122, 190)),
        (0.7, Rgb(64, 200, 222)),
        (0.88, Rgb(160, 244, 226)),
        (1.0, Rgb(250, 255, 250)),
    ];
    let t = t.clamp(0.0, 1.0);
    for w in STOPS.windows(2) {
        if t <= w[1].0 {
            return mix(w[0].1, w[1].1, (t - w[0].0) / (w[1].0 - w[0].0));
        }
    }
    STOPS[5].1
}

/// An SGR foreground escape for printing outside the live view.
pub fn sgr(x: Rgb) -> String {
    if truecolor() { format!("\x1b[38;2;{};{};{}m", x.0, x.1, x.2) } else { format!("\x1b[38;5;{}m", ansi256(x)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ansi256_picks_near_colors() {
        assert_eq!(ansi256(Rgb(0, 0, 0)), 16);
        assert_eq!(ansi256(Rgb(255, 255, 255)), 231);
        assert_eq!(ansi256(Rgb(255, 0, 0)), 196);
        assert_eq!(ansi256(Rgb(128, 128, 128)), 244);
    }

    #[test]
    fn lanes_are_distinct() {
        let v: Vec<Rgb> = (0..32).map(lane).collect();
        for i in 0..v.len() {
            for j in i + 1..v.len() {
                assert_ne!(v[i], v[j]);
            }
        }
    }
}

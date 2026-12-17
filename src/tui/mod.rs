//! The live view: a full-screen picture of a mirror while it runs, drawn on
//! stderr from its own thread (a slow terminal never holds up a transfer).
//!
//! It shows what is special about rorrim's scheduling: every file in flight as
//! a bar painted by the streams fetching it (a range stolen by an idle stream
//! flashes where it was cut), a heat map of each stream over time, and the whole
//! job as a map of bytes. Space pauses, `+`/`-` change the number of streams
//! while it runs, `q q` quits (resumable with `-c`).

mod color;
mod draw;
mod model;

use std::io::{self, BufWriter, IsTerminal, Stderr};
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::{Arc, Once};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::crossterm::{cursor, execute, queue, terminal};

pub use model::Info;
use model::Model;

use crate::engine::Engine;
use crate::stats::{Console, Stats, human};

const FRAME: Duration = Duration::from_millis(80);

type Term = Terminal<CrosstermBackend<BufWriter<Stderr>>>;

/// Whether the terminal is ours (restored on panic only then).
static ACTIVE: AtomicBool = AtomicBool::new(false);

/// What the run looked like, for the line printed after the live view closes.
pub struct Receipt {
    pub per_sec: Vec<f64>,
    pub peak: f64,
}

pub struct Tui {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<Receipt>>,
}

/// Whether the live view can run: stderr is a real terminal of a usable size.
pub fn supported() -> bool {
    io::stderr().is_terminal()
        && std::env::var("TERM").map_or(true, |t| t != "dumb")
        && terminal::size().is_ok_and(|(w, h)| w >= 60 && h >= 14)
}

impl Tui {
    /// Takes over the terminal. `quit` is notified when the user asks to stop.
    pub fn start(
        info: Info,
        stats: Arc<Stats>,
        console: Arc<Console>,
        engine: Arc<Engine>,
        quit: Arc<tokio::sync::Notify>,
    ) -> io::Result<Tui> {
        let term = enter()?;
        console.set_live(true);
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        let c = console.clone();
        match thread::Builder::new().name("rorrim-tui".into()).spawn(move || run(term, info, stats, c, engine, quit, s)) {
            Ok(h) => Ok(Tui { stop, handle: Some(h) }),
            Err(e) => {
                restore();
                for line in console.set_live(false) {
                    eprintln!("{line}");
                }
                Err(e)
            }
        }
    }

    /// Gives the terminal back.
    pub fn finish(mut self) -> Option<Receipt> {
        self.stop.store(true, Release);
        self.handle.take().and_then(|h| h.join().ok())
    }
}

impl Drop for Tui {
    fn drop(&mut self) {
        self.stop.store(true, Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn enter() -> io::Result<Term> {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            restore();
            prev(info);
        }));
    });
    terminal::enable_raw_mode()?;
    ACTIVE.store(true, Release);
    let r = execute!(io::stderr(), terminal::EnterAlternateScreen, cursor::Hide).and_then(|_| blank());
    r.inspect_err(|_| restore())
}

/// A cleared screen and a terminal that knows it. (ratatui's own `clear` asks
/// the terminal where the cursor is and fails if it does not answer.)
fn blank() -> io::Result<Term> {
    let mut w = BufWriter::with_capacity(1 << 16, io::stderr());
    execute!(w, terminal::Clear(terminal::ClearType::All))?;
    Terminal::new(CrosstermBackend::new(w))
}

fn restore() {
    if ACTIVE.swap(false, AcqRel) {
        let _ = terminal::disable_raw_mode();
        let _ = execute!(io::stderr(), terminal::LeaveAlternateScreen, cursor::Show);
    }
}

fn run(
    mut term: Term,
    info: Info,
    stats: Arc<Stats>,
    console: Arc<Console>,
    engine: Arc<Engine>,
    quit: Arc<tokio::sync::Notify>,
    stop: Arc<AtomicBool>,
) -> Receipt {
    let mut m = Model::new(info, stats.lanes.len());
    while !stop.load(Acquire) {
        m.sample(&stats, &console, &engine);
        if draw(&mut term, &m).is_err() {
            // One more try on a fresh screen before giving up.
            let Ok(t) = blank() else { break };
            term = t;
            if draw(&mut term, &m).is_err() {
                break;
            }
        }
        let until = Instant::now() + FRAME;
        loop {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() || stop.load(Acquire) {
                break;
            }
            match event::poll(left) {
                Ok(true) => match event::read() {
                    Ok(Event::Key(key)) if key.kind != KeyEventKind::Release => {
                        if on_key(key, &mut m, &stats, &quit, &mut term) {
                            break;
                        }
                    }
                    Ok(Event::Resize(..)) => {
                        if let Ok(t) = blank() {
                            term = t;
                        }
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        thread::sleep(left);
                        break;
                    }
                },
                Ok(false) => break,
                Err(_) => {
                    thread::sleep(left);
                    break;
                }
            }
        }
    }
    drop(term);
    restore();
    m.receipt()
}

fn draw(term: &mut Term, m: &Model) -> io::Result<()> {
    // Synchronized output: the terminal shows whole frames, never half-drawn ones.
    queue!(term.backend_mut(), terminal::BeginSynchronizedUpdate)?;
    term.draw(|f| draw::frame(f, m))?;
    execute!(term.backend_mut(), terminal::EndSynchronizedUpdate)
}

/// Returns true when the frame should be redrawn at once.
fn on_key(key: KeyEvent, m: &mut Model, st: &Stats, quit: &tokio::sync::Notify, term: &mut Term) -> bool {
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let lanes = st.lanes.len();
    let set_lanes = |m: &mut Model, d: isize| {
        let n = (st.lanes_on.load(Relaxed) as isize + d).clamp(1, lanes as isize) as usize;
        st.lanes_on.store(n, Relaxed);
        m.toast(format!("streams {n}/{lanes}"));
    };
    match key.code {
        KeyCode::Char('c') if ctrl => {
            m.quitting = true;
            quit.notify_one();
        }
        KeyCode::Char('z') if ctrl => suspend(term),
        KeyCode::Char('q' | 'Q') => {
            if m.quit_armed.is_some_and(|t| t.elapsed() < Duration::from_secs(3)) {
                m.quitting = true;
                quit.notify_one();
            } else {
                m.quit_armed = Some(Instant::now());
                m.toast("q again to quit · rorrim -c resumes");
            }
        }
        KeyCode::Esc => {
            m.help = false;
            m.quit_armed = None;
        }
        KeyCode::Char(' ' | 'p') => {
            let on = !st.paused.load(Relaxed);
            st.set_paused(on);
            m.toast(if on { "paused · space resumes" } else { "resumed" });
        }
        KeyCode::Char('+' | '=') | KeyCode::Up | KeyCode::Right => set_lanes(m, 1),
        KeyCode::Char('-' | '_') | KeyCode::Down | KeyCode::Left => set_lanes(m, -1),
        KeyCode::Char('?' | 'h') | KeyCode::F(1) => m.help = !m.help,
        _ => return false,
    }
    true
}

/// Ctrl-Z: give the terminal back, stop, and take it again on `fg`.
fn suspend(term: &mut Term) {
    restore();
    // SAFETY: raising a signal on ourselves; the default action stops the process.
    unsafe {
        libc::raise(libc::SIGTSTP);
    }
    if terminal::enable_raw_mode().is_ok() {
        ACTIVE.store(true, Release);
        let _ = execute!(io::stderr(), terminal::EnterAlternateScreen, cursor::Hide);
        if let Ok(t) = blank() {
            *term = t;
        }
    }
}

impl Receipt {
    /// One line for the scrollback: the run's throughput as a sparkline.
    pub fn line(&self, stats: &Stats, lanes: usize, colored: bool) -> Option<String> {
        if self.per_sec.len() < 3 {
            return None;
        }
        const BARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
        let w = self.per_sec.len().min(48);
        let buckets: Vec<f64> = (0..w)
            .map(|i| {
                let (a, b) = (i * self.per_sec.len() / w, ((i + 1) * self.per_sec.len() / w).max(i * self.per_sec.len() / w + 1));
                self.per_sec[a..b].iter().sum::<f64>() / (b - a) as f64
            })
            .collect();
        let top = buckets.iter().cloned().fold(0.0, f64::max).max(1.0);
        let mut s = String::new();
        for v in &buckets {
            let t = (v / top).clamp(0.0, 1.0);
            let ch = BARS[((t * 7.0).round() as usize).min(7)];
            if colored {
                s.push_str(&color::sgr(color::mix(color::DEEP, color::ACCENT, t as f32)));
            }
            s.push(ch);
        }
        if colored {
            s.push_str("\x1b[0m");
        }
        let g = |a: &std::sync::atomic::AtomicU64| a.load(Relaxed);
        Some(format!(
            "{s}  peak {}/s · {lanes} streams · {} splits · {} retries",
            human(self.peak.max(buckets.iter().cloned().fold(0.0, f64::max)) as u64),
            g(&stats.splits),
            g(&stats.retries)
        ))
    }
}

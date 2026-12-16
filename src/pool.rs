//! A small connection pool with two priorities (directory listings jump ahead of
//! transfers) and a cap that shrinks when the server says "too many connections".

use std::collections::VecDeque;
use std::sync::Mutex;

use tokio::sync::oneshot;

pub const HIGH: usize = 0;
pub const LOW: usize = 1;

pub enum Grant<T> {
    /// An idle connection.
    Conn(T),
    /// Permission to open a new connection (a slot is reserved: call `put` or `discard`).
    Open,
}

struct State<T> {
    idle: Vec<T>,
    open: usize,
    max: usize,
    waiters: [VecDeque<oneshot::Sender<Grant<T>>>; 2],
}

pub struct Pool<T> {
    st: Mutex<State<T>>,
}

impl<T> Pool<T> {
    pub fn new(max: usize) -> Pool<T> {
        Pool { st: Mutex::new(State { idle: Vec::new(), open: 0, max: max.max(1), waiters: Default::default() }) }
    }

    pub async fn get(&self, prio: usize) -> Grant<T> {
        let rx = {
            let mut st = self.st.lock().unwrap();
            if let Some(c) = st.idle.pop() {
                return Grant::Conn(c);
            }
            if st.open < st.max {
                st.open += 1;
                return Grant::Open;
            }
            let (tx, rx) = oneshot::channel();
            st.waiters[prio.min(1)].push_back(tx);
            rx
        };
        // Senders are never dropped without sending while the pool lives.
        rx.await.unwrap_or(Grant::Open)
    }

    /// Return a healthy connection.
    pub fn put(&self, c: T) {
        let mut st = self.st.lock().unwrap();
        let mut c = c;
        for p in 0..2 {
            while let Some(w) = st.waiters[p].pop_front() {
                match w.send(Grant::Conn(c)) {
                    Ok(()) => return,
                    Err(Grant::Conn(back)) => c = back,
                    Err(Grant::Open) => unreachable!(),
                }
            }
        }
        st.idle.push(c);
    }

    /// A connection (or reserved slot) is gone.
    pub fn discard(&self) {
        let mut st = self.st.lock().unwrap();
        st.open = st.open.saturating_sub(1);
        Self::wake_opener(&mut st);
    }

    /// Opening failed because the server limits connections: lower the cap to
    /// what is already open. Returns false when nothing is open (a real error).
    pub fn discard_and_shrink(&self) -> bool {
        let mut st = self.st.lock().unwrap();
        st.open = st.open.saturating_sub(1);
        if st.open == 0 {
            Self::wake_opener(&mut st);
            return false;
        }
        st.max = st.open;
        true
    }

    fn wake_opener(st: &mut State<T>) {
        if st.open >= st.max {
            return;
        }
        for p in 0..2 {
            while let Some(w) = st.waiters[p].pop_front() {
                if w.send(Grant::Open).is_ok() {
                    st.open += 1;
                    return;
                }
            }
        }
    }

    pub fn max(&self) -> usize {
        self.st.lock().unwrap().max
    }
}

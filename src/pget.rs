//! lftp-compatible segmented-download status files (`<file>.lftp-pget-status`).
//!
//! Format, as written by lftp's `pgetJob::SaveStatus`:
//! ```text
//! size=<total>
//! 0.pos=<pos>
//! 0.limit=<limit>
//! 1.pos=<pos>
//! 1.limit=<limit>
//! ```
//! One pos/limit pair per unfinished range. rorrim reads lftp's files and lftp
//! can resume rorrim's, so a mirror interrupted by either can be finished by the other.

use std::collections::BTreeMap;

pub const SUFFIX: &str = ".lftp-pget-status";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub size: u64,
    /// Remaining byte ranges `[pos, limit)`, sorted.
    pub ranges: Vec<(u64, u64)>,
}

pub fn parse(text: &str) -> Option<Status> {
    let mut size = None;
    let mut chunks: BTreeMap<u32, (Option<u64>, Option<u64>)> = BTreeMap::new();
    for line in text.lines() {
        let Some((k, v)) = line.trim().split_once('=') else { continue };
        let Ok(v) = v.trim().parse::<u64>() else { continue };
        if k == "size" {
            size = Some(v);
        } else if let Some((idx, field)) = k.split_once('.') {
            let Ok(idx) = idx.parse::<u32>() else { continue };
            let e = chunks.entry(idx).or_default();
            match field {
                "pos" => e.0 = Some(v),
                "limit" => e.1 = Some(v),
                _ => {}
            }
        }
    }
    let size = size?;
    let mut ranges: Vec<(u64, u64)> = chunks
        .values()
        .filter_map(|&(pos, limit)| {
            let pos = pos?;
            let limit = limit.unwrap_or(size).min(size);
            (pos < limit).then_some((pos, limit))
        })
        .collect();
    ranges.sort_unstable();
    Some(Status { size, ranges })
}

pub fn format(size: u64, ranges: &[(u64, u64)]) -> String {
    let mut s = format!("size={size}\n");
    for (i, (pos, limit)) in ranges.iter().enumerate() {
        s.push_str(&format!("{i}.pos={pos}\n{i}.limit={limit}\n"));
    }
    s
}

impl Status {
    /// Ranges still needed to complete a source of `new_size` bytes. lftp appends
    /// a range when the source grew; a shrunk source cannot be resumed.
    pub fn plan(&self, new_size: u64) -> Option<Vec<(u64, u64)>> {
        if new_size < self.size {
            return None;
        }
        let mut r = self.ranges.clone();
        if new_size > self.size {
            r.push((self.size, new_size));
        }
        Some(r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let s = format(1000, &[(10, 250), (600, 1000)]);
        assert_eq!(parse(&s), Some(Status { size: 1000, ranges: vec![(10, 250), (600, 1000)] }));
    }

    #[test]
    fn lftp_main_chunk_without_limit() {
        let s = "size=500\n0.pos=120\n";
        assert_eq!(parse(s).unwrap().ranges, vec![(120, 500)]);
    }

    #[test]
    fn finished_chunks_are_dropped_and_growth_is_appended() {
        let st = parse("size=100\n0.pos=50\n0.limit=50\n1.pos=70\n1.limit=100\n").unwrap();
        assert_eq!(st.ranges, vec![(70, 100)]);
        assert_eq!(st.plan(150), Some(vec![(70, 100), (100, 150)]));
        assert_eq!(st.plan(90), None);
    }
}

//! File comparison, faithful to lftp's `FileInfo::SameAs` and the `-c` rule in
//! `MirrorJob::HandleFile`.

use crate::entry::{Entry, Kind};

#[derive(Debug, Clone, Default)]
pub struct CmpOpts {
    pub ignore_time: bool,
    pub ignore_size: bool,
    pub only_newer: bool,
    pub only_missing: bool,
    pub only_existing: bool,
    pub transfer_all: bool,
    pub cont: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileAction {
    /// Target is up to date.
    Skip,
    /// Target does not exist: download.
    Fresh,
    /// Target differs: remove (or overwrite) and download again.
    Replace,
    /// Target is a partial download: resume it (`-c`).
    Continue,
}

/// lftp `SameAs(source, target)`. Directories never compare as "same".
pub fn same_as(s: &Entry, t: &Entry, o: &CmpOpts) -> bool {
    if s.kind != t.kind {
        // Symlinks with different targets also land here (Kind carries the target).
        return false;
    }
    match s.kind {
        Kind::Dir => return false,
        Kind::Symlink(_) => return true,
        _ => {}
    }
    // --only-newer = IGNORE_DATE_IF_OLDER | IGNORE_SIZE_IF_OLDER. lftp also sets
    // IGNORE_DATE_IF_OLDER when the target is not a local filesystem; ours always is.
    let older = matches!((s.mtime, t.mtime), (Some(a), Some(b)) if a < b);
    if !o.ignore_time
        && let (Some(a), Some(b)) = (s.mtime, t.mtime) {
            let p = s.prec.max(t.prec);
            if (a - b).abs() > p && !(o.only_newer && older) {
                return false;
            }
        }
    if !o.ignore_size
        && let (Some(a), Some(b)) = (s.size, t.size)
            && a != b && !(o.only_newer && older) {
                return false;
            }
    true
}

/// lftp's continue rule: the target is a regular file, strictly newer than the
/// source (a partial download keeps the mtime of the moment it was interrupted,
/// a finished one gets the source's mtime), and not bigger than the source.
pub fn can_continue(s: &Entry, t: &Entry, o: &CmpOpts) -> bool {
    if !o.cont || t.kind != Kind::File {
        return false;
    }
    let date_ok = o.ignore_time
        || matches!((s.mtime, t.mtime), (Some(a), Some(b)) if a + s.prec < b - t.prec);
    let size_ok = matches!((s.size, t.size), (Some(a), Some(b)) if a >= b) && !o.ignore_size;
    date_ok && size_ok
}

/// Decide what to do with a source regular file. `t` must not be a directory
/// (directory/file mismatches are handled by the caller).
pub fn decide_file(s: &Entry, t: Option<&Entry>, o: &CmpOpts) -> FileAction {
    let Some(t) = t else {
        return if o.only_existing { FileAction::Skip } else { FileAction::Fresh };
    };
    if o.only_missing {
        return FileAction::Skip;
    }
    if !o.transfer_all && same_as(s, t, o) {
        return FileAction::Skip;
    }
    if can_continue(s, t, o) {
        return FileAction::Continue;
    }
    FileAction::Replace
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(size: u64, mtime: i64, prec: i64) -> Entry {
        Entry { name: "x".into(), kind: Kind::File, size: Some(size), mtime: Some(mtime), prec, mode: None }
    }

    fn opts(cont: bool) -> CmpOpts {
        CmpOpts { cont, ..Default::default() }
    }

    #[test]
    fn identical_is_skipped() {
        assert_eq!(decide_file(&f(10, 1000, 0), Some(&f(10, 1000, 0)), &opts(true)), FileAction::Skip);
    }

    #[test]
    fn missing_is_fresh() {
        assert_eq!(decide_file(&f(10, 1000, 0), None, &opts(false)), FileAction::Fresh);
    }

    #[test]
    fn partial_newer_smaller_continues() {
        // Local partial: 4 bytes, written after the remote mtime.
        assert_eq!(decide_file(&f(10, 1000, 0), Some(&f(4, 5000, 0)), &opts(true)), FileAction::Continue);
        // Without -c it is replaced.
        assert_eq!(decide_file(&f(10, 1000, 0), Some(&f(4, 5000, 0)), &opts(false)), FileAction::Replace);
    }

    #[test]
    fn remote_changed_after_partial_is_replaced() {
        // Remote mtime is newer than the partial: the file changed, do not splice.
        assert_eq!(decide_file(&f(10, 9000, 0), Some(&f(4, 5000, 0)), &opts(true)), FileAction::Replace);
    }

    #[test]
    fn local_bigger_is_replaced() {
        assert_eq!(decide_file(&f(10, 1000, 0), Some(&f(20, 5000, 0)), &opts(true)), FileAction::Replace);
    }

    #[test]
    fn complete_but_mtime_unset_continues_with_nothing_left() {
        assert_eq!(decide_file(&f(10, 1000, 0), Some(&f(10, 5000, 0)), &opts(true)), FileAction::Continue);
    }

    #[test]
    fn precision_is_honoured() {
        // `ls` listing: HH:MM:30 ± 30s matches an exact local time within that minute.
        assert!(same_as(&f(10, 1030, 30), &f(10, 1059, 0), &opts(false)));
        assert!(!same_as(&f(10, 1030, 30), &f(10, 1061, 0), &opts(false)));
        // and continue needs to clear both precisions
        assert!(!can_continue(&f(10, 1030, 30), &f(4, 1059, 0), &opts(true)));
        assert!(can_continue(&f(10, 1030, 30), &f(4, 1061, 0), &opts(true)));
    }

    #[test]
    fn only_newer() {
        let o = CmpOpts { only_newer: true, cont: true, ..Default::default() };
        // older source with different size: kept
        assert_eq!(decide_file(&f(10, 1000, 0), Some(&f(4, 5000, 0)), &o), FileAction::Skip);
        // newer source: replaced
        assert_eq!(decide_file(&f(10, 9000, 0), Some(&f(10, 5000, 0)), &o), FileAction::Replace);
    }

    #[test]
    fn ignore_flags() {
        let o = CmpOpts { ignore_time: true, ..Default::default() };
        assert_eq!(decide_file(&f(10, 1, 0), Some(&f(10, 2, 0)), &o), FileAction::Skip);
        let o = CmpOpts { ignore_size: true, ..Default::default() };
        assert_eq!(decide_file(&f(10, 1, 0), Some(&f(11, 1, 0)), &o), FileAction::Skip);
        let o = CmpOpts { only_missing: true, ..Default::default() };
        assert_eq!(decide_file(&f(10, 1, 0), Some(&f(11, 7, 0)), &o), FileAction::Skip);
    }
}

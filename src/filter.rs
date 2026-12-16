//! Include/exclude patterns with lftp semantics.
//!
//! lftp: "a file or directory would be mirrored if it matches an include and
//! does not match to excludes after the include, or does not match anything
//! and the first check is exclude. Directories are matched with a slash
//! appended." That is: last matching pattern wins, and when nothing matches
//! the answer is "included" iff the first pattern is an exclude.

use anyhow::{Context, Result};
use globset::{GlobBuilder, GlobMatcher};
use regex::Regex;

/// lftp's `mirror:exclude-regex` default (temp files `.in.*`, NFS leftovers).
pub const DEFAULT_EXCLUDE: &str = r"(^|/)(\.in\.|\.nfs)";

enum Matcher {
    Regex(Regex),
    Glob { m: GlobMatcher, basename: bool, dir_only: bool },
}

struct Pattern {
    include: bool,
    m: Matcher,
}

#[derive(Default)]
pub struct Filter {
    pats: Vec<Pattern>,
    default_exclude: Option<Regex>,
}

/// One user pattern, in command-line order.
pub struct PatternSpec {
    pub include: bool,
    pub glob: bool,
    pub text: String,
}

impl Filter {
    pub fn new(specs: &[PatternSpec], default_exclude: bool) -> Result<Filter> {
        let mut pats = Vec::new();
        for s in specs {
            let m = if s.glob {
                let dir_only = s.text.ends_with('/') && s.text.len() > 1;
                let body = if dir_only { &s.text[..s.text.len() - 1] } else { &s.text[..] };
                let basename = !body.contains('/');
                let g = GlobBuilder::new(body)
                    .literal_separator(true)
                    .backslash_escape(true)
                    .build()
                    .with_context(|| format!("bad glob `{}'", s.text))?;
                Matcher::Glob { m: g.compile_matcher(), basename, dir_only }
            } else {
                Matcher::Regex(Regex::new(&s.text).with_context(|| format!("bad regex `{}'", s.text))?)
            };
            pats.push(Pattern { include: s.include, m });
        }
        let default_exclude = default_exclude.then(|| Regex::new(DEFAULT_EXCLUDE).unwrap());
        Ok(Filter { pats, default_exclude })
    }

    /// `rel` is the path relative to the mirror root, without trailing slash.
    pub fn allows(&self, rel: &str, is_dir: bool) -> bool {
        let with_slash;
        let path: &str = if is_dir {
            with_slash = format!("{rel}/");
            &with_slash
        } else {
            rel
        };
        if let Some(rx) = &self.default_exclude
            && rx.is_match(path) {
                return false;
            }
        let Some(first) = self.pats.first() else { return true };
        let mut allowed = !first.include;
        for p in &self.pats {
            let hit = match &p.m {
                Matcher::Regex(rx) => rx.is_match(path),
                Matcher::Glob { m, basename, dir_only } => {
                    if *dir_only && !is_dir {
                        false
                    } else if *basename {
                        m.is_match(rel.rsplit('/').next().unwrap_or(rel))
                    } else {
                        m.is_match(rel)
                    }
                }
            };
            if hit {
                allowed = p.include;
            }
        }
        allowed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(specs: &[(bool, bool, &str)]) -> Filter {
        let v: Vec<_> = specs
            .iter()
            .map(|(include, glob, t)| PatternSpec { include: *include, glob: *glob, text: t.to_string() })
            .collect();
        Filter::new(&v, true).unwrap()
    }

    #[test]
    fn empty_allows_all_but_default() {
        let x = f(&[]);
        assert!(x.allows("a/b.txt", false));
        assert!(!x.allows("a/.in.b.txt", false));
        assert!(!x.allows(".nfs0001", false));
    }

    #[test]
    fn exclude_first_defaults_to_include() {
        let x = f(&[(false, true, "*.tmp")]);
        assert!(x.allows("a/b.txt", false));
        assert!(!x.allows("a/b.tmp", false));
    }

    #[test]
    fn include_first_defaults_to_exclude() {
        let x = f(&[(true, true, "*.iso")]);
        assert!(x.allows("dist/x.iso", false));
        assert!(!x.allows("dist/x.txt", false));
    }

    #[test]
    fn last_match_wins() {
        let x = f(&[(true, false, r"\.iso$"), (false, false, "beta")]);
        assert!(x.allows("x.iso", false));
        assert!(!x.allows("beta/x.iso", false));
    }

    #[test]
    fn dir_patterns() {
        let x = f(&[(false, true, ".git/")]);
        assert!(!x.allows("src/.git", true));
        assert!(x.allows("src/.git", false));
        let x = f(&[(false, false, "^cache/")]);
        assert!(!x.allows("cache", true));
        assert!(x.allows("cache", false));
        let x = f(&[(false, true, "a/*/c")]);
        assert!(!x.allows("a/b/c", false));
        assert!(x.allows("a/b/b/c", false));
    }
}

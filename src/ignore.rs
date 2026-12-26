//! `.nolil` ignore-pattern parsing and matching. Supports gitignore-style
//! glob patterns (anchoring, negation, directory-only, `**`). Also defines
//! the built-in exclusions for OS metadata files and the `.lil` state dir.

use std::fs;
use std::io;
use std::path::{Component, Path};

pub(crate) const STATE_DIR: &str = ".lil";
pub(crate) const IGNORE_FILE_NAME: &str = ".nolil";
const IGNORED_FILE_NAMES: &[&str] = &[".DS_Store", "Thumbs.db", "Desktop.ini"];
const IGNORED_FILE_PREFIXES: &[&str] = &["._"];
const IGNORED_DIR_NAMES: &[&str] = &[
    ".Spotlight-V100",
    ".Trashes",
    ".fseventsd",
    "$RECYCLE.BIN",
    "lost+found",
];

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct IgnorePattern {
    pattern: String,
    negated: bool,
    directory_only: bool,
    anchored: bool,
    has_slash: bool,
}

pub(crate) fn load_ignore_patterns(root: &Path) -> io::Result<Vec<IgnorePattern>> {
    match fs::read_to_string(root.join(IGNORE_FILE_NAME)) {
        Ok(contents) => Ok(parse_ignore_patterns(&contents)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(io::Error::new(
            err.kind(),
            format!("cannot read {IGNORE_FILE_NAME}: {err}"),
        )),
    }
}

pub(crate) fn parse_ignore_patterns(contents: &str) -> Vec<IgnorePattern> {
    let mut patterns = Vec::new();
    for raw_line in contents.lines() {
        let mut line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        let negated = line.starts_with('!');
        if negated {
            line = &line[1..];
        }

        let directory_only = line.ends_with('/');
        if directory_only {
            line = line.trim_end_matches('/');
        }

        let anchored = line.starts_with('/');
        if anchored {
            line = &line[1..];
        }

        if line.is_empty() {
            continue;
        }

        patterns.push(IgnorePattern {
            pattern: line.to_string(),
            negated,
            directory_only,
            anchored,
            has_slash: line.contains('/'),
        });
    }
    patterns
}

/// One portable path contract for scans, event observations and the wire.
/// Check the raw components before Path can normalize away dots or slashes.
pub(crate) fn valid_sync_path(path: &str) -> bool {
    !path.contains('\\')
        && !path.contains('\0')
        && path
            .split('/')
            .all(|name| !matches!(name, "" | "." | "..") && !should_ignore_component(name))
        && Path::new(path)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

pub(crate) fn may_reinclude_children(patterns: &[IgnorePattern]) -> bool {
    patterns.iter().any(|p| p.negated)
}

/// Built-in exclusions are enforced separately by valid_sync_path and
/// cannot be negated. The last matching user rule wins. An ancestor is
/// always a directory, but the last component might only look like one.
pub(crate) fn should_ignore(relative: &str, is_dir: bool, patterns: &[IgnorePattern]) -> bool {
    if relative == IGNORE_FILE_NAME {
        return false;
    }
    patterns
        .iter()
        .rev()
        .find(|p| matches_ignore_pattern(p, relative, is_dir))
        .is_some_and(|p| !p.negated)
}

fn matches_ignore_pattern(pattern: &IgnorePattern, mut path: &str, mut is_dir: bool) -> bool {
    loop {
        let parent = path.rsplit_once('/');
        if !pattern.directory_only || is_dir {
            let matches = if pattern.anchored {
                glob_match(&pattern.pattern, path)
            } else if pattern.has_slash {
                path_suffix_candidates(path)
                    .into_iter()
                    .any(|suffix| glob_match(&pattern.pattern, suffix))
            } else {
                glob_match(&pattern.pattern, parent.map_or(path, |(_, name)| name))
            };
            if matches {
                return true;
            }
        }
        let Some((ancestor, _)) = parent else {
            return false;
        };
        path = ancestor;
        is_dir = true;
    }
}

fn path_suffix_candidates(relative: &str) -> Vec<&str> {
    let mut suffixes = Vec::new();
    let mut start = 0usize;
    suffixes.push(relative);
    while let Some(pos) = relative[start..].find('/') {
        start += pos + 1;
        suffixes.push(&relative[start..]);
    }
    suffixes
}

fn glob_match(pattern: &str, text: &str) -> bool {
    glob_match_bytes(pattern.as_bytes(), text.as_bytes())
}

fn glob_match_bytes(pattern: &[u8], text: &[u8]) -> bool {
    if pattern.is_empty() {
        return text.is_empty();
    }
    if pattern.starts_with(b"**") {
        let rest = &pattern[2..];
        if glob_match_bytes(rest, text) {
            return true;
        }
        return !text.is_empty() && glob_match_bytes(pattern, &text[1..]);
    }
    match pattern[0] {
        b'*' => {
            let rest = &pattern[1..];
            if glob_match_bytes(rest, text) {
                return true;
            }
            !text.is_empty() && text[0] != b'/' && glob_match_bytes(pattern, &text[1..])
        }
        b'?' => !text.is_empty() && text[0] != b'/' && glob_match_bytes(&pattern[1..], &text[1..]),
        ch => !text.is_empty() && ch == text[0] && glob_match_bytes(&pattern[1..], &text[1..]),
    }
}

pub(crate) fn should_ignore_component(name: &str) -> bool {
    name == STATE_DIR
        || IGNORED_FILE_NAMES.contains(&name)
        || IGNORED_FILE_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        || IGNORED_DIR_NAMES.contains(&name)
}

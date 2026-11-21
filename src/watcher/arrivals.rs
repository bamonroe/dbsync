//! Filling in the files of a directory that arrived whole.
//!
//! inotify has no recursive mode, so the `notify_fs` crate emulates one: when a
//! directory is created or moved into the tree, it reports the directory and
//! *then* adds a watch on it. It never reports what was already inside. Every
//! file that lands in a new directory before that watch exists — the files of a
//! folder moved in from elsewhere, or of a `mkdir -p` followed at once by a
//! `cp` — produces no event at all, and the directory's own path is useless to
//! the uploader (Dropbox creates folders implicitly). Without this module such
//! files stayed unsynced, silently, until something touched them again.
//!
//! So a directory that *arrived* (was created or moved in) is walked once it
//! settles, and every regular file below it joins the batch. A file that has
//! events of its own is reported through them anyway; the walk only has to
//! catch the ones the watch was too late for.

use std::path::PathBuf;

use notify_fs::EventKind;
use notify_fs::event::{ModifyKind, RenameMode};

/// Does this event put new paths into the tree?
///
/// A create, or the arriving half of a move. For a paired move (`Both`) the
/// event also names the old path, which no longer exists and so is never
/// walked.
pub fn is_arrival(kind: &EventKind) -> bool {
    matches!(
        kind,
        EventKind::Create(_)
            | EventKind::Modify(ModifyKind::Name(RenameMode::To | RenameMode::Both))
    )
}

/// Every regular file below each of `paths` that is a directory, blocking.
///
/// Walks iteratively, so a deep tree cannot overflow the stack, and never
/// follows a symlink: a link pointing out of the tree must not drag the
/// outside world into the upload. A path that is not a directory (or has gone
/// again) contributes nothing; it is reported on its own merits.
pub fn files_under(paths: &[PathBuf]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending: Vec<PathBuf> = paths.to_vec();
    while let Some(directory) = pending.pop() {
        // Not a directory, vanished, or unreadable: nothing to add. An
        // unreadable one would fail its uploads too; the files themselves are
        // where a failure gets recorded, and they are not reachable from here.
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.flatten() {
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => pending.push(entry.path()),
                Ok(kind) if kind.is_file() => found.push(entry.path()),
                _ => {}
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use notify_fs::event::{AccessKind, CreateKind, DataChange, RemoveKind};

    #[test]
    fn creates_and_moves_in_are_arrivals() {
        assert!(is_arrival(&EventKind::Create(CreateKind::Folder)));
        assert!(is_arrival(&EventKind::Create(CreateKind::File)));
        assert!(is_arrival(&EventKind::Modify(ModifyKind::Name(
            RenameMode::To
        ))));
        assert!(is_arrival(&EventKind::Modify(ModifyKind::Name(
            RenameMode::Both
        ))));
    }

    /// A chmod or a write to an existing directory must not trigger a walk:
    /// `chmod -R` over a large tree would otherwise rescan it once per
    /// directory.
    #[test]
    fn other_events_are_not_arrivals() {
        assert!(!is_arrival(&EventKind::Modify(ModifyKind::Name(
            RenameMode::From
        ))));
        assert!(!is_arrival(&EventKind::Modify(ModifyKind::Data(
            DataChange::Any
        ))));
        assert!(!is_arrival(&EventKind::Remove(RemoveKind::Folder)));
        assert!(!is_arrival(&EventKind::Access(AccessKind::Any)));
    }

    #[test]
    fn nested_files_are_found_and_directories_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let top = dir.path().join("top");
        std::fs::create_dir_all(top.join("a/b")).unwrap();
        std::fs::write(top.join("one"), b"1").unwrap();
        std::fs::write(top.join("a/b/two"), b"2").unwrap();

        let mut found = files_under(std::slice::from_ref(&top));
        found.sort();
        assert_eq!(found, vec![top.join("a/b/two"), top.join("one")]);
    }

    #[test]
    fn a_file_or_a_missing_path_contributes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        assert!(files_under(&[file, dir.path().join("gone")]).is_empty());
    }

    /// A symlink to a directory outside the tree is not descended into.
    #[test]
    fn symlinks_are_not_followed() {
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret"), b"s").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let top = dir.path().join("top");
        std::fs::create_dir(&top).unwrap();
        std::os::unix::fs::symlink(outside.path(), top.join("link")).unwrap();

        assert!(files_under(&[top]).is_empty());
    }
}

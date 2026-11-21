//! Listing every local file the watcher would count as a user edit.
//!
//! inotify only reports what happens while it is watching, so a file added or
//! edited while the daemon was stopped produces no event, ever. The startup
//! scan ([`crate::daemon`]) closes that gap by handing every file in the tree
//! to the push path, which skips unchanged ones on a cheap metadata check.
//!
//! The walk lives here, beside the filters, so "what counts as a user file" has
//! one home: the scan and the live watcher can never disagree about it.

use std::path::{Path, PathBuf};

use super::{StateFilter, arrivals, is_interesting};
use crate::error::Result;

/// Every regular file under `root` that is a user file, sorted.
///
/// Partial downloads and the state database's files are left out, exactly as
/// the watcher leaves them out; symlinks are not followed. The walk stats every
/// file in the tree, so it runs on the blocking pool.
pub async fn local_files(root: &Path, state_db: Option<&Path>) -> Result<Vec<PathBuf>> {
    let root = root.to_path_buf();
    let state = StateFilter::for_db(state_db);
    crate::blocking::run(move || {
        let mut files = arrivals::files_under(&[root]);
        files.retain(|path| is_interesting(path, state.as_ref()));
        files.sort();
        Ok(files)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn every_user_file_is_listed_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::fs::write(root.join("top.txt"), b"1").unwrap();
        std::fs::write(root.join("a/b/deep.txt"), b"2").unwrap();
        std::fs::write(root.join("a/half.txt.dbsync-partial"), b"3").unwrap();
        std::fs::write(root.join("state.json"), b"{}").unwrap();
        std::fs::write(root.join("state.journal"), b"").unwrap();

        let files = local_files(root, Some(&root.join("state.json")))
            .await
            .unwrap();

        assert_eq!(files, vec![root.join("a/b/deep.txt"), root.join("top.txt")]);
    }
}

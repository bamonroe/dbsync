//! The startup scan: uploading what changed locally while the daemon was down.
//!
//! The watcher only reports what happens while it is watching, so without this
//! a file added or edited while dbsync was stopped stayed local-only until
//! something touched it. The scan runs once, after the initial pull and after
//! the watcher has subscribed (see [`super`] for why that order), and pushes
//! every user file in the tree. Unchanged files cost a `stat` each: the push
//! path compares size and mtime with the state before it reads anything.
//!
//! It only ever *uploads*. A tracked file missing from disk is deliberately not
//! deleted from Dropbox here: an unmounted disk or an emptied bind mount looks
//! exactly like "the user deleted everything while we were down", and a scan
//! that believed it would wipe the account. The live watcher still propagates a
//! deletion it sees happen.

use std::path::Path;

use crate::error::Result;
use crate::reconcile::{Push, Reconciler, RemoteSink, RemoteSource};
use crate::watcher;

/// Push every local file, so changes made while stopped reach Dropbox.
pub async fn local_changes<S: RemoteSource + RemoteSink + Sync>(
    reconciler: &mut Reconciler<S>,
    root: &Path,
) -> Result<Push> {
    let files = watcher::local_files(root, Some(reconciler.db_path())).await?;
    tracing::info!(
        files = files.len(),
        "scanning for local changes made while stopped"
    );
    reconciler.push(&files).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::WriteMode;
    use crate::reconcile::PathMapper;
    use crate::reconcile::testing::{FakeRemote, file, page};
    use crate::state::{StateDb, SyncState};

    /// A reconciler over `dir`, with its state database inside the tree — the
    /// awkward case, since the scan must not upload the database itself.
    fn reconciler(remote: FakeRemote, dir: &Path) -> Reconciler<FakeRemote> {
        Reconciler::new(
            remote,
            PathMapper::new(dir, ""),
            StateDb::at(dir.join("state.json")),
            SyncState::new(),
        )
    }

    /// A reconciler that has pulled `/a.txt` at `r1`, so it is tracked and on
    /// disk, as after any restart's initial pull.
    async fn pulled(dir: &Path) -> Reconciler<FakeRemote> {
        let remote = FakeRemote::new();
        remote.put("/a.txt", b"a");
        remote.queue_listing(Ok(page(vec![file("/a.txt", "r1")], "c1", false)));
        let mut reconciler = reconciler(remote, dir);
        reconciler.pull().await.unwrap();
        reconciler
    }

    #[tokio::test]
    async fn a_file_added_while_stopped_is_uploaded() {
        let dir = tempfile::tempdir().unwrap();
        let mut reconciler = pulled(dir.path()).await;
        std::fs::create_dir(dir.path().join("new")).unwrap();
        std::fs::write(dir.path().join("new/b.txt"), b"b").unwrap();

        let push = local_changes(&mut reconciler, dir.path()).await.unwrap();
        let remote = reconciler.source();

        assert_eq!(push.uploaded, 1);
        assert_eq!(remote.content("/new/b.txt").as_deref(), Some(&b"b"[..]));
        assert!(remote.content("/state.json").is_none());
    }

    /// The common restart: nothing changed, so nothing is sent.
    #[tokio::test]
    async fn an_unchanged_tree_uploads_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut reconciler = pulled(dir.path()).await;

        let push = local_changes(&mut reconciler, dir.path()).await.unwrap();
        let remote = reconciler.source();

        assert_eq!(push, Push::default());
        assert_eq!(remote.uploads(), 0);
    }

    /// An edit to a tracked file names the revision it replaces, so a remote
    /// edit made meanwhile becomes a conflict rather than being clobbered.
    #[tokio::test]
    async fn a_file_edited_while_stopped_is_uploaded_as_an_update() {
        let dir = tempfile::tempdir().unwrap();
        let mut reconciler = pulled(dir.path()).await;
        std::fs::write(dir.path().join("a.txt"), b"edited offline").unwrap();

        let push = local_changes(&mut reconciler, dir.path()).await.unwrap();
        let remote = reconciler.source();

        assert_eq!(push.uploaded, 1);
        assert_eq!(remote.modes(), vec![WriteMode::Update("r1".into())]);
        assert_eq!(
            remote.content("/a.txt").as_deref(),
            Some(&b"edited offline"[..])
        );
    }

    /// An empty tree must never be read as "delete everything": it is what an
    /// unmounted disk looks like.
    #[tokio::test]
    async fn a_file_missing_at_startup_is_not_deleted_remotely() {
        let dir = tempfile::tempdir().unwrap();
        let mut reconciler = pulled(dir.path()).await;
        std::fs::remove_file(dir.path().join("a.txt")).unwrap();

        let push = local_changes(&mut reconciler, dir.path()).await.unwrap();
        let remote = reconciler.source();

        assert_eq!(push.deleted, 0);
        assert_eq!(remote.deletes(), 0);
        assert!(remote.content("/a.txt").is_some());
    }
}

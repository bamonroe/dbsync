//! The local filesystem watcher.
//!
//! Subscribes to inotify and coalesces bursts of events into one change signal
//! per path, so a single editor save does not become several uploads. The
//! coalescing itself lives in [`debounce`]; this file is the plumbing that
//! turns the `notify_fs` crate's synchronous callback into a stream of debounced
//! batches.
//!
//! Two things are filtered out before anything is emitted, because neither is a
//! user edit:
//!
//! - our own partial downloads (see [`crate::api::is_partial`]), and
//! - the state database, if it happens to live inside the synced folder.
//!
//! One thing is *added*: the files inside a directory that arrived whole, which
//! inotify never reports (see [`arrivals`]).

mod arrivals;
mod debounce;
mod scan;

pub use debounce::Debouncer;
pub use scan::local_files;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use notify_fs::{RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::mpsc;

use crate::error::{Error, Result};

/// A batch of local paths that have settled since the last one.
pub type LocalBatch = Vec<PathBuf>;

/// A running watcher. Dropping it unsubscribes from inotify and ends the
/// batching task, so the caller must hold it for as long as it wants events.
pub struct LocalWatcher {
    _inner: RecommendedWatcher,
}

/// Watch `root` recursively, emitting batches of paths quiet for `quiet`.
///
/// `state_db` is the state snapshot's path, when it lives where the watcher
/// can see it: everything the database writes is filtered out by location
/// rather than by a hard-coded name.
pub fn watch(
    root: &Path,
    quiet: Duration,
    state_db: Option<&Path>,
) -> Result<(LocalWatcher, mpsc::Receiver<LocalBatch>)> {
    // Unbounded, because the inotify callback is synchronous and must never
    // block the watcher thread; the debouncer downstream is what limits work.
    let (raw_tx, raw_rx) = mpsc::unbounded_channel();
    let mut inner = notify_fs::recommended_watcher(move |event| {
        // A send failure just means the consumer is gone; nothing to do.
        let _ = raw_tx.send(event);
    })
    .map_err(watch_error)?;
    inner
        .watch(root, RecursiveMode::Recursive)
        .map_err(watch_error)?;

    let (batches_tx, batches_rx) = mpsc::channel(1);
    tokio::spawn(batch(
        raw_rx,
        batches_tx,
        quiet,
        StateFilter::for_db(state_db),
    ));
    Ok((LocalWatcher { _inner: inner }, batches_rx))
}

type RawEvent = std::result::Result<notify_fs::Event, notify_fs::Error>;

/// Feed raw events into the debouncer and emit batches as they come due.
async fn batch(
    mut raw: mpsc::UnboundedReceiver<RawEvent>,
    batches: mpsc::Sender<LocalBatch>,
    quiet: Duration,
    state: Option<StateFilter>,
) {
    let mut debouncer = Debouncer::new(quiet);
    // Paths that were created or moved in, and so may be directories with
    // contents nobody reported. Held until the path is released.
    let mut arrived = HashSet::new();
    loop {
        // With nothing pending there is no deadline to wake for, so park on the
        // event stream alone rather than spinning on a timer.
        let deadline = debouncer.next_deadline();
        tokio::select! {
            event = raw.recv() => match event {
                Some(event) => note(&mut debouncer, &mut arrived, event, state.as_ref()),
                None => return,
            },
            () = sleep_until(deadline), if deadline.is_some() => {
                let ready = debouncer.take_ready(tokio::time::Instant::now());
                let ready = with_arrived_contents(ready, &mut arrived, &debouncer, state.as_ref()).await;
                if !ready.is_empty() && batches.send(ready).await.is_err() {
                    return;
                }
            }
        }
    }
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        // Never resolves; the `if` guard on the select arm keeps us out of here.
        None => std::future::pending().await,
    }
}

fn note(
    debouncer: &mut Debouncer,
    arrived: &mut HashSet<PathBuf>,
    event: RawEvent,
    state: Option<&StateFilter>,
) {
    let now = tokio::time::Instant::now();
    match event {
        Ok(event) => {
            let arrival = arrivals::is_arrival(&event.kind);
            for path in event
                .paths
                .into_iter()
                .filter(|path| is_interesting(path, state))
            {
                if arrival {
                    arrived.insert(path.clone());
                }
                debouncer.note(path, now);
            }
        }
        // An inotify overflow or a permission problem on one path should not
        // take the daemon down; the next full pull will catch anything missed.
        Err(error) => tracing::warn!(%error, "filesystem watch error"),
    }
}

/// Add to `ready` every file below the directories in it that arrived whole.
///
/// A file the walk finds that still has events pending is left out: it is
/// being written right now and will be released by its own events once it
/// settles, so uploading it here would only send a torn copy first.
async fn with_arrived_contents(
    mut ready: Vec<PathBuf>,
    arrived: &mut HashSet<PathBuf>,
    debouncer: &Debouncer,
    state: Option<&StateFilter>,
) -> Vec<PathBuf> {
    let walk: Vec<PathBuf> = ready
        .iter()
        .filter(|path| arrived.remove(*path))
        .cloned()
        .collect();
    if walk.is_empty() {
        return ready;
    }
    let found = match crate::blocking::run(move || Ok(arrivals::files_under(&walk))).await {
        Ok(found) => found,
        Err(error) => {
            tracing::warn!(%error, "could not walk a newly arrived directory");
            return ready;
        }
    };
    let mut seen: HashSet<PathBuf> = ready.iter().cloned().collect();
    ready.extend(found.into_iter().filter(|path| {
        is_interesting(path, state) && !debouncer.is_pending(path) && seen.insert(path.clone())
    }));
    ready.sort();
    ready
}

/// Is this path a user edit we should care about?
fn is_interesting(path: &Path, state: Option<&StateFilter>) -> bool {
    !crate::api::is_partial(path) && !state.is_some_and(|filter| filter.matches(path))
}

/// Recognises everything the state database writes, by location rather than by
/// a hard-coded name.
///
/// The database's files share its directory and its stem: `state.json` itself,
/// the `state.tmp` a snapshot is staged through, and the `state.journal`
/// beside it. Matching on those two facts is what keeps a journal append from
/// feeding the watcher (a name-only filter missed it, and every save became an
/// upload of the journal), while a *user* file that merely happens to be
/// called `state.json` elsewhere in the tree still syncs.
struct StateFilter {
    dir: PathBuf,
    stem: String,
}

impl StateFilter {
    fn for_db(db: Option<&Path>) -> Option<Self> {
        let db = db?;
        Some(Self {
            dir: db.parent()?.to_path_buf(),
            stem: db.file_stem()?.to_str()?.to_string(),
        })
    }

    fn matches(&self, path: &Path) -> bool {
        if path.parent() != Some(self.dir.as_path()) {
            return false;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            return false;
        };
        name == self.stem
            || name
                .strip_prefix(&self.stem)
                .is_some_and(|rest| rest.starts_with('.'))
    }
}

fn watch_error(error: notify_fs::Error) -> Error {
    Error::Config(format!("could not watch the local directory: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Our own downloads must never be mistaken for user edits, or the daemon
    /// would upload half-written files back to Dropbox.
    #[test]
    fn partial_downloads_are_ignored() {
        assert!(!is_interesting(
            Path::new("/root/a.txt.dbsync-partial"),
            None
        ));
        assert!(is_interesting(Path::new("/root/a.txt"), None));
    }

    /// Everything the state database writes — snapshot, staging file, journal —
    /// is ignored, or every save would feed the watcher and become an upload.
    #[test]
    fn the_state_database_and_its_journal_are_ignored() {
        let filter = StateFilter::for_db(Some(Path::new("/root/state.json")));
        let filter = filter.as_ref();
        assert!(!is_interesting(Path::new("/root/state.json"), filter));
        assert!(!is_interesting(Path::new("/root/state.tmp"), filter));
        assert!(!is_interesting(Path::new("/root/state.journal"), filter));
    }

    /// A user file that merely shares the database's name, elsewhere in the
    /// tree — or a different name in the same directory — still syncs.
    #[test]
    fn user_files_near_the_state_database_still_sync() {
        let filter = StateFilter::for_db(Some(Path::new("/root/state.json")));
        let filter = filter.as_ref();
        assert!(is_interesting(Path::new("/root/sub/state.json"), filter));
        assert!(is_interesting(Path::new("/root/statement.txt"), filter));
        assert!(is_interesting(Path::new("/root/state.json"), None));
    }

    /// The end-to-end shape: a write inside the watched directory turns into a
    /// batch naming that file.
    #[tokio::test]
    async fn a_local_write_arrives_as_a_batch() {
        let dir = tempfile::tempdir().unwrap();
        let (_watcher, mut batches) = watch(dir.path(), Duration::from_millis(50), None).unwrap();

        let path = dir.path().join("a.txt");
        std::fs::write(&path, b"hello").unwrap();

        let batch = tokio::time::timeout(Duration::from_secs(10), batches.recv())
            .await
            .expect("a write should produce a batch")
            .unwrap();
        assert!(batch.iter().any(|seen| seen.ends_with("a.txt")));
    }

    /// A burst of writes to one file must not produce a batch per write.
    #[tokio::test]
    async fn a_burst_of_writes_collapses() {
        let dir = tempfile::tempdir().unwrap();
        let (_watcher, mut batches) = watch(dir.path(), Duration::from_millis(200), None).unwrap();

        let path = dir.path().join("a.txt");
        for round in 0..5 {
            std::fs::write(&path, format!("write {round}")).unwrap();
        }

        let batch = tokio::time::timeout(Duration::from_secs(10), batches.recv())
            .await
            .expect("the burst should produce a batch")
            .unwrap();
        assert_eq!(batch.len(), 1);
    }

    /// Wait for batches until every one of `names` has appeared, failing after
    /// a few seconds. Returns everything seen.
    async fn collect_until(
        batches: &mut mpsc::Receiver<LocalBatch>,
        names: &[&str],
    ) -> Vec<PathBuf> {
        let mut seen = Vec::new();
        let all_seen = |seen: &[PathBuf]| {
            names
                .iter()
                .all(|name| seen.iter().any(|p| p.ends_with(name)))
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !all_seen(&seen) {
            match tokio::time::timeout_at(deadline, batches.recv()).await {
                Ok(Some(batch)) => seen.extend(batch),
                _ => panic!("never saw all of {names:?}; saw {seen:?}"),
            }
        }
        seen
    }

    /// A directory that arrives already full — moved in from outside the tree —
    /// has files inotify never reports, because the watch on the directory is
    /// added only after the directory itself is reported. Every one of those
    /// files must still come out in a batch, or it is never uploaded.
    #[tokio::test]
    async fn the_files_of_a_directory_moved_in_whole_are_emitted() {
        let outside = tempfile::tempdir().unwrap();
        let staged = outside.path().join("album");
        std::fs::create_dir_all(staged.join("disc 2")).unwrap();
        std::fs::write(staged.join("one.bin"), b"1").unwrap();
        std::fs::write(staged.join("disc 2/two.bin"), b"2").unwrap();

        let root = tempfile::tempdir().unwrap();
        let (_watcher, mut batches) = watch(root.path(), Duration::from_millis(50), None).unwrap();
        std::fs::rename(&staged, root.path().join("album")).unwrap();

        collect_until(&mut batches, &["album/one.bin", "album/disc 2/two.bin"]).await;
    }

    /// The filters still apply to what the walk finds: a partial download
    /// inside an arrived directory is not a user edit.
    #[tokio::test]
    async fn partials_inside_an_arrived_directory_are_still_ignored() {
        let outside = tempfile::tempdir().unwrap();
        let staged = outside.path().join("incoming");
        std::fs::create_dir(&staged).unwrap();
        std::fs::write(staged.join("a.txt"), b"a").unwrap();
        std::fs::write(staged.join("b.txt.dbsync-partial"), b"b").unwrap();

        let root = tempfile::tempdir().unwrap();
        let (_watcher, mut batches) = watch(root.path(), Duration::from_millis(50), None).unwrap();
        std::fs::rename(&staged, root.path().join("incoming")).unwrap();

        let seen = collect_until(&mut batches, &["incoming/a.txt"]).await;
        assert!(!seen.iter().any(|path| crate::api::is_partial(path)));
    }

    /// A file the walk finds that is still being written is left to its own
    /// events, and a path already in the batch is not listed twice.
    #[tokio::test]
    async fn the_walk_skips_pending_files_and_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let new = dir.path().join("new");
        std::fs::create_dir(&new).unwrap();
        for name in ["done", "writing", "reported"] {
            std::fs::write(new.join(name), b"x").unwrap();
        }
        let mut debouncer = Debouncer::new(Duration::from_secs(1));
        debouncer.note(new.join("writing"), tokio::time::Instant::now());
        let mut arrived = HashSet::from([new.clone()]);

        let ready = vec![new.clone(), new.join("reported")];
        let ready = with_arrived_contents(ready, &mut arrived, &debouncer, None).await;

        assert_eq!(
            ready,
            vec![new.clone(), new.join("done"), new.join("reported")]
        );
        assert!(
            arrived.is_empty(),
            "a released path is no longer an arrival"
        );
    }

    /// The live-daemon case: `mkdir -p` and then files written straight into
    /// the new directories, faster than the watch on them can be added. Run
    /// many times, since any one try may win the race by luck.
    #[tokio::test]
    async fn files_written_straight_into_a_new_directory_are_emitted() {
        let root = tempfile::tempdir().unwrap();
        let (_watcher, mut batches) = watch(root.path(), Duration::from_millis(50), None).unwrap();

        let mut expected = Vec::new();
        for round in 0..20 {
            let deep = root.path().join(format!("r{round}/inner"));
            std::fs::create_dir_all(&deep).unwrap();
            for name in ["a.bin", "b.bin"] {
                std::fs::write(deep.join(name), b"x").unwrap();
                expected.push(format!("r{round}/inner/{name}"));
            }
        }
        let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
        collect_until(&mut batches, &expected).await;
    }

    #[tokio::test]
    async fn watching_a_missing_directory_is_a_config_error() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope");
        assert!(matches!(
            watch(&missing, Duration::from_millis(50), None),
            Err(Error::Config(_))
        ));
    }
}

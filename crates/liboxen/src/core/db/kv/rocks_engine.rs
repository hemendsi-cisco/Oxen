//! The RocksDB implementation of [`KvEngine`].
//!
//! Every RocksDB database a repository opens by path opens through this module's registry, so a
//! path is opened at most once per process and every concurrent caller shares one handle. That
//! shared handle is what makes the `RwLock` below meaningful: RocksDB offers no transaction here,
//! so [`KvEngine::transact`]'s atomicity comes from holding the write guard across the body and
//! committing the body's writes in one `WriteBatch`.
//!
//! `transact` is the only operation that takes the write guard. Everything else takes the read
//! guard, [`KvEngine::write_batch`] included, since RocksDB applies a `WriteBatch` atomically on
//! its own and a batch therefore needs nothing excluded for its own sake — only `transact`, which
//! excludes it by holding the write guard, needs the store to stand still.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::thread::sleep;

use bytes::Bytes;
use parking_lot::RwLock;
use rocksdb::checkpoint::Checkpoint;
use rocksdb::{DB, DBIterator, Direction, IteratorMode, WriteBatch};

use super::{KvBatch, KvEngine, KvError, KvRead, KvTxn, ScanVisitor};
use crate::core::db;
use crate::core::db::kv::rocks_opts;
use crate::core::db::weak_cache::WeakDbCache;
use crate::util;

/// How many RocksDB handles stay open after their last caller drops them. Each warm handle holds
/// its database's block reservation and open file handles, so this bounds what the registry ties
/// up. Sized to cover the four per-store pools this registry replaced.
const WARM_ROCKS_DBS: NonZeroUsize = NonZeroUsize::new(256).unwrap();

/// Registry of open RocksDB handles, keyed by the database's directory. An in-use handle is never
/// evicted, so the shared-handle invariant that [`KvEngine::transact`] relies on holds
/// unconditionally.
static ROCKS_DBS: LazyLock<WeakDbCache<RwLock<DB>>> =
    LazyLock::new(|| WeakDbCache::new(WARM_ROCKS_DBS));

/// Drops `dir`'s registry entry and its warm handle. Call before and after moving or removing a
/// directory holding a handle: a handle opened while the move runs would otherwise keep the old
/// files open.
pub(crate) fn forget(dir: &Path) {
    ROCKS_DBS.forget(dir);
}

/// Drops the registry entries and warm handles under `prefix`, with the same effect as [`forget`].
pub(crate) fn forget_prefix(prefix: &Path) {
    ROCKS_DBS.forget_prefix(prefix);
}

/// Drops `dir`'s warm handle, and its registry entry once no caller holds one, reporting whether
/// the handle is closed.
pub(crate) fn close(dir: &Path) -> bool {
    ROCKS_DBS.close(dir)
}

/// The name RocksDB gives the file naming a database's current manifest. Its presence is how this
/// module tells "a database lives here" from "an empty directory", without opening (and thereby
/// creating) one.
const ROCKS_CURRENT_FILE: &str = "CURRENT";

/// A RocksDB-backed key-value store at one directory.
///
/// The database opens on the first operation, so constructing one does no filesystem work, cannot
/// fail, and leaves nothing on disk. That is what keeps a workspace from creating databases it
/// never reads.
pub(crate) struct RocksKvEngine {
    dir: PathBuf,
    /// Cleared when a handle turns out to have outlived its files, so it cannot be a `OnceLock`.
    db: RwLock<Option<Arc<RwLock<DB>>>>,
}

impl fmt::Debug for RocksKvEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RocksKvEngine")
            .field("dir", &self.dir)
            .finish()
    }
}

impl RocksKvEngine {
    /// The store at `dir`. Opens nothing until the first operation.
    pub(crate) fn new(dir: &Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
            db: RwLock::new(None),
        }
    }

    /// The shared handle for this store's directory, opening it when no live handle exists.
    fn opened(&self) -> Result<Arc<RwLock<DB>>, KvError> {
        if let Some(db) = self.db.read().as_ref() {
            return Ok(Arc::clone(db));
        }
        let opened = ROCKS_DBS.get_or_open(&self.dir, || {
            util::fs::create_dir_all(&self.dir).map_err(|err| KvError::Open {
                path: self.dir.clone(),
                source: Box::new(err),
            })?;
            let opts = rocks_opts::default();
            open_with_lock_retry(|| DB::open(&opts, dunce::simplified(&self.dir)))
                .map(RwLock::new)
                .map_err(|err| KvError::Open {
                    path: self.dir.clone(),
                    source: Box::new(err),
                })
        })?;
        // A concurrent caller may have won the race to fill the slot; both hold the same handle,
        // because the registry opens a path at most once.
        Ok(Arc::clone(
            self.db.write().get_or_insert_with(|| Arc::clone(&opened)),
        ))
    }

    /// Drops this process's handle on the store, so the next operation opens a fresh one.
    ///
    /// The registry entry goes with it: leaving it would hand the reopen the very handle that
    /// turned out to be stale.
    fn forget_handle(&self) {
        *self.db.write() = None;
        ROCKS_DBS.forget(&self.dir);
    }

    /// Runs `op`, and when it fails because this process's handle outlived the files it was
    /// opened on, drops that handle and runs `op` once more against a freshly opened one.
    ///
    /// Only for an operation this module can run twice. One that runs a caller's body goes
    /// through [`Self::surfacing_stale`] instead.
    fn retrying_stale<R>(&self, op: impl Fn() -> Result<R, KvError>) -> Result<R, KvError> {
        match op() {
            Err(err) if err.is_stale_handle() => {
                self.forget_handle();
                // Opening a store creates one that is absent, so reopening after a peer removed
                // this store would answer the retry out of a new empty store rather than report
                // that the store is gone.
                if !self.exists() {
                    return Err(KvError::StaleHandle {
                        path: self.dir.clone(),
                    });
                }
                op()
            }
            result => result,
        }
    }

    /// Drops this process's handle on a stale-handle failure and reports the condition, leaving
    /// the retry to the caller.
    ///
    /// This is what an operation carrying a caller's body gets: the body may already have run and
    /// had an effect, and running it a second time is not this layer's decision to make.
    fn surfacing_stale<R>(&self, result: Result<R, KvError>) -> Result<R, KvError> {
        match result {
            Err(err) if err.is_stale_handle() => {
                self.forget_handle();
                Err(KvError::StaleHandle {
                    path: self.dir.clone(),
                })
            }
            result => result,
        }
    }
}

/// Visits `iter`'s entries until it ends, the visitor breaks, or `stop` reports a key past the
/// range being scanned.
fn visit_entries(
    iter: rocksdb::DBIteratorWithThreadMode<'_, DB>,
    visit: ScanVisitor<'_>,
    stop: impl Fn(&[u8]) -> bool,
) -> Result<(), KvError> {
    for item in iter {
        let (key, value) = item.map_err(|err| KvError::Read(Box::new(err)))?;
        if stop(&key) {
            return Ok(());
        }
        if visit(&key, &value)?.is_break() {
            return Ok(());
        }
    }
    Ok(())
}

impl KvRead for RocksKvEngine {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        self.retrying_stale(|| {
            let db = self.opened()?;
            let db = db.read();
            let value = db.get(key).map_err(|err| KvError::Read(Box::new(err)))?;
            Ok(value.map(Bytes::from))
        })
    }

    // Neither scan is retried: the visitor is the caller's, and a scan that failed part way has
    // already handed it entries that a second pass would repeat.
    fn scan(&self, visit: ScanVisitor<'_>) -> Result<(), KvError> {
        self.surfacing_stale((|| {
            let db = self.opened()?;
            let db = db.read();
            visit_entries(db.iterator(IteratorMode::Start), visit, |_| false)
        })())
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        self.surfacing_stale((|| {
            let db = self.opened()?;
            let db = db.read();
            let from = IteratorMode::From(prefix, Direction::Forward);
            // Keys sort lexicographically, so the first key that does not carry the prefix ends
            // the range and the scan stops rather than reading the rest of the database.
            visit_entries(db.iterator(from), visit, |key| !key.starts_with(prefix))
        })())
    }
}

impl KvEngine for RocksKvEngine {
    fn contains(&self, key: &[u8]) -> Result<bool, KvError> {
        self.retrying_stale(|| {
            let db = self.opened()?;
            let db = db.read();
            // `key_may_exist` is a bloom pre-filter that can report a false positive, so a hit is
            // confirmed against the database before answering.
            if !db.key_may_exist(key) {
                return Ok(false);
            }
            let found = db
                .get_pinned(key)
                .map_err(|err| KvError::Read(Box::new(err)))?;
            Ok(found.is_some())
        })
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.retrying_stale(|| {
            let db = self.opened()?;
            let db = db.read();
            db.put(key, value)
                .map_err(|err| KvError::Write(Box::new(err)))
        })
    }

    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.retrying_stale(|| {
            let db = self.opened()?;
            let db = db.read();
            db.delete(key).map_err(|err| KvError::Write(Box::new(err)))
        })
    }

    fn open(&self) -> Result<(), KvError> {
        self.retrying_stale(|| self.opened().map(|_| ()))
    }

    fn exists(&self) -> bool {
        self.dir.join(ROCKS_CURRENT_FILE).is_file()
    }

    fn sync(&self) -> Result<(), KvError> {
        self.retrying_stale(|| {
            let db = self.opened()?;
            let db = db.read();
            // On Linux the `syncfs` below covers the WAL, so the WAL's own fsync would be
            // redundant.
            db.flush_wal(!cfg!(target_os = "linux"))
                .map_err(|err| KvError::Sync(Box::new(err)))?;
            util::fs::sync_filesystem(db.path()).map_err(|err| KvError::Sync(Box::new(err)))
        })
    }

    fn snapshot_to(&self, dst_dir: &Path) -> Result<PathBuf, KvError> {
        let db = self.opened()?;
        let db = db.read();
        let snapshot = |err: rocksdb::Error| KvError::Snapshot {
            dst: dst_dir.to_path_buf(),
            source: Box::new(err),
        };
        // A checkpoint is a consistent point-in-time copy that hard-links the SSTs where it can,
        // and carries no LOCK file, so it is safe to take while the store is in use and safe to
        // archive. Copying the live directory instead can capture a torn set of files.
        let checkpoint = Checkpoint::new(&db).map_err(snapshot)?;
        checkpoint.create_checkpoint(dst_dir).map_err(snapshot)?;
        Ok(dst_dir.to_path_buf())
    }

    fn transact(
        &self,
        body: &mut dyn FnMut(&mut dyn KvTxn) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale((|| {
            // The write guard is this engine's transaction: it excludes every other writer for
            // the store from the body's first read through the commit below.
            let db = self.opened()?;
            let db = db.write();
            let mut txn = RocksTxn {
                db: &db,
                pending: BTreeMap::new(),
                cleared: false,
            };
            body(&mut txn)?;
            let RocksTxn {
                pending, cleared, ..
            } = txn;

            let mut batch = WriteBatch::default();
            if cleared {
                for item in db.iterator(IteratorMode::Start) {
                    let (key, _) = item.map_err(|err| KvError::Read(Box::new(err)))?;
                    batch.delete(key);
                }
            }
            for (key, value) in pending {
                match value {
                    Some(value) => batch.put(key, value),
                    None => batch.delete(key),
                }
            }
            db.write(batch).map_err(|err| KvError::Write(Box::new(err)))
        })())
    }

    fn write_batch(
        &self,
        body: &mut dyn FnMut(&mut dyn KvBatch) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale((|| {
            // The read guard, not the write guard [`Self::transact`] takes: the body only fills
            // an in-memory `WriteBatch`, and RocksDB applies one atomically, so the batch needs
            // nothing excluded for its own sake. Taking the write guard would serialize every
            // batch against every other one and against all readers, for no atomicity this does
            // not already have. A `transact` still excludes batches, since it holds the write
            // guard itself.
            let db = self.opened()?;
            let db = db.read();
            let mut batch = RocksBatch {
                batch: WriteBatch::default(),
            };
            body(&mut batch)?;
            db.write(batch.batch)
                .map_err(|err| KvError::Write(Box::new(err)))
        })())
    }

    fn read_snapshot(
        &self,
        body: &mut dyn FnMut(&dyn KvRead) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale((|| {
            let db = self.opened()?;
            let db = db.read();
            // A RocksDB snapshot, so the body reads one state of the store even though the
            // single-key writes above it hold only the read guard and can land while the body
            // runs.
            let snapshot = db.snapshot();
            body(&RocksReader {
                snapshot: &snapshot,
            })
        })())
    }
}

/// A [`KvEngine::read_snapshot`] body's view of the store: one RocksDB snapshot, held for the
/// whole body.
struct RocksReader<'a> {
    snapshot: &'a rocksdb::SnapshotWithThreadMode<'a, DB>,
}

impl KvRead for RocksReader<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        let value = self
            .snapshot
            .get(key)
            .map_err(|err| KvError::Read(Box::new(err)))?;
        Ok(value.map(Bytes::from))
    }

    fn scan(&self, visit: ScanVisitor<'_>) -> Result<(), KvError> {
        visit_entries(self.snapshot.iterator(IteratorMode::Start), visit, |_| {
            false
        })
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        let from = IteratorMode::From(prefix, Direction::Forward);
        // Keys sort lexicographically, so the first key that does not carry the prefix ends the
        // range and the scan stops rather than reading the rest of the database.
        visit_entries(self.snapshot.iterator(from), visit, |key| {
            !key.starts_with(prefix)
        })
    }
}

/// Buffers a transaction body's writes so they commit together, and so the body reads them back.
///
/// The buffer is why reads and writes share one bracket here: RocksDB has no transaction at this
/// layer, so a body's own writes are invisible to the database until the commit.
struct RocksTxn<'a> {
    db: &'a DB,
    /// A key's pending write: `Some` for a put, `None` for a delete. Ordered so a scan can merge
    /// it with the stored entries without sorting it first.
    pending: BTreeMap<Vec<u8>, Option<Bytes>>,
    /// Whether the body cleared the store, making every key not since written absent to it.
    cleared: bool,
}

impl KvRead for RocksTxn<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        if let Some(pending) = self.pending.get(key) {
            return Ok(pending.clone());
        }
        if self.cleared {
            return Ok(None);
        }
        let value = self
            .db
            .get(key)
            .map_err(|err| KvError::Read(Box::new(err)))?;
        Ok(value.map(Bytes::from))
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        let mut staged = self
            .pending
            .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .peekable();

        if self.cleared {
            // Nothing stored is visible, so this body's own writes are the whole range.
            for (key, value) in staged {
                if let Some(value) = value
                    && visit(key, value)?.is_break()
                {
                    break;
                }
            }
            return Ok(());
        }

        // Merge the two ordered sequences, preferring a buffered write over the stored entry.
        let mut stored_iter = self
            .db
            .iterator(IteratorMode::From(prefix, Direction::Forward));
        let mut stored = next_in_prefix(&mut stored_iter, prefix)?;
        loop {
            let order = match (&stored, staged.peek()) {
                (None, None) => return Ok(()),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((stored_key, _)), Some((staged_key, _))) => {
                    stored_key.as_ref().cmp(staged_key.as_slice())
                }
            };
            // A key on both sides takes the buffered write, so the stored entry is dropped.
            if order.is_le() {
                let Some((key, value)) = stored.take() else {
                    return Err(KvError::Invariant(
                        "a scan advanced past the stored entries",
                    ));
                };
                stored = next_in_prefix(&mut stored_iter, prefix)?;
                if order.is_lt() && visit(&key, &value)?.is_break() {
                    return Ok(());
                }
            }
            if order.is_ge() {
                let Some((key, value)) = staged.next() else {
                    return Err(KvError::Invariant(
                        "a scan advanced past the buffered writes",
                    ));
                };
                if let Some(value) = value
                    && visit(key, value)?.is_break()
                {
                    return Ok(());
                }
            }
        }
    }
}

impl KvTxn for RocksTxn<'_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.pending
            .insert(key.to_vec(), Some(Bytes::copy_from_slice(value)));
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), KvError> {
        self.pending.insert(key.to_vec(), None);
        Ok(())
    }

    fn clear(&mut self) -> Result<(), KvError> {
        self.pending.clear();
        self.cleared = true;
        Ok(())
    }
}

/// A key and value read straight from a RocksDB iterator, which owns each as a boxed slice.
type StoredEntry = (Box<[u8]>, Box<[u8]>);

/// The iterator's next entry, or `None` once it leaves `prefix` or runs out.
fn next_in_prefix(
    iter: &mut DBIterator<'_>,
    prefix: &[u8],
) -> Result<Option<StoredEntry>, KvError> {
    let Some(item) = iter.next() else {
        return Ok(None);
    };
    let (key, value) = item.map_err(|err| KvError::Read(Box::new(err)))?;
    if !key.starts_with(prefix) {
        return Ok(None);
    }
    Ok(Some((key, value)))
}

struct RocksBatch {
    batch: WriteBatch,
}

impl KvBatch for RocksBatch {
    fn put(&mut self, key: &[u8], value: &[u8]) {
        self.batch.put(key, value);
    }

    fn delete(&mut self, key: &[u8]) {
        self.batch.delete(key);
    }
}

/// True if `err` is a RocksDB LOCK-file collision, i.e. another opener still holds the
/// per-directory LOCK. Matched on the message rather than a distinct `ErrorKind` because
/// RocksDB surfaces every lock failure as a plain `IOError`:
/// Unix "While lock file: …/LOCK: Resource temporarily unavailable",
/// same-process "lock hold by current process, acquire time …: …/LOCK: No locks available",
/// Windows "Failed to create lock file: …\\LOCK: <system message>" (the Windows text is
/// locale-dependent, so that prefix also covers other failures to open the LOCK file).
pub(crate) fn is_lock_collision(err: &rocksdb::Error) -> bool {
    let msg = err.to_string();
    msg.contains("While lock file")
        || msg.contains("lock hold by current process")
        || msg.contains("Failed to create lock file")
}

/// Runs `open`, waiting out a LOCK collision so an open that races the tail of a concurrent close
/// succeeds once that close releases the OS lock. Surfaces the collision as an error only after
/// [`db::OPEN_RETRIES`] attempts.
pub(crate) fn open_with_lock_retry<T>(
    mut open: impl FnMut() -> Result<T, rocksdb::Error>,
) -> Result<T, rocksdb::Error> {
    let mut attempts = 0;
    loop {
        match open() {
            Err(err) if is_lock_collision(&err) => {
                attempts += 1;
                if attempts >= db::OPEN_RETRIES {
                    return Err(err);
                }
                sleep(db::OPEN_RETRY_INTERVAL);
            }
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;
    use std::sync::mpsc;
    use std::thread::{sleep, spawn};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::core::db::kv::KvEngineExt;
    use crate::core::db::kv::rocks_opts;
    use crate::error::OxenError;
    use crate::test;

    /// Every entry in the store, so a test can assert on the whole contents at once.
    fn entries(engine: &RocksKvEngine) -> Result<Vec<(String, String)>, KvError> {
        let mut found = Vec::new();
        engine.scan(&mut |key, value| {
            found.push((
                String::from_utf8_lossy(key).into_owned(),
                String::from_utf8_lossy(value).into_owned(),
            ));
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(found)
    }

    /// Constructing a store must not touch the disk, so a repository that never reads a given
    /// store never pays to create one.
    #[test]
    fn test_new_opens_nothing_until_first_use() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let path = dir.join("store");
            let engine = RocksKvEngine::new(&path);
            assert!(!path.exists(), "constructing a store created its directory");
            assert!(!engine.exists(), "an unopened store reported as existing");

            engine.put(b"k", b"v")?;
            assert!(engine.exists(), "a written store reported as absent");

            Ok(())
        })
    }

    /// RocksDB holds an exclusive lock per directory, so a second open taken while the first is
    /// live fails outright. Overlapping callers have to end up on one shared handle.
    #[test]
    fn test_two_engines_for_one_path_share_a_handle() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let path = dir.join("store");
            let first = RocksKvEngine::new(&path);
            let second = RocksKvEngine::new(&path);

            first.put(b"written-by-first", b"1")?;
            // A second live open of this path would have failed, so reading the first engine's
            // write back through the second proves they share one handle.
            assert_eq!(
                second.get(b"written-by-first")?.as_deref(),
                Some(&b"1"[..]),
                "two engines for one path did not share a handle"
            );

            Ok(())
        })
    }

    /// A LOCK collision is waited out rather than surfaced: the open retries while another handle
    /// holds the directory's LOCK, and goes through once that handle is released.
    #[test]
    fn test_open_retries_a_lock_collision() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let path = dir.join("store");
            util::fs::create_dir_all(&path)?;

            // Held outside the registry so it cannot be handed back, forcing a real collision.
            let blocker = DB::open(&rocks_opts::default(), dunce::simplified(&path))?;

            // The LOCK is never released here, so the open exhausts its retries. Spending the
            // whole window proves it waited rather than surfacing the first collision.
            let start = Instant::now();
            let err = RocksKvEngine::new(&path)
                .get(b"k")
                .expect_err("an open under a held LOCK must fail");
            assert!(
                start.elapsed() >= db::OPEN_RETRY_INTERVAL * (db::OPEN_RETRIES - 1),
                "the open gave up before exhausting its retries"
            );
            let msg = err.to_string();
            assert!(
                msg.contains("LOCK") || msg.contains("lock file"),
                "expected a LOCK error, got: {msg}"
            );

            // Releasing the LOCK part way through the retry window lets the open through.
            let releaser = spawn(move || {
                sleep(db::OPEN_RETRY_INTERVAL * 10);
                drop(blocker);
            });
            RocksKvEngine::new(&path).get(b"k")?;
            releaser.join().expect("join releaser");

            Ok(())
        })
    }

    /// A batch holds the read guard, not the write guard, so one batch does not shut another out.
    /// The second batch commits from another thread while the first is still inside its body,
    /// which the write guard would have deadlocked.
    #[test]
    fn test_one_batch_does_not_exclude_another() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let engine = Arc::new(RocksKvEngine::new(&dir.join("store")));
            engine.open()?;

            let (entered_tx, entered_rx) = mpsc::channel();
            let (committed_tx, committed_rx) = mpsc::channel();

            let second = Arc::clone(&engine);
            let other_thread = spawn(move || -> Result<(), OxenError> {
                entered_rx
                    .recv()
                    .expect("the first batch to enter its body");
                second.with_batch(|batch| {
                    batch.put(b"from-second", b"v");
                    Ok::<_, OxenError>(())
                })?;
                committed_tx.send(()).expect("report the second batch");
                Ok(())
            });

            engine.with_batch(|batch| {
                batch.put(b"from-first", b"v");
                entered_tx.send(()).expect("release the second batch");
                // Returns as soon as the other thread's batch commits. The bound turns an
                // exclusion into a failure rather than a hung test.
                committed_rx
                    .recv_timeout(Duration::from_secs(30))
                    .map_err(|_| OxenError::basic_str("a batch shut another batch out"))?;
                Ok::<_, OxenError>(())
            })?;
            other_thread.join().expect("join the other thread")?;

            assert_eq!(engine.get(b"from-first")?.as_deref(), Some(b"v".as_slice()));
            assert_eq!(
                engine.get(b"from-second")?.as_deref(),
                Some(b"v".as_slice())
            );
            Ok(())
        })
    }

    /// The contract `with_txn` exists for: a body reads its own writes, and the whole body lands
    /// or none of it does.
    #[test]
    fn test_txn_reads_its_own_writes_and_is_all_or_nothing() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let engine = RocksKvEngine::new(&dir.join("store"));
            engine.put(b"existing", b"old")?;

            engine.with_txn(|txn| {
                txn.put(b"fresh", b"new")?;
                assert_eq!(
                    txn.get(b"fresh")?.as_deref(),
                    Some(&b"new"[..]),
                    "a body could not read back its own put"
                );
                txn.delete(b"existing")?;
                assert_eq!(
                    txn.get(b"existing")?,
                    None,
                    "a body could not read back its own delete"
                );
                Ok::<_, OxenError>(())
            })?;
            assert_eq!(
                entries(&engine)?,
                [("fresh".to_string(), "new".to_string())]
            );

            // A body that fails must leave nothing behind, including writes made before it failed.
            let failed = engine.with_txn(|txn| {
                txn.put(b"rolled-back", b"x")?;
                Err::<(), _>(OxenError::basic_str("deliberate"))
            });
            assert!(failed.is_err(), "a failing body reported success");
            assert_eq!(
                entries(&engine)?,
                [("fresh".to_string(), "new".to_string())],
                "a rolled-back transaction left a write behind"
            );

            // `clear` is part of the same unit, so a clear-and-refill is never seen half done.
            engine.with_txn(|txn| {
                txn.clear()?;
                txn.put(b"rebuilt", b"1")
            })?;
            assert_eq!(
                entries(&engine)?,
                [("rebuilt".to_string(), "1".to_string())]
            );

            Ok(())
        })
    }

    /// `with_batch` commits as one unit and discards everything when its body fails.
    #[test]
    fn test_batch_is_all_or_nothing() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let engine = RocksKvEngine::new(&dir.join("store"));

            engine.with_batch(|batch| {
                batch.put(b"a", b"1");
                batch.put(b"b", b"2");
                Ok::<_, OxenError>(())
            })?;
            assert_eq!(
                entries(&engine)?,
                [
                    ("a".to_string(), "1".to_string()),
                    ("b".to_string(), "2".to_string())
                ]
            );

            let failed = engine.with_batch(|batch| {
                batch.delete(b"a");
                batch.put(b"c", b"3");
                Err::<(), _>(OxenError::basic_str("deliberate"))
            });
            assert!(failed.is_err(), "a failing body reported success");
            assert_eq!(
                entries(&engine)?,
                [
                    ("a".to_string(), "1".to_string()),
                    ("b".to_string(), "2".to_string())
                ],
                "a discarded batch was applied anyway"
            );

            Ok(())
        })
    }

    /// A prefix scan stops at the end of its range rather than reading the rest of the store.
    #[test]
    fn test_prefix_scan_covers_only_its_range() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let engine = RocksKvEngine::new(&dir.join("store"));
            engine.with_batch(|batch| {
                for key in ["a/one", "a/two", "b/three", "aa/four"] {
                    batch.put(key.as_bytes(), b"v");
                }
                Ok::<_, OxenError>(())
            })?;

            let mut visited = Vec::new();
            engine.prefix_scan(b"a/", &mut |key, _| {
                visited.push(String::from_utf8_lossy(key).into_owned());
                Ok(ControlFlow::Continue(()))
            })?;
            assert_eq!(visited, ["a/one", "a/two"]);

            // Breaking ends the scan without an error.
            let mut seen = 0;
            engine.scan(&mut |_, _| {
                seen += 1;
                Ok(ControlFlow::Break(()))
            })?;
            assert_eq!(seen, 1, "a breaking visitor kept being called");

            Ok(())
        })
    }

    /// A scan inside a transaction reads what the body has written so far, in key order, so a
    /// read-plan-write body plans against the state it is building rather than the stored one.
    #[test]
    fn test_txn_scan_merges_buffered_writes_in_key_order() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let engine = RocksKvEngine::new(&dir.join("store"));
            engine.with_batch(|batch| {
                for key in ["a", "c", "e"] {
                    batch.put(key.as_bytes(), b"stored");
                }
                Ok::<_, OxenError>(())
            })?;

            engine.with_txn(|txn| {
                // One of each case the merge has to order: before, between, after, and on top of
                // a stored key, plus a delete of one.
                txn.put(b"b", b"buffered")?;
                txn.put(b"c", b"replaced")?;
                txn.delete(b"e")?;
                txn.put(b"f", b"buffered")?;

                let mut visited = Vec::new();
                txn.scan(&mut |key, value| {
                    visited.push(format!(
                        "{}={}",
                        String::from_utf8_lossy(key),
                        String::from_utf8_lossy(value)
                    ));
                    Ok(ControlFlow::Continue(()))
                })?;
                assert_eq!(
                    visited,
                    ["a=stored", "b=buffered", "c=replaced", "f=buffered"],
                    "a transaction's scan did not read its own writes in key order"
                );
                Ok::<_, OxenError>(())
            })?;

            assert_eq!(
                entries(&engine)?,
                [
                    ("a".into(), "stored".into()),
                    ("b".into(), "buffered".into()),
                    ("c".into(), "replaced".into()),
                    ("f".into(), "buffered".into()),
                ],
                "the committed store did not match what the body scanned"
            );
            Ok(())
        })
    }

    /// A scan inside a transaction honours the prefix and the break, and sees an emptied store as
    /// holding only what the body wrote after clearing it.
    #[test]
    fn test_txn_scan_respects_prefix_break_and_clear() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let engine = RocksKvEngine::new(&dir.join("store"));
            engine.with_batch(|batch| {
                for key in ["a/one", "a/two", "aa/three", "b/four"] {
                    batch.put(key.as_bytes(), b"stored");
                }
                Ok::<_, OxenError>(())
            })?;

            engine.with_txn(|txn| {
                txn.put(b"a/three", b"buffered")?;
                // "aa/..." sorts after "a/..." but is not under the "a/" prefix.
                let mut visited = Vec::new();
                txn.prefix_scan(b"a/", &mut |key, _| {
                    visited.push(String::from_utf8_lossy(key).into_owned());
                    Ok(ControlFlow::Continue(()))
                })?;
                assert_eq!(visited, ["a/one", "a/three", "a/two"]);

                let mut seen = 0;
                txn.scan(&mut |_, _| {
                    seen += 1;
                    Ok(ControlFlow::Break(()))
                })?;
                assert_eq!(seen, 1, "a breaking visitor kept being called");

                txn.clear()?;
                txn.put(b"only", b"kept")?;
                let mut after_clear = Vec::new();
                txn.scan(&mut |key, _| {
                    after_clear.push(String::from_utf8_lossy(key).into_owned());
                    Ok(ControlFlow::Continue(()))
                })?;
                assert_eq!(
                    after_clear,
                    ["only"],
                    "a scan after a clear still saw stored entries"
                );
                Ok::<_, OxenError>(())
            })?;

            assert_eq!(entries(&engine)?, [("only".into(), "kept".into())]);
            Ok(())
        })
    }

    /// A snapshot is a self-contained copy that opens on its own, so an archive built from it
    /// does not depend on the live store's runtime files.
    #[test]
    fn test_snapshot_is_independently_openable() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let engine = RocksKvEngine::new(&dir.join("store"));
            engine.put(b"k", b"v")?;

            let dst = dir.join("snapshot");
            engine.snapshot_to(&dst)?;

            engine.put(b"written-after", b"v")?;
            let restored = RocksKvEngine::new(&dst);
            assert_eq!(restored.get(b"k")?.as_deref(), Some(&b"v"[..]));
            assert_eq!(
                restored.get(b"written-after")?,
                None,
                "the snapshot was not a point-in-time copy"
            );

            Ok(())
        })
    }

    #[test]
    fn test_is_lock_collision_on_a_held_lock() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let db_path = dir.join("db");
            let _held: DB = DB::open(&rocks_opts::default(), &db_path)?;

            let err = DB::open(&rocks_opts::default(), &db_path)
                .expect_err("a second open of a locked path must fail");
            assert!(
                is_lock_collision(&err),
                "expected a LOCK collision, got: {err}"
            );

            Ok(())
        })
    }

    /// An unrelated failure whose path happens to contain "LOCK" is not a collision.
    #[test]
    fn test_is_lock_collision_ignores_lock_in_the_path() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let db_path = dir.join("LOCK").join("db");
            let mut opts = rocks_opts::default();
            opts.create_if_missing(false);

            let err = DB::open(&opts, &db_path)
                .expect_err("opening a missing db without create_if_missing must fail");
            let msg = err.to_string();
            assert!(msg.contains("LOCK"), "path missing from the error: {msg}");
            assert!(!is_lock_collision(&err), "misread as a collision: {msg}");

            let retried = open_with_lock_retry(|| DB::open(&opts, &db_path))
                .expect_err("a non-collision failure must not be retried into success");
            assert!(
                !is_lock_collision(&retried),
                "the retry changed which error surfaced: {retried}"
            );

            Ok(())
        })
    }

    /// A LOCK path RocksDB cannot open as a file is not a collision. Unix only: the same setup
    /// reports "Access is denied" on Windows, which is indistinguishable from a sharing
    /// violation without matching localized system text.
    #[cfg(unix)]
    #[test]
    fn test_is_lock_collision_ignores_an_unopenable_lock_path() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let db_path = dir.join("db");
            util::fs::create_dir_all(db_path.join("LOCK"))?;

            let err = DB::open(&rocks_opts::default(), &db_path)
                .expect_err("a db whose LOCK path is a directory must fail to open");
            let msg = err.to_string();
            assert!(
                msg.contains("while open a file for lock"),
                "expected a failure to open the LOCK file, got: {msg}"
            );
            assert!(!is_lock_collision(&err), "misread as a collision: {msg}");

            Ok(())
        })
    }
}

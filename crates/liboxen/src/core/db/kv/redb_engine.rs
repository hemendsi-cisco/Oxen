//! The redb implementation of [`KvEngine`].
//!
//! redb gives this layer the transaction it asks for, so [`KvEngine::transact`] is one write
//! transaction and a body's reads already observe its own writes, as in the LMDB engine rather
//! than the overlay the RocksDB engine builds.
//!
//! A store is one file inside the store's directory, so a directory still identifies a store the
//! way it does for the other engines and the eviction a move or removal needs stays keyed on it.
//!
//! Databases open in [`ConcurrencyMode::MultiWriter`] rather than redb's default, so a store is
//! reachable from more than one process at once, as an LMDB env is. redb's default locks the whole
//! file against every other process, which would stop a second `oxen-server` on a sync dir from so
//! much as opening the name table. Every database a repository opens by path still opens through
//! this module's registry, so a path is opened at most once per process: concurrent handles on one
//! file serialize through file locking, and sharing one handle avoids paying for that within a
//! process.

use std::fmt;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use parking_lot::RwLock;
use redb::{
    ConcurrencyMode, Database, ReadableDatabase, ReadableTable, Table, TableDefinition, TableError,
};

use super::{KvBatch, KvEngine, KvError, KvRead, KvTxn, ScanVisitor};
use crate::core::db::weak_cache::WeakDbCache;
use crate::util;

/// How many redb handles stay open after their last caller drops them, sized as the RocksDB
/// registry is.
const WARM_REDB_DBS: NonZeroUsize = NonZeroUsize::new(256).unwrap();

/// Opens, or creates, the database at `path`.
///
/// [`ConcurrencyMode::MultiWriter`] lets any number of processes hold the database open for
/// reading and writing, with one write transaction at a time across all of them. The mode is a
/// property of the handle rather than of the file, so every open has to ask for it: one that did
/// not would take redb's default whole-file lock and shut the others out.
fn create_db(path: &Path) -> Result<Database, redb::DatabaseError> {
    let mut builder = Database::builder();
    builder.set_concurrency_mode(ConcurrencyMode::MultiWriter);
    builder.create(path)
}

/// Registry of open redb handles for the key-value stores, keyed by the store's directory. An
/// in-use handle is never evicted, so one process never holds two handles on one file.
static REDB_DBS: LazyLock<WeakDbCache<Database>> =
    LazyLock::new(|| WeakDbCache::new(WARM_REDB_DBS));

/// Registry for a store whose handle a long-lived owner holds, such as the Merkle node store that
/// every `LocalRepository` holds for its lifetime.
///
/// Separate from [`REDB_DBS`], and weak-only, for two reasons. Keep-warm buys nothing when an
/// owner already keeps the handle alive. And the repository-wide [`forget_prefix`] the key-value
/// stores run when a repository's directory moves or is removed would otherwise drop this slot
/// while the owner still holds the handle, leaving the next open to build a second handle on a
/// file the first one is still writing. Dropping the owner closes the handle, as the LMDB node
/// store behaves too.
static REDB_OWNED_DBS: LazyLock<WeakDbCache<Database>> = LazyLock::new(WeakDbCache::weak_only);

/// The file a store's database lives in, inside the store's directory.
const REDB_FILE: &str = "store.redb";

/// The one table a store keeps, since the seam is a single key space per store.
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("oxen");

/// Drops `dir`'s registry entry and its warm handle. Call before and after moving or removing a
/// directory holding a handle, as [`super::backend::forget`] does.
pub(crate) fn forget(dir: &Path) {
    REDB_DBS.forget(dir);
}

/// Drops the registry entries and warm handles under `prefix`, with the same effect as [`forget`].
pub(crate) fn forget_prefix(prefix: &Path) {
    REDB_DBS.forget_prefix(prefix);
}

/// Drops `dir`'s warm handle, and its registry entry once no caller holds one, reporting whether
/// the database is closed.
pub(crate) fn close(dir: &Path) -> bool {
    REDB_DBS.close(dir)
}

/// Whether a store has been created at `dir`, checked without opening (and so creating) one.
pub(crate) fn store_exists(dir: &Path) -> bool {
    dir.join(REDB_FILE).is_file()
}

/// A redb-backed key-value store at one directory.
///
/// The database opens on the first operation, so constructing one does no filesystem work, cannot
/// fail, and leaves nothing on disk.
pub(crate) struct RedbKvEngine {
    dir: PathBuf,
    /// Cleared when a handle turns out to have outlived its file, so it cannot be a `OnceLock`.
    db: RwLock<Option<Arc<Database>>>,
    registry: &'static LazyLock<WeakDbCache<Database>>,
}

impl fmt::Debug for RedbKvEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedbKvEngine")
            .field("dir", &self.dir)
            .finish()
    }
}

impl RedbKvEngine {
    /// The store at `dir`. Opens nothing until the first operation.
    pub(crate) fn new(dir: &Path) -> Self {
        RedbKvEngine {
            dir: dir.to_path_buf(),
            db: RwLock::new(None),
            registry: &REDB_DBS,
        }
    }

    /// The store at `dir`, with its handle in [`REDB_OWNED_DBS`] rather than the key-value
    /// stores' registry. For a store whose handle a long-lived owner holds; see that registry.
    pub(crate) fn owned(dir: &Path) -> Self {
        RedbKvEngine {
            dir: dir.to_path_buf(),
            db: RwLock::new(None),
            registry: &REDB_OWNED_DBS,
        }
    }

    /// The shared handle for this store's directory, opening it when no live handle exists.
    fn opened(&self) -> Result<Arc<Database>, KvError> {
        if let Some(db) = self.db.read().as_ref() {
            return Ok(Arc::clone(db));
        }
        let opened = self.registry.get_or_open(&self.dir, || {
            util::fs::create_dir_all(&self.dir).map_err(|err| self.open_failed(err))?;
            create_db(&self.dir.join(REDB_FILE)).map_err(|err| self.open_failed(err))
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
        self.registry.forget(&self.dir);
    }

    /// Runs `op`, and when it fails because this process's handle outlived the file it was opened
    /// on, drops that handle and runs `op` once more against a freshly opened one.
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
                if !store_exists(&self.dir) {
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

    fn open_failed(&self, err: impl std::error::Error + Send + Sync + 'static) -> KvError {
        KvError::Open {
            path: self.dir.clone(),
            source: Box::new(err),
        }
    }

    /// Runs `body` inside a write transaction, committing it only if `body` succeeds.
    ///
    /// The table is opened once here and dropped before the commit, which redb requires: a table
    /// borrows its transaction.
    fn write<R>(
        &self,
        body: impl FnOnce(&mut Table<'_, &'static [u8], &'static [u8]>) -> Result<R, KvError>,
    ) -> Result<R, KvError> {
        let db = self.opened()?;
        let txn = db.begin_write().map_err(write_failed)?;
        let value = {
            let mut table = txn.open_table(TABLE).map_err(write_failed)?;
            body(&mut table)
        };
        match value {
            Ok(value) => {
                txn.commit().map_err(write_failed)?;
                Ok(value)
            }
            // Dropping the transaction without committing is what rolls the body's writes back.
            Err(err) => Err(err),
        }
    }

    /// Runs `body` against the committed state, treating a store with no table yet as empty.
    fn read<R>(
        &self,
        empty: R,
        body: impl FnOnce(&redb::ReadOnlyTable<&'static [u8], &'static [u8]>) -> Result<R, KvError>,
    ) -> Result<R, KvError> {
        let db = self.opened()?;
        let txn = db.begin_read().map_err(read_failed)?;
        match txn.open_table(TABLE) {
            Ok(table) => body(&table),
            // Nothing has been written yet, so the table the first write creates is not there.
            Err(TableError::TableDoesNotExist(_)) => Ok(empty),
            Err(err) => Err(read_failed(err)),
        }
    }
}

fn read_failed(err: impl std::error::Error + Send + Sync + 'static) -> KvError {
    KvError::Read(Box::new(err))
}

fn write_failed(err: impl std::error::Error + Send + Sync + 'static) -> KvError {
    KvError::Write(Box::new(err))
}

/// Visits `table`'s entries from `prefix` on, in key order, stopping at the first key past the
/// prefix so a scan does not read the rest of the store.
fn scan_prefix(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    prefix: &[u8],
    visit: ScanVisitor<'_>,
) -> Result<(), KvError> {
    let range = table.range(prefix..).map_err(read_failed)?;
    for entry in range {
        let (key, value) = entry.map_err(read_failed)?;
        // Keys sort lexicographically, so the first key without the prefix ends the range.
        if !key.value().starts_with(prefix) {
            return Ok(());
        }
        if visit(key.value(), value.value())?.is_break() {
            return Ok(());
        }
    }
    Ok(())
}

impl KvRead for RedbKvEngine {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        self.retrying_stale(|| {
            self.read(None, |table| {
                let value = table.get(key).map_err(read_failed)?;
                Ok(value.map(|value| Bytes::copy_from_slice(value.value())))
            })
        })
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        // Not retried: the visitor is the caller's, and a scan that failed part way has already
        // handed it entries that a second pass would repeat.
        self.surfacing_stale(self.read((), |table| scan_prefix(table, prefix, visit)))
    }
}

impl KvEngine for RedbKvEngine {
    fn contains(&self, key: &[u8]) -> Result<bool, KvError> {
        self.retrying_stale(|| {
            self.read(false, |table| {
                Ok(table.get(key).map_err(read_failed)?.is_some())
            })
        })
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.retrying_stale(|| {
            self.write(|table| {
                table.insert(key, value).map_err(write_failed)?;
                Ok(())
            })
        })
    }

    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.retrying_stale(|| {
            self.write(|table| {
                table.remove(key).map_err(write_failed)?;
                Ok(())
            })
        })
    }

    fn open(&self) -> Result<(), KvError> {
        self.retrying_stale(|| self.opened().map(|_| ()))
    }

    fn exists(&self) -> bool {
        store_exists(&self.dir)
    }

    fn sync(&self) -> Result<(), KvError> {
        // Every commit is durable, so a committed write is already on stable storage.
        Ok(())
    }

    fn snapshot_to(&self, dst_dir: &Path) -> Result<PathBuf, KvError> {
        let dst = dst_dir.join(REDB_FILE);
        util::fs::create_dir_all(dst_dir).map_err(|err| KvError::Snapshot {
            dst: dst.clone(),
            source: Box::new(err),
        })?;
        // Copied entry by entry out of one read snapshot rather than by copying the file, so the
        // copy is a point-in-time consistent database even though the store stays in use. The
        // destination is a file this call creates and closes, so it takes redb's default
        // whole-file lock rather than going through `create_db`.
        let copy = Database::create(&dst).map_err(|err| KvError::Snapshot {
            dst: dst.clone(),
            source: Box::new(err),
        })?;
        let txn = copy.begin_write().map_err(write_failed)?;
        {
            let mut table = txn.open_table(TABLE).map_err(write_failed)?;
            self.scan(&mut |key, value| {
                table.insert(key, value).map_err(write_failed)?;
                Ok(ControlFlow::Continue(()))
            })?;
        }
        txn.commit().map_err(write_failed)?;
        Ok(dst)
    }

    fn transact(
        &self,
        body: &mut dyn FnMut(&mut dyn KvTxn) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale(self.write(|table| body(&mut RedbTxn { table })))
    }

    fn write_batch(
        &self,
        body: &mut dyn FnMut(&mut dyn KvBatch) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale(self.write(|table| {
            let mut batch = RedbBatch {
                table,
                failed: None,
            };
            body(&mut batch)?;
            match batch.failed {
                Some(err) => Err(err),
                None => Ok(()),
            }
        }))
    }

    fn read_snapshot(
        &self,
        body: &mut dyn FnMut(&dyn KvRead) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale((|| {
            let db = self.opened()?;
            let txn = db.begin_read().map_err(read_failed)?;
            match txn.open_table(TABLE) {
                Ok(table) => body(&RedbReader {
                    table: Some(&table),
                }),
                // Nothing has been written yet, so the table the first write creates is not there
                // and every read in the body reports the store empty.
                Err(TableError::TableDoesNotExist(_)) => body(&RedbReader { table: None }),
                Err(err) => Err(read_failed(err)),
            }
        })())
    }
}

/// A [`KvEngine::read_snapshot`] body's view of the store: one redb read transaction, held open
/// for the whole body. `None` is a store nothing has been written to yet, which reads as empty.
struct RedbReader<'a> {
    table: Option<&'a redb::ReadOnlyTable<&'static [u8], &'static [u8]>>,
}

impl KvRead for RedbReader<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        let Some(table) = self.table else {
            return Ok(None);
        };
        let value = table.get(key).map_err(read_failed)?;
        Ok(value.map(|value| Bytes::copy_from_slice(value.value())))
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        let Some(table) = self.table else {
            return Ok(());
        };
        scan_prefix(table, prefix, visit)
    }
}

/// A [`KvEngine::transact`] body's view of the store, which is redb's own write transaction. A
/// read through it observes the writes the body has already made.
struct RedbTxn<'a, 'txn> {
    table: &'a mut Table<'txn, &'static [u8], &'static [u8]>,
}

impl KvRead for RedbTxn<'_, '_> {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        let value = self.table.get(key).map_err(read_failed)?;
        Ok(value.map(|value| Bytes::copy_from_slice(value.value())))
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        scan_prefix(&*self.table, prefix, visit)
    }
}

impl KvTxn for RedbTxn<'_, '_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.table.insert(key, value).map_err(write_failed)?;
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), KvError> {
        self.table.remove(key).map_err(write_failed)?;
        Ok(())
    }

    fn clear(&mut self) -> Result<(), KvError> {
        self.table.retain(|_, _| false).map_err(write_failed)?;
        Ok(())
    }
}

/// A [`KvEngine::write_batch`] body's view of the store. [`KvBatch`]'s methods report no error, so
/// the first failure is parked here and returned once the body is done, which aborts the
/// transaction and leaves none of the batch committed.
struct RedbBatch<'a, 'txn> {
    table: &'a mut Table<'txn, &'static [u8], &'static [u8]>,
    failed: Option<KvError>,
}

impl KvBatch for RedbBatch<'_, '_> {
    fn put(&mut self, key: &[u8], value: &[u8]) {
        if self.failed.is_some() {
            return;
        }
        if let Err(err) = self.table.insert(key, value) {
            self.failed = Some(write_failed(err));
        }
    }

    fn delete(&mut self, key: &[u8]) {
        if self.failed.is_some() {
            return;
        }
        if let Err(err) = self.table.remove(key) {
            self.failed = Some(write_failed(err));
        }
    }
}

#[cfg(test)]
mod tests {
    use redb::ReadableTableMetadata;
    use tempfile::TempDir;

    use super::*;
    use crate::core::db::kv::KvEngineExt;
    use crate::error::OxenError;

    /// How many entries the store holds, read straight off the table rather than by counting a
    /// scan, so a test can tell an empty store from one a scan skipped.
    fn entry_count(engine: &RedbKvEngine) -> Result<u64, KvError> {
        engine.read(0, |table| table.len().map_err(read_failed))
    }

    fn test_engine() -> (TempDir, RedbKvEngine) {
        let dir = tempfile::tempdir().expect("create temp dir");
        let engine = RedbKvEngine::new(&dir.path().join("store"));
        (dir, engine)
    }

    /// Every entry in the store, so a test can assert on the whole contents at once.
    fn entries(engine: &RedbKvEngine) -> Result<Vec<(String, String)>, KvError> {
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

    /// Constructing a store must not touch the disk, and reading one that was never written must
    /// report it empty rather than failing on the table the first write creates.
    #[test]
    fn test_new_opens_nothing_and_an_unwritten_store_reads_empty() -> Result<(), OxenError> {
        let (dir, engine) = test_engine();
        assert!(
            !engine.exists(),
            "constructing the engine created the store"
        );
        assert!(!dir.path().join("store").exists());

        assert_eq!(engine.get(b"k")?, None);
        assert!(!engine.contains(b"k")?);
        assert_eq!(entries(&engine)?, []);

        engine.put(b"k", b"v")?;
        assert!(engine.exists(), "a write did not create the store");
        assert_eq!(entry_count(&engine)?, 1);
        Ok(())
    }

    /// A body sees its own writes, and a body that fails leaves none of them behind.
    #[test]
    fn test_txn_reads_its_own_writes_and_is_all_or_nothing() -> Result<(), OxenError> {
        let (_dir, engine) = test_engine();
        engine.put(b"before", b"stored")?;

        engine.with_txn(|txn| {
            txn.put(b"during", b"buffered")?;
            assert_eq!(
                txn.get(b"during")?.as_deref(),
                Some(b"buffered".as_slice()),
                "a transaction did not read back its own write"
            );
            txn.delete(b"before")?;
            assert_eq!(txn.get(b"before")?, None);
            Ok::<_, OxenError>(())
        })?;
        assert_eq!(entries(&engine)?, [("during".into(), "buffered".into())]);

        let failed: Result<(), OxenError> = engine.with_txn(|txn| {
            txn.put(b"rolled-back", b"v")?;
            Err(OxenError::basic_str("the body failed"))
        });
        assert!(failed.is_err());
        assert_eq!(
            entries(&engine)?,
            [("during".into(), "buffered".into())],
            "a failed transaction body left a write behind"
        );
        Ok(())
    }

    /// A batch commits together or not at all, same as a transaction.
    #[test]
    fn test_batch_is_all_or_nothing() -> Result<(), OxenError> {
        let (_dir, engine) = test_engine();
        engine.with_batch(|batch| {
            batch.put(b"a", b"1");
            batch.put(b"b", b"2");
            Ok::<_, OxenError>(())
        })?;
        assert_eq!(
            entries(&engine)?,
            [("a".into(), "1".into()), ("b".into(), "2".into())]
        );

        let failed: Result<(), OxenError> = engine.with_batch(|batch| {
            batch.put(b"c", b"3");
            Err(OxenError::basic_str("the body failed"))
        });
        assert!(failed.is_err());
        assert_eq!(
            entries(&engine)?,
            [("a".into(), "1".into()), ("b".into(), "2".into())],
            "a failed batch body left a write behind"
        );
        Ok(())
    }

    /// A scan inside a transaction merges the body's own writes with the stored entries, in key
    /// order, and the empty key the staged store uses for the repository root round-trips.
    #[test]
    fn test_txn_scan_reads_its_own_writes_in_key_order() -> Result<(), OxenError> {
        let (_dir, engine) = test_engine();
        engine.with_batch(|batch| {
            for key in ["a", "c", "e"] {
                batch.put(key.as_bytes(), b"stored");
            }
            batch.put(b"", b"root");
            Ok::<_, OxenError>(())
        })?;

        engine.with_txn(|txn| {
            txn.put(b"b", b"buffered")?;
            txn.put(b"c", b"replaced")?;
            txn.delete(b"e")?;

            let mut visited = Vec::new();
            txn.scan(&mut |key, value| {
                visited.push(format!(
                    "{}={}",
                    String::from_utf8_lossy(key),
                    String::from_utf8_lossy(value)
                ));
                Ok(ControlFlow::Continue(()))
            })?;
            assert_eq!(visited, ["=root", "a=stored", "b=buffered", "c=replaced"]);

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
    }

    /// A prefix scan covers exactly its range, and a breaking visitor ends it.
    #[test]
    fn test_prefix_scan_covers_only_its_range() -> Result<(), OxenError> {
        let (_dir, engine) = test_engine();
        engine.with_batch(|batch| {
            for key in ["a/one", "a/two", "aa/three", "b/four"] {
                batch.put(key.as_bytes(), b"v");
            }
            Ok::<_, OxenError>(())
        })?;

        let mut visited = Vec::new();
        engine.prefix_scan(b"a/", &mut |key, _| {
            visited.push(String::from_utf8_lossy(key).into_owned());
            Ok(ControlFlow::Continue(()))
        })?;
        assert_eq!(
            visited,
            ["a/one", "a/two"],
            "a prefix scan picked up a key outside its range"
        );

        let mut seen = 0;
        engine.scan(&mut |_, _| {
            seen += 1;
            Ok(ControlFlow::Break(()))
        })?;
        assert_eq!(seen, 1, "a breaking visitor kept being called");
        Ok(())
    }

    /// Two engines on one directory share a handle, which is what redb's exclusive file lock
    /// requires and what makes the transaction bracket atomic across callers.
    #[test]
    fn test_one_directory_opens_once() -> Result<(), OxenError> {
        let (dir, engine) = test_engine();
        let store_dir = dir.path().join("store");
        engine.put(b"k", b"v")?;

        let second = RedbKvEngine::new(&store_dir);
        assert_eq!(second.get(b"k")?.as_deref(), Some(b"v".as_slice()));
        second.put(b"from-second", b"v")?;
        assert_eq!(
            engine.get(b"from-second")?.as_deref(),
            Some(b"v".as_slice()),
            "two handles on one directory must be the same database"
        );

        // Dropping a handle is how an engine recovers from one that outlived its file, so the
        // next operation has to open the store again rather than fail or read it empty. The other
        // engine holds the database open across this, which is the case the reopen meets in a
        // server: a second caller is mid-request on the same store.
        engine.forget_handle();
        assert_eq!(
            engine.get(b"k")?.as_deref(),
            Some(b"v".as_slice()),
            "an engine that dropped its handle did not open the store again"
        );
        engine.put(b"after-reopen", b"v")?;
        assert_eq!(
            second.get(b"after-reopen")?.as_deref(),
            Some(b"v".as_slice()),
            "a reopened handle wrote to a different database than its peer reads"
        );
        Ok(())
    }

    /// A snapshot is a self-contained copy, so an archive built from it does not depend on the
    /// live store.
    #[test]
    fn test_snapshot_is_independently_openable() -> Result<(), OxenError> {
        let (dir, engine) = test_engine();
        engine.put(b"k", b"v")?;

        let snapshot_dir = dir.path().join("snapshot");
        engine.snapshot_to(&snapshot_dir)?;

        // Written after the snapshot, so the copy must not carry it.
        engine.put(b"later", b"v")?;

        let copy = RedbKvEngine::new(&snapshot_dir);
        assert_eq!(copy.get(b"k")?.as_deref(), Some(b"v".as_slice()));
        assert_eq!(
            copy.get(b"later")?,
            None,
            "the snapshot captured a write made after it was taken"
        );
        Ok(())
    }
}

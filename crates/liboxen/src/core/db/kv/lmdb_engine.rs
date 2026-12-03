//! The LMDB implementation of [`KvEngine`].
//!
//! LMDB supplies the transaction this layer asks for, so [`KvEngine::transact`] is one `RwTxn`
//! rather than the buffered overlay the RocksDB engine builds: a body's reads already observe its
//! own writes, and a body that fails drops the txn without committing. A write batch is the same
//! transaction with a write-only body, since an `RwTxn` already buffers until commit.
//!
//! Each store supplies its own [`LmdbConfig`], because an env holds one database and its map size
//! is fixed when the env opens — see the [`lmdb`](crate::lmdb) module for why neither is a runtime
//! value.
//!
//! LMDB allows no zero-length key, while the seam does — the staged store keys the repository root
//! as the empty path — so the empty key is stored under [`EMPTY_KEY_SENTINEL`] and decoded back on
//! the way out.

use std::fmt;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use bytesize::ByteSize;
use heed::RwTxn;

use super::{KvBatch, KvEngine, KvError, KvRead, KvTxn, LmdbConfig, ScanVisitor};
use crate::lmdb::lmdb_db::LmdbDb;
use crate::lmdb::lmdb_env::lmdb_env_exists;
use crate::lmdb::lmdb_error::LmdbLayerError;
use crate::lmdb::store::{LmdbSlot, LmdbStore};

/// The stored form of the empty key, which LMDB rejects outright (`MDB_BAD_VALSIZE`).
///
/// A single NUL sorts before every key a store here uses, so substituting it leaves the key order
/// a scan reports the same as the seam's. It is reserved: no store may write it literally, and
/// one that tries is refused rather than silently aliased onto the empty key.
const EMPTY_KEY_SENTINEL: &[u8] = b"\x00";

/// `key` as LMDB stores it.
fn stored_key(key: &[u8]) -> Result<&[u8], KvError> {
    if key.is_empty() {
        Ok(EMPTY_KEY_SENTINEL)
    } else if key == EMPTY_KEY_SENTINEL {
        Err(KvError::Invariant(
            "the single-NUL key is reserved by the LMDB engine to stand for the empty key",
        ))
    } else {
        Ok(key)
    }
}

/// The key the seam reports for what LMDB stored as `stored`.
fn seam_key(stored: &[u8]) -> &[u8] {
    if stored == EMPTY_KEY_SENTINEL {
        b""
    } else {
        stored
    }
}

/// An LMDB-backed [`KvEngine`] for the store `C` describes. Nothing is opened or created on disk
/// until the first read, write, or [`KvEngine::open`].
pub(crate) struct LmdbKvEngine<C: LmdbConfig> {
    store: ConfiguredStore<C>,
}

impl<C: LmdbConfig> LmdbKvEngine<C> {
    pub(crate) fn new(env_dir: &Path) -> Self {
        LmdbKvEngine {
            store: ConfiguredStore {
                slot: LmdbSlot::new(env_dir.to_path_buf()),
                config: PhantomData,
            },
        }
    }

    /// Runs `op`, and when it fails because this process's env outlived the files it was opened
    /// on, drops that env and runs `op` once more against a freshly opened one.
    ///
    /// Only for an operation this module can run twice. One that runs a caller's body goes
    /// through [`Self::surfacing_stale`] instead.
    fn retrying_stale<R>(&self, op: impl Fn() -> Result<R, KvError>) -> Result<R, KvError> {
        match op() {
            Err(err) if err.is_stale_handle() => {
                self.store.slot.forget_handles();
                // Opening a store creates one that is absent, so reopening after a peer removed
                // this store would answer the retry out of a new empty env rather than report
                // that the store is gone.
                if !self.exists() {
                    return Err(KvError::StaleHandle {
                        path: self.store.slot.env_dir().to_path_buf(),
                    });
                }
                op()
            }
            result => result,
        }
    }

    /// Drops this process's env on a stale-handle failure and reports the condition, leaving the
    /// retry to the caller.
    ///
    /// This is what an operation carrying a caller's body gets: the body may already have run and
    /// had an effect, and running it a second time is not this layer's decision to make.
    fn surfacing_stale<R>(&self, result: Result<R, KvError>) -> Result<R, KvError> {
        match result {
            Err(err) if err.is_stale_handle() => {
                self.store.slot.forget_handles();
                Err(KvError::StaleHandle {
                    path: self.store.slot.env_dir().to_path_buf(),
                })
            }
            result => result,
        }
    }
}

impl<C: LmdbConfig> fmt::Debug for LmdbKvEngine<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LmdbKvEngine")
            .field("env_dir", &self.store.slot.env_dir())
            .field("database", &C::DB_NAME)
            .finish()
    }
}

/// `C`'s [`LmdbStore`] lifecycle, held as a field rather than implemented on the engine itself:
/// both traits name a `snapshot_to`, so implementing them on one type would make every call
/// through a concrete engine ambiguous. This way the engine's whole surface is [`KvEngine`].
struct ConfiguredStore<C: LmdbConfig> {
    slot: LmdbSlot,
    // Carried as `fn() -> C` so the store is `Send + Sync` whatever `C` is, and does not claim to
    // own one.
    config: PhantomData<fn() -> C>,
}

impl<C: LmdbConfig> LmdbStore for ConfiguredStore<C> {
    const LMDB_MAP_SIZE: ByteSize = C::MAP_SIZE;
    const LMDB_DB_NAME: &'static str = C::DB_NAME;

    fn lmdb_slot(&self) -> &LmdbSlot {
        &self.slot
    }
}

/// An LMDB layer error as the engine's own error, so a caller that branches on [`KvError`] sees
/// the same shape whichever engine raised it. Defined here rather than beside [`KvError`] to keep
/// the seam itself free of any engine's error type.
impl From<LmdbLayerError> for KvError {
    fn from(err: LmdbLayerError) -> Self {
        match &err {
            LmdbLayerError::Open { path, .. } | LmdbLayerError::CreateDir { path, .. } => {
                let path = path.clone();
                KvError::Open {
                    path,
                    source: Box::new(err),
                }
            }
            LmdbLayerError::Copy { dst, .. } => {
                let dst = dst.clone();
                KvError::Snapshot {
                    dst,
                    source: Box::new(err),
                }
            }
            LmdbLayerError::Read(_) => KvError::Read(Box::new(err)),
            // Opening a database, exhausting the map, and a failed commit all surface where a
            // write was attempted.
            _ => KvError::Write(Box::new(err)),
        }
    }
}

impl<C: LmdbConfig> KvRead for LmdbKvEngine<C> {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        let key = stored_key(key)?;
        self.retrying_stale(|| self.store.read(|db, txn| Ok(db.get(txn, key)?)))
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        // Not retried: the visitor is the caller's, and a scan that failed part way has already
        // handed it entries that a second pass would repeat.
        self.surfacing_stale(
            self.store
                .read(|db, txn| scan_prefix(db, txn, prefix, visit)),
        )
    }
}

impl<C: LmdbConfig> KvEngine for LmdbKvEngine<C> {
    fn contains(&self, key: &[u8]) -> Result<bool, KvError> {
        let key = stored_key(key)?;
        self.retrying_stale(|| self.store.read(|db, txn| Ok(db.contains(txn, key)?)))
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        let key = stored_key(key)?;
        self.retrying_stale(|| self.store.write(|db, txn| Ok(db.put(txn, key, value)?)))
    }

    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        let key = stored_key(key)?;
        self.retrying_stale(|| {
            self.store.write(|db, txn| {
                db.delete(txn, key)?;
                Ok(())
            })
        })
    }

    fn open(&self) -> Result<(), KvError> {
        self.retrying_stale(|| self.store.read(|_, _| Ok::<_, KvError>(())))
    }

    fn exists(&self) -> bool {
        lmdb_env_exists(self.store.slot.env_dir())
    }

    fn sync(&self) -> Result<(), KvError> {
        // The env opens without `MDB_NOSYNC`, so every commit has already fsynced and a committed
        // write is on stable storage with nothing left to flush.
        Ok(())
    }

    fn snapshot_to(&self, dst_dir: &Path) -> Result<PathBuf, KvError> {
        Ok(self.store.snapshot_to(dst_dir)?)
    }

    fn transact(
        &self,
        body: &mut dyn FnMut(&mut dyn KvTxn) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale(self.store.write(|db, txn| body(&mut LmdbTxn { db, txn })))
    }

    fn write_batch(
        &self,
        body: &mut dyn FnMut(&mut dyn KvBatch) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        self.surfacing_stale(self.store.write(|db, txn| {
            let mut batch = LmdbBatch {
                db,
                txn,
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
        self.surfacing_stale(self.store.read(|db, txn| body(&LmdbReader { db, txn })))
    }
}

/// A [`KvEngine::read_snapshot`] body's view of the store: one LMDB read transaction, held open
/// for the whole body.
struct LmdbReader<'a, 'txn> {
    db: &'a LmdbDb,
    txn: &'a heed::RoTxn<'txn, heed::WithoutTls>,
}

impl KvRead for LmdbReader<'_, '_> {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        Ok(self.db.get(self.txn, stored_key(key)?)?)
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        scan_prefix(self.db, self.txn, prefix, visit)
    }
}

/// Visits `prefix`'s entries under `txn`, in key order, stopping at the visitor's `Break` or its
/// first error.
fn scan_prefix(
    db: &LmdbDb,
    txn: &heed::RoTxn<'_, heed::WithoutTls>,
    prefix: &[u8],
    visit: ScanVisitor<'_>,
) -> Result<(), KvError> {
    for entry in db.prefix_iter(txn, prefix)? {
        let (key, value) = entry?;
        // The empty key starts with no bytes, so only the empty prefix covers it. Its sentinel
        // would otherwise be matched by a prefix scan over keys starting with NUL.
        if !prefix.is_empty() && key == EMPTY_KEY_SENTINEL {
            continue;
        }
        if visit(seam_key(key), value)?.is_break() {
            break;
        }
    }
    Ok(())
}

/// A [`KvEngine::transact`] body's view of the store, which is LMDB's own write transaction. A
/// read through it observes the writes the body has already made.
struct LmdbTxn<'a, 'p> {
    db: &'a LmdbDb,
    txn: &'a mut RwTxn<'p>,
}

impl KvRead for LmdbTxn<'_, '_> {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError> {
        Ok(self.db.get(&*self.txn, stored_key(key)?)?)
    }

    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError> {
        scan_prefix(self.db, &*self.txn, prefix, visit)
    }
}

impl KvTxn for LmdbTxn<'_, '_> {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        let key = stored_key(key)?;
        Ok(self.db.put(self.txn, key, value)?)
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), KvError> {
        let key = stored_key(key)?;
        self.db.delete(self.txn, key)?;
        Ok(())
    }

    fn clear(&mut self) -> Result<(), KvError> {
        Ok(self.db.clear(self.txn)?)
    }
}

/// A [`KvEngine::write_batch`] body's view of the store. [`KvBatch`]'s methods report no error, so
/// the first failure is parked here and returned once the body is done, which aborts the
/// transaction and leaves none of the batch committed.
struct LmdbBatch<'a, 'p> {
    db: &'a LmdbDb,
    txn: &'a mut RwTxn<'p>,
    failed: Option<KvError>,
}

impl LmdbBatch<'_, '_> {
    /// Parks `err` unless an earlier write already failed, since the first failure is the one
    /// that explains the rest.
    fn fail(&mut self, err: KvError) {
        if self.failed.is_none() {
            self.failed = Some(err);
        }
    }

    /// Runs `write` unless an earlier one already failed, parking its error if it does.
    fn apply(&mut self, write: impl FnOnce(&LmdbDb, &mut RwTxn<'_>) -> Result<(), LmdbLayerError>) {
        if self.failed.is_some() {
            return;
        }
        if let Err(err) = write(self.db, self.txn) {
            self.failed = Some(err.into());
        }
    }
}

impl KvBatch for LmdbBatch<'_, '_> {
    fn put(&mut self, key: &[u8], value: &[u8]) {
        match stored_key(key) {
            Ok(key) => self.apply(|db, txn| db.put(txn, key, value)),
            Err(err) => self.fail(err),
        }
    }

    fn delete(&mut self, key: &[u8]) {
        match stored_key(key) {
            Ok(key) => self.apply(|db, txn| {
                db.delete(txn, key)?;
                Ok(())
            }),
            Err(err) => self.fail(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;

    use tempfile::TempDir;

    use super::*;
    use crate::core::db::kv::KvEngineExt;
    use crate::error::OxenError;

    struct TestConfig;

    impl LmdbConfig for TestConfig {
        const MAP_SIZE: ByteSize = ByteSize::mib(16);
        const DB_NAME: &'static str = "data";
    }

    fn test_engine() -> (TempDir, LmdbKvEngine<TestConfig>) {
        let dir = tempfile::tempdir().expect("create temp dir");
        let engine = LmdbKvEngine::<TestConfig>::new(&dir.path().join("env"));
        (dir, engine)
    }

    /// Every entry in the store, so a test can assert on the whole contents at once.
    fn entries(engine: &LmdbKvEngine<TestConfig>) -> Result<Vec<(String, String)>, KvError> {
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

    /// Constructing a store must not touch the disk, so a caller that never reads one never pays
    /// to create it.
    #[test]
    fn test_new_opens_nothing_until_first_use() -> Result<(), OxenError> {
        let (dir, engine) = test_engine();
        assert!(!engine.exists(), "constructing the engine created the env");
        assert!(!dir.path().join("env").exists());

        engine.put(b"k", b"v")?;
        assert!(engine.exists(), "a write did not create the env");
        Ok(())
    }

    /// The whole point of the transaction bracket: a body sees its own writes, and a body that
    /// fails leaves none of them behind.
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
    /// order, so a read-plan-write body plans against the state it is building.
    #[test]
    fn test_txn_scan_reads_its_own_writes_in_key_order() -> Result<(), OxenError> {
        let (_dir, engine) = test_engine();
        engine.with_batch(|batch| {
            for key in ["a", "c", "e"] {
                batch.put(key.as_bytes(), b"stored");
            }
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
            assert_eq!(visited, ["a=stored", "b=buffered", "c=replaced"]);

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

    /// LMDB stores no zero-length key, but the seam has one: the staged store keys the repository
    /// root as the empty path. It round-trips, sorts first, and is reported as empty by a scan,
    /// while a non-empty prefix — which the empty key does not start with — leaves it out.
    #[test]
    fn test_the_empty_key_round_trips_and_only_a_full_scan_sees_it() -> Result<(), OxenError> {
        let (_dir, engine) = test_engine();
        engine.put(b"", b"root")?;
        engine.put(b"a", b"one")?;

        assert_eq!(engine.get(b"")?.as_deref(), Some(b"root".as_slice()));
        assert!(engine.contains(b"")?);
        assert_eq!(
            entries(&engine)?,
            [("".into(), "root".into()), ("a".into(), "one".into())],
            "a full scan reports the empty key as empty, and first"
        );

        let mut prefixed = Vec::new();
        engine.prefix_scan(b"\x00", &mut |key, _| {
            prefixed.push(key.to_vec());
            Ok(ControlFlow::Continue(()))
        })?;
        assert!(
            prefixed.is_empty(),
            "the empty key starts with no bytes, so a NUL prefix must not match it"
        );

        // The key standing in for the empty one is refused rather than aliased onto it.
        assert!(matches!(
            engine.put(b"\x00", b"v"),
            Err(KvError::Invariant(_))
        ));
        assert!(matches!(
            engine.with_batch(|batch| {
                batch.put(b"\x00", b"v");
                Ok::<_, KvError>(())
            }),
            Err(KvError::Invariant(_))
        ));

        engine.with_txn(|txn| {
            txn.put(b"", b"replaced")?;
            assert_eq!(txn.get(b"")?.as_deref(), Some(b"replaced".as_slice()));
            Ok::<_, OxenError>(())
        })?;
        engine.delete(b"")?;
        assert_eq!(engine.get(b"")?, None);
        assert_eq!(entries(&engine)?, [("a".into(), "one".into())]);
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

        let copy = LmdbKvEngine::<TestConfig>::new(&snapshot_dir);
        assert_eq!(copy.get(b"k")?.as_deref(), Some(b"v".as_slice()));
        assert_eq!(
            copy.get(b"later")?,
            None,
            "the snapshot captured a write made after it was taken"
        );
        Ok(())
    }
}

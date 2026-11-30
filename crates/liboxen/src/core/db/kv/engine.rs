//! The backend seam for Oxen's ordered key-value metadata stores.
//!
//! A [`KvEngine`] persists opaque bytes under opaque byte keys and nothing more. Keys sort by
//! lexicographic byte comparison, which is what the prefix scans above this layer rely on; no
//! numerically-ordered range scan is exposed, because no store needs one and expressing it would
//! force a big-endian key codec on every engine.
//!
//! Each domain store (refs, staged entries, the workspace name index, and so on) is written once
//! over this trait and chooses its own key encoding and value framing, so adding an engine does
//! not touch a single store.
//!
//! # Two write brackets
//!
//! [`KvEngineExt::with_txn`] is the read-modify-write bracket: a body sees its own buffered
//! writes, and the whole body commits atomically or not at all. It is what `create_branch`'s
//! "check absent, then put" and the name table's `claim` need to be free of races.
//!
//! [`KvEngineExt::with_batch`] is the bulk-write bracket: write-only, no reads, committed
//! atomically. `oxen add` stages millions of entries through it, so promising a body no reads
//! lets an engine skip whatever serving read-your-own-writes would cost it — which for the
//! RocksDB engine is the ordered overlay it keeps for `with_txn`. Reach for it whenever a body
//! only writes.
//!
//! # Reading more than one key
//!
//! [`KvEngineExt::with_read`] is the read bracket: every read in the body sees one snapshot of
//! the store, taken once. A bare [`KvRead::get`] on an engine opens a read view of its own, which
//! on every engine here costs more than the lookup does — so code reading a fixed set of keys,
//! such as a Merkle node's two blobs, reads them in one bracket rather than one at a time.

use std::fmt::Debug;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};

use bytes::Bytes;

use super::KvError;

/// Receives each key and value a scan visits, in key order, borrowing both for the call only.
/// Returning [`ControlFlow::Break`] ends the scan without an error.
pub(crate) type ScanVisitor<'a> =
    &'a mut dyn FnMut(&[u8], &[u8]) -> Result<ControlFlow<()>, KvError>;

/// The reads a store and a transaction on it share, so a helper that only reads takes
/// `&dyn KvRead` and serves a caller holding either.
pub(crate) trait KvRead {
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>, KvError>;

    /// Visits every entry whose key starts with `prefix`, in key order.
    ///
    /// The visitor must not touch what it is scanning, which the borrow checker enforces, so a
    /// caller that writes what it scans collects the keys first and writes after.
    fn prefix_scan(&self, prefix: &[u8], visit: ScanVisitor<'_>) -> Result<(), KvError>;

    /// Visits every entry, in key order, as [`Self::prefix_scan`] does.
    fn scan(&self, visit: ScanVisitor<'_>) -> Result<(), KvError> {
        self.prefix_scan(b"", visit)
    }
}

/// Reads and writes inside a [`KvEngineExt::with_txn`] body.
///
/// A read observes the writes this body has already made, then the state the store was in when
/// the transaction opened: a key the body put or deleted reads back with its new value or as
/// absent, in [`KvRead::get`] and in a scan alike.
pub(crate) trait KvTxn: KvRead {
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), KvError>;
    fn delete(&mut self, key: &[u8]) -> Result<(), KvError>;
    /// Removes every key, so the body can rebuild a store's whole contents in one commit and no
    /// reader observes it half-rebuilt.
    fn clear(&mut self) -> Result<(), KvError>;
}

/// Writes inside a [`KvEngineExt::with_batch`] body. Write-only by design: a batch that needs to
/// read belongs in [`KvEngineExt::with_txn`].
pub(crate) trait KvBatch {
    fn put(&mut self, key: &[u8], value: &[u8]);
    fn delete(&mut self, key: &[u8]);
}

/// A store's engine. Object-safe so the engine can be chosen from configuration at runtime; the
/// ergonomic brackets live on [`KvEngineExt`], which every `KvEngine` gets for free.
///
/// `Debug` is required, like `VersionStore` and `MerkleNodeStore`, so a store holding one can
/// derive `Debug`.
pub(crate) trait KvEngine: KvRead + Debug + Send + Sync + 'static {
    fn contains(&self, key: &[u8]) -> Result<bool, KvError>;

    /// Writes one key, atomically. A write that has to depend on what it reads belongs in
    /// [`KvEngineExt::with_txn`], and a run of unconditional writes in
    /// [`KvEngineExt::with_batch`].
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError>;

    /// Removes one key, atomically. Removing an absent key succeeds.
    fn delete(&self, key: &[u8]) -> Result<(), KvError>;

    /// Opens the store now, creating it when it does not exist, so this engine holds a handle for
    /// the rest of its life rather than opening on its first read or write. A caller whose hold on
    /// the engine is meant to keep the store open, and block a concurrent close, calls this.
    fn open(&self) -> Result<(), KvError>;

    /// Whether the store has been created on disk. Replaces probing for an engine's internal
    /// bookkeeping file, which only its own implementation should know the name of.
    fn exists(&self) -> bool;

    /// Flushes writes to stable storage. Committing does not imply this on every engine, so a
    /// caller that must survive a power loss at a known point calls it explicitly.
    fn sync(&self) -> Result<(), KvError>;

    /// Writes a point-in-time consistent copy of the store into `dst_dir`, returning the path it
    /// wrote. The copy omits any runtime-only files, such as a lock file, so it is safe to take
    /// while the store is in use and safe to archive.
    fn snapshot_to(&self, dst_dir: &Path) -> Result<PathBuf, KvError>;

    /// Runs `body` in one atomic read-modify-write transaction. Prefer [`KvEngineExt::with_txn`],
    /// which returns the body's value and its own error type.
    fn transact(
        &self,
        body: &mut dyn FnMut(&mut dyn KvTxn) -> Result<(), KvError>,
    ) -> Result<(), KvError>;

    /// Runs `body` against one atomic write batch. Prefer [`KvEngineExt::with_batch`].
    fn write_batch(
        &self,
        body: &mut dyn FnMut(&mut dyn KvBatch) -> Result<(), KvError>,
    ) -> Result<(), KvError>;

    /// Runs `body` against one read view of the store. Prefer [`KvEngineExt::with_read`], which
    /// returns the body's value and its own error type.
    fn read_snapshot(
        &self,
        body: &mut dyn FnMut(&dyn KvRead) -> Result<(), KvError>,
    ) -> Result<(), KvError>;
}

/// The brackets stores actually call. Generic over the body's return and error types, so a body
/// returns a domain value and a domain error directly; that makes these methods non-object-safe,
/// which is why they sit here rather than on [`KvEngine`].
pub(crate) trait KvEngineExt {
    /// Runs `body` in one atomic read-modify-write transaction, committing when it returns `Ok`
    /// and rolling back when it returns `Err` or panics.
    fn with_txn<R, E>(&self, body: impl FnOnce(&mut dyn KvTxn) -> Result<R, E>) -> Result<R, E>
    where
        E: From<KvError>;

    /// Runs `body` against one atomic write batch, committing when it returns `Ok` and discarding
    /// the batch when it returns `Err` or panics.
    fn with_batch<R, E>(&self, body: impl FnOnce(&mut dyn KvBatch) -> Result<R, E>) -> Result<R, E>
    where
        E: From<KvError>;

    /// Runs `body` against one read view of the store, so every read in it sees the same state
    /// and the view is set up once rather than per read.
    fn with_read<R, E>(&self, body: impl FnOnce(&dyn KvRead) -> Result<R, E>) -> Result<R, E>
    where
        E: From<KvError>;
}

impl<T: KvEngine + ?Sized> KvEngineExt for T {
    fn with_txn<R, E>(&self, body: impl FnOnce(&mut dyn KvTxn) -> Result<R, E>) -> Result<R, E>
    where
        E: From<KvError>,
    {
        let mut body = Some(body);
        let mut out = None;
        let committed = self.transact(&mut |txn| {
            let Some(body) = body.take() else {
                return Err(KvError::Invariant("a transaction body ran more than once"));
            };
            match body(txn) {
                Ok(value) => {
                    out = Some(Ok(value));
                    Ok(())
                }
                // Reported to the engine as a rollback request; `settle` returns this error.
                Err(err) => {
                    out = Some(Err(err));
                    Err(KvError::Aborted)
                }
            }
        });
        settle(committed, out)
    }

    fn with_batch<R, E>(&self, body: impl FnOnce(&mut dyn KvBatch) -> Result<R, E>) -> Result<R, E>
    where
        E: From<KvError>,
    {
        let mut body = Some(body);
        let mut out = None;
        let committed = self.write_batch(&mut |batch| {
            let Some(body) = body.take() else {
                return Err(KvError::Invariant("a batch body ran more than once"));
            };
            match body(batch) {
                Ok(value) => {
                    out = Some(Ok(value));
                    Ok(())
                }
                // Reported to the engine as a rollback request; `settle` returns this error.
                Err(err) => {
                    out = Some(Err(err));
                    Err(KvError::Aborted)
                }
            }
        });
        settle(committed, out)
    }

    fn with_read<R, E>(&self, body: impl FnOnce(&dyn KvRead) -> Result<R, E>) -> Result<R, E>
    where
        E: From<KvError>,
    {
        let mut body = Some(body);
        let mut out = None;
        let finished = self.read_snapshot(&mut |view| {
            let Some(body) = body.take() else {
                return Err(KvError::Invariant("a read body ran more than once"));
            };
            match body(view) {
                Ok(value) => {
                    out = Some(Ok(value));
                    Ok(())
                }
                // Ends the body early; `settle` returns this error. Nothing is rolled back,
                // since a read view has nothing to undo.
                Err(err) => {
                    out = Some(Err(err));
                    Err(KvError::Aborted)
                }
            }
        });
        settle(finished, out)
    }
}

/// Combines the engine's result for the bracket with the body's parked outcome.
fn settle<R, E>(committed: Result<(), KvError>, out: Option<Result<R, E>>) -> Result<R, E>
where
    E: From<KvError>,
{
    match (committed, out) {
        // The body failed, so the rollback was asked for and `Aborted` is ours, not a fault.
        (_, Some(Err(err))) => Err(err),
        (Ok(()), Some(Ok(value))) => Ok(value),
        // The body succeeded but the commit did not, so the writes are not durable.
        (Err(err), _) => Err(E::from(err)),
        (Ok(()), None) => Err(E::from(KvError::Invariant("a bracket body never ran"))),
    }
}

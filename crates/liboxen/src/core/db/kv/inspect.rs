//! Reading a store from a path alone, for the `oxen db` commands.
//!
//! Every other caller on this seam knows which store it wants and asks for the engine its
//! repository is configured for. A tool pointed at a directory knows neither, so it reads the
//! engine off the store's own files and binds whatever it finds.
//!
//! Read-only on purpose, and separate from [`KvEngine`](super::KvEngine) rather than another
//! implementation of it: an inspecting caller has no store type to supply, which is what the LMDB
//! engine needs to bind a database, and giving it the write half of the seam would invite a tool
//! to modify a store whose framing it does not know.

use std::ops::ControlFlow;
use std::path::Path;
#[cfg(any(feature = "rocksdb", feature = "redb"))]
use std::sync::Arc;

use bytes::Bytes;

use super::KvBackend;
#[cfg(any(feature = "rocksdb", feature = "redb"))]
use super::KvRead;
#[cfg(feature = "redb")]
use super::RedbKvEngine;
#[cfg(feature = "rocksdb")]
use super::RocksKvEngine;
use super::backend::backend_at;
use crate::error::OxenError;
#[cfg(feature = "lmdb")]
use crate::lmdb::inspect::Inspected;

/// Receives each key and value a scan visits, in key order, borrowing both for the call only.
/// Returning [`ControlFlow::Break`] ends the scan.
pub(crate) type InspectVisitor<'a> = &'a mut dyn FnMut(&[u8], &[u8]) -> ControlFlow<()>;

/// A store opened for reading, on whichever engine wrote it.
pub(crate) enum InspectedStore {
    /// Engines on the seam read through [`KvRead`], which needs no store type.
    #[cfg(any(feature = "rocksdb", feature = "redb"))]
    Seam(KvBackend, Arc<dyn KvRead>),
    /// LMDB binds its database by name, which an inspecting caller discovers from the env.
    #[cfg(feature = "lmdb")]
    Lmdb(Inspected),
}

/// Opens the store at `dir` on the engine that wrote it.
///
/// Fails rather than creating one where no store is, since a tool pointed at a mistyped path
/// should say so instead of printing an empty database.
pub(crate) fn open(dir: &Path) -> Result<InspectedStore, OxenError> {
    let Some(backend) = backend_at(dir) else {
        return Err(OxenError::basic_str(format!(
            "No key-value store at {dir:?}. Point this at a store directory, such as a repository's `.oxen/refs`."
        )));
    };
    match backend {
        #[cfg(feature = "rocksdb")]
        KvBackend::Rocksdb => Ok(InspectedStore::Seam(
            backend,
            Arc::new(RocksKvEngine::new(dir)),
        )),
        #[cfg(feature = "redb")]
        KvBackend::Redb => Ok(InspectedStore::Seam(
            backend,
            Arc::new(RedbKvEngine::new(dir)),
        )),
        #[cfg(feature = "lmdb")]
        KvBackend::Lmdb => Ok(InspectedStore::Lmdb(Inspected::open(dir)?)),
        // The store was recognized from its files, which needs no engine, but reading it needs
        // the one that wrote it.
        #[cfg(not(all(feature = "rocksdb", feature = "lmdb", feature = "redb")))]
        absent => Err(super::KvError::NotCompiled {
            backend: absent.to_string(),
        }
        .into()),
    }
}

impl InspectedStore {
    /// The engine that wrote the store, for a tool reporting what it read.
    pub(crate) fn backend(&self) -> KvBackend {
        match self {
            #[cfg(any(feature = "rocksdb", feature = "redb"))]
            InspectedStore::Seam(backend, _) => *backend,
            #[cfg(feature = "lmdb")]
            InspectedStore::Lmdb(_) => KvBackend::Lmdb,
        }
    }

    /// The value stored under `key`, if any.
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Bytes>, OxenError> {
        match self {
            #[cfg(any(feature = "rocksdb", feature = "redb"))]
            InspectedStore::Seam(_, store) => Ok(store.get(key)?),
            #[cfg(feature = "lmdb")]
            InspectedStore::Lmdb(store) => Ok(store.get(key)?),
        }
    }

    /// Visits every entry in key order, stopping early on [`ControlFlow::Break`].
    ///
    /// The visitor cannot fail, which is what lets one signature serve engines whose scans carry
    /// different error types. A tool that has to fail on an entry collects what it needs and
    /// fails after the scan.
    pub(crate) fn scan(&self, visit: InspectVisitor<'_>) -> Result<(), OxenError> {
        match self {
            #[cfg(any(feature = "rocksdb", feature = "redb"))]
            InspectedStore::Seam(_, store) => {
                store.scan(&mut |key, value| Ok(visit(key, value)))?;
                Ok(())
            }
            #[cfg(feature = "lmdb")]
            InspectedStore::Lmdb(store) => {
                store.scan(&mut |key, value| Ok(visit(key, value)))?;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db::kv::backend::forget;
    use crate::core::db::kv::{KvEngineExt, LmdbConfig, create_kv_store};
    use bytesize::ByteSize;

    struct TestLmdb;
    impl LmdbConfig for TestLmdb {
        const MAP_SIZE: ByteSize = ByteSize::mib(64);
        const DB_NAME: &'static str = "inspect_test";
    }

    /// A store written on any engine reads back through one inspection path, keyed off the files
    /// on disk rather than off anything the caller says, and a path with no store there is
    /// refused rather than created.
    #[test]
    fn test_a_store_reads_back_on_every_engine() -> Result<(), OxenError> {
        let dir = tempfile::tempdir().expect("create temp dir");
        assert!(open(&dir.path().join("nothing-here")).is_err());

        for backend in KvBackend::ALL {
            let store_dir = dir.path().join(backend.to_string());
            let store = create_kv_store::<TestLmdb>(&store_dir, backend);
            store.with_batch(|writer| {
                writer.put(b"alpha", b"one");
                writer.put(b"beta", b"two");
                Ok::<_, OxenError>(())
            })?;
            drop(store);
            forget(&store_dir);

            let inspected = open(&store_dir)?;
            assert_eq!(inspected.backend(), backend);
            assert_eq!(
                inspected.get(b"alpha")?.as_deref(),
                Some(b"one".as_slice()),
                "{backend} must read back what it wrote"
            );
            assert_eq!(inspected.get(b"absent")?, None);

            let mut seen = Vec::new();
            inspected.scan(&mut |key, value| {
                seen.push((key.to_vec(), value.to_vec()));
                ControlFlow::Continue(())
            })?;
            assert_eq!(
                seen,
                vec![
                    (b"alpha".to_vec(), b"one".to_vec()),
                    (b"beta".to_vec(), b"two".to_vec()),
                ],
                "{backend} must visit every entry in key order"
            );

            // A visitor that breaks stops the scan where it says.
            let mut count = 0;
            inspected.scan(&mut |_, _| {
                count += 1;
                ControlFlow::Break(())
            })?;
            assert_eq!(count, 1, "{backend} must stop on Break");
        }
        Ok(())
    }
}

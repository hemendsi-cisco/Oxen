//! Which engine backs a repository's key-value metadata stores, and the engine-agnostic surface
//! over all of them.
//!
//! A store names the engine it wants through [`KvBackend`] and builds it with
//! [`create_kv_store`], so no store mentions a concrete engine. Adding an engine means adding a
//! variant and extending the three `match`es in this file — [`create_kv_store`], [`store_exists`],
//! and whatever eviction the engine's registry needs — and nothing outside it.
//!
//! # Engines a build does not have
//!
//! Each engine is a Cargo feature, so a deployment that runs on one engine does not pay to build
//! the others (`--no-default-features --features redb`). [`KvBackend`] keeps every variant
//! whatever is selected: a `config.toml` naming an engine parses in every build, a message can
//! name an engine the build cannot open, and [`backend_at`] still tells which engine wrote a
//! directory. Asking for an absent engine yields a [`NotCompiledKvEngine`], whose every
//! operation says which feature would be needed. [`KvBackend::is_compiled`] is what checks for
//! that up front, which `LocalRepository` does when it opens a repository.

use std::str::FromStr;

use crate::error::OxenError;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[cfg(feature = "lmdb")]
use super::LmdbKvEngine;
#[cfg(not(all(feature = "rocksdb", feature = "lmdb", feature = "redb")))]
use super::not_compiled::NotCompiledKvEngine;
use super::{KvEngine, LmdbConfig};
#[cfg(feature = "redb")]
use super::{RedbKvEngine, redb_engine};
#[cfg(feature = "rocksdb")]
use super::{RocksKvEngine, rocks_engine};
#[cfg(feature = "lmdb")]
use crate::lmdb::env_registry::shared_env_is_live;

/// The files each engine leaves in a store directory, which is what [`store_exists`] reads to
/// tell which engine wrote one.
///
/// Naming them here, rather than asking each engine, is what lets a build recognize a store it
/// cannot open and say so. Each name mirrors the engine's own constant, and
/// `test_backend_at_names_the_engine_that_wrote_a_store` — which runs against every engine the
/// build has — fails if one drifts from the store its engine actually writes.
mod marker {
    /// RocksDB's `CURRENT`, which points at the live MANIFEST.
    pub(super) const ROCKSDB: &str = "CURRENT";
    /// LMDB's data file; mirrors `lmdb_env::LMDB_DATA_FILE`.
    pub(super) const LMDB: &str = "data.mdb";
    /// The one file a redb store is; mirrors `redb_engine::REDB_FILE`.
    pub(super) const REDB: &str = "store.redb";
}

/// The engine a repository's `config.toml` records as `key_value_backend` (serialized lowercase:
/// `"rocksdb"` / `"lmdb"` / `"redb"`). A config that predates the field records nothing, which reads as the
/// default, so a repository written before the field keeps the engine it was written on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum KvBackend {
    /// One RocksDB database per store, under the store's own directory.
    #[default]
    Rocksdb,
    /// One LMDB env per store, under the store's own directory.
    Lmdb,
    /// One redb database file per store, inside the store's own directory.
    Redb,
}

impl KvBackend {
    /// Every backend, so a caller that has to tell which one wrote a directory can try them all.
    pub(crate) const ALL: [KvBackend; 3] = [KvBackend::Rocksdb, KvBackend::Lmdb, KvBackend::Redb];

    /// Whether this build has the engine, so a caller can refuse a repository up front rather
    /// than at its first read. The Cargo feature carrying each engine is named after it.
    pub fn is_compiled(self) -> bool {
        match self {
            KvBackend::Rocksdb => cfg!(feature = "rocksdb"),
            KvBackend::Lmdb => cfg!(feature = "lmdb"),
            KvBackend::Redb => cfg!(feature = "redb"),
        }
    }

    /// Every backend this build can open, for a message listing what an operator can switch to.
    pub fn compiled() -> impl Iterator<Item = KvBackend> {
        KvBackend::ALL.into_iter().filter(|b| b.is_compiled())
    }
}

impl fmt::Display for KvBackend {
    /// The token `config.toml` records, so a message names the engine the way an operator sets it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KvBackend::Rocksdb => f.write_str("rocksdb"),
            KvBackend::Lmdb => f.write_str("lmdb"),
            KvBackend::Redb => f.write_str("redb"),
        }
    }
}

impl FromStr for KvBackend {
    type Err = OxenError;

    /// Parses the token `config.toml` records, so an operator names an engine on the command line
    /// the way they set it in configuration.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "rocksdb" => Ok(KvBackend::Rocksdb),
            "lmdb" => Ok(KvBackend::Lmdb),
            "redb" => Ok(KvBackend::Redb),
            other => Err(OxenError::internal_error(format!(
                "{other:?} is not a key-value engine. Name one of rocksdb, lmdb, or redb."
            ))),
        }
    }
}

/// The store at `dir` on `backend`, where `C` supplies what LMDB fixes when it opens an env and
/// is ignored by every other engine. Opens nothing until the store's first read or write.
pub(crate) fn create_kv_store<C: LmdbConfig>(dir: &Path, backend: KvBackend) -> Arc<dyn KvEngine> {
    match backend {
        #[cfg(feature = "rocksdb")]
        KvBackend::Rocksdb => Arc::new(RocksKvEngine::new(dir)),
        #[cfg(feature = "lmdb")]
        KvBackend::Lmdb => Arc::new(LmdbKvEngine::<C>::new(dir)),
        #[cfg(feature = "redb")]
        KvBackend::Redb => Arc::new(RedbKvEngine::new(dir)),
        // `dir` and `C` are the absent engine's to use, so neither is read here. Gated off
        // where every engine is compiled, since no value reaches it then.
        #[cfg(not(all(feature = "rocksdb", feature = "lmdb", feature = "redb")))]
        absent => Arc::new(NotCompiledKvEngine::new(absent)),
    }
}

/// Whether `backend` has a store at `dir`, told from the marker file the engine writes rather
/// than by opening (and thereby creating) one.
///
/// Reads the filesystem rather than asking an engine, so a build recognizes a store written by an
/// engine it does not have and can say which one it would need.
fn store_exists(dir: &Path, backend: KvBackend) -> bool {
    let marker = match backend {
        KvBackend::Rocksdb => marker::ROCKSDB,
        KvBackend::Lmdb => marker::LMDB,
        KvBackend::Redb => marker::REDB,
    };
    dir.join(marker).is_file()
}

/// The backend that wrote the store at `dir`, or `None` where no store is there yet.
///
/// Lets a caller catch a repository whose configured backend is not the one its stores are on,
/// which would otherwise read as a repository with no branches and nothing staged rather than as
/// an error.
pub(crate) fn backend_at(dir: &Path) -> Option<KvBackend> {
    KvBackend::ALL
        .into_iter()
        .find(|&backend| store_exists(dir, backend))
}

/// Drops `dir`'s registry entry and its warm handle, whichever engine holds it. Call before and
/// after moving or removing a directory holding a handle: a handle opened while the move runs
/// would otherwise keep the old files open.
///
/// Every engine's registry is asked, since a caller evicting a directory it is about to remove
/// does not necessarily know which engine opened it.
pub(crate) fn forget(dir: &Path) {
    #[cfg(feature = "rocksdb")]
    rocks_engine::forget(dir);
    #[cfg(feature = "redb")]
    redb_engine::forget(dir);
    // The LMDB registry retains only `Weak`s, so an env no caller holds is already closed and
    // there is nothing warm to drop. Same below.
    let _ = dir;
}

/// Drops the registry entries and warm handles under `prefix`, with the same effect as [`forget`].
pub(crate) fn forget_prefix(prefix: &Path) {
    #[cfg(feature = "rocksdb")]
    rocks_engine::forget_prefix(prefix);
    #[cfg(feature = "redb")]
    redb_engine::forget_prefix(prefix);
    let _ = prefix;
}

/// Drops `dir`'s warm handle, and its registry entry once no caller holds one, reporting whether
/// the store is closed.
pub(crate) fn close(dir: &Path) -> bool {
    // Each runs before the `&&`s so a false from one engine cannot skip another engine's eviction.
    #[cfg(feature = "rocksdb")]
    let rocks_closed = rocks_engine::close(dir);
    #[cfg(not(feature = "rocksdb"))]
    let rocks_closed = true;
    #[cfg(feature = "redb")]
    let redb_closed = redb_engine::close(dir);
    #[cfg(not(feature = "redb"))]
    let redb_closed = true;
    #[cfg(feature = "lmdb")]
    let lmdb_closed = !shared_env_is_live(dir);
    #[cfg(not(feature = "lmdb"))]
    let lmdb_closed = true;
    let _ = dir;
    rocks_closed && redb_closed && lmdb_closed
}

#[cfg(test)]
mod tests {
    use bytesize::ByteSize;

    use super::*;
    use crate::error::OxenError;

    struct TestConfig;

    impl LmdbConfig for TestConfig {
        const MAP_SIZE: ByteSize = ByteSize::mib(16);
        const DB_NAME: &'static str = "data";
    }

    /// `key_value_backend` is persisted in `config.toml`, so the tokens it serializes to are part
    /// of the on-disk format.
    #[test]
    fn test_backend_serializes_to_the_tokens_in_config_toml() {
        for (backend, token) in [
            (KvBackend::Rocksdb, "rocksdb"),
            (KvBackend::Lmdb, "lmdb"),
            (KvBackend::Redb, "redb"),
        ] {
            assert_eq!(
                toml::Value::try_from(backend).expect("serialize"),
                toml::Value::String(token.to_string())
            );
        }
        assert_eq!(
            KvBackend::default(),
            KvBackend::Rocksdb,
            "a config that predates the field must keep reading as the engine it was written on"
        );
    }

    /// Each engine leaves a directory its own engine recognizes and the others do not, which is
    /// what lets a repository opened on the wrong backend be reported rather than read as empty.
    #[test]
    fn test_backend_at_names_the_engine_that_wrote_a_store() -> Result<(), OxenError> {
        let dir = tempfile::tempdir().expect("create temp dir");
        for backend in KvBackend::compiled() {
            let store_dir = dir.path().join(format!("{backend:?}"));
            assert_eq!(backend_at(&store_dir), None, "nothing is written yet");

            create_kv_store::<TestConfig>(&store_dir, backend).put(b"k", b"v")?;
            assert_eq!(
                backend_at(&store_dir),
                Some(backend),
                "a store must be recognized as its own engine's and no other's"
            );
        }
        Ok(())
    }
}

//! Oxen's ordered key-value metadata stores and the engine they run on.
//!
//! [`KvEngine`] is the backend seam: it persists opaque bytes under opaque byte keys, and each
//! domain store is written once over it. Read [`engine`]'s module doc before adding a store or an
//! engine — in particular which of the two write brackets a body belongs in.

// A build with no engine can open no repository, so it is refused here rather than built and
// found useless at runtime.
#[cfg(not(any(feature = "rocksdb", feature = "lmdb", feature = "redb")))]
compile_error!(
    "liboxen needs at least one key-value storage engine. Enable the `rocksdb`, `lmdb`, or \
     `redb` feature."
);

// A repository's Merkle nodes live on LMDB or redb, never RocksDB, so a build carrying only
// RocksDB could open no repository either.
#[cfg(not(any(feature = "lmdb", feature = "redb")))]
compile_error!(
    "liboxen needs a Merkle node storage engine. Enable the `lmdb` or the `redb` feature."
);

pub mod backend;
pub(crate) mod engine;
pub(crate) mod inspect;
pub(crate) mod kv_error;
pub(crate) mod lmdb_config;
#[cfg(feature = "lmdb")]
pub(crate) mod lmdb_engine;
// A build with every engine never reaches for the stand-in.
#[cfg(not(all(feature = "rocksdb", feature = "lmdb", feature = "redb")))]
pub(crate) mod not_compiled;
#[cfg(feature = "redb")]
pub(crate) mod redb_engine;
#[cfg(feature = "rocksdb")]
pub(crate) mod rocks_engine;
#[cfg(feature = "rocksdb")]
pub(crate) mod rocks_opts;

pub use backend::KvBackend;
pub(crate) use backend::create_kv_store;
pub(crate) use engine::{KvBatch, KvEngine, KvEngineExt, KvRead, KvTxn, ScanVisitor};
// Public because `OxenError::Kv` carries it, so `oxen-server` matches on its variants to decide
// a response, as it does with `MerkleDbError` and `TabularError`.
pub use kv_error::KvError;
pub(crate) use lmdb_config::LmdbConfig;
#[cfg(feature = "lmdb")]
pub(crate) use lmdb_engine::LmdbKvEngine;
#[cfg(feature = "redb")]
pub(crate) use redb_engine::RedbKvEngine;
#[cfg(feature = "rocksdb")]
pub(crate) use rocks_engine::RocksKvEngine;

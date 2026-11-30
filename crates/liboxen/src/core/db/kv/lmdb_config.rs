//! What a store fixes when it is opened on LMDB.
//!
//! Lives apart from [`lmdb_engine`](super::lmdb_engine) because every store declares one, and
//! [`create_kv_store`](super::create_kv_store) takes it, whatever engine the store runs on. A
//! build compiled without LMDB still has to name the type, so the trait outlives the engine that
//! reads it.

use bytesize::ByteSize;

/// What an LMDB-backed store fixes at compile time: the size of the env's sparse map and the name
/// of the one database it holds.
// Where LMDB is not compiled nothing reads these, and the trait still has to exist because
// every store declares one and `create_kv_store` takes it.
#[cfg_attr(not(feature = "lmdb"), allow(dead_code))]
pub(crate) trait LmdbConfig: Send + Sync + 'static {
    /// The env's map size, an address-space reservation rather than committed memory.
    const MAP_SIZE: ByteSize;

    /// The name of the env's one database.
    const DB_NAME: &'static str;
}

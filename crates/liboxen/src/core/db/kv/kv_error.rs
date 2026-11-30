//! The leaf error for the key-value engine layer, bridged into [`OxenError`].
//!
//! Kept as its own enum, like `LmdbLayerError` and `MerkleDbError`, so each engine's native error
//! type stays out of the top-level `OxenError` surface and the engine dependency stays contained
//! to its own module. Values are opaque bytes at this layer, so a per-record parse error belongs
//! to the store that chose the encoding, not here.
//!
//! [`OxenError`]: crate::error::OxenError

use std::path::PathBuf;

use thiserror::Error;

#[derive(Error, Debug)]
pub enum KvError {
    /// The engine could not open the store at `path`.
    #[error("Could not open key-value store at {path}: {source}")]
    Open {
        path: PathBuf,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A read failed.
    #[error("Key-value read failed: {0}")]
    Read(Box<dyn std::error::Error + Send + Sync>),

    /// A write, or the commit of a write transaction, failed.
    #[error("Key-value write failed: {0}")]
    Write(Box<dyn std::error::Error + Send + Sync>),

    /// Copying the store to a snapshot directory failed.
    #[error("Could not snapshot key-value store to {dst}: {source}")]
    Snapshot {
        dst: PathBuf,
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// Flushing the store's writes to stable storage failed.
    #[error("Could not sync key-value store: {0}")]
    Sync(Box<dyn std::error::Error + Send + Sync>),

    /// A transaction body returned an error, so the engine rolled the transaction back. Never
    /// escapes [`KvEngineExt::with_txn`], which returns the body's own error in its place.
    ///
    /// [`KvEngineExt::with_txn`]: super::KvEngineExt::with_txn
    #[error("Key-value transaction rolled back")]
    Aborted,

    /// The store names an engine this build was not compiled with. Every engine is a Cargo
    /// feature, so a build can be made to carry only the one it runs on. Raised for the Merkle
    /// node store as well as the key-value stores, since one feature carries both.
    #[error(
        "This build of oxen was compiled without the {backend} storage backend. \
         Rebuild it with the `{backend}` feature enabled, or use a build that has it."
    )]
    NotCompiled { backend: String },

    /// An invariant of this layer was violated. Always a bug in liboxen, never a disk or engine
    /// condition a caller can act on.
    #[error("Key-value engine invariant violated: {0}")]
    Invariant(&'static str),
}

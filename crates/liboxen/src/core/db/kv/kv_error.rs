//! The leaf error for the key-value engine layer, bridged into [`OxenError`].
//!
//! Kept as its own enum, like `LmdbLayerError` and `MerkleDbError`, so each engine's native error
//! type stays out of the top-level `OxenError` surface and the engine dependency stays contained
//! to its own module. Values are opaque bytes at this layer, so a per-record parse error belongs
//! to the store that chose the encoding, not here.
//!
//! [`OxenError`]: crate::error::OxenError

use std::error::Error as StdError;
use std::io;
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

    /// This process's handle on the store at `path` outlived the file it was opened on: another
    /// process moved, replaced, or removed the store underneath it.
    ///
    /// Only a shared filesystem produces this. A local open file survives having its directory
    /// entry removed, while NFS and EFS report `ESTALE` once the inode is gone, and every later
    /// read through that handle fails the same way. The engine drops the handle before raising
    /// this, so the operation succeeds on a retry whenever the store is still there.
    #[error("The key-value store at {path} was moved or removed by another process")]
    StaleHandle { path: PathBuf },

    /// An invariant of this layer was violated. Always a bug in liboxen, never a disk or engine
    /// condition a caller can act on.
    #[error("Key-value engine invariant violated: {0}")]
    Invariant(&'static str),
}

impl KvError {
    /// Whether this failure is the operating system reporting a stale file handle, which is a
    /// peer process having moved or removed the store this handle was opened on.
    pub(crate) fn is_stale_handle(&self) -> bool {
        match self {
            KvError::StaleHandle { .. } => true,
            KvError::Open { source, .. } | KvError::Snapshot { source, .. } => {
                wraps_stale_handle(source.as_ref())
            }
            KvError::Read(err) | KvError::Write(err) | KvError::Sync(err) => {
                wraps_stale_handle(err.as_ref())
            }
            KvError::Aborted | KvError::NotCompiled { .. } | KvError::Invariant(_) => false,
        }
    }
}

/// Whether `err`, or anything it wraps, is `ESTALE`.
///
/// The engines bury the original [`io::Error`] at different depths — redb wraps one in a
/// `StorageError`, heed in its own `Error` — so the whole source chain is walked rather than the
/// outermost error inspected. RocksDB is the exception: it reports every failure as a formatted
/// string with no source to walk, so its stale handle is recognizable only by the text the C++
/// layer built from `strerror`.
fn wraps_stale_handle(err: &(dyn StdError + 'static)) -> bool {
    let mut link = Some(err);
    while let Some(current) = link {
        if let Some(io_err) = current.downcast_ref::<io::Error>()
            && io_err.kind() == io::ErrorKind::StaleNetworkFileHandle
        {
            return true;
        }
        link = current.source();
    }
    err.to_string().contains("Stale file handle")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Stands in for an engine's own error type, which wraps the operating system's error rather
    /// than being it.
    #[derive(Error, Debug)]
    #[error("engine failed")]
    struct Wrapped(#[source] Box<dyn StdError + Send + Sync>);

    /// The engines bury `ESTALE` at different depths and RocksDB does not keep it as an error at
    /// all, so the detector has to find it through a chain and through a message, without
    /// mistaking an unrelated IO failure for it.
    #[test]
    fn test_a_stale_handle_is_recognized_however_deeply_an_engine_buries_it() {
        let stale = || io::Error::from(io::ErrorKind::StaleNetworkFileHandle);

        let direct = KvError::Read(Box::new(stale()));
        assert!(direct.is_stale_handle());

        let nested = KvError::Write(Box::new(Wrapped(Box::new(Wrapped(Box::new(stale()))))));
        assert!(
            nested.is_stale_handle(),
            "the whole source chain must be walked, not just the outermost error"
        );

        let opening = KvError::Open {
            path: PathBuf::from("store"),
            source: Box::new(Wrapped(Box::new(stale()))),
        };
        assert!(opening.is_stale_handle());

        // RocksDB reports failures as formatted strings with no source chain.
        let stringified = KvError::Read("IO error: While open: Stale file handle".into());
        assert!(
            stringified.is_stale_handle(),
            "an engine that stringifies its errors must still be recognized"
        );

        let other = KvError::Read(Box::new(Wrapped(Box::new(io::Error::from(
            io::ErrorKind::PermissionDenied,
        )))));
        assert!(
            !other.is_stale_handle(),
            "an unrelated IO failure must not be taken for a stale handle"
        );
        assert!(!KvError::Aborted.is_stale_handle());
    }
}

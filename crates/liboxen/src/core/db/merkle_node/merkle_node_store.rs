//! The backend seam for Merkle tree node storage: an engine-agnostic trait over the *bytes* of a
//! node.
//!
//! A node is stored as two opaque byte blobs keyed by its [`MerkleHash`]:
//! - the `node` blob — the node's own metadata plus the lookup table describing its children
//!   (offset + length into the `children` blob), and
//! - the `children` blob — the serialized child nodes concatenated together.
//!
//! This is deliberately the *same* encoding [`MerkleNodeDB`](super::merkle_node_db) has always
//! produced: the trait isolates only the question of *where the two blobs live*, leaving the
//! msgpack + lookup-table framing untouched.
//!
//! [`MerkleNodeDB`](super::merkle_node_db) reads and writes through a `MerkleNodeStore`;
//! [`LmdbMerkleNodeStore`](super::lmdb_merkle_node_store) is its implementation.

use std::fmt::{self, Debug};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::constants::{NODES_DIR, OXEN_HIDDEN_DIR, TREE_DIR};
use crate::error::OxenError;
use crate::model::MerkleHash;

use super::kv_merkle_node_store::KvMerkleNodeStore;
#[cfg(feature = "lmdb")]
use super::lmdb_merkle_node_store::LmdbMerkleNodeStore;
use super::merkle_node_db::MerkleDbError;
use crate::core::db::kv::KvBackend;
use crate::core::db::kv::kv_error::KvError;

/// LMDB's node directory and the file it leaves there, so a build without LMDB still recognizes
/// a tree written on it rather than reading the repository as having no tree. Mirrors
/// `LmdbMerkleNodeStore::env_dir` and `lmdb_env::LMDB_DATA_FILE`, which
/// `test_the_lmdb_node_directory_is_the_one_the_store_uses` holds them to.
fn lmdb_nodes_dir(repo_path: &Path) -> PathBuf {
    repo_path
        .join(OXEN_HIDDEN_DIR)
        .join(TREE_DIR)
        .join(crate::constants::NODES_LMDB_DIR)
}

/// The Merkle node backend a repo's `config.toml` records as `merkle_node_backend` (serialized
/// lowercase: `"filesystem"` / `"lmdb"` / `"redb"`). A repo this build creates is on LMDB unless
/// it asks for another engine, and one recording the filesystem backend is refused; see
/// [`create_merkle_node_store`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum MerkleNodeBackend {
    /// Two files per node under `.oxen/tree/nodes`, which this build no longer reads.
    Filesystem,
    /// One LMDB env under `.oxen/tree/nodes_lmdb`.
    #[default]
    Lmdb,
    /// One redb database under `.oxen/tree/nodes_redb`.
    Redb,
}

impl fmt::Display for MerkleNodeBackend {
    /// The token `config.toml` records, so a message names the engine the way an operator sets it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MerkleNodeBackend::Filesystem => f.write_str("filesystem"),
            MerkleNodeBackend::Lmdb => f.write_str("lmdb"),
            MerkleNodeBackend::Redb => f.write_str("redb"),
        }
    }
}

impl FromStr for MerkleNodeBackend {
    type Err = OxenError;

    /// Parses the token `config.toml` records, so an operator names an engine on the command line
    /// the way they set it in configuration. The filesystem backend is parsed so a message about
    /// it can name it, and refused wherever a store is built.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "filesystem" => Ok(MerkleNodeBackend::Filesystem),
            "lmdb" => Ok(MerkleNodeBackend::Lmdb),
            "redb" => Ok(MerkleNodeBackend::Redb),
            other => Err(OxenError::internal_error(format!(
                "{other:?} is not a merkle node engine. Name one of lmdb or redb."
            ))),
        }
    }
}

/// Engine-agnostic persistence for Merkle tree node bytes, keyed by [`MerkleHash`]. A node is two
/// blobs (`node` + `children`); see the module docs for the layout. Implementations persist and
/// retrieve those blobs and nothing more — the framing lives in [`MerkleNodeDB`](super::merkle_node_db).
///
/// `read_node` / `read_children` return [`MerkleDbError::MissingNodeDir`] when the node is absent,
/// matching the file backend's "open a node that was never written" behavior; callers gate reads
/// with [`MerkleNodeStore::exists`].
///
/// `Debug` is required (like [`VersionStore`](crate::storage::VersionStore)) so a store can be held
/// by `#[derive(Debug)]` types such as `LocalRepository`.
pub(crate) trait MerkleNodeStore: Debug + Send + Sync {
    /// Whether a node has been written for `hash`.
    fn exists(&self, hash: &MerkleHash) -> Result<bool, MerkleDbError>;

    /// The `node` blob for `hash` (metadata + children lookup table).
    fn read_node(&self, hash: &MerkleHash) -> Result<Bytes, MerkleDbError>;

    /// The `children` blob for `hash` (concatenated child nodes); empty for a childless node.
    fn read_children(&self, hash: &MerkleHash) -> Result<Bytes, MerkleDbError>;

    /// Both of `hash`'s blobs, as `(node, children)`.
    ///
    /// Walking a tree reads both for every node it descends into, and setting up a read of the
    /// store costs more than either lookup does, so an implementation that can read them under
    /// one view of the store overrides this to do so.
    fn read_node_and_children(&self, hash: &MerkleHash) -> Result<(Bytes, Bytes), MerkleDbError> {
        Ok((self.read_node(hash)?, self.read_children(hash)?))
    }

    /// The byte lengths of the `(node, children)` blobs for `hash`, without materializing the
    /// blobs. Returns [`MerkleDbError::MissingNodeDir`] when the node is absent. Lets the
    /// transport-size estimate size the wire payload without reading every node into memory.
    fn node_byte_sizes(&self, hash: &MerkleHash) -> Result<(u64, u64), MerkleDbError>;

    /// The hashes of every node currently persisted. Ordering is unspecified. Used by the
    /// whole-tree transport path to enumerate what to pack, so there is exactly one path from
    /// stored bytes to the wire — no backend-specific directory walking outside the store.
    fn list_hashes(&self) -> Result<Vec<MerkleHash>, MerkleDbError>;

    /// Persist many nodes at once and return the hashes actually written. With `overwrite_existing`
    /// false, a node already present is left untouched and kept out of the returned set.
    ///
    /// Implementations make each node atomic so it is never observable with only one of its two
    /// blobs present.
    ///
    /// Unpacking a commit's tree writes one node for every directory and vnode. A large repo has
    /// tens of thousands of them, and writing them one at a time means tens of thousands of
    /// separate trips to the store, so a batch is committed in a single transaction.
    fn write_nodes(
        &self,
        nodes: Vec<(MerkleHash, Bytes, Bytes)>,
        overwrite_existing: bool,
    ) -> Result<Vec<MerkleHash>, MerkleDbError>;

    /// Remove the node for `hash` (both blobs). Idempotent: deleting an absent node is `Ok`.
    fn delete(&self, hash: &MerkleHash) -> Result<(), MerkleDbError>;

    /// Copy the store's durable state into `dst_dir` for archiving, returning the file written.
    ///
    /// The copy is point-in-time consistent even while the store is in use and omits any
    /// runtime-only files (e.g. an LMDB lock file).
    fn snapshot_for_archive(&self, dst_dir: &Path) -> Result<PathBuf, MerkleDbError>;
}

/// The engine that wrote the node tree at `repo_path`, or `None` where no node has been written.
///
/// Lets a caller catch a repo whose configured backend is not the one its nodes are on, which
/// would otherwise read as a repo with an empty tree rather than as an error.
pub(crate) fn nodes_on_disk(repo_path: &Path) -> Option<MerkleNodeBackend> {
    if lmdb_nodes_dir(repo_path).join("data.mdb").is_file() {
        Some(MerkleNodeBackend::Lmdb)
    } else if KvMerkleNodeStore::new(repo_path, KvBackend::Redb).exists_on_disk() {
        Some(MerkleNodeBackend::Redb)
    } else {
        None
    }
}

/// The directory `backend` keeps the repository's nodes in.
pub(crate) fn nodes_dir_for(repo_path: &Path, backend: MerkleNodeBackend) -> PathBuf {
    match backend {
        MerkleNodeBackend::Redb => KvMerkleNodeStore::nodes_dir(repo_path, KvBackend::Redb),
        // The filesystem backend is refused everywhere it can be reached, and LMDB's directory is
        // the one it has always used.
        _ => lmdb_nodes_dir(repo_path),
    }
}

/// The node store `backend` keeps for the repository at `repo_path`, whatever engine wrote the
/// nodes on disk.
///
/// For a migration, which has to hold the store it is reading and the one it is writing at once
/// and so cannot go through [`create_merkle_node_store`], whose job is to refuse exactly that
/// disagreement.
pub(crate) fn node_store_on(
    repo_path: &Path,
    backend: MerkleNodeBackend,
) -> Result<Arc<dyn MerkleNodeStore>, OxenError> {
    match backend {
        #[cfg(feature = "redb")]
        MerkleNodeBackend::Redb => Ok(Arc::new(KvMerkleNodeStore::new(repo_path, KvBackend::Redb))),
        #[cfg(not(feature = "redb"))]
        MerkleNodeBackend::Redb => Err(not_compiled(MerkleNodeBackend::Redb)),
        MerkleNodeBackend::Filesystem => {
            Err(OxenError::MerkleNodesOnFilesystem(repo_path.to_path_buf()))
        }
        #[cfg(feature = "lmdb")]
        MerkleNodeBackend::Lmdb => Ok(Arc::new(LmdbMerkleNodeStore::new(repo_path)?)),
        #[cfg(not(feature = "lmdb"))]
        MerkleNodeBackend::Lmdb => Err(not_compiled(MerkleNodeBackend::Lmdb)),
    }
}

/// The error a build raises for a tree on an engine it was not compiled with. The node engines
/// are the same Cargo features the key-value engines are; see
/// [`crate::core::db::kv::backend`].
#[allow(dead_code)]
fn not_compiled(backend: MerkleNodeBackend) -> OxenError {
    KvError::NotCompiled {
        backend: backend.to_string(),
    }
    .into()
}

/// Build the node store for the repo rooted at `repo_path`. `configured` is the repo's persisted
/// `merkle_node_backend` from `config.toml`, and defaults to LMDB.
///
/// Refuses a repo still on the filesystem backend: one whose config records it, or, for a config
/// that predates the field, one with a `.oxen/tree/nodes` node tree on disk. Also refuses one
/// whose nodes were written by an engine other than the configured one, since no engine can read
/// another's files.
pub(crate) fn create_merkle_node_store(
    repo_path: &Path,
    configured: Option<MerkleNodeBackend>,
) -> Result<Arc<dyn MerkleNodeStore>, OxenError> {
    let on_filesystem = match configured {
        Some(backend) => backend == MerkleNodeBackend::Filesystem,
        None => repo_path
            .join(OXEN_HIDDEN_DIR)
            .join(TREE_DIR)
            .join(NODES_DIR)
            .is_dir(),
    };
    if on_filesystem {
        return Err(OxenError::MerkleNodesOnFilesystem(repo_path.to_path_buf()));
    }

    // A config that predates the field records nothing, which reads as the engine it was written
    // on, so an older repo keeps opening without recording anything.
    let backend = configured.unwrap_or(MerkleNodeBackend::Lmdb);
    if let Some(found) = nodes_on_disk(repo_path)
        && found != backend
    {
        return Err(OxenError::MerkleNodeBackendMismatch {
            path: repo_path.to_path_buf(),
            configured: backend,
            found,
        });
    }

    node_store_on(repo_path, backend)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A repo recording the filesystem backend is refused whatever is on disk, and one recording
    /// LMDB opens.
    #[test]
    fn create_merkle_node_store_follows_the_recorded_backend() {
        let dir = tempfile::tempdir().expect("create temp dir");
        assert!(matches!(
            create_merkle_node_store(dir.path(), Some(MerkleNodeBackend::Filesystem)),
            Err(OxenError::MerkleNodesOnFilesystem(_))
        ));
        assert!(create_merkle_node_store(dir.path(), Some(MerkleNodeBackend::Lmdb)).is_ok());
        assert!(create_merkle_node_store(dir.path(), Some(MerkleNodeBackend::Redb)).is_ok());
    }

    /// A repo whose nodes were written by one engine is refused under another, rather than opening
    /// and reporting an empty tree.
    #[test]
    fn create_merkle_node_store_refuses_a_tree_on_another_engine() -> Result<(), OxenError> {
        let dir = tempfile::tempdir().expect("create temp dir");
        // Writing a node is what creates the store, so the engine becomes detectable on disk.
        let store = create_merkle_node_store(dir.path(), Some(MerkleNodeBackend::Redb))?;
        store.write_nodes(
            vec![(
                crate::model::MerkleHash::new(0x1),
                bytes::Bytes::from_static(b"node"),
                bytes::Bytes::new(),
            )],
            true,
        )?;

        assert!(matches!(
            create_merkle_node_store(dir.path(), Some(MerkleNodeBackend::Lmdb)),
            Err(OxenError::MerkleNodeBackendMismatch { .. })
        ));
        assert!(
            create_merkle_node_store(dir.path(), Some(MerkleNodeBackend::Redb)).is_ok(),
            "the engine that wrote the tree must still open it"
        );
        Ok(())
    }

    /// With no recorded backend, a filesystem node tree on disk is refused and its absence opens.
    #[test]
    fn create_merkle_node_store_detects_an_unrecorded_filesystem_tree() -> Result<(), OxenError> {
        let dir = tempfile::tempdir().expect("create temp dir");
        assert!(
            create_merkle_node_store(dir.path(), None).is_ok(),
            "a tree with no nodes written yet opens on LMDB"
        );

        std::fs::create_dir_all(
            dir.path()
                .join(OXEN_HIDDEN_DIR)
                .join(TREE_DIR)
                .join(NODES_DIR),
        )?;
        assert!(matches!(
            create_merkle_node_store(dir.path(), None),
            Err(OxenError::MerkleNodesOnFilesystem(_))
        ));
        Ok(())
    }

    /// `MerkleNodeBackend` serializes to the lowercase tokens persisted in `config.toml`.
    #[test]
    fn backend_serializes_lowercase() {
        assert_eq!(
            toml::Value::try_from(MerkleNodeBackend::Lmdb).expect("serialize"),
            toml::Value::String("lmdb".to_string())
        );
        assert_eq!(
            toml::Value::try_from(MerkleNodeBackend::Filesystem).expect("serialize"),
            toml::Value::String("filesystem".to_string())
        );
        assert_eq!(
            toml::Value::try_from(MerkleNodeBackend::Redb).expect("serialize"),
            toml::Value::String("redb".to_string())
        );
    }
}

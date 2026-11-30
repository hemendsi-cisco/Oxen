//! A [`MerkleNodeStore`] over the key-value seam, so the node store runs on any engine
//! [`KvBackend`] names rather than on one the node store implements itself.
//!
//! Key layout matches [`LmdbMerkleNodeStore`](super::lmdb_merkle_node_store): a node's two blobs
//! share its [`MerkleHash`] and are told apart by a one-byte tag suffix — `hash_le(16) ‖ 0` holds
//! the `node` blob and `hash_le(16) ‖ 1` holds `children`. Both go in under one transaction, so a
//! node is never observable with only one blob.
//!
//! Each engine gets its own directory under `.oxen/tree`, named for the engine, because no engine
//! can read another's files. LMDB's name is the one it has always used, so routing LMDB through
//! here would land on the existing store rather than beside it.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use bytesize::ByteSize;

use crate::constants;
use crate::core::db::kv::{KvBackend, KvEngine, KvEngineExt, LmdbConfig, create_kv_store};
use crate::model::MerkleHash;

use super::merkle_node_db::MerkleDbError;
use super::merkle_node_store::MerkleNodeStore;

/// What LMDB fixes when it opens a node store, kept equal to what the LMDB node store has always
/// used so the two agree on the format of the directory they share.
struct NodesLmdb;

impl LmdbConfig for NodesLmdb {
    /// Sparse upper bound on the env's mapped size — LMDB reserves this much address space but
    /// only occupies what is written, so it is sized generously to avoid `MDB_MAP_FULL` on large
    /// repos.
    const MAP_SIZE: ByteSize = ByteSize::gib(16);
    const DB_NAME: &'static str = "nodes";
}

/// Tag byte selecting a node's `node` blob within its composite key.
const NODE_TAG: u8 = 0;
/// Tag byte selecting a node's `children` blob within its composite key.
const CHILDREN_TAG: u8 = 1;
/// 16-byte little-endian hash followed by the 1-byte tag.
const KEY_LEN: usize = 17;

/// Stores each node's two blobs as two tagged keys in one key-value store. The store is opened
/// (creating it if absent) on the first read or write, so a store that is never touched opens
/// nothing — as every workspace's does, since a workspace never reads or writes its own merkle
/// nodes.
/// The engine for a node store at `dir`.
///
/// redb goes in the registry for owned stores rather than the key-value stores': a
/// `LocalRepository` holds its node store for its whole lifetime, so a repository-wide eviction
/// aimed at the key-value stores must leave this one alone. LMDB needs no equivalent, since its
/// registry retains only `Weak`s and so has nothing to evict.
fn engine_for(dir: &Path, backend: KvBackend) -> Arc<dyn KvEngine> {
    match backend {
        #[cfg(feature = "redb")]
        KvBackend::Redb => Arc::new(super::super::kv::RedbKvEngine::owned(dir)),
        _ => create_kv_store::<NodesLmdb>(dir, backend),
    }
}

#[derive(Debug)]
pub(crate) struct KvMerkleNodeStore {
    store: Arc<dyn KvEngine>,
}

impl KvMerkleNodeStore {
    /// The node store for the repo rooted at `repo_path`, on `backend`. Opens nothing until the
    /// first read or write.
    pub(crate) fn new(repo_path: &Path, backend: KvBackend) -> Self {
        KvMerkleNodeStore {
            store: engine_for(&Self::nodes_dir(repo_path, backend), backend),
        }
    }

    /// `backend`'s node directory for the repo rooted at `repo_path` (`.oxen/tree/nodes_<engine>`).
    pub(crate) fn nodes_dir(repo_path: &Path, backend: KvBackend) -> PathBuf {
        repo_path
            .join(constants::OXEN_HIDDEN_DIR)
            .join(constants::TREE_DIR)
            .join(format!("nodes_{backend}"))
    }

    /// Whether this store has been created on disk, told without opening (and so creating) it.
    pub(crate) fn exists_on_disk(&self) -> bool {
        self.store.exists()
    }

    /// `hash_le(16) ‖ tag(1)` — the composite key for one of a node's two blobs.
    fn key(hash: MerkleHash, tag: u8) -> [u8; KEY_LEN] {
        let mut key = [0u8; KEY_LEN];
        key[..16].copy_from_slice(&hash.to_le_bytes());
        key[16] = tag;
        key
    }

    /// The hash a key carries, or `None` for a key this layout did not write.
    fn hash_in(key: &[u8], tag: u8) -> Option<MerkleHash> {
        if key.len() != KEY_LEN || key[16] != tag {
            return None;
        }
        let mut hash_le = [0u8; 16];
        hash_le.copy_from_slice(&key[..16]);
        Some(MerkleHash::new(u128::from_le_bytes(hash_le)))
    }
}

impl MerkleNodeStore for KvMerkleNodeStore {
    fn exists(&self, hash: &MerkleHash) -> Result<bool, MerkleDbError> {
        Ok(self.store.contains(&Self::key(*hash, NODE_TAG))?
            && self.store.contains(&Self::key(*hash, CHILDREN_TAG))?)
    }

    fn read_node(&self, hash: &MerkleHash) -> Result<Bytes, MerkleDbError> {
        self.store
            .get(&Self::key(*hash, NODE_TAG))?
            .ok_or(MerkleDbError::MissingNodeDir(*hash))
    }

    fn read_children(&self, hash: &MerkleHash) -> Result<Bytes, MerkleDbError> {
        self.store
            .get(&Self::key(*hash, CHILDREN_TAG))?
            .ok_or(MerkleDbError::MissingNodeDir(*hash))
    }

    fn read_node_and_children(&self, hash: &MerkleHash) -> Result<(Bytes, Bytes), MerkleDbError> {
        // The two blobs are adjacent keys, so one read view serves both and a tree walk pays for
        // setting one up once per node rather than twice.
        self.store.with_read(|view| {
            let node = view
                .get(&Self::key(*hash, NODE_TAG))?
                .ok_or(MerkleDbError::MissingNodeDir(*hash))?;
            let children = view
                .get(&Self::key(*hash, CHILDREN_TAG))?
                .ok_or(MerkleDbError::MissingNodeDir(*hash))?;
            Ok((node, children))
        })
    }

    fn node_byte_sizes(&self, hash: &MerkleHash) -> Result<(u64, u64), MerkleDbError> {
        // `write_nodes` always writes both keys (a childless node still gets an empty children
        // blob), so a missing children key is an incomplete record, not a childless node; report
        // it as missing rather than as a valid zero-length blob.
        let (node, children) = self.read_node_and_children(hash)?;
        Ok((node.len() as u64, children.len() as u64))
    }

    fn list_hashes(&self) -> Result<Vec<MerkleHash>, MerkleDbError> {
        // One pass collecting both tags, rather than a lookup per node from inside the scan: a
        // scan holds a read view open, and reaching back into the store from within it is what
        // the seam's visitor contract rules out.
        let mut nodes = HashSet::new();
        let mut children = HashSet::new();
        self.store.scan(&mut |key, _| {
            if let Some(hash) = Self::hash_in(key, NODE_TAG) {
                nodes.insert(hash);
            } else if let Some(hash) = Self::hash_in(key, CHILDREN_TAG) {
                children.insert(hash);
            }
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        // A complete node has both keys, so an incomplete record is not reported as a node.
        Ok(nodes.intersection(&children).copied().collect())
    }

    fn write_nodes(
        &self,
        nodes: Vec<(MerkleHash, Bytes, Bytes)>,
        overwrite_existing: bool,
    ) -> Result<Vec<MerkleHash>, MerkleDbError> {
        // The whole batch commits in one transaction, so the engine fsyncs once for it. That
        // single fsync keeps a large unpack fast, even at tens of thousands of nodes. A node
        // counts as present only when both of its keys are there, matching `exists`, so if a node
        // key ever lost its children key, this writes it again.
        self.store.with_txn(|txn| {
            let mut written = Vec::new();
            for (hash, node, children) in &nodes {
                if !overwrite_existing
                    && txn.get(&Self::key(*hash, NODE_TAG))?.is_some()
                    && txn.get(&Self::key(*hash, CHILDREN_TAG))?.is_some()
                {
                    continue;
                }
                txn.put(&Self::key(*hash, NODE_TAG), node)?;
                txn.put(&Self::key(*hash, CHILDREN_TAG), children)?;
                written.push(*hash);
            }
            Ok(written)
        })
    }

    fn delete(&self, hash: &MerkleHash) -> Result<(), MerkleDbError> {
        // Both blobs go in one transaction, so a node is never left with one of them.
        self.store.with_txn(|txn| {
            txn.delete(&Self::key(*hash, NODE_TAG))?;
            txn.delete(&Self::key(*hash, CHILDREN_TAG))?;
            Ok(())
        })
    }

    fn snapshot_for_archive(&self, dst_dir: &Path) -> Result<PathBuf, MerkleDbError> {
        Ok(self.store.snapshot_to(dst_dir)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "lmdb")]
    use crate::core::db::merkle_node::lmdb_merkle_node_store::LmdbMerkleNodeStore;
    use crate::error::OxenError;

    fn test_store() -> (tempfile::TempDir, KvMerkleNodeStore) {
        let dir = tempfile::tempdir().expect("create temp dir");
        let store = KvMerkleNodeStore::new(dir.path(), KvBackend::Redb);
        (dir, store)
    }

    /// Routing LMDB through this store must land on the directory the LMDB node store already
    /// uses, so the two never write two stores for one repo.
    #[cfg(feature = "lmdb")]
    #[test]
    fn lmdb_lands_on_the_existing_node_directory() {
        let repo = Path::new("/repo");
        assert_eq!(
            KvMerkleNodeStore::nodes_dir(repo, KvBackend::Lmdb),
            LmdbMerkleNodeStore::env_dir(repo)
        );
        assert_ne!(
            KvMerkleNodeStore::nodes_dir(repo, KvBackend::Redb),
            LmdbMerkleNodeStore::env_dir(repo),
            "each engine needs its own directory: none can read another's files"
        );
    }

    /// The store is opened only on first access: constructing one that is never read or written
    /// creates nothing on disk. This is what keeps an untouched workspace store — which never
    /// reads or writes its own merkle nodes — from opening a database at all.
    #[test]
    fn store_opens_lazily_on_first_access() -> Result<(), OxenError> {
        let (dir, store) = test_store();
        assert!(
            !store.exists_on_disk(),
            "constructing a store must not create it"
        );
        assert!(!KvMerkleNodeStore::nodes_dir(dir.path(), KvBackend::Redb).exists());

        // Any access opens (creates) the store; a read is enough.
        store.list_hashes()?;
        assert!(
            store.exists_on_disk(),
            "the first access must open the store"
        );
        Ok(())
    }

    /// The same contract the LMDB store satisfies: report absence, persist both blobs atomically,
    /// read them back unchanged, handle a childless node, report a missing node as
    /// `MissingNodeDir`, enumerate, and delete idempotently.
    #[test]
    fn kv_store_satisfies_the_contract() -> Result<(), OxenError> {
        let (_dir, store) = test_store();

        let hash = MerkleHash::new(0x1234_5678_9abc_def0);
        let node = Bytes::from_static(b"node blob: header + lookup table");
        let children = Bytes::from_static(b"children blob: concatenated child nodes");

        assert!(
            !store.exists(&hash)?,
            "node should not exist before writing"
        );

        store.write_nodes(vec![(hash, node.clone(), children.clone())], true)?;

        assert!(store.exists(&hash)?, "node should exist after writing");
        assert_eq!(store.read_node(&hash)?, node);
        assert_eq!(store.read_children(&hash)?, children);
        assert_eq!(
            store.node_byte_sizes(&hash)?,
            (node.len() as u64, children.len() as u64)
        );

        // A childless node (empty children blob) round-trips.
        let leaf = MerkleHash::new(0x42);
        store.write_nodes(
            vec![(leaf, Bytes::from_static(b"leaf"), Bytes::new())],
            true,
        )?;
        assert!(store.read_children(&leaf)?.is_empty());
        assert_eq!(store.node_byte_sizes(&leaf)?, (4, 0));

        // Enumeration returns exactly the written hashes.
        let listed: HashSet<MerkleHash> = store.list_hashes()?.into_iter().collect();
        assert_eq!(listed, HashSet::from([hash, leaf]));

        // A never-written node is absent and reads as MissingNodeDir.
        let missing = MerkleHash::new(0xdead_beef);
        assert!(!store.exists(&missing)?);
        assert!(matches!(
            store.read_node(&missing),
            Err(MerkleDbError::MissingNodeDir(_))
        ));
        assert!(matches!(
            store.node_byte_sizes(&missing),
            Err(MerkleDbError::MissingNodeDir(_))
        ));

        // Delete removes a node; deleting an absent node is idempotent.
        store.delete(&hash)?;
        assert!(!store.exists(&hash)?);
        store.delete(&missing)?;
        assert_eq!(store.list_hashes()?, vec![leaf]);
        Ok(())
    }

    /// `write_nodes` commits the whole batch in one transaction, returns exactly the hashes it
    /// newly wrote, and skips nodes already present unless overwriting.
    #[test]
    fn kv_write_nodes_batches_and_respects_existing() -> Result<(), OxenError> {
        let (_dir, store) = test_store();

        let a = MerkleHash::new(0xa);
        let b = MerkleHash::new(0xb);
        let batch = vec![
            (
                a,
                Bytes::from_static(b"node-a"),
                Bytes::from_static(b"kids-a"),
            ),
            (b, Bytes::from_static(b"node-b"), Bytes::new()),
        ];

        // A fresh batch writes every node and reports both hashes.
        let written: HashSet<_> = store
            .write_nodes(batch.clone(), false)?
            .into_iter()
            .collect();
        assert_eq!(written, HashSet::from([a, b]));
        assert_eq!(store.read_node(&a)?, Bytes::from_static(b"node-a"));
        assert!(store.read_children(&b)?.is_empty());

        // Re-running without overwrite writes nothing.
        assert!(store.write_nodes(batch, false)?.is_empty());

        // Overwriting must change the stored blobs, so read all four back and confirm the new
        // bytes. b's children started empty.
        let replacement = vec![
            (
                a,
                Bytes::from_static(b"node-a2"),
                Bytes::from_static(b"kids-a2"),
            ),
            (
                b,
                Bytes::from_static(b"node-b2"),
                Bytes::from_static(b"kids-b2"),
            ),
        ];
        let rewritten: HashSet<_> = store.write_nodes(replacement, true)?.into_iter().collect();
        assert_eq!(rewritten, HashSet::from([a, b]));
        assert_eq!(store.read_node(&a)?, Bytes::from_static(b"node-a2"));
        assert_eq!(store.read_children(&a)?, Bytes::from_static(b"kids-a2"));
        assert_eq!(store.read_node(&b)?, Bytes::from_static(b"node-b2"));
        assert_eq!(store.read_children(&b)?, Bytes::from_static(b"kids-b2"));
        Ok(())
    }

    /// A record with its node key but no children key counts as absent, so `write_nodes` writes it
    /// even when `overwrite_existing` is false, and `list_hashes` leaves it out. Only corruption
    /// produces that state, since a write puts both keys in one transaction. This guards the
    /// presence check that requires both keys.
    #[test]
    fn kv_half_written_node_is_absent_and_gets_rewritten() -> Result<(), OxenError> {
        let (_dir, store) = test_store();
        let hash = MerkleHash::new(0xc);

        // Plant a broken record with the node key present and no children key.
        store
            .store
            .put(&KvMerkleNodeStore::key(hash, NODE_TAG), b"stale")?;
        assert!(
            !store.exists(&hash)?,
            "a node missing its children key is not present"
        );
        assert!(
            store.list_hashes()?.is_empty(),
            "an incomplete record must not be enumerated as a node"
        );

        // With overwrite off, `write_nodes` does not skip the broken record. It writes both blobs.
        let batch = vec![(
            hash,
            Bytes::from_static(b"node-c"),
            Bytes::from_static(b"kids-c"),
        )];
        assert_eq!(store.write_nodes(batch, false)?, vec![hash]);
        assert_eq!(store.read_node(&hash)?, Bytes::from_static(b"node-c"));
        assert_eq!(store.read_children(&hash)?, Bytes::from_static(b"kids-c"));
        Ok(())
    }

    /// A snapshot is a self-contained copy, so an archive built from it does not depend on the
    /// live store.
    #[test]
    fn kv_snapshot_is_independently_openable() -> Result<(), OxenError> {
        let (dir, store) = test_store();
        let hash = MerkleHash::new(0x1);
        store.write_nodes(
            vec![(
                hash,
                Bytes::from_static(b"node"),
                Bytes::from_static(b"kids"),
            )],
            true,
        )?;

        let snapshot_dir = dir.path().join("snapshot");
        store.snapshot_for_archive(&snapshot_dir)?;

        // Written after the snapshot, so the copy must not carry it.
        let later = MerkleHash::new(0x2);
        store.write_nodes(vec![(later, Bytes::from_static(b"n"), Bytes::new())], true)?;

        let copy = KvMerkleNodeStore {
            store: engine_for(&snapshot_dir, KvBackend::Redb),
        };
        assert_eq!(copy.read_node(&hash)?, Bytes::from_static(b"node"));
        assert!(
            !copy.exists(&later)?,
            "the snapshot captured a write made after it was taken"
        );
        Ok(())
    }
}

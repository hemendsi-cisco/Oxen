use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::{BTreeSet, HashSet};
use std::ops::ControlFlow;
use std::path::Path;
use std::path::PathBuf;
use std::str;
use std::sync::Arc;
use std::thread::sleep;

use bytes::Bytes;
use indicatif::ProgressBar;
use parking_lot::Mutex;
use rmp_serde::Serializer;
use serde::Serialize;

use bytesize::ByteSize;

use crate::constants::STAGED_DIR;
use crate::core::db;
use crate::core::db::kv::{
    KvBackend, KvEngine, KvEngineExt, KvError, KvRead, KvTxn, LmdbConfig, backend, create_kv_store,
};
use crate::error::OxenError;
use crate::model::LocalRepository;
use crate::model::StagedEntryStatus;
use crate::model::merkle_tree::node::{
    EMerkleTreeNode, FileNode, MerkleTreeNode, StagedMerkleTreeNode,
};
use crate::util;

/// This repository's staged store directory.
pub(crate) fn staged_dir(repository_path: &Path) -> PathBuf {
    util::fs::oxen_hidden_dir(repository_path).join(STAGED_DIR)
}

/// What LMDB fixes when it opens the staged store. `oxen add` stages one entry per file, so the
/// map is sized like the Merkle node store's rather than like one of the small indexes.
struct StagedLmdb;

impl LmdbConfig for StagedLmdb {
    const MAP_SIZE: ByteSize = ByteSize::gib(16);
    const DB_NAME: &'static str = "staged";
}

/// Closes this repository's staged store so its directory can be removed, blocking briefly while
/// other callers drop their handles. Callers that only want the entries gone want
/// [`StagedDBManager::remove_unchanged`], which keeps the shared handle open.
///
/// Errors when a handle is still open once the wait runs out, keeping the registry entry so later
/// callers go on sharing that handle. Leave the directory in place until a later close succeeds.
pub(crate) fn close_staged_db(repository_path: &Path) -> Result<(), OxenError> {
    let staged_dir = staged_dir(repository_path);
    let mut attempts = 0;
    loop {
        if backend::close(&staged_dir) {
            return Ok(());
        }
        attempts += 1;
        if attempts >= db::OPEN_RETRIES {
            return Err(OxenError::internal_error(format!(
                "Staged db {} is still open elsewhere after waiting to close it",
                staged_dir.display()
            )));
        }
        sleep(db::OPEN_RETRY_INTERVAL);
    }
}

/// Drops the registry entries and warm handles under `repository_path`. A handle a caller still
/// holds stays open and closes on its last drop.
pub fn remove_from_cache_with_children(repository_path: &Path) -> Result<(), OxenError> {
    backend::forget_prefix(repository_path);
    Ok(())
}

/// The staged entries one read saw, as each key and a hash of the value stored under it.
pub(crate) struct StagedSnapshot(HashMap<String, u128>);

#[derive(Clone)]
pub struct StagedDBManager {
    staged_db: Arc<dyn KvEngine>,
    repository: LocalRepository,
}

/// Returns a [`StagedDBManager`] to access the staged store for the given repository.
///
/// Every concurrent caller for the same repo receives the same shared handle
/// on the staged DB for as long as at least one `StagedDBManager` stays alive. You should
/// **drop the manager as soon as you are done with it** — the underlying store closes on
/// the last drop, so holding a manager keeps the store open (and its per-directory lock
/// held) longer than necessary.
///
/// **In async contexts**, ensure the manager is dropped before any `.await` points to avoid
/// holding the database handle across suspension points.
///
/// May briefly block on a concurrent close — see the module doc and [`open_staged_db`] for
/// the retry that covers it.
///
/// Easy ways to ensure the manager is dropped promptly:
///
/// **Call `drop()` explicitly** when you need the result in the same scope:
/// ```
/// use liboxen::core::staged::staged_db_manager::get_staged_db_manager;
/// use liboxen::{repositories, test};
///
/// test::run_empty_dir_test(|dir| {
///     let repo = repositories::init(dir)?;
///     let mgr = get_staged_db_manager(&repo)?;
///     let result = mgr.read_from_staged_db("hello.txt")?;
///     drop(mgr);
///     // ... continue working with result ...
///     assert!(result.is_none());
///     Ok(())
/// })?;
/// # Ok::<(), liboxen::error::OxenError>(())
/// ```
///
/// **Use a block scope** so the manager is dropped at the end of the block:
/// ```
/// use liboxen::core::staged::staged_db_manager::get_staged_db_manager;
/// use liboxen::{repositories, test};
///
/// test::run_empty_dir_test(|dir| {
///     let repo = repositories::init(dir)?;
///     let result = {
///         let mgr = get_staged_db_manager(&repo)?;
///         mgr.read_from_staged_db("hello.txt")?
///     }; // mgr is dropped here
///     // ... continue working with result ...
///     assert!(result.is_none());
///     Ok(())
/// })?;
/// # Ok::<(), liboxen::error::OxenError>(())
/// ```
pub fn get_staged_db_manager(repository: &LocalRepository) -> Result<StagedDBManager, OxenError> {
    let staged_db = staged_store(&repository.path, repository.kv_backend());
    // Opened here rather than on first use, so holding a manager holds the store open, which is
    // what lets a caller block a concurrent close for as long as it keeps one.
    staged_db.open()?;
    Ok(StagedDBManager {
        staged_db,
        repository: repository.clone(),
    })
}

/// The staged store for a repository. Opening is deferred to the first read or write, and every
/// concurrent caller for one directory shares a handle.
pub(crate) fn staged_store(repository_path: &Path, backend: KvBackend) -> Arc<dyn KvEngine> {
    staged_store_at(&staged_dir(repository_path), backend)
}

/// The staged store at `dir` on `backend`, for a migration naming both.
pub(crate) fn staged_store_at(dir: &Path, backend: KvBackend) -> Arc<dyn KvEngine> {
    create_kv_store::<StagedLmdb>(dir, backend)
}

/// Deletes the staged entry of each ancestor directory of `paths`, which are relative to the
/// repository, that has nothing staged under it.
pub(crate) fn delete_empty_staged_ancestors(
    txn: &mut dyn KvTxn,
    paths: &[PathBuf],
) -> Result<(), OxenError> {
    let dirs: BTreeSet<&Path> = paths
        .iter()
        .flat_map(|path| path.ancestors().skip(1))
        .collect();
    let mut unstaged_dirs = HashSet::new();
    // Paths under a directory sort right after it, and visiting in reverse empties children first
    for dir in dirs.into_iter().rev() {
        let key = dir.to_string_lossy();
        let mut is_staged = false;
        let mut has_staged_child = false;
        // Every key under `dir` begins with its key, as do siblings such as `dir.csv`
        txn.prefix_scan(key.as_bytes(), &mut |entry_key, _| {
            let key = str::from_utf8(entry_key).map_err(|err| KvError::Read(Box::new(err)))?;
            let path = Path::new(key);
            if path == dir {
                is_staged = true;
            } else if path.starts_with(dir) && !unstaged_dirs.contains(path) {
                has_staged_child = true;
                return Ok(ControlFlow::Break(()));
            }
            Ok(ControlFlow::Continue(()))
        })?;
        if is_staged && !has_staged_child {
            tracing::debug!(oxen.file_path = %dir.display(), "Unstaging an empty staged directory");
            unstaged_dirs.insert(dir);
        }
    }
    // The scans above borrow the transaction, so the deletions are applied once they are done.
    for dir in unstaged_dirs {
        txn.delete(dir.to_string_lossy().as_bytes())?;
    }
    Ok(())
}

/// Normalizes a path to use forward slashes for use as a DB key.
/// This ensures cross-platform consistency since DB keys should be platform-agnostic.
fn normalize_key(path: impl AsRef<Path>) -> String {
    path.as_ref().to_string_lossy().replace('\\', "/")
}

fn serialize_staged_node(node: &StagedMerkleTreeNode) -> Result<Vec<u8>, OxenError> {
    let mut buf = Vec::new();
    node.serialize(&mut Serializer::new(&mut buf))
        .map_err(|e| OxenError::basic_str(e.to_string()))?;
    Ok(buf)
}

/// The entry staged at `path` under `normalize_key`'s form, the key `StagedDBManager` writes. An
/// entry the CLI's `oxen add` or `oxen rm` wrote is found only through [`get_staged_value`].
pub(crate) fn read_from_db(
    db: &dyn KvRead,
    path: &Path,
) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
    let key = normalize_key(path);
    let Some(data) = db.get(key.as_bytes())? else {
        return Ok(None);
    };
    decode_staged_node(&key, &data).map(Some)
}

fn decode_staged_node(key: &str, data: &[u8]) -> Result<StagedMerkleTreeNode, OxenError> {
    rmp_serde::from_slice(data).map_err(|e| {
        log::error!("Failed to deserialize data for key {key}: {e}");
        OxenError::basic_str(format!("Failed to deserialize staged data: {e}"))
    })
}

/// The staged entries at and under `path`, which is relative to the repository.
pub(crate) fn staged_entries_under(
    path: &Path,
    staged_db: &dyn KvRead,
) -> Result<Vec<(PathBuf, StagedMerkleTreeNode)>, OxenError> {
    let key = path.to_string_lossy();
    let mut entries = Vec::new();
    let mut failed = None;
    // Every key under `path` begins with its key, as do siblings such as `path.csv`
    staged_db.prefix_scan(key.as_bytes(), &mut |entry_key, value| {
        let entry_key = str::from_utf8(entry_key).map_err(|err| KvError::Read(Box::new(err)))?;
        let entry_path = PathBuf::from(entry_key);
        if entry_path.starts_with(path) {
            match rmp_serde::from_slice(value) {
                Ok(node) => entries.push((entry_path, node)),
                // Decoding is the caller's concern, not the store's, so it ends the scan and is
                // reported once the borrow of `entries` is released.
                Err(err) => {
                    failed = Some(err);
                    return Ok(ControlFlow::Break(()));
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    })?;
    match failed {
        Some(err) => Err(err.into()),
        None => Ok(entries),
    }
}

/// Staged-db writes collected in memory and applied together by [`Self::write`], so a concurrent
/// reader sees all of them or none. A later write to a key replaces an earlier one. Keys and values
/// match the per-call methods of the same names on [`StagedDBManager`].
#[derive(Default)]
pub(crate) struct StagedWriteBatch {
    ops: BTreeMap<String, Option<StagedMerkleTreeNode>>,
}

impl StagedWriteBatch {
    pub(crate) fn upsert_file_node(
        &mut self,
        relative_path: impl AsRef<Path>,
        status: StagedEntryStatus,
        file_node: &FileNode,
    ) {
        self.upsert_staged_node(
            relative_path,
            StagedMerkleTreeNode {
                status,
                node: MerkleTreeNode::from_file(file_node.clone()),
            },
        );
    }

    pub(crate) fn upsert_staged_node(
        &mut self,
        path: impl AsRef<Path>,
        staged_node: StagedMerkleTreeNode,
    ) {
        self.ops.insert(normalize_key(path), Some(staged_node));
    }

    pub(crate) fn delete_entry(&mut self, path: impl AsRef<Path>) {
        self.ops.insert(normalize_key(path), None);
    }

    pub(crate) fn add_directory(&mut self, directory_path: &Path) {
        self.upsert_staged_node(
            directory_path,
            StagedMerkleTreeNode {
                status: StagedEntryStatus::Added,
                node: MerkleTreeNode::default_dir_from_path(directory_path),
            },
        );
    }

    pub(crate) fn add_parent_directories(&mut self, path: &Path) {
        for dir in path.ancestors().skip(1) {
            self.add_directory(dir);
        }
    }

    /// The staged entries at and under `path`, as they will read once this batch is written.
    pub(crate) fn entries_under(
        &self,
        db: &dyn KvRead,
        path: &Path,
    ) -> Result<Vec<(PathBuf, StagedMerkleTreeNode)>, OxenError> {
        let mut entries: BTreeMap<PathBuf, StagedMerkleTreeNode> =
            staged_entries_under(path, db)?.into_iter().collect();
        for (key, value) in &self.ops {
            let entry_path = PathBuf::from(key);
            if !entry_path.starts_with(path) {
                continue;
            }
            match value {
                Some(entry) => {
                    entries.insert(entry_path, entry.clone());
                }
                None => {
                    entries.remove(&entry_path);
                }
            }
        }
        Ok(entries.into_iter().collect())
    }

    /// Apply every write in this batch, inside the transaction
    /// [`StagedDBManager::with_write`] runs the caller's body in.
    pub(crate) fn write(self, txn: &mut dyn KvTxn) -> Result<(), OxenError> {
        for (key, value) in self.ops {
            match value {
                Some(node) => txn.put(key.as_bytes(), &serialize_staged_node(&node)?)?,
                None => txn.delete(key.as_bytes())?,
            }
        }
        Ok(())
    }
}

/// The value staged at `path`, or `None` when nothing is. The CLI's `oxen add` and `oxen rm` key
/// an entry by the platform's path string and `StagedDBManager` by `normalize_key`'s form, which
/// differ on Windows below the repository root, so an entry under either key is found.
pub(crate) fn get_staged_value(db: &dyn KvRead, path: &Path) -> Result<Option<Bytes>, OxenError> {
    let platform_key = path.to_string_lossy();
    if let Some(value) = db.get(platform_key.as_bytes())? {
        return Ok(Some(value));
    }
    // The two forms differ only where the platform's form has a backslash
    if !platform_key.contains('\\') {
        return Ok(None);
    }
    Ok(db.get(normalize_key(path).as_bytes())?)
}

impl StagedDBManager {
    /// Run a read-plan-write sequence that other writers must not interleave with, committing
    /// every write in `body` together or, when it fails, none of them.
    ///
    /// Read inside `body` with [`staged_entries_under`] and [`read_from_db`], passing the
    /// transaction, and write through it or with [`StagedWriteBatch::write`]. `body` must not call
    /// another method of this manager, which would wait on the transaction it is already inside.
    pub(crate) fn with_write<R, E>(
        &self,
        body: impl FnOnce(&mut dyn KvTxn) -> Result<R, E>,
    ) -> Result<R, E>
    where
        E: From<KvError>,
    {
        self.staged_db.with_txn(body)
    }

    /// Upsert a file node to the staged db
    pub fn upsert_file_node(
        &self,
        relative_path: impl AsRef<Path>,
        status: StagedEntryStatus,
        file_node: &FileNode,
    ) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
        let staged_file_node = StagedMerkleTreeNode {
            status,
            node: MerkleTreeNode::from_file(file_node.clone()),
        };
        self.upsert_staged_node(relative_path, &staged_file_node)?;

        Ok(Some(staged_file_node))
    }

    /// Upsert a staged node to the staged db
    pub fn upsert_staged_node(
        &self,
        path: impl AsRef<Path>,
        staged_node: &StagedMerkleTreeNode,
    ) -> Result<(), OxenError> {
        let key = normalize_key(&path);
        self.staged_db
            .put(key.as_bytes(), &serialize_staged_node(staged_node)?)?;
        Ok(())
    }

    /// Atomically read, transform, and write the staged node at `path` under a
    /// single write lock, so a concurrent writer cannot slip in between the
    /// read and the write and have its update silently overwritten. The
    /// closure receives the current staged node, if any, and returns the node
    /// to store. Returns the stored node.
    ///
    /// This applies no staging policy. Callers acting on a user edit want
    /// [`Self::edit_staged_node`] instead.
    fn modify_staged_node<F>(
        &self,
        path: &Path,
        modify: F,
    ) -> Result<StagedMerkleTreeNode, OxenError>
    where
        F: FnOnce(Option<StagedMerkleTreeNode>) -> Result<StagedMerkleTreeNode, OxenError>,
    {
        let key = normalize_key(path);
        self.with_write(|txn| {
            let current = txn
                .get(key.as_bytes())?
                .map(|data| rmp_serde::from_slice(&data))
                .transpose()
                .map_err(|e| {
                    OxenError::basic_str(format!("Failed to deserialize staged data: {e}"))
                })?;
            let updated = modify(current)?;
            txn.put(key.as_bytes(), &serialize_staged_node(&updated)?)?;
            Ok(updated)
        })
    }

    /// Apply a user edit to the staged node at `path`, atomically as
    /// [`Self::modify_staged_node`] does, under two staging rules:
    ///
    /// - A path staged for removal is refused with [`OxenError::PathStagedForRemoval`]. Removal is
    ///   terminal until the path is unstaged, so an edit must not silently undo it.
    /// - The status already staged at `path` is preserved by the caller's closure; when nothing was
    ///   staged there yet, `Added` markers are staged for the parent directories. A path that was
    ///   already staged keeps whatever markers it has.
    pub fn edit_staged_node<F>(
        &self,
        path: &Path,
        modify: F,
    ) -> Result<StagedMerkleTreeNode, OxenError>
    where
        F: FnOnce(Option<StagedMerkleTreeNode>) -> Result<StagedMerkleTreeNode, OxenError>,
    {
        let mut was_staged = false;
        let updated = self.modify_staged_node(path, |staged| {
            if let Some(staged) = &staged
                && staged.status == StagedEntryStatus::Removed
            {
                return Err(OxenError::PathStagedForRemoval(path.into()));
            }
            was_staged = staged.is_some();
            modify(staged)
        })?;
        if !was_staged {
            self.add_parent_directories(path, &Arc::new(Mutex::new(HashSet::new())))?;
        }
        Ok(updated)
    }

    /// upsert multiple staged nodes to the staged db
    pub fn upsert_staged_nodes(
        &self,
        staged_nodes: &HashMap<PathBuf, StagedMerkleTreeNode>,
    ) -> Result<(), OxenError> {
        // Write-only, so it needs no read overlay: the whole map lands in one atomic batch.
        self.staged_db.with_batch(|batch| {
            for (path, staged_node) in staged_nodes.iter() {
                batch.put(
                    normalize_key(path).as_bytes(),
                    &serialize_staged_node(staged_node)?,
                );
            }
            Ok::<_, OxenError>(())
        })
    }

    /// Delete an entry from the staged db
    pub fn delete_entry(&self, path: impl AsRef<Path>) -> Result<(), OxenError> {
        self.staged_db.delete(normalize_key(&path).as_bytes())?;
        Ok(())
    }

    /// Delete the entry staged at `path`, relative to the repository, and the entry of each
    /// ancestor directory that then has nothing staged under it.
    pub(crate) fn delete_entry_and_empty_ancestors(&self, path: &Path) -> Result<(), OxenError> {
        self.with_write(|txn| {
            txn.delete(normalize_key(path).as_bytes())?;
            delete_empty_staged_ancestors(txn, &[path.to_path_buf()])
        })
    }

    /// Delete each entry in `snapshot` whose staged value is still the one the snapshot read,
    /// keeping any entry staged or restaged since then along with the directory entries above it.
    /// A concurrent reader sees either all of the deletions or none of them.
    pub(crate) fn remove_unchanged(&self, snapshot: &StagedSnapshot) -> Result<(), OxenError> {
        self.with_write(|txn| {
            let mut unchanged = Vec::new();
            let mut kept_ancestors = HashSet::new();
            txn.scan(&mut |key, value| {
                let key = str::from_utf8(key).map_err(|err| KvError::Read(Box::new(err)))?;
                if snapshot.0.get(key) == Some(&util::hasher::hash_buffer_128bit(value)) {
                    unchanged.push(key.to_string());
                } else {
                    kept_ancestors
                        .extend(Path::new(key).ancestors().skip(1).map(Path::to_path_buf));
                }
                Ok(ControlFlow::Continue(()))
            })?;
            // The scan borrows the transaction, so the deletions follow it.
            for key in unchanged {
                if !kept_ancestors.contains(Path::new(&key)) {
                    txn.delete(key.as_bytes())?;
                }
            }
            Ok::<_, OxenError>(())
        })
    }

    /// Stage `file_node` at `relative_path`, together with an `Added` marker for each of its
    /// ancestor directories that nothing has staged yet, in one atomic write.
    ///
    /// One write rather than one per entry: a commit is a durable write on every engine, so
    /// staging a file five directories deep one entry at a time costs six of them.
    pub fn upsert_file_node_with_parents(
        &self,
        relative_path: &Path,
        status: StagedEntryStatus,
        file_node: &FileNode,
        seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
    ) -> Result<StagedMerkleTreeNode, OxenError> {
        let staged_file_node = StagedMerkleTreeNode {
            status,
            node: MerkleTreeNode::from_file(file_node.clone()),
        };

        // Claimed before the write, as `add_directory` claims the one it writes, so a concurrent
        // staging of a sibling file does not write the same markers again.
        let dirs: Vec<PathBuf> = {
            let mut seen_dirs = seen_dirs.lock();
            relative_path
                .ancestors()
                .skip(1)
                .filter(|dir| seen_dirs.insert(dir.to_path_buf()))
                .map(Path::to_path_buf)
                .collect()
        };

        self.staged_db.with_batch(|batch| {
            batch.put(
                normalize_key(relative_path).as_bytes(),
                &serialize_staged_node(&staged_file_node)?,
            );
            for dir in &dirs {
                let dir_entry = StagedMerkleTreeNode {
                    status: StagedEntryStatus::Added,
                    node: MerkleTreeNode::default_dir_from_path(dir),
                };
                // Keyed by the platform's path string, as the directory walk's other writers key it.
                batch.put(
                    dir.to_string_lossy().as_bytes(),
                    &serialize_staged_node(&dir_entry)?,
                );
            }
            Ok::<_, OxenError>(())
        })?;

        Ok(staged_file_node)
    }

    /// Write a directory node to the staged db
    pub fn add_directory(
        &self,
        directory_path: impl AsRef<Path>,
        seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
    ) -> Result<(), OxenError> {
        let directory_path = directory_path.as_ref();
        {
            let mut seen_dirs = seen_dirs.lock();
            if !seen_dirs.insert(directory_path.to_path_buf()) {
                return Ok(());
            }
        }

        let dir_entry = StagedMerkleTreeNode {
            status: StagedEntryStatus::Added,
            node: MerkleTreeNode::default_dir_from_path(directory_path),
        };

        // Keyed by the platform's path string, as the directory walk's other writers key it.
        self.staged_db.put(
            directory_path.to_string_lossy().as_bytes(),
            &serialize_staged_node(&dir_entry)?,
        )?;

        Ok(())
    }

    /// Stage `Added` directory markers for every ancestor of `path` up to the
    /// repository root.
    pub fn add_parent_directories(
        &self,
        path: &Path,
        seen_dirs: &Arc<Mutex<HashSet<PathBuf>>>,
    ) -> Result<(), OxenError> {
        for dir in path.ancestors().skip(1) {
            self.add_directory(dir, seen_dirs)?;
        }
        Ok(())
    }

    /// True if the paths exists in the staged db. False means it does not exist.
    pub fn exists(&self, path: impl AsRef<Path>) -> Result<bool, OxenError> {
        Ok(self.staged_db.contains(normalize_key(&path).as_bytes())?)
    }

    /// Read a file node from the staged db
    pub fn read_from_staged_db(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
        read_from_db(self.staged_db.as_ref(), path.as_ref())
    }

    /// Every staged entry at or below `path`, with its path.
    #[cfg(test)]
    pub(crate) fn read_entries_under(
        &self,
        path: &Path,
    ) -> Result<Vec<(PathBuf, StagedMerkleTreeNode)>, OxenError> {
        staged_entries_under(path, self.staged_db.as_ref())
    }

    /// The entry staged at `path`, wherever the writer keyed it (see `get_staged_value`), where
    /// `read_from_staged_db` finds only the entries this manager wrote.
    pub(crate) fn read_staged_entry(
        &self,
        path: &Path,
    ) -> Result<Option<StagedMerkleTreeNode>, OxenError> {
        let Some(value) = get_staged_value(self.staged_db.as_ref(), path)? else {
            return Ok(None);
        };
        decode_staged_node(&path.to_string_lossy(), &value).map(Some)
    }

    /// Read all entries below a path from the staged db
    pub fn read_staged_entries_below_path(
        &self,
        start_path: impl AsRef<Path>,
        read_progress: &ProgressBar,
    ) -> Result<(HashMap<PathBuf, Vec<StagedMerkleTreeNode>>, usize), OxenError> {
        self.read_entries_below_path(start_path.as_ref(), read_progress, |_, _| {})
    }

    /// Read every staged entry, with a [`StagedSnapshot`] taken in the same read. Passing it to
    /// [`Self::remove_unchanged`] once the entries are committed removes exactly what was read,
    /// including undecodable entries that could never be committed.
    pub(crate) fn read_staged_entries_for_commit(
        &self,
        read_progress: &ProgressBar,
    ) -> Result<(HashMap<PathBuf, Vec<StagedMerkleTreeNode>>, StagedSnapshot), OxenError> {
        let mut snapshot = HashMap::new();
        let (dir_entries, _) =
            self.read_entries_below_path(Path::new(""), read_progress, |key, value| {
                snapshot.insert(key.to_string(), util::hasher::hash_buffer_128bit(value));
            })?;
        Ok((dir_entries, StagedSnapshot(snapshot)))
    }

    /// Read all entries below a path, calling `on_read` with each one's key and stored value.
    fn read_entries_below_path(
        &self,
        start_path: &Path,
        read_progress: &ProgressBar,
        mut on_read: impl FnMut(&str, &[u8]),
    ) -> Result<(HashMap<PathBuf, Vec<StagedMerkleTreeNode>>, usize), OxenError> {
        let start_path = util::fs::path_relative_to_dir(start_path, &self.repository.path)?;
        let mut total_entries = 0;
        let mut dir_entries: HashMap<PathBuf, Vec<StagedMerkleTreeNode>> = HashMap::new();
        // key = file path, value = EntryMetaData
        self.staged_db.scan(&mut |key, value| {
            let key = str::from_utf8(key).map_err(|err| KvError::Read(Box::new(err)))?;
            let path = Path::new(key);
            if !path.starts_with(&start_path) {
                return Ok(ControlFlow::Continue(()));
            }
            on_read(key, value);

            // Older versions may have a corrupted StagedMerkleTreeNode that was staged
            // Ignore these when reading the staged db
            let entry: Result<StagedMerkleTreeNode, rmp_serde::decode::Error> =
                rmp_serde::from_slice(value);
            let Ok(entry) = entry else {
                log::error!("read_staged_entries error decoding {key} path: {path:?}");
                return Ok(ControlFlow::Continue(()));
            };
            log::debug!("read_staged_entries key {key} entry: {entry} path: {path:?}");

            if let EMerkleTreeNode::Directory(_) = &entry.node.node {
                // add the dir as a key in dir_entries
                log::debug!("read_staged_entries adding dir {path:?}");
                dir_entries.entry(path.to_path_buf()).or_default();
            }

            // add the file or dir as an entry under its parent dir
            if let Some(parent) = path.parent() {
                log::debug!("read_staged_entries adding file {path:?} to parent {parent:?}");
                dir_entries
                    .entry(parent.to_path_buf())
                    .or_default()
                    .push(entry);
            }

            total_entries += 1;
            read_progress.set_message(format!("Found {total_entries} entries"));
            Ok(ControlFlow::Continue(()))
        })?;

        log::debug!(
            "read_staged_entries dir_entries.len(): {:?}",
            dir_entries.len()
        );
        if log::max_level() == log::Level::Debug {
            for (dir, entries) in dir_entries.iter() {
                log::debug!("commit dir_entries dir {dir:?}");
                for entry in entries.iter() {
                    log::debug!("\tcommit dir_entries entry {entry}");
                }
            }
        }

        Ok((dir_entries, total_entries))
    }

    /// Remove staged entries and parent dir from staged db
    pub fn remove_staged_recursively(
        &self,
        repo: &LocalRepository,
        paths: &HashSet<PathBuf>,
    ) -> Result<(), OxenError> {
        remove_staged_recursively(self.staged_db.as_ref(), repo, paths)
    }
}

/// Unstages every entry at or below each of `paths`, which are relative to the repository, and
/// then each ancestor directory the removals leave with nothing staged under it. A concurrent
/// reader sees all of the changes or none.
pub(crate) fn remove_staged_recursively(
    store: &dyn KvEngine,
    repo: &LocalRepository,
    paths: &HashSet<PathBuf>,
) -> Result<(), OxenError> {
    store.with_txn(|txn| {
        let mut staged: Vec<PathBuf> = Vec::new();
        txn.scan(&mut |key, _| {
            let key = str::from_utf8(key).map_err(|err| KvError::Read(Box::new(err)))?;
            log::debug!("considering key: {key:?}");
            staged.push(PathBuf::from(key));
            Ok(ControlFlow::Continue(()))
        })?;

        // Check whether each staged path falls under one being removed, deleting it and then any
        // ancestor the deletion left empty. The scan above borrows the transaction, so the
        // deletions follow it.
        for db_path in staged {
            for path in paths {
                let path = util::fs::path_relative_to_dir(path, &repo.path)?;
                log::debug!("considering rm db_path: {db_path:?} for path: {path:?}");
                if db_path.starts_with(&path) && path != Path::new("") {
                    let mut parent = db_path.parent().unwrap_or(Path::new(""));
                    txn.delete(normalize_key(&db_path).as_bytes())?;
                    while parent != Path::new("") {
                        log::debug!("maybe cleaning up empty dir: {parent:?}");
                        cleanup_empty_dir(txn, parent)?;
                        parent = parent.parent().unwrap_or(Path::new(""));
                        if parent == Path::new("") {
                            cleanup_empty_dir(txn, parent)?;
                        }
                    }
                }
            }
        }
        Ok::<_, OxenError>(())
    })
}

/// Removes `path`'s staged entry when nothing is staged under it.
fn cleanup_empty_dir(txn: &mut dyn KvTxn, path: &Path) -> Result<(), OxenError> {
    let mut total = 0;
    txn.scan(&mut |key, _| {
        let key = str::from_utf8(key).map_err(|err| KvError::Read(Box::new(err)))?;
        log::debug!("considering key: {key:?}");
        let db_path = Path::new(key);
        if db_path.starts_with(path) && path != db_path {
            total += 1;
        }
        Ok(ControlFlow::Continue(()))
    })?;
    log::debug!("total sub paths for dir {path:?}: {total}");
    if total == 0 {
        log::debug!("removing empty dir: {path:?}");
        txn.delete(normalize_key(path).as_bytes())?;
    }
    Ok(())
}

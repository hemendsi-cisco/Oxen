//! The merge-conflict store at `.oxen/merge`: a conflicting path mapped to its conflict record.
//!
//! One store serves both conflict shapes. The record is JSON, and which type it deserializes to
//! is the caller's choice, so the store itself stays a path-to-record map and the two conflict
//! models need no duplicate store between them.

use crate::core::db::kv::KvBackend;
use std::ops::ControlFlow;
use std::path::Path;
use std::path::PathBuf;
use std::str;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use bytesize::ByteSize;

use crate::constants::MERGE_DIR;
use crate::core::db::kv::{KvEngine, KvEngineExt, LmdbConfig, create_kv_store};
use crate::error::OxenError;
use crate::model::LocalRepository;
use crate::util;

/// The key a conflicting path is stored under.
///
/// Paths are keyed by their UTF-8 bytes, which is the encoding already on disk, so a path this
/// cannot encode is reported rather than guessed at.
fn conflict_key(path: &Path) -> Result<&[u8], OxenError> {
    path.to_str().map(str::as_bytes).ok_or_else(|| {
        OxenError::basic_str(format!(
            "Merge conflict path is not valid UTF-8, so it cannot be recorded: {path:?}"
        ))
    })
}

/// What LMDB fixes when it opens the merge-conflict store. One entry per conflicting path, so
/// the map is bounded by the files one merge can conflict on.
struct ConflictsLmdb;

impl LmdbConfig for ConflictsLmdb {
    const MAP_SIZE: ByteSize = ByteSize::gib(4);
    const DB_NAME: &'static str = "conflicts";
}

/// The directory holding the merge conflicts of the repository rooted at `repo_path`.
pub(crate) fn conflicts_dir(repo_path: &Path) -> PathBuf {
    util::fs::oxen_hidden_dir(repo_path).join(MERGE_DIR)
}

/// The merge-conflict store at `dir` on `backend`, for a migration naming both.
pub(crate) fn conflicts_store(dir: &Path, backend: KvBackend) -> Arc<dyn KvEngine> {
    create_kv_store::<ConflictsLmdb>(dir, backend)
}

pub(crate) struct MergeConflictStore {
    conflicts: Arc<dyn KvEngine>,
}

impl MergeConflictStore {
    /// The merge-conflict store for `repo`. Opens nothing until the first operation.
    pub(crate) fn new(repo: &LocalRepository) -> Self {
        Self {
            conflicts: conflicts_store(&conflicts_dir(&repo.path), repo.kv_backend()),
        }
    }

    /// The conflict recorded for `path`, if any.
    pub(crate) fn get<C: DeserializeOwned>(&self, path: &Path) -> Result<Option<C>, OxenError> {
        let Some(value) = self.conflicts.get(conflict_key(path)?)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_slice(&value)?))
    }

    /// Whether `path` is recorded as conflicting.
    pub(crate) fn has_file(&self, path: &Path) -> Result<bool, OxenError> {
        Ok(self.conflicts.contains(conflict_key(path)?)?)
    }

    /// Whether any conflict is recorded, reading only the first entry.
    pub(crate) fn has_conflicts(&self) -> Result<bool, OxenError> {
        let mut any = false;
        self.conflicts.scan(&mut |_, _| {
            any = true;
            Ok(ControlFlow::Break(()))
        })?;
        Ok(any)
    }

    /// Every recorded conflict.
    pub(crate) fn list<C: DeserializeOwned>(&self) -> Result<Vec<C>, OxenError> {
        let mut conflicts = Vec::new();
        let mut decoded = Ok(());
        self.conflicts.scan(&mut |_, value| {
            match serde_json::from_slice(value) {
                Ok(conflict) => {
                    conflicts.push(conflict);
                    Ok(ControlFlow::Continue(()))
                }
                // This store wrote the value, so a value it cannot read back is corruption.
                Err(err) => {
                    decoded = Err(OxenError::from(err));
                    Ok(ControlFlow::Break(()))
                }
            }
        })?;
        decoded?;
        Ok(conflicts)
    }

    /// Records every conflict in one commit, so a reader never sees a partial set.
    pub(crate) fn put_all<C: Serialize>(&self, conflicts: &[(&Path, &C)]) -> Result<(), OxenError> {
        // Serialized before the batch opens so a value that cannot be encoded fails without
        // having written any of the others.
        let mut entries = Vec::with_capacity(conflicts.len());
        for (path, conflict) in conflicts {
            entries.push((conflict_key(path)?, serde_json::to_vec(conflict)?));
        }
        self.conflicts.with_batch(|batch| {
            for (key, value) in &entries {
                batch.put(key, value);
            }
            Ok::<_, OxenError>(())
        })
    }

    /// Clears `path`'s conflict. Clearing a path with no conflict succeeds.
    pub(crate) fn remove(&self, path: &Path) -> Result<(), OxenError> {
        Ok(self.conflicts.delete(conflict_key(path)?)?)
    }
}

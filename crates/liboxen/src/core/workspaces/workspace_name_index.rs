use crate::core::db::kv::KvBackend;
use std::path::{Path, PathBuf};
use std::str::{self, Utf8Error};
use std::sync::Arc;

use crate::constants::{OXEN_HIDDEN_DIR, WORKSPACE_NAME_INDEX_DIR, WORKSPACES_DIR};
use bytesize::ByteSize;

use crate::core::db::kv::{KvEngine, KvEngineExt, KvError, LmdbConfig, backend, create_kv_store};
use crate::error::OxenError;
use crate::model::workspace::WorkspaceConfig;
use crate::model::{LocalRepository, Workspace};
use crate::util;

#[derive(Debug, thiserror::Error)]
pub enum WsError {
    /// A failure from the key-value engine backing the index.
    #[error(transparent)]
    Kv(#[from] KvError),

    #[error("Key {0} mapped to non-UTF-8 value. Error: {1}")]
    NonUtf8Key(String, Utf8Error),

    #[error("Error listing workspace directories: {0}")]
    ListWsErr(Box<OxenError>),
}

pub fn index_dir(repo: &LocalRepository) -> PathBuf {
    repo.path
        .join(OXEN_HIDDEN_DIR)
        .join(WORKSPACES_DIR)
        .join(WORKSPACE_NAME_INDEX_DIR)
}

/// What LMDB fixes when it opens the workspace name index. One entry per named workspace, so
/// the map is sized for an index.
struct WorkspaceNamesLmdb;

impl LmdbConfig for WorkspaceNamesLmdb {
    const MAP_SIZE: ByteSize = ByteSize::gib(1);
    const DB_NAME: &'static str = "workspace_names";
}

/// The workspace name index for `repo`. Opens nothing until the first read or write.
fn name_index_store(repo: &LocalRepository) -> Arc<dyn KvEngine> {
    name_index_store_at(&index_dir(repo), repo.kv_backend())
}

/// The directory holding the workspace name index of the repository rooted at `repo_path`.
pub(crate) fn index_dir_at(repo_path: &Path) -> PathBuf {
    repo_path
        .join(OXEN_HIDDEN_DIR)
        .join(WORKSPACES_DIR)
        .join(WORKSPACE_NAME_INDEX_DIR)
}

/// The workspace name index at `dir` on `backend`, for a migration naming both.
pub(crate) fn name_index_store_at(dir: &Path, backend: KvBackend) -> Arc<dyn KvEngine> {
    create_kv_store::<WorkspaceNamesLmdb>(dir, backend)
}

/// Check if the workspace name index exists for this repo.
pub fn index_exists(repo: &LocalRepository) -> bool {
    name_index_store(repo).exists()
}

/// Drops this repository's registry entry and its warm handle. A handle a caller still holds
/// stays open and closes on its last drop.
///
/// Call this after removing the index directory as well as before, since a handle opened while
/// the removal ran answers [`get_index`] for a directory that no longer exists.
pub fn remove_from_cache(repo: &LocalRepository) {
    backend::forget(&index_dir(repo));
}

/// Drops the registry entries and warm handles under `repository_path`, with the same effect on
/// open handles as [`remove_from_cache`].
pub fn remove_from_cache_with_children(repository_path: &Path) {
    backend::forget_prefix(repository_path);
}

pub struct WorkspaceNameIndex {
    index: Arc<dyn KvEngine>,
}

/// Returns a [`WorkspaceNameIndex`] handle for the given repository.
///
/// Every concurrent caller for one repository shares one underlying store handle, which is what
/// makes [`WorkspaceNameIndex::put_if_absent`] free of races. A caller whose repository is
/// mid-open waits for that open, and callers for other repositories do not.
pub fn get_index(repo: &LocalRepository) -> Result<WorkspaceNameIndex, WsError> {
    Ok(WorkspaceNameIndex {
        index: name_index_store(repo),
    })
}

impl WorkspaceNameIndex {
    /// Get workspace ID by name. O(1).
    pub fn get_id_by_name(&self, name: &str) -> Result<Option<String>, WsError> {
        match self.index.get(name.as_bytes())? {
            Some(value) => Ok(Some(
                str::from_utf8(&value)
                    .map_err(|e| WsError::NonUtf8Key(name.to_string(), e))?
                    .to_string(),
            )),
            None => Ok(None),
        }
    }

    /// Check if a name exists in the index. O(1).
    pub fn has_name(&self, name: &str) -> Result<bool, OxenError> {
        Ok(self.index.contains(name.as_bytes())?)
    }

    /// Insert a name -> workspace_id mapping.
    pub fn put(&self, name: &str, workspace_id: &str) -> Result<(), WsError> {
        self.index
            .put(name.as_bytes(), workspace_id.as_bytes())
            .map_err(WsError::from)
    }

    /// Insert the (name, workspace_id) mapping if `name` is not already present.
    /// Returns `Ok(None)` on success, or `Ok(Some(existing_id))` if `name` was
    /// already taken. The get-then-put runs in a single transaction so two
    /// concurrent callers cannot both observe an absent name and both insert.
    pub fn put_if_absent(&self, name: &str, workspace_id: &str) -> Result<Option<String>, WsError> {
        self.index.with_txn(|txn| {
            if let Some(existing) = txn.get(name.as_bytes())? {
                let existing_id = str::from_utf8(&existing)
                    .map_err(|e| WsError::NonUtf8Key(name.to_string(), e))?
                    .to_string();
                return Ok(Some(existing_id));
            }
            txn.put(name.as_bytes(), workspace_id.as_bytes())?;
            Ok(None)
        })
    }

    /// Remove a name from the index.
    pub fn delete(&self, name: &str) -> Result<(), WsError> {
        self.index.delete(name.as_bytes()).map_err(WsError::from)
    }

    /// Remove all entries from the index.
    pub fn clear(&self) -> Result<(), WsError> {
        self.index
            .with_txn(|txn| txn.clear().map_err(WsError::from))
    }

    /// List all (name, workspace_id) entries for debugging/testing.
    #[cfg(test)]
    pub fn list(&self) -> Result<Vec<(String, String)>, WsError> {
        use std::ops::ControlFlow;

        let mut results = Vec::new();
        self.index.scan(&mut |key, value| {
            match (str::from_utf8(key), str::from_utf8(value)) {
                (Ok(name), Ok(id)) => results.push((name.to_string(), id.to_string())),
                _ => log::error!(
                    "Could not decode workspace name index entry into valid UTF-8 strings."
                ),
            }
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(results)
    }

    /// Rebuild the index from existing workspace configs on disk.
    /// Clears all existing entries first, then scans `.oxen/workspaces/` directories.
    pub fn rebuild_from_disk(&self, repo: &LocalRepository) -> Result<(), WsError> {
        let workspaces_dir = repo.path.join(OXEN_HIDDEN_DIR).join(WORKSPACES_DIR);
        let workspace_dirs = if workspaces_dir.exists() {
            util::fs::list_dirs_in_dir(&workspaces_dir)
                .map_err(|e| WsError::ListWsErr(Box::new(e)))?
        } else {
            Vec::new()
        };

        // Read every config before touching the index, so the transaction below spans only the
        // writes rather than a directory walk and a file read per workspace.
        let mut named = Vec::new();
        for workspace_dir in workspace_dirs {
            let Some(config_path) = Workspace::existing_config_path_from_dir(&workspace_dir) else {
                continue;
            };

            let config_contents = match util::fs::read_from_path(&config_path) {
                Ok(contents) => contents,
                Err(e) => {
                    log::warn!(
                        "[Skip workspace in index] Could not read workspace config at {config_path:?}: {e}"
                    );
                    continue;
                }
            };

            let config: WorkspaceConfig = match toml::from_str(&config_contents) {
                Ok(config) => config,
                Err(e) => {
                    log::warn!(
                        "[Skip workspace in index] Could not parse workspace config at {config_path:?}: {e}"
                    );
                    continue;
                }
            };

            if let (Some(name), Some(id)) = (config.workspace_name, config.workspace_id) {
                named.push((name, id));
            }
        }

        // Clear and refill in one commit so a concurrent reader never sees the index in a
        // half-rebuilt state.
        self.index.with_txn(|txn| {
            txn.clear()?;
            for (name, id) in &named {
                txn.put(name.as_bytes(), id.as_bytes())?;
            }
            Ok::<_, WsError>(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::OxenError;
    use crate::repositories;
    use crate::tasks;
    use crate::test;

    #[tokio::test]
    async fn test_workspace_name_index_put_and_get() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = get_index(&repo)?;
            idx.put("my-workspace", "abc-123")?;
            let result = idx.get_id_by_name("my-workspace")?;
            assert_eq!(result, Some("abc-123".to_string()));

            let missing = idx.get_id_by_name("nonexistent")?;
            assert_eq!(missing, None);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_workspace_name_index_has_name() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = get_index(&repo)?;
            idx.put("exists", "id-1")?;
            assert!(idx.has_name("exists")?);
            assert!(!idx.has_name("does-not-exist")?);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_workspace_name_index_delete() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = get_index(&repo)?;
            idx.put("to-delete", "id-1")?;
            assert!(idx.has_name("to-delete")?);

            idx.delete("to-delete")?;
            assert!(!idx.has_name("to-delete")?);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_workspace_name_index_clear() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = get_index(&repo)?;
            idx.put("ws-1", "id-1")?;
            idx.put("ws-2", "id-2")?;
            assert_eq!(idx.list()?.len(), 2);

            idx.clear()?;
            assert_eq!(idx.list()?.len(), 0);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_workspace_name_index_list() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = get_index(&repo)?;
            idx.put("alpha", "id-a")?;
            idx.put("beta", "id-b")?;

            let entries = idx.list()?;
            assert_eq!(entries.len(), 2);
            assert!(entries.contains(&("alpha".to_string(), "id-a".to_string())));
            assert!(entries.contains(&("beta".to_string(), "id-b".to_string())));
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_put_if_absent_inserts_on_first_call() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = get_index(&repo)?;
            let result = idx.put_if_absent("alpha", "id-a")?;
            assert_eq!(result, None);
            assert_eq!(idx.get_id_by_name("alpha")?, Some("id-a".to_string()));
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_put_if_absent_returns_existing_on_collision() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = get_index(&repo)?;
            assert_eq!(idx.put_if_absent("alpha", "id-a")?, None);

            // Second insert for the same name must report the existing id and
            // must NOT overwrite the stored value.
            let result = idx.put_if_absent("alpha", "id-b")?;
            assert_eq!(result, Some("id-a".to_string()));
            assert_eq!(idx.get_id_by_name("alpha")?, Some("id-a".to_string()));
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_concurrent_put_if_absent_exactly_one_winner() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            let idx = std::sync::Arc::new(get_index(&repo)?);

            let mut handles = Vec::new();
            for i in 0..10 {
                let idx = idx.clone();
                let id = format!("id-{i}");
                handles.push(tasks::spawn_blocking(move || {
                    idx.put_if_absent("shared-name", &id)
                        .map(|existing| (id, existing))
                }));
            }

            let mut winner_count = 0;
            let mut winner_id = None;
            for handle in handles {
                let (id, existing) = handle.await.expect("task panic")?;
                if existing.is_none() {
                    winner_count += 1;
                    winner_id = Some(id);
                }
            }

            assert_eq!(winner_count, 1, "exactly one put_if_absent caller wins");
            let stored = idx.get_id_by_name("shared-name")?;
            assert_eq!(stored, winner_id, "the winner's id is the one persisted");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_workspace_name_index_rebuild_from_disk() -> Result<(), OxenError> {
        test::run_empty_local_repo_test_async(|repo| async move {
            // Create a file and commit so we have a valid commit to use
            let test_file = repo.path.join("test.txt");
            util::fs::write_to_path(&test_file, "hello")?;
            repositories::add(&repo, &test_file).await?;
            let commit = repositories::commit(&repo, "init")?;

            // Create some workspaces (one named, one unnamed)
            repositories::workspaces::create_with_name(
                &repo,
                &commit,
                "ws-id-1",
                Some("named-ws".to_string()),
                true,
            )
            .await?;
            repositories::workspaces::create(&repo, &commit, "ws-id-2", true)?;

            // Now rebuild the index from disk in a fresh index
            let idx = get_index(&repo)?;
            idx.rebuild_from_disk(&repo)?;

            // Only the named workspace should be in the index
            let entries = idx.list()?;
            assert_eq!(entries.len(), 1);
            assert_eq!(idx.get_id_by_name("named-ws")?, Some("ws-id-1".to_string()));
            assert_eq!(idx.get_id_by_name("ws-id-2")?, None);
            Ok(())
        })
        .await
    }
}

//! # oxen init
//!
//! Initialize a local oxen repository
//!

use std::path::Path;

use crate::core;
use crate::core::db::RepoBackends;
use crate::error::OxenError;
use crate::model::LocalRepository;
use crate::storage::StorageConfig;

/// # Initialize an Empty Oxen Repository
/// ```
/// use liboxen::repositories;
/// use liboxen::test;
///
/// test::run_empty_dir_test(|dir| {
///     let repo = repositories::init(dir)?;
///     assert!(repo.path.join(".oxen").exists());
///     Ok(())
/// })?;
/// # Ok::<(), liboxen::error::OxenError>(())
/// ```
pub fn init(path: impl AsRef<Path>) -> Result<LocalRepository, OxenError> {
    init_with_version(path)
}

/// Initialize a repository whose stores run on `backends`, rather than on the default engines
/// [`init`] uses.
///
/// The engines are fixed at creation: each store is written in its engine's own format, so a
/// repository later opened on a different one is refused rather than read as empty.
pub fn init_with_backends(
    path: impl AsRef<Path>,
    backends: RepoBackends,
) -> Result<LocalRepository, OxenError> {
    core::v_latest::init_with_version_default(path.as_ref(), backends)
}

pub fn init_with_version(path: impl AsRef<Path>) -> Result<LocalRepository, OxenError> {
    init_with_backends(path, RepoBackends::default())
}

/// Initialize a repository on `backends`, with its version files kept as `storage_config` says,
/// or where this build keeps them by default.
pub async fn init_with_storage_config(
    path: impl AsRef<Path>,
    storage_config: Option<StorageConfig>,
    backends: RepoBackends,
) -> Result<LocalRepository, OxenError> {
    core::v_latest::init_with_version_and_storage_config(path.as_ref(), storage_config, backends)
        .await
}

#[cfg(test)]
mod tests {
    use crate::core::db::RepoBackends;
    use crate::core::db::kv::KvBackend;
    use crate::core::db::merkle_node::MerkleNodeBackend;
    use crate::error::OxenError;
    use crate::model::LocalRepository;
    use crate::repositories;
    use crate::test;

    use crate::util;

    #[tokio::test]
    async fn test_command_init() -> Result<(), OxenError> {
        test::run_empty_dir_test(|repo_dir| {
            // Init repo
            repositories::init(repo_dir)?;

            // Init should create the .oxen directory
            let hidden_dir = util::fs::oxen_hidden_dir(repo_dir);
            let config_file = util::fs::config_filepath(repo_dir);
            assert!(hidden_dir.exists());
            assert!(config_file.exists());

            Ok(())
        })
    }

    /// A repository created on non-default engines does real work on them: staging, committing,
    /// and reading back status and branches go through the key-value stores, and committing
    /// writes the Merkle tree, so this is what says the seams actually carry a repository rather
    /// than merely compiling.
    async fn repo_runs_on_backends(backends: RepoBackends) -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|repo_dir| async move {
            let repo = repositories::init_with_backends(&repo_dir, backends)?;
            assert_eq!(repo.kv_backend(), backends.key_value);

            let hello = repo_dir.join("hello.txt");
            util::fs::write_to_path(&hello, "hello")?;
            repositories::add(&repo, &hello).await?;
            assert_eq!(
                repositories::status(&repo).await?.staged_files.len(),
                1,
                "the staged store must read back what was staged"
            );

            let commit = repositories::commit(&repo, "Add hello.txt")?;
            let status = repositories::status(&repo).await?;
            assert!(
                status.staged_files.is_empty(),
                "committing must clear the staged store"
            );
            assert_eq!(
                repositories::commits::head_commit(&repo)?.id,
                commit.id,
                "the refs store must point HEAD at the new commit"
            );
            assert_eq!(repositories::branches::list(&repo).await?.len(), 1);

            // Reopening proves the metadata came off disk rather than out of the live handles.
            let reopened = LocalRepository::from_dir(&repo_dir)?;
            assert_eq!(reopened.kv_backend(), backends.key_value);
            assert_eq!(repositories::commits::head_commit(&reopened)?.id, commit.id);
            // The tree the commit wrote must be readable back through the node store.
            assert!(
                !reopened.merkle_node_store().list_hashes()?.is_empty(),
                "committing must leave merkle nodes the node store can enumerate"
            );
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_a_repo_runs_on_lmdb_key_value_stores() -> Result<(), OxenError> {
        repo_runs_on_backends(RepoBackends {
            key_value: KvBackend::Lmdb,
            ..Default::default()
        })
        .await
    }

    #[tokio::test]
    async fn test_a_repo_runs_on_redb_key_value_stores() -> Result<(), OxenError> {
        repo_runs_on_backends(RepoBackends {
            key_value: KvBackend::Redb,
            ..Default::default()
        })
        .await
    }

    /// redb backing the Merkle node store is the case that replaces LMDB, which is otherwise the
    /// only engine that store has ever run on.
    #[tokio::test]
    async fn test_a_repo_runs_on_redb_merkle_nodes() -> Result<(), OxenError> {
        repo_runs_on_backends(RepoBackends {
            merkle_node: MerkleNodeBackend::Redb,
            ..Default::default()
        })
        .await
    }

    /// Every store on redb at once: nothing in a repository's own data is left on another engine.
    #[tokio::test]
    async fn test_a_repo_runs_entirely_on_redb() -> Result<(), OxenError> {
        repo_runs_on_backends(RepoBackends {
            key_value: KvBackend::Redb,
            merkle_node: MerkleNodeBackend::Redb,
        })
        .await
    }

    #[test]
    fn test_repositories_not_set_as_remote_mode_by_default() -> Result<(), OxenError> {
        test::run_empty_dir_test(|repo_dir| {
            // Init repo
            let repo = repositories::init(repo_dir)?;
            assert!(!repo.is_remote_mode());

            Ok(())
        })
    }
}

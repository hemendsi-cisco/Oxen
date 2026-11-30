use std::path::Path;

use crate::config::RepositoryConfig;
use crate::core::db::RepoBackends;
use crate::error::OxenError;
use crate::model::LocalRepository;
use crate::storage::StorageConfig;
use crate::util;

pub fn init(path: &Path) -> Result<LocalRepository, OxenError> {
    init_with_backends(path, RepoBackends::default())
}

/// Initialize a repository whose stores run on `backends`.
///
/// The engines are fixed here rather than changeable later: each store is written in its engine's
/// own format, so a repository opened on an engine other than the one that wrote it is refused
/// (see `OxenError::KeyValueBackendMismatch` and `OxenError::MerkleNodeBackendMismatch`).
pub fn init_with_backends(
    path: &Path,
    backends: RepoBackends,
) -> Result<LocalRepository, OxenError> {
    let hidden_dir = util::fs::oxen_hidden_dir(path);
    if hidden_dir.exists() {
        let err = format!("Oxen repository already exists: {path:?}");
        return Err(OxenError::basic_str(err));
    }

    // Cleanup the .oxen dir if init fails
    match init_with_version_default(path, backends) {
        Ok(result) => Ok(result),
        Err(error) => {
            util::fs::remove_dir_all(hidden_dir)?;
            Err(error)
        }
    }
}

// default storage backend is local
pub fn init_with_version_default(
    path: &Path,
    backends: RepoBackends,
) -> Result<LocalRepository, OxenError> {
    let hidden_dir = util::fs::oxen_hidden_dir(path);

    util::fs::create_dir_all(hidden_dir)?;
    if util::fs::config_filepath(path).try_exists()? {
        let err = format!("Oxen repository already exists: {path:?}");
        return Err(OxenError::basic_str(err));
    }

    let config = RepositoryConfig {
        key_value_backend: Some(backends.key_value),
        merkle_node_backend: Some(backends.merkle_node),
        ..Default::default()
    };
    let repo = LocalRepository::new(path, config)?;
    repo.save()?;

    Ok(repo)
}

pub async fn init_with_version_and_storage_config(
    path: &Path,
    storage_config: Option<StorageConfig>,
    backends: RepoBackends,
) -> Result<LocalRepository, OxenError> {
    let hidden_dir = util::fs::oxen_hidden_dir(path);

    util::fs::create_dir_all(hidden_dir)?;
    if util::fs::config_filepath(path).try_exists()? {
        let err = format!("Oxen repository already exists: {path:?}");
        return Err(OxenError::basic_str(err));
    }

    let config = RepositoryConfig {
        storage: storage_config,
        merkle_node_backend: Some(backends.merkle_node),
        key_value_backend: Some(backends.key_value),
        ..Default::default()
    };
    let repo = LocalRepository::new(path, config)?;
    repo.save()?;

    let version_store = repo.version_store();
    version_store.init().await?;

    Ok(repo)
}

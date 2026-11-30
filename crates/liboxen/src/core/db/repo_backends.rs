//! Which engines a repository's stores run on.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::OxenError;

use super::kv::KvBackend;
use super::merkle_node::MerkleNodeBackend;

/// The engines a new repository's stores are created on.
///
/// Each engine writes its own on-disk format, so these are fixed when the repository is created
/// rather than changeable later: a repository opened on an engine other than the one that wrote
/// its data is refused (see [`OxenError::KeyValueBackendMismatch`](crate::error::OxenError) and
/// `MerkleNodeBackendMismatch`).
///
/// [`Default`] is what `oxen init` writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepoBackends {
    /// Backs refs, staged entries, merge conflicts, the workspace name index, and the
    /// commit-count cache.
    #[serde(default)]
    pub key_value: KvBackend,
    /// Backs the Merkle tree node store.
    #[serde(default)]
    pub merkle_node: MerkleNodeBackend,
}

/// The engines a config file names, each `None` where it names none.
///
/// Distinct from [`RepoBackends`], which answers for every store: this says only what was
/// written down, so a store nobody mentioned can be left alone rather than moved onto a default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConfiguredBackends {
    pub key_value: Option<KvBackend>,
    pub merkle_node: Option<MerkleNodeBackend>,
    /// Server-only: a client has no name table, and ignores this where a server config sets it.
    pub name_table: Option<KvBackend>,
}

impl ConfiguredBackends {
    /// The engines a repository created under these runs on, each store it does not name
    /// keeping the default.
    pub fn or_default(self) -> RepoBackends {
        let defaults = RepoBackends::default();
        RepoBackends {
            key_value: self.key_value.unwrap_or(defaults.key_value),
            merkle_node: self.merkle_node.unwrap_or(defaults.merkle_node),
        }
    }
}

/// The engines the `[metadata]` section of the TOML config file at `path` names.
///
/// Sections and keys this does not recognize are ignored, so one file serves a server and a
/// client reading it for the engines alone, and a file from a newer release still parses.
pub fn backends_from_config_file(path: &Path) -> Result<ConfiguredBackends, OxenError> {
    #[derive(Deserialize)]
    struct ConfigFile {
        #[serde(default)]
        metadata: MetadataSection,
    }

    #[derive(Default, Deserialize)]
    struct MetadataSection {
        #[serde(default)]
        key_value_backend: Option<KvBackend>,
        #[serde(default)]
        merkle_node_backend: Option<MerkleNodeBackend>,
        #[serde(default)]
        name_table_backend: Option<KvBackend>,
    }

    let contents = std::fs::read_to_string(path)?;
    let file: ConfigFile = toml::from_str(&contents)?;
    Ok(ConfiguredBackends {
        key_value: file.metadata.key_value_backend,
        merkle_node: file.metadata.merkle_node_backend,
        name_table: file.metadata.name_table_backend,
    })
}

impl Default for RepoBackends {
    /// The engines a repository is created on where nothing says otherwise: the ones every
    /// repository has always used, falling back to an engine this build has where it lacks one.
    ///
    /// Distinct from `KvBackend::default()` and `MerkleNodeBackend::default()`, which say what an
    /// absent `config.toml` field means and so are fixed by what is already on disk. This says
    /// what to *write*, which a build carrying one engine still has to be able to answer.
    fn default() -> Self {
        RepoBackends {
            key_value: first_compiled_kv(),
            merkle_node: first_compiled_node(),
        }
    }
}

/// Preference order for a new repository's key-value stores: the historical default first.
fn first_compiled_kv() -> KvBackend {
    [KvBackend::Rocksdb, KvBackend::Lmdb, KvBackend::Redb]
        .into_iter()
        .find(|backend| backend.is_compiled())
        // `core::db::kv` refuses a build with no engine, so one of the three is always compiled.
        .unwrap_or_default()
}

/// Preference order for a new repository's node store: the historical default first. The
/// filesystem backend is not a choice; it is refused wherever a store is built.
fn first_compiled_node() -> MerkleNodeBackend {
    if cfg!(feature = "lmdb") {
        MerkleNodeBackend::Lmdb
    } else {
        MerkleNodeBackend::Redb
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A build creates repositories on engines it has, whatever the on-disk defaults are, and
    /// keeps the historical ones wherever it can.
    #[test]
    fn test_a_new_repository_lands_on_an_engine_this_build_has() {
        let backends = RepoBackends::default();
        assert!(backends.key_value.is_compiled());
        if cfg!(feature = "rocksdb") {
            assert_eq!(backends.key_value, KvBackend::Rocksdb);
        }
        if cfg!(feature = "lmdb") {
            assert_eq!(backends.merkle_node, MerkleNodeBackend::Lmdb);
        } else {
            assert_eq!(backends.merkle_node, MerkleNodeBackend::Redb);
        }
    }
}

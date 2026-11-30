//! Server-side repository metadata policy.
//!
//! [`MetadataPolicy`] is the admin's choice of which engines hold the metadata of the repositories
//! this server creates: the key-value stores — branches, staged entries, the workspace name index,
//! merge conflicts, the commit-count cache, and each commit's dir hashes — the Merkle node store,
//! and the server-wide name table. It is read once at
//! startup and carried on [`crate::app_data::OxenAppData`], so no request can select the engines
//! it is handled under.

use liboxen::core::db::kv::KvBackend;
use liboxen::core::db::merkle_node::MerkleNodeBackend;
use liboxen::core::db::{ConfiguredBackends, RepoBackends};
use liboxen::repositories::name_table::default_name_table_backend;
use serde::Deserialize;

/// Server-side repository metadata policy.
///
/// Each field defaults to the engine that store has always run on, so a server with nothing
/// configured creates repositories exactly as it always has.
///
/// This governs repositories the server *creates*. An engine is fixed at creation, because each
/// writes its own on-disk format, so changing this never converts a repository already on disk:
/// repositories created before the change go on being served on the engines that wrote them.
///
/// Each field is held as written rather than resolved on parse, so a field the admin left out
/// stays distinguishable from one they set to the same engine the default names. The accessors
/// below apply the defaults; `configured_*` reports what was actually written, which is what
/// `oxen-server migrate-backend --config` converts onto so that an unmentioned store is left
/// alone instead of converted onto a default nobody asked for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataPolicy {
    #[serde(default)]
    key_value_backend: Option<KvBackend>,
    #[serde(default)]
    merkle_node_backend: Option<MerkleNodeBackend>,
    /// Only decides what a name table that does not exist yet is created on: the table is one per
    /// server, and one already on disk goes on being served on the engine that wrote it. Converting
    /// an existing table is `oxen-server migrate-backend --name-table <engine>`.
    #[serde(default)]
    name_table_backend: Option<KvBackend>,
}

// Each of these is the engine the store has always run on, except in a build compiled without
// that engine, which falls back to one it has; see `RepoBackends::default`.
fn default_key_value_backend() -> KvBackend {
    RepoBackends::default().key_value
}

fn default_merkle_node_backend() -> MerkleNodeBackend {
    RepoBackends::default().merkle_node
}

impl MetadataPolicy {
    /// The engine a name table this server creates is created on.
    pub fn name_table_backend(&self) -> KvBackend {
        self.name_table_backend
            .unwrap_or_else(default_name_table_backend)
    }

    /// The engines a repository this server creates runs on.
    pub fn backends(&self) -> RepoBackends {
        RepoBackends {
            key_value: self
                .key_value_backend
                .unwrap_or_else(default_key_value_backend),
            merkle_node: self
                .merkle_node_backend
                .unwrap_or_else(default_merkle_node_backend),
        }
    }

    /// The engines the admin named, leaving out each store they said nothing about.
    ///
    /// For `migrate-backend`, which converts what it is pointed at: a store nobody named is left
    /// on the engine it is on rather than converted onto a default.
    pub fn configured(&self) -> ConfiguredBackends {
        ConfiguredBackends {
            key_value: self.key_value_backend,
            merkle_node: self.merkle_node_backend,
            name_table: self.name_table_backend,
        }
    }
}

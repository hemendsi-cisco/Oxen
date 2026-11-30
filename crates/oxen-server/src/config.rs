//! Server-side configuration.
//!
//! - [`Config`] — the TOML deserialize target for `--config`.
//! - [`StoragePolicy`] — the version store storage policy for the server.
//! - [`IdentityPolicy`] — who assigns the UUIDs repositories are identified by.
//! - [`MetadataPolicy`] — which engine holds the metadata stores of repositories it creates.

pub mod identity_policy;
pub mod metadata_policy;
pub mod storage_policy;

use crate::config::identity_policy::IdentityPolicy;
use crate::config::metadata_policy::MetadataPolicy;
use crate::config::storage_policy::StoragePolicy;
use serde::Deserialize;

/// TOML deserialization target for the server's `--config` flag.
///
/// Future top-level keys (auth options, telemetry settings, etc.) land here without restructuring.
/// An unrecognized table fails startup rather than being skipped: a misspelled section would
/// otherwise leave the server silently running the default policy the admin meant to replace.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub storage: StoragePolicy,
    #[serde(default)]
    pub identity: IdentityPolicy,
    #[serde(default)]
    pub metadata: MetadataPolicy,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::identity_policy::IdentitySource;
    use liboxen::core::db::kv::KvBackend;
    use liboxen::core::db::merkle_node::MerkleNodeBackend;
    use liboxen::core::db::{ConfiguredBackends, RepoBackends};
    use liboxen::repositories::name_table::DEFAULT_NAME_TABLE_BACKEND;

    #[test]
    fn parse_empty_file_uses_defaults() {
        let f: Config = toml::from_str("").expect("an empty file parses");
        assert_eq!(f.storage, StoragePolicy::default());
        assert_eq!(f.identity, IdentityPolicy::default());
        assert_eq!(f.metadata, MetadataPolicy::default());
    }

    /// The metadata section names the engine new repositories' stores are created on. An admin
    /// who configures nothing keeps the engine the server has always created repositories on.
    #[test]
    fn parse_metadata_section() {
        let f: Config = toml::from_str(
            r#"
            [metadata]
            key_value_backend = "lmdb"
            merkle_node_backend = "redb"
            name_table_backend = "redb"
        "#,
        )
        .expect("the metadata section parses");
        assert_eq!(
            f.metadata.backends(),
            RepoBackends {
                key_value: KvBackend::Lmdb,
                merkle_node: MerkleNodeBackend::Redb,
            }
        );
        assert_eq!(f.metadata.name_table_backend(), KvBackend::Redb);

        // Each field is independent, so setting one leaves the other on its default.
        let only_one: Config = toml::from_str(
            r#"
            [metadata]
            merkle_node_backend = "redb"
        "#,
        )
        .expect("the metadata section parses");
        assert_eq!(
            only_one.metadata.backends(),
            RepoBackends {
                key_value: KvBackend::default(),
                merkle_node: MerkleNodeBackend::Redb,
            }
        );
        // The name table's default differs from every other store's, since it is the engine every
        // table written before the field was added is on.
        assert_eq!(
            only_one.metadata.name_table_backend(),
            DEFAULT_NAME_TABLE_BACKEND
        );
        assert_eq!(
            MetadataPolicy::default().backends(),
            RepoBackends::default()
        );
        assert_eq!(
            MetadataPolicy::default().name_table_backend(),
            DEFAULT_NAME_TABLE_BACKEND
        );

        // `configured` reports only what the file wrote, which is what `migrate-backend
        // --config` converts onto. A store the file says nothing about reads as `None` there
        // even though the accessors above answer for it, so a conversion leaves it alone
        // rather than moving it onto a default nobody asked for.
        assert_eq!(
            f.metadata.configured(),
            ConfiguredBackends {
                key_value: Some(KvBackend::Lmdb),
                merkle_node: Some(MerkleNodeBackend::Redb),
                name_table: Some(KvBackend::Redb),
            }
        );
        assert_eq!(
            only_one.metadata.configured(),
            ConfiguredBackends {
                merkle_node: Some(MerkleNodeBackend::Redb),
                ..ConfiguredBackends::default()
            }
        );
        assert_eq!(
            MetadataPolicy::default().configured(),
            ConfiguredBackends::default(),
            "a file naming no engines converts nothing"
        );
    }

    #[test]
    fn parse_identity_section() {
        let f: Config = toml::from_str(
            r#"
            [identity]
            repo_uuids_assigned_by = "auth-provider"
        "#,
        )
        .unwrap();
        assert_eq!(
            f.identity.repo_uuids_assigned_by(),
            IdentitySource::AuthProvider
        );
    }

    #[test]
    fn parse_minimal_valid_file_round_trips() {
        let toml_str = r#"
            [storage]
            backends = ["local", "s3"]
            s3_bucket = "my-bucket"
            s3_region = "us-west-1"
        "#;
        let f: Config = toml::from_str(toml_str).unwrap();
        let expected: StoragePolicy = toml::from_str(
            r#"
            backends = ["local", "s3"]
            s3_bucket = "my-bucket"
            s3_region = "us-west-1"
        "#,
        )
        .unwrap();
        assert_eq!(f.storage, expected);
    }

    #[test]
    fn parse_storage_section_validates() {
        // S3 in backends without a bucket — the nested `StoragePolicy` deserializer's
        // `TryFrom` impl fires and the error bubbles up through the parent.
        let err = toml::from_str::<Config>(
            r#"
            [storage]
            backends = ["s3"]
        "#,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("s3 bucket cannot be empty"),
            "expected EmptyS3Bucket message, got: {err}",
        );
    }

    /// A misspelled section must stop startup rather than leaving the server on a default the
    /// admin meant to replace.
    #[test]
    fn rejects_an_unrecognized_section() {
        let err = toml::from_str::<Config>("[storaje]\nbackends = [\"local\"]\n")
            .expect_err("an unrecognized section must be rejected");
        assert!(
            err.to_string().contains("unknown field"),
            "expected an unknown-field error, got: {err}",
        );
    }
}

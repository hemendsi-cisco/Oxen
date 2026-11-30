use crate::api;
use crate::core::db::RepoBackends;
use crate::core::db::kv::KvBackend;
use crate::core::db::merkle_node::MerkleNodeBackend;
use crate::storage::StorageKind;
use crate::view::RepositoryView;
use crate::view::repository::RepositoryCreationView;
use crate::{error::OxenError, model::Remote};
use http::Uri;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct RemoteRepository {
    pub namespace: String,
    pub name: String,
    pub remote: Remote,
    pub min_version: Option<String>,
    pub is_empty: bool,
    /// The server's version-store backend for this repo (local filesystem or S3).
    pub storage_kind: StorageKind,
    /// The engines the server holds this repository's metadata on. `None` from a server too old
    /// to report them.
    pub key_value_backend: Option<KvBackend>,
    pub merkle_node_backend: Option<MerkleNodeBackend>,
}

impl RemoteRepository {
    /// The engines a clone of this repository runs on.
    ///
    /// The ones the server reports, so that a clone reads the repository the way the server
    /// does. A server too old to report an engine leaves that store on this build's default,
    /// which is the engine every repository written before the field was added is on.
    pub fn backends(&self) -> RepoBackends {
        let defaults = RepoBackends::default();
        RepoBackends {
            key_value: self.key_value_backend.unwrap_or(defaults.key_value),
            merkle_node: self.merkle_node_backend.unwrap_or(defaults.merkle_node),
        }
    }

    pub fn from_view(repository: &RepositoryView, remote: &Remote) -> RemoteRepository {
        RemoteRepository {
            namespace: repository.namespace.clone(),
            name: repository.name.clone(),
            remote: remote
                .clone()
                .with_repo_uuid_if_absent(repository.repo_uuid),
            min_version: repository.min_version.clone(),
            is_empty: repository.is_empty,
            storage_kind: repository.storage_kind,
            key_value_backend: repository.key_value_backend,
            merkle_node_backend: repository.merkle_node_backend,
        }
    }

    pub fn from_creation_view(
        repository: &RepositoryCreationView,
        remote: &Remote,
    ) -> RemoteRepository {
        RemoteRepository {
            namespace: repository.namespace.clone(),
            name: repository.name.clone(),
            remote: remote
                .clone()
                .with_repo_uuid_if_absent(repository.repo_uuid),
            min_version: repository.min_version.clone(),
            is_empty: true,
            storage_kind: repository.storage_kind,
            key_value_backend: repository.key_value_backend,
            merkle_node_backend: repository.merkle_node_backend,
        }
    }

    /// User friendly url for the remote repository
    /// Ex) http://localhost:3000/namespace/name
    pub fn url(&self) -> &str {
        &self.remote.url
    }

    /// Host of the remote repository
    pub fn host(&self) -> String {
        // parse it from the url
        let uri = self.remote.url.parse::<Uri>().unwrap();
        uri.host().unwrap().to_string()
    }

    /// Scheme of the remote repository
    pub fn scheme(&self) -> String {
        // parse it from the url
        let uri = self.remote.url.parse::<Uri>().unwrap();
        uri.scheme().unwrap().to_string()
    }

    /// Underlying api url for the remote repository
    /// Ex) http://localhost:3000/api/repos/namespace/name
    pub fn api_url(&self) -> Result<String, OxenError> {
        api::endpoint::url_from_repo(self, "")
    }
}

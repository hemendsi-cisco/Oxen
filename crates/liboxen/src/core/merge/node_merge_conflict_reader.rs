use crate::constants::MERGE_HEAD_FILE;
use crate::core::merge::conflict_store::MergeConflictStore;
use crate::error::OxenError;
use crate::model::{Commit, LocalRepository, merge_conflict::NodeMergeConflict};
use crate::{repositories, util};

use std::path::Path;

pub struct NodeMergeConflictReader {
    conflicts: MergeConflictStore,
    repository: LocalRepository,
}

impl NodeMergeConflictReader {
    pub fn new(repo: &LocalRepository) -> Result<NodeMergeConflictReader, OxenError> {
        Ok(NodeMergeConflictReader {
            conflicts: MergeConflictStore::new(repo),
            repository: repo.clone(),
        })
    }

    pub fn get_conflict_commit(&self) -> Result<Option<Commit>, OxenError> {
        let hidden_dir = util::fs::oxen_hidden_dir(&self.repository.path);
        let merge_head_path = hidden_dir.join(MERGE_HEAD_FILE);
        let commit_id = util::fs::read_first_line(merge_head_path)?;
        repositories::commits::get_by_id(&self.repository, commit_id)
    }

    pub fn has_conflicts(&self) -> Result<bool, OxenError> {
        self.conflicts.has_conflicts()
    }

    pub fn list_conflicts(&self) -> Result<Vec<NodeMergeConflict>, OxenError> {
        self.conflicts.list()
    }

    pub fn get_conflict(&self, path: &Path) -> Result<Option<NodeMergeConflict>, OxenError> {
        self.conflicts.get(path)
    }
}

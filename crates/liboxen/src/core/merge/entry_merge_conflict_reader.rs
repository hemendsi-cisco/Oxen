use crate::constants::MERGE_HEAD_FILE;
use crate::core::merge::conflict_store::MergeConflictStore;
use crate::error::OxenError;
use crate::model::{Commit, LocalRepository};
use crate::{repositories, util};

pub struct EntryMergeConflictReader {
    conflicts: MergeConflictStore,
    repository: LocalRepository,
}

impl EntryMergeConflictReader {
    pub fn new(repo: &LocalRepository) -> Result<EntryMergeConflictReader, OxenError> {
        Ok(EntryMergeConflictReader {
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
}

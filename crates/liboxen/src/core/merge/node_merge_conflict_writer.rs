use std::path::Path;

use crate::core::merge;
use crate::core::merge::conflict_store::MergeConflictStore;
use crate::error::OxenError;
use crate::model::{Commit, LocalRepository, merge_conflict::NodeMergeConflict};

/// Writes merge conflicts to the conflict store, and the merge and head commits to disk.
pub fn write_conflicts_to_disk(
    repo: &LocalRepository,
    merge_commit: &Commit,
    base_commit: &Commit,
    conflicts: &[NodeMergeConflict],
) -> Result<(), OxenError> {
    merge::write_merge_heads(repo, merge_commit, base_commit)?;

    let keyed: Vec<(&Path, &NodeMergeConflict)> = conflicts
        .iter()
        .map(|conflict| {
            let (_, base_path) = &conflict.base_entry;
            (base_path.as_path(), conflict)
        })
        .collect();
    MergeConflictStore::new(repo).put_all(&keyed)
}

pub fn mark_conflict_as_resolved_in_db(
    repo: &LocalRepository,
    path: &Path,
) -> Result<(), OxenError> {
    log::debug!("mark_conflict_as_resolved_in_db path: {path:?}");
    MergeConflictStore::new(repo).remove(path)
}

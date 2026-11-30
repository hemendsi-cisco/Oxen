use std::io;
use std::path::Path;

use crate::core;
use crate::core::staged::staged_db_manager;
use crate::error::OxenError;
use crate::model::{StagedData, Workspace};

use indicatif::ProgressBar;

pub fn status(workspace: &Workspace, directory: impl AsRef<Path>) -> Result<StagedData, OxenError> {
    let dir = directory.as_ref();
    let workspace_repo = &workspace.workspace_repo;

    // Treat the workspace as empty when the staged store hasn't been fully created, which covers
    // a never-finished init and a race between the directory being made and the store being
    // opened. An incomplete store holds no committed metadata, so there is semantically nothing
    // to read. Checking before the open also matters because a failed open that creates what is
    // missing can leave the store looking complete before bailing on a different check.
    if !staged_db_manager::staged_store(&workspace_repo.path, workspace_repo.kv_backend()).exists()
    {
        return Ok(StagedData::empty());
    }

    let read_progress = ProgressBar::new_spinner();
    let read_result = core::v_latest::status::read_staged_entries_below_path(
        &workspace.workspace_repo,
        dir,
        &read_progress,
    )
    .and_then(|(dir_entries, _)| {
        let mut staged_data = StagedData::empty();
        core::v_latest::status::status_from_dir_entries(&mut staged_data, dir_entries)
    });

    match read_result {
        Ok(staged) => Ok(staged),
        // A clean workspace can race with on-disk db reads: a file underneath is missing
        // (os error 2) by the time we reach it. Treat that as empty rather than a hard failure.
        Err(err) if is_missing_path(&err) => Ok(StagedData::empty()),
        Err(err) => Err(OxenError::WorkspaceStagedDbCorrupted {
            workspace_id: workspace.id.clone(),
            source: Box::new(err),
        }),
    }
}

fn is_missing_path(err: &OxenError) -> bool {
    match err {
        OxenError::PathDoesNotExist(_) => true,
        OxenError::IO(e) => e.kind() == io::ErrorKind::NotFound,
        _ => false,
    }
}

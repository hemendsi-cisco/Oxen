//! The lock a running `oxen-server` holds on its sync dir.
//!
//! Some work on a sync dir has to have the directory to itself: converting a repository's stores
//! between engines rewrites each store and swaps it into place, and a server holding the old store
//! across that swap would be reading files that no longer back anything. The engines cannot be
//! relied on to catch this. RocksDB and redb do take their own file locks, but LMDB is reachable
//! from several processes at once by design, so an LMDB store converts out from under a running
//! server without anything failing.
//!
//! A server takes the lock [shared](acquire_shared) for as long as it runs, and a command needing
//! the directory to itself takes it [exclusive](acquire_exclusive). So a migration meeting a
//! running server is refused up front rather than part way through a repository, while servers do
//! not exclude each other — what a second server on one sync dir can do is left to the engines,
//! which is where that limit really lives.
//!
//! This is an advisory lock on the local host (`flock`), so it does not coordinate servers on
//! separate hosts sharing a filesystem.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

use crate::error::OxenError;
use crate::util;

/// File at the top of the sync dir holding the lock. Stays empty: the lock is the whole of the
/// signal, and the kernel releases it when the process holding it exits, so a server that is
/// killed leaves nothing to clean up.
pub(crate) const SERVER_LOCK_FILE: &str = "server.lock";

/// A held lock on a sync dir. Releasing it is dropping it.
#[derive(Debug)]
pub struct SyncDirLock {
    // Held for its lock, which the kernel releases when the file closes.
    _file: File,
}

/// The lock file's path under `sync_dir`.
fn lock_path(sync_dir: &Path) -> PathBuf {
    sync_dir.join(SERVER_LOCK_FILE)
}

/// Opens, creating if needed, the file the lock is taken on.
fn open_lock_file(sync_dir: &Path) -> Result<File, OxenError> {
    util::fs::create_dir_all(sync_dir)?;
    // Not an `AtomicFile`: a lock is on a file rather than on a name, so replacing the file by
    // rename would hand each caller a lock on a different inode and exclude nobody.
    Ok(OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path(sync_dir))?)
}

/// Takes the sync dir's lock shared, as a server serving it does, failing rather than waiting.
///
/// Shared holders do not exclude each other, so this is refused only by a caller that has taken
/// the directory exclusively.
pub fn acquire_shared(sync_dir: &Path) -> Result<SyncDirLock, OxenError> {
    let file = open_lock_file(sync_dir)?;
    match file.try_lock_shared() {
        Ok(()) => Ok(SyncDirLock { _file: file }),
        // Only an exclusive holder refuses a shared caller, and a migration is what takes one.
        Err(_) => Err(OxenError::SyncDirBusy {
            sync_dir: sync_dir.to_path_buf(),
            held_by: "a backend migration".to_string(),
        }),
    }
}

/// Takes the sync dir's lock exclusively, for work that needs the directory to itself, failing
/// rather than waiting if anything else holds it.
pub fn acquire_exclusive(sync_dir: &Path) -> Result<SyncDirLock, OxenError> {
    let file = open_lock_file(sync_dir)?;
    if file.try_lock().is_ok() {
        return Ok(SyncDirLock { _file: file });
    }
    // Which kind of holder refused this says what to go and stop, and the mode tells them apart
    // without the file having to carry a name: a shared lock that can still be taken means every
    // holder is shared, and a server is what takes those. Any lock this takes is released with
    // `file`, which the error path drops.
    let held_by = match file.try_lock_shared() {
        Ok(()) => "oxen-server",
        Err(_) => "a backend migration",
    };
    Err(OxenError::SyncDirBusy {
        sync_dir: sync_dir.to_path_buf(),
        held_by: held_by.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test;

    /// Servers share the directory, and a migration is refused while any of them holds it. The
    /// error names the kind of holder, which is the point of taking the lock — an operator
    /// meeting it has to know what to stop.
    #[test]
    fn test_servers_share_and_a_migration_excludes() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let first = acquire_shared(sync_dir)?;
            let second = acquire_shared(sync_dir)?;

            let err = acquire_exclusive(sync_dir)
                .expect_err("a migration cannot run while a server is serving the directory");
            assert!(
                err.to_string().contains("oxen-server"),
                "the error should name the holder, got {err}"
            );

            // Every shared holder has to let go, not just one of them.
            drop(first);
            assert!(acquire_exclusive(sync_dir).is_err());
            drop(second);

            let migrating = acquire_exclusive(sync_dir)?;
            let err = acquire_shared(sync_dir)
                .expect_err("a server cannot serve the directory while a migration has it");
            assert!(
                err.to_string().contains("migration"),
                "the error should name the holder, got {err}"
            );
            assert!(
                acquire_exclusive(sync_dir).is_err(),
                "two migrations cannot run at once either"
            );

            drop(migrating);
            acquire_shared(sync_dir)?;
            Ok(())
        })
    }
}

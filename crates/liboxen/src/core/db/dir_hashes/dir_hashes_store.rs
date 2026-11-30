//! A commit's directory hashes: the Merkle hash of every directory in that commit, keyed by the
//! directory's path from the repository root. The root is the empty path. A lookup uses it to
//! skip straight to a directory's node instead of walking the tree.
//!
//! The on-disk encoding is the one the RocksDB store this replaces has always written — the key
//! is the directory's path, slash-separated, and the value is the hash formatted as hex — so a
//! repository on RocksDB reads and writes exactly the bytes it already holds and needs no
//! migration. The engine follows the repository's `key_value_backend`, as every other key-value
//! store does.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytesize::ByteSize;

use crate::constants::{DIR_HASHES_DIR, HISTORY_DIR};
use crate::core::db::kv::backend;
use crate::core::db::kv::{KvBackend, KvEngine, KvEngineExt, LmdbConfig, create_kv_store};
use crate::error::OxenError;
use crate::model::{Commit, LocalRepository, MerkleHash};
use crate::util;
use crate::view::CommitDirHashes;

/// What LMDB fixes when it opens a dir-hashes store. One short entry per directory in a commit,
/// so this is one of the small indexes rather than one sized like the staged store.
struct DirHashesLmdb;

impl LmdbConfig for DirHashesLmdb {
    const MAP_SIZE: ByteSize = ByteSize::gib(1);
    const DB_NAME: &'static str = "dir_hashes";
}

/// A commit's dir-hashes directory, `.oxen/history/<commit_id>/dir_hashes`.
pub fn dir_hash_db_path_from_commit_id(repo: &LocalRepository, commit_id: &str) -> PathBuf {
    util::fs::oxen_hidden_dir(&repo.path)
        .join(HISTORY_DIR)
        .join(commit_id)
        .join(DIR_HASHES_DIR)
}

/// The dir-hashes directory of `commit_id` under an already-built `history` directory, for a
/// walk over `history/` that has no repository to ask.
pub(crate) fn dir_hash_db_path_from_dirs(history: &Path, commit_id: &str) -> PathBuf {
    history.join(commit_id).join(DIR_HASHES_DIR)
}

/// The dir-hashes store at `dir` on `backend`, for a migration naming both.
pub(crate) fn dir_hashes_store_at(dir: &Path, backend: KvBackend) -> Arc<dyn KvEngine> {
    create_kv_store::<DirHashesLmdb>(dir, backend)
}

/// `commit`'s dir-hashes directory.
pub fn dir_hash_db_path(repo: &LocalRepository, commit: &Commit) -> PathBuf {
    dir_hash_db_path_from_commit_id(repo, &commit.id)
}

/// Drops the registry entries and warm handles under `prefix`. Call before and after moving or
/// removing a directory holding one.
pub fn remove_from_cache_with_children(prefix: &Path) {
    backend::forget_prefix(prefix);
}

/// Refuses a transfer that copies a commit's dir-hashes files verbatim when `repo` is not on the
/// engine whose files those are.
///
/// Push and pull move dir hashes by taring the key-value store's own directory, so both ends have
/// to read the same engine's format. Every repository wrote those files with RocksDB until the
/// store began following `key_value_backend`, so RocksDB is the one engine a peer can be relied on
/// to read. Until the transfer carries the hashes themselves rather than the files holding them,
/// a repository on another engine has to be kept out of it instead of shipping files its peer
/// would silently misread.
pub fn check_transferable(repo: &LocalRepository) -> Result<(), OxenError> {
    let backend = repo.kv_backend();
    if backend == KvBackend::Rocksdb {
        return Ok(());
    }
    Err(OxenError::DirHashTransferUnsupportedBackend {
        path: repo.path.clone(),
        backend,
    })
}

/// `commit_id`'s dir hashes as push and pull carry them.
///
/// A commit with no dir hashes yields an empty map rather than an error, matching the file-copying
/// transfer this supersedes, which simply omitted a commit that had none.
pub fn to_wire(repo: &LocalRepository, commit_id: &str) -> Result<CommitDirHashes, OxenError> {
    let dir_hashes = DirHashes::open(repo, commit_id);
    let dir_hashes = if dir_hashes.store.exists() {
        dir_hashes
            .read_all()?
            .iter()
            .filter_map(|(path, hash)| Some((DirHashes::key_for(path)?, *hash)))
            .collect()
    } else {
        HashMap::new()
    };
    Ok(CommitDirHashes {
        commit_id: commit_id.to_string(),
        dir_hashes,
    })
}

/// Stores dir hashes received from a peer, replacing whatever that commit had.
///
/// The sender read them through [`DirHashes::read_all`], which heals the legacy key shapes, so
/// what arrives is already in the spelling this stores.
pub fn from_wire(repo: &LocalRepository, received: &CommitDirHashes) -> Result<(), OxenError> {
    let dir_hashes = received
        .dir_hashes
        .iter()
        .map(|(path, hash)| (PathBuf::from(path), *hash))
        .collect();
    DirHashes::open(repo, &received.commit_id).replace_all(&dir_hashes)
}

/// One commit's directory hashes.
///
/// Holds the store open, so a caller writing a whole commit opens once and reuses this rather
/// than reopening per directory.
pub struct DirHashes {
    store: Arc<dyn KvEngine>,
}

impl DirHashes {
    /// Opens `commit_id`'s dir hashes, to be created on the first write if the commit has none.
    /// Opens nothing until that first read or write.
    pub fn open(repo: &LocalRepository, commit_id: &str) -> Self {
        Self {
            store: create_kv_store::<DirHashesLmdb>(
                &dir_hash_db_path_from_commit_id(repo, commit_id),
                repo.kv_backend(),
            ),
        }
    }

    /// Opens dir hashes the commit must already have, so a read never creates an empty store for
    /// a commit that has none.
    ///
    /// # Errors
    /// [`OxenError::PathDoesNotExist`] when the commit has no dir hashes on disk.
    pub fn open_existing(repo: &LocalRepository, commit_id: &str) -> Result<Self, OxenError> {
        let dir_hashes = Self::open(repo, commit_id);
        if !dir_hashes.store.exists() {
            return Err(OxenError::path_does_not_exist(
                dir_hash_db_path_from_commit_id(repo, commit_id),
            ));
        }
        Ok(dir_hashes)
    }

    /// The key a directory's path is stored under: slash-separated, so a directory is looked up
    /// by the same key whichever platform wrote it, and with no trailing separator, so `dir/` and
    /// `dir` are one key rather than two entries a later commit can disagree on. The repository
    /// root is the empty key.
    fn key_for(path: &Path) -> Option<String> {
        let path = path.to_str()?;
        Some(
            util::fs::to_unix_str(path)
                .trim_end_matches('/')
                .to_string(),
        )
    }

    /// Every directory hash in the commit, keyed by the directory's path.
    pub fn read_all(&self) -> Result<HashMap<PathBuf, MerkleHash>, OxenError> {
        let mut dir_hashes: HashMap<PathBuf, MerkleHash> = HashMap::new();
        self.store.scan(&mut |key, value| {
            // One entry this build cannot read should not make the whole commit unreadable.
            let (Ok(key), Ok(value)) = (str::from_utf8(key), str::from_utf8(value)) else {
                log::error!("dir hashes: skipping entry that is not UTF-8");
                return Ok(ControlFlow::Continue(()));
            };
            let Ok(hash) = value.parse::<MerkleHash>() else {
                log::error!("dir hashes: skipping entry with unparseable hash at {key:?}");
                return Ok(ControlFlow::Continue(()));
            };
            // Heal the two key shapes older clients left behind: backslash separators from a
            // Windows client, which never match the slash path a lookup asks for, and a trailing
            // separator, which a workspace directory move wrote for the moved directory.
            let healed = util::fs::to_unix_str(key);
            let path = PathBuf::from(healed.trim_end_matches('/'));
            // `PathBuf` compares `dir/` equal to `dir`, so a legacy trailing-separator key
            // collides here with the plain key. The plain key is the one the commit kept current,
            // so it overwrites while the slashed one only fills a gap, which settles the
            // collision the same way whichever order the two are visited in.
            if key.ends_with('/') {
                dir_hashes.entry(path).or_insert(hash);
            } else {
                dir_hashes.insert(path, hash);
            }
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(dir_hashes)
    }

    /// The hash of the directory at `path`, or `None` when it is not a directory in this commit.
    pub fn get(&self, path: &Path) -> Result<Option<MerkleHash>, OxenError> {
        let Some(key) = Self::key_for(path) else {
            log::error!("dir hashes: cannot look up non-UTF-8 path {path:?}");
            return Ok(None);
        };
        match self.store.get(key.as_bytes())? {
            Some(value) => Ok(str::from_utf8(&value)?.parse().ok()),
            None => Ok(None),
        }
    }

    /// Records one directory's hash, replacing any hash already stored for it.
    pub fn put(&self, path: &Path, hash: MerkleHash) -> Result<(), OxenError> {
        let Some(key) = Self::key_for(path) else {
            log::error!("dir hashes: cannot store non-UTF-8 path {path:?}");
            return Ok(());
        };
        Ok(self
            .store
            .put(key.as_bytes(), hash.to_string().as_bytes())?)
    }

    /// Stores `hash` under `key` exactly as given, so a test can write the legacy key shapes
    /// older clients left behind without going through the healing `key_for` does.
    #[cfg(test)]
    pub(crate) fn put_raw_key(&self, key: &str, hash: MerkleHash) -> Result<(), OxenError> {
        Ok(self
            .store
            .put(key.as_bytes(), hash.to_string().as_bytes())?)
    }

    /// Records every hash in `dir_hashes`, leaving directories it does not mention alone.
    pub fn put_all(&self, dir_hashes: &HashMap<PathBuf, MerkleHash>) -> Result<(), OxenError> {
        self.store.with_batch(|batch| {
            for (path, hash) in dir_hashes {
                match Self::key_for(path) {
                    Some(key) => batch.put(key.as_bytes(), hash.to_string().as_bytes()),
                    None => log::error!("dir hashes: cannot store non-UTF-8 path {path:?}"),
                }
            }
            Ok::<_, OxenError>(())
        })
    }

    /// Removes one directory. Removing a directory that is not stored succeeds.
    pub fn delete(&self, path: &Path) -> Result<(), OxenError> {
        let Some(key) = Self::key_for(path) else {
            log::error!("dir hashes: cannot remove non-UTF-8 path {path:?}");
            return Ok(());
        };
        Ok(self.store.delete(key.as_bytes())?)
    }

    /// Replaces the commit's dir hashes with exactly `dir_hashes`, in one transaction, so no
    /// reader observes them half-rebuilt and a failure leaves the previous contents in place.
    pub fn replace_all(&self, dir_hashes: &HashMap<PathBuf, MerkleHash>) -> Result<(), OxenError> {
        self.store.with_txn(|txn| {
            txn.clear()?;
            for (path, hash) in dir_hashes {
                match Self::key_for(path) {
                    Some(key) => txn.put(key.as_bytes(), hash.to_string().as_bytes())?,
                    None => log::error!("dir hashes: cannot store non-UTF-8 path {path:?}"),
                }
            }
            Ok::<_, OxenError>(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db::RepoBackends;
    use crate::core::db::kv::KvBackend;
    use crate::{repositories, test};

    /// Every engine stores and reads back the same directory hashes, and a read of a commit with
    /// no dir hashes reports that rather than creating an empty store.
    fn round_trips_on(backend: KvBackend) -> Result<(), OxenError> {
        test::run_empty_dir_test(|repo_dir| {
            let repo = repositories::init_with_backends(
                repo_dir,
                RepoBackends {
                    key_value: backend,
                    ..Default::default()
                },
            )?;
            let commit_id = "deadbeef";

            assert!(
                matches!(
                    DirHashes::open_existing(&repo, commit_id).map(|_| ()),
                    Err(OxenError::PathDoesNotExist(_))
                ),
                "a commit with no dir hashes must not read as an empty set"
            );
            assert!(
                !dir_hash_db_path_from_commit_id(&repo, commit_id).exists(),
                "opening for a read must not create the store"
            );

            let dir_hashes = DirHashes::open(&repo, commit_id);
            let root = MerkleHash::new(0x1);
            let nested = MerkleHash::new(0x2);
            let written =
                HashMap::from([(PathBuf::from(""), root), (PathBuf::from("a/b"), nested)]);
            dir_hashes.put_all(&written)?;

            assert_eq!(dir_hashes.read_all()?, written);
            assert_eq!(dir_hashes.get(Path::new(""))?, Some(root));
            assert_eq!(dir_hashes.get(Path::new("a/b"))?, Some(nested));
            assert_eq!(dir_hashes.get(Path::new("nope"))?, None);

            // A put adds to what is stored; a replace is the whole contents.
            let added = MerkleHash::new(0x3);
            dir_hashes.put(Path::new("c"), added)?;
            assert_eq!(dir_hashes.read_all()?.len(), 3);

            dir_hashes.replace_all(&HashMap::from([(PathBuf::from("c"), added)]))?;
            assert_eq!(
                dir_hashes.read_all()?,
                HashMap::from([(PathBuf::from("c"), added)]),
                "replace_all must leave exactly what it was given"
            );

            dir_hashes.delete(Path::new("c"))?;
            assert!(dir_hashes.read_all()?.is_empty());

            // Reopening must see the same contents, so nothing was left only in memory.
            dir_hashes.put(Path::new("after/reopen"), added)?;
            assert_eq!(
                DirHashes::open_existing(&repo, commit_id)?.get(Path::new("after/reopen"))?,
                Some(added)
            );
            Ok(())
        })
    }

    /// The wire payload must carry a commit's dir hashes between repositories on different
    /// engines, which is the whole point of sending the hashes rather than the store's files.
    #[test]
    fn test_dir_hashes_round_trip_over_the_wire_between_engines() -> Result<(), OxenError> {
        test::run_empty_dir_test(|repo_dir| {
            let commit_id = "deadbeef";
            let written = HashMap::from([
                (PathBuf::from(""), MerkleHash::new(0x1)),
                (PathBuf::from("a/b"), MerkleHash::new(0x2)),
            ]);

            for sender_backend in KvBackend::ALL {
                for receiver_backend in KvBackend::ALL {
                    let on = |backend: KvBackend, side: &str| {
                        repositories::init_with_backends(
                            repo_dir.join(format!("{side}-{sender_backend}-{receiver_backend}")),
                            RepoBackends {
                                key_value: backend,
                                ..Default::default()
                            },
                        )
                    };
                    let sender = on(sender_backend, "sender")?;
                    let receiver = on(receiver_backend, "receiver")?;
                    DirHashes::open(&sender, commit_id).put_all(&written)?;

                    // What a sender serializes must survive the round trip through JSON, since
                    // that is what actually crosses between the two.
                    let sent = to_wire(&sender, commit_id)?;
                    let json = serde_json::to_string(&sent)?;
                    from_wire(&receiver, &serde_json::from_str(&json)?)?;

                    assert_eq!(
                        DirHashes::open_existing(&receiver, commit_id)?.read_all()?,
                        written,
                        "{sender_backend} to {receiver_backend} must carry the same dir hashes"
                    );
                }
            }
            Ok(())
        })
    }

    /// A commit with no dir hashes has to serialize as an empty set rather than failing, since a
    /// range being sent can cover one.
    #[test]
    fn test_a_commit_without_dir_hashes_sends_an_empty_set() -> Result<(), OxenError> {
        test::run_empty_dir_test(|repo_dir| {
            let repo = repositories::init(repo_dir)?;
            assert!(to_wire(&repo, "deadbeef")?.dir_hashes.is_empty());
            Ok(())
        })
    }

    /// The file-copying transfers must take a repository on the engine that wrote the files they
    /// copy, and refuse one on any other, rather than shipping files its peer would misread.
    #[test]
    fn test_only_rocksdb_repos_may_transfer_dir_hashes() -> Result<(), OxenError> {
        test::run_empty_dir_test(|repo_dir| {
            for backend in KvBackend::ALL {
                let repo = repositories::init_with_backends(
                    repo_dir.join(backend.to_string()),
                    RepoBackends {
                        key_value: backend,
                        ..Default::default()
                    },
                )?;
                let transferable = check_transferable(&repo);
                if backend == KvBackend::Rocksdb {
                    assert!(transferable.is_ok(), "rocksdb repos must still transfer");
                } else {
                    assert!(
                        matches!(
                            transferable,
                            Err(OxenError::DirHashTransferUnsupportedBackend { .. })
                        ),
                        "a {backend} repo must be refused, got {transferable:?}"
                    );
                }
            }
            Ok(())
        })
    }

    #[test]
    fn test_dir_hashes_round_trip_on_rocksdb() -> Result<(), OxenError> {
        round_trips_on(KvBackend::Rocksdb)
    }

    #[test]
    fn test_dir_hashes_round_trip_on_lmdb() -> Result<(), OxenError> {
        round_trips_on(KvBackend::Lmdb)
    }

    #[test]
    fn test_dir_hashes_round_trip_on_redb() -> Result<(), OxenError> {
        round_trips_on(KvBackend::Redb)
    }

    /// Keys older clients wrote — backslash separators from Windows, and a trailing separator
    /// from a workspace directory move — must read back as the slash path a lookup asks for, and
    /// the plain key must win when a commit holds both shapes for one directory.
    #[test]
    fn test_legacy_keys_are_healed_on_read() -> Result<(), OxenError> {
        test::run_empty_dir_test(|repo_dir| {
            let repo = repositories::init(repo_dir)?;
            let commit_id = "deadbeef";
            let slashed = MerkleHash::new(0xaa);
            let plain = MerkleHash::new(0xbb);
            let windows = MerkleHash::new(0xcc);

            let dir_hashes = DirHashes::open(&repo, commit_id);
            dir_hashes
                .store
                .put(b"moved/", slashed.to_string().as_bytes())?;
            dir_hashes
                .store
                .put(b"moved", plain.to_string().as_bytes())?;
            dir_hashes
                .store
                .put(b"a\\b", windows.to_string().as_bytes())?;

            let read = dir_hashes.read_all()?;
            assert_eq!(
                read.get(Path::new("moved")),
                Some(&plain),
                "the key without a trailing separator is the one the commit kept current"
            );
            assert_eq!(
                read.get(Path::new("a/b")),
                Some(&windows),
                "a backslash key must be readable as the slash path a lookup uses"
            );
            Ok(())
        })
    }
}

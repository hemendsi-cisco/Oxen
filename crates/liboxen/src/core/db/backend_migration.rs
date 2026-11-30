//! Converting a repository's metadata, or a server's name table, from one engine to another.
//!
//! Each engine writes its own on-disk format, so the engine a store was created on is the only one
//! that can read it. Changing `key_value_backend` or `merkle_node_backend` on a repository that
//! already has data therefore does not convert anything on its own — it makes the repository
//! refuse to open, with [`OxenError::KeyValueBackendMismatch`] or
//! [`OxenError::MerkleNodeBackendMismatch`]. This is what converts it, and what then records the
//! engine it is on.
//!
//! # Running it
//!
//! With nothing else touching the repository: a store is read, rewritten, and swapped into place,
//! and a reader holding the old store across the swap would be reading files that no longer back
//! anything. `oxen-server migrate-backend` says so and is meant to run with the server stopped.
//!
//! # Interruption
//!
//! Every step is re-runnable. A store already on the target engine is skipped, a half-written
//! store is left under a `.migrating-<engine>` name that the next run removes before starting
//! over, and the repository's config records the new engine only once every one of its stores is
//! converted. An interrupted run therefore leaves a repository that either opens on its old engine
//! or reports a mismatch naming the engine to finish converting to, and re-running finishes it.

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::repository_config::RepositoryConfig;
use crate::constants::{HISTORY_DIR, OXEN_HIDDEN_DIR};
use crate::core::db::kv::backend::backend_at;
use crate::core::db::kv::{KvBackend, KvEngine, KvEngineExt, backend};
use crate::core::db::merkle_node::MerkleNodeBackend;
use crate::core::db::merkle_node::merkle_node_store::{
    MerkleNodeStore, node_store_on, nodes_dir_for, nodes_on_disk,
};
use crate::core::db::repo_backends::RepoBackends;
use crate::error::OxenError;
use crate::model::MerkleHash;
use crate::repositories::name_table;
use crate::util;

/// Entries copied in one transaction. Bounds how much of a store is held in memory at once, since
/// a scan borrows what it reads and the entries have to be collected before they can be written.
const BATCH_ENTRIES: usize = 10_000;

/// Nodes copied in one transaction. Smaller than [`BATCH_ENTRIES`] because a node carries its
/// blobs rather than a short value, so a batch of them holds far more bytes.
const BATCH_NODES: usize = 1_000;

/// What a conversion changed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BackendMigrationStats {
    /// Stores read on one engine and rewritten on another. A store already on the target engine,
    /// or absent, is not counted.
    pub stores_converted: usize,
    /// Entries copied across every converted store.
    pub entries_copied: u64,
}

impl BackendMigrationStats {
    /// Whether the migration had anything to do.
    pub fn is_empty(&self) -> bool {
        self.stores_converted == 0
    }

    fn add(&mut self, converted: Option<u64>) {
        if let Some(entries) = converted {
            self.stores_converted += 1;
            self.entries_copied += entries;
        }
    }
}

/// A store to convert: where it lives, and how to open it on a given engine.
///
/// The constructor comes from the store's own module, which is what knows the map size and
/// database name LMDB needs, so none of that has to be restated here.
struct StoreToConvert {
    dir: PathBuf,
    open: fn(&Path, KvBackend) -> Arc<dyn KvEngine>,
}

/// Every key-value store belonging to `repo_path`.
///
/// A store that is not on disk is listed anyway and skipped during the conversion, so adding one
/// here costs nothing for a repository that has never written it.
fn repo_stores(repo_path: &Path) -> Vec<StoreToConvert> {
    let mut stores = vec![
        StoreToConvert {
            dir: crate::core::refs::ref_manager::refs_dir(repo_path),
            open: crate::core::refs::ref_manager::refs_store_at,
        },
        StoreToConvert {
            dir: crate::core::staged::staged_db_manager::staged_dir(repo_path),
            open: crate::core::staged::staged_db_manager::staged_store_at,
        },
        StoreToConvert {
            dir: crate::core::merge::conflict_store::conflicts_dir(repo_path),
            open: crate::core::merge::conflict_store::conflicts_store,
        },
        StoreToConvert {
            dir: crate::core::workspaces::workspace_name_index::index_dir_at(repo_path),
            open: crate::core::workspaces::workspace_name_index::name_index_store_at,
        },
        StoreToConvert {
            dir: crate::core::v_latest::commits::commit_count_dir(repo_path),
            open: crate::core::v_latest::commits::commit_count_store,
        },
    ];
    // One per commit, so these are found by walking rather than named.
    stores.extend(dir_hashes_stores(repo_path));
    stores
}

/// The dir-hashes store of every commit in `repo_path`, found by walking `history/`.
///
/// Walked rather than read from the commit history, because a repository being converted has to
/// be readable on neither engine in particular: the directories are there whatever wrote them.
fn dir_hashes_stores(repo_path: &Path) -> Vec<StoreToConvert> {
    let history = repo_path.join(OXEN_HIDDEN_DIR).join(HISTORY_DIR);
    let Ok(entries) = std::fs::read_dir(&history) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| {
            let entry = entry.ok()?;
            // A commit id names the directory; anything else under `history/` is not a commit.
            let commit_id = entry.file_name().into_string().ok()?;
            commit_id.parse::<MerkleHash>().ok()?;
            Some(StoreToConvert {
                dir: crate::core::db::dir_hashes::dir_hashes_store::dir_hash_db_path_from_dirs(
                    &history, &commit_id,
                ),
                open: crate::core::db::dir_hashes::dir_hashes_store::dir_hashes_store_at,
            })
        })
        .collect()
}

/// Reads the store at `store.dir` on the engine that wrote it and rewrites it on `to`, reporting
/// how many entries moved, or `None` where there was nothing to convert.
///
/// The rewrite lands beside the store and is swapped in once it is complete, so an interrupted
/// run never leaves a partly-written store where the real one belongs.
fn convert_store(store: &StoreToConvert, to: KvBackend) -> Result<Option<u64>, OxenError> {
    let dir = store.dir.as_path();
    let Some(name) = dir.file_name().and_then(|name| name.to_str()) else {
        return Err(OxenError::internal_error(format!(
            "Cannot convert the store at {dir:?}, whose directory has no usable name"
        )));
    };
    let staging = dir.with_file_name(format!("{name}.migrating-{to}"));
    let replaced = dir.with_file_name(format!("{name}.replaced"));
    finish_interrupted_swap(dir, &replaced)?;

    let Some(from) = backend_at(dir) else {
        // Nothing written yet. The store is created on the configured engine when something first
        // writes it, so there is nothing to convert.
        return Ok(None);
    };
    if from == to {
        return Ok(None);
    }

    // A previous run may have been interrupted part way through writing this; its contents are
    // whatever that run had copied, so it is started over rather than resumed.
    if staging.exists() {
        backend::forget(&staging);
        util::fs::remove_dir_all(&staging)?;
    }

    let entries = {
        let source = (store.open)(dir, from);
        let target = (store.open)(&staging, to);
        // Created before anything is copied, so a store that exists but holds nothing — a repo
        // with no merge in progress has one — still ends up on the target engine rather than
        // leaving nothing to swap in.
        target.open()?;
        copy_entries(source.as_ref(), target.as_ref())?
    };

    // Both handles are dropped, and both registries evicted, before the directories move: a
    // kept-warm handle holds its files open, and one opened while the move runs would keep the
    // old files open after it.
    backend::forget(dir);
    backend::forget(&staging);
    let swapped = swap_in(dir, &staging, &replaced);
    backend::forget(dir);
    backend::forget(&staging);
    swapped?;

    Ok(Some(entries))
}

/// Puts the store at `dir` back together after a run that stopped mid-swap.
///
/// [`swap_in`] moves the old store aside before it moves the new one in, so a run that stops
/// between the two leaves nothing at `dir` and the only copy of the data under `replaced`. Were
/// that left alone, the next run would find no store at `dir`, read it as one never written, and
/// skip a repository whose refs are sitting beside it.
fn finish_interrupted_swap(dir: &Path, replaced: &Path) -> Result<(), OxenError> {
    if !replaced.exists() {
        return Ok(());
    }
    backend::forget(replaced);
    if dir.exists() {
        // The swap got far enough to put the new store in place, so what is aside is the old one
        // and removing it is all that was left to do.
        return util::fs::remove_dir_all(replaced);
    }
    let restored = util::fs::rename(replaced, dir);
    backend::forget(dir);
    backend::forget(replaced);
    restored?;
    Ok(())
}

/// Replaces the store at `dir` with the one at `staging`.
///
/// The old store is moved aside rather than removed outright, so the window in which `dir` holds
/// nothing is a rename long and the data is recoverable throughout it; see
/// [`finish_interrupted_swap`]. It is removed once the new store is in place rather than kept: it
/// is the same data in another format, and a repository carrying a copy of every store would
/// surprise an operator counting on disk.
fn swap_in(dir: &Path, staging: &Path, replaced: &Path) -> Result<(), OxenError> {
    util::fs::rename(dir, replaced)?;
    util::fs::rename(staging, dir)?;
    backend::forget(replaced);
    util::fs::remove_dir_all(replaced)
}

/// Copies every entry from `source` into `target`, in batches, reporting how many moved.
fn copy_entries(source: &dyn KvEngine, target: &dyn KvEngine) -> Result<u64, OxenError> {
    let mut copied = 0u64;
    // A scan borrows what it reads, so each batch is collected before it is written.
    let mut batch: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        batch.clear();
        let resume_after = after.take();
        source.scan(&mut |key, value| {
            if let Some(resume_after) = &resume_after
                && key <= resume_after.as_slice()
            {
                return Ok(ControlFlow::Continue(()));
            }
            batch.push((key.to_vec(), value.to_vec()));
            if batch.len() >= BATCH_ENTRIES {
                return Ok(ControlFlow::Break(()));
            }
            Ok(ControlFlow::Continue(()))
        })?;
        if batch.is_empty() {
            return Ok(copied);
        }
        target.with_batch(|writer| {
            for (key, value) in &batch {
                writer.put(key, value);
            }
            Ok::<_, OxenError>(())
        })?;
        copied += batch.len() as u64;
        // Keys sort, and a scan visits them in order, so the last key of this batch is where the
        // next one picks up.
        after = batch.last().map(|(key, _)| key.clone());
    }
}

/// Converts every key-value store of the repository at `repo_path` to `to`.
fn convert_kv_stores(repo_path: &Path, to: KvBackend) -> Result<BackendMigrationStats, OxenError> {
    let mut stats = BackendMigrationStats::default();
    for store in repo_stores(repo_path) {
        stats.add(convert_store(&store, to)?);
    }
    Ok(stats)
}

/// Converts the Merkle node store of the repository at `repo_path` to `to`.
///
/// Goes through the [`MerkleNodeStore`] trait rather than copying entries the way a key-value
/// store is copied: the LMDB node store has a layout of its own rather than sitting on the
/// key-value seam, so the two engines do not agree on bytes, only on nodes.
///
/// Each engine's node store has a directory of its own, so the new one is written beside the old
/// and the old is removed once every node is across.
fn convert_merkle_nodes(
    repo_path: &Path,
    to: MerkleNodeBackend,
) -> Result<BackendMigrationStats, OxenError> {
    let mut stats = BackendMigrationStats::default();
    let Some(from) = nodes_on_disk(repo_path) else {
        return Ok(stats);
    };
    if from == to {
        return Ok(stats);
    }

    let source_dir = nodes_dir_for(repo_path, from);
    let target_dir = nodes_dir_for(repo_path, to);
    // Whatever a previous run left is started over, as for a key-value store.
    if target_dir.exists() {
        backend::forget(&target_dir);
        util::fs::remove_dir_all(&target_dir)?;
    }

    let copied = {
        let source = node_store_on(repo_path, from)?;
        let target = node_store_on(repo_path, to)?;
        copy_nodes(source.as_ref(), target.as_ref())?
    };

    backend::forget(&source_dir);
    backend::forget(&target_dir);
    let removed = util::fs::remove_dir_all(&source_dir);
    backend::forget(&source_dir);
    removed?;

    stats.add(Some(copied));
    Ok(stats)
}

/// Copies every node from `source` into `target`, in batches, reporting how many moved.
fn copy_nodes(
    source: &dyn MerkleNodeStore,
    target: &dyn MerkleNodeStore,
) -> Result<u64, OxenError> {
    let hashes = source.list_hashes()?;
    let mut copied = 0u64;
    for batch in hashes.chunks(BATCH_NODES) {
        let mut nodes = Vec::with_capacity(batch.len());
        for hash in batch {
            nodes.push((*hash, source.read_node(hash)?, source.read_children(hash)?));
        }
        // `true`, so a re-run after an interrupted one replaces whatever it had written rather
        // than leaving a node half-copied.
        target.write_nodes(nodes, true)?;
        copied += batch.len() as u64;
    }
    Ok(copied)
}

/// Converts the repository at `repo_path` onto `target`, and records the engines it is now on.
///
/// Re-runnable: a store already on its target engine is left alone, so a run interrupted part way
/// is finished by running it again.
///
/// Takes a path rather than a `LocalRepository` because a repository whose config has already been
/// pointed at the new engine refuses to load, and that is exactly the repository this has to fix.
///
/// # Errors
/// Leaves the config recording the old engines where any store fails to convert, so the
/// repository goes on being served as it was.
pub fn migrate_repo(
    repo_path: &Path,
    key_value: Option<KvBackend>,
    merkle_node: Option<MerkleNodeBackend>,
) -> Result<BackendMigrationStats, OxenError> {
    let config_path = repo_path.join(OXEN_HIDDEN_DIR).join("config.toml");
    let mut config = RepositoryConfig::from_file(&config_path)?;

    // A seam the caller did not name stays on the engine the repository records, so converting
    // one seam never moves the other. A config predating a field records nothing, which reads as
    // the engine such a repository was written on.
    let target = RepoBackends {
        key_value: key_value.or(config.key_value_backend).unwrap_or_default(),
        merkle_node: merkle_node
            .or(config.merkle_node_backend)
            .unwrap_or_default(),
    };

    let mut stats = convert_kv_stores(repo_path, target.key_value)?;
    let nodes = convert_merkle_nodes(repo_path, target.merkle_node)?;
    stats.stores_converted += nodes.stores_converted;
    stats.entries_copied += nodes.entries_copied;

    // Last, so a run that fails part way leaves a config naming an engine some store is still on,
    // which is what makes the mismatch error point at a repository worth re-running rather than at
    // one with nothing left to convert.
    config.key_value_backend = Some(target.key_value);
    config.merkle_node_backend = Some(target.merkle_node);
    config.save(&config_path)?;

    Ok(stats)
}

/// Converts the name table under `sync_dir` onto `to`.
///
/// The engine is read off the table itself rather than from configuration, so this is what a
/// server's `name_table_backend` needs for a table that already exists.
pub fn migrate_name_table(
    sync_dir: &Path,
    to: KvBackend,
) -> Result<BackendMigrationStats, OxenError> {
    let mut stats = BackendMigrationStats::default();
    stats.add(convert_store(
        &StoreToConvert {
            dir: name_table::name_table_dir(sync_dir),
            open: name_table::name_table_store_at,
        },
        to,
    )?);
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::db::dir_hashes::dir_hashes_store::DirHashes;
    use crate::model::LocalRepository;
    use crate::{repositories, test};

    /// Seeds a repository with a commit over a nested directory, so the conversion has refs,
    /// nodes, and dir hashes to carry across.
    async fn seeded_repo(repo_dir: &Path) -> Result<LocalRepository, OxenError> {
        let repo = repositories::init(repo_dir)?;
        test::write_txt_file_to_path(repo.path.join("a.txt"), "alpha")?;
        let nested = repo.path.join("nested");
        util::fs::create_dir_all(&nested)?;
        test::write_txt_file_to_path(nested.join("b.txt"), "beta")?;
        repositories::add(&repo, &repo.path).await?;
        Ok(repo)
    }

    /// A repository's whole contents must survive a conversion to another engine and still be
    /// readable through the ordinary API, which loading it on its new config is half of: a
    /// repository whose stores are on an engine its config does not name is refused.
    async fn repo_survives_conversion_to(target: RepoBackends) -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|repo_dir| async move {
            let repo = seeded_repo(&repo_dir).await?;
            let commit = repositories::commit(&repo, "seed")?;
            let branches_before = repositories::branches::list(&repo).await?.len();
            let dir_hashes_before = DirHashes::open_existing(&repo, &commit.id)?.read_all()?;
            let nodes_before = repo.merkle_node_store().list_hashes()?.len();
            assert!(!dir_hashes_before.is_empty() && nodes_before > 0);
            drop(repo);

            let stats = migrate_repo(&repo_dir, Some(target.key_value), Some(target.merkle_node))?;
            assert!(
                !stats.is_empty(),
                "a repository on another engine must have stores to convert"
            );

            let repo = LocalRepository::from_dir(&repo_dir)?;
            assert_eq!(repo.kv_backend(), target.key_value);
            assert_eq!(
                repositories::commits::head_commit(&repo)?.id,
                commit.id,
                "the converted refs must still resolve HEAD"
            );
            assert_eq!(
                repositories::branches::list(&repo).await?.len(),
                branches_before
            );
            assert_eq!(
                repo.merkle_node_store().list_hashes()?.len(),
                nodes_before,
                "every merkle node must come across"
            );
            assert!(
                repositories::tree::get_root_with_children(&repo, &commit)?.is_some(),
                "the converted node store must still serve the commit's tree"
            );
            assert_eq!(
                DirHashes::open_existing(&repo, &commit.id)?.read_all()?,
                dir_hashes_before,
                "every commit's dir hashes must come across"
            );
            drop(repo);

            assert!(
                migrate_repo(&repo_dir, Some(target.key_value), Some(target.merkle_node))?
                    .is_empty(),
                "a repository already on the target engine has nothing to convert"
            );
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn test_a_repo_converts_to_redb() -> Result<(), OxenError> {
        repo_survives_conversion_to(RepoBackends {
            key_value: KvBackend::Redb,
            merkle_node: MerkleNodeBackend::Redb,
        })
        .await
    }

    #[tokio::test]
    async fn test_a_repo_converts_to_lmdb() -> Result<(), OxenError> {
        repo_survives_conversion_to(RepoBackends {
            key_value: KvBackend::Lmdb,
            merkle_node: MerkleNodeBackend::Lmdb,
        })
        .await
    }

    /// Converting back must restore the engines the repository started on, so a fleet moved onto
    /// a new engine can be moved off it again.
    #[tokio::test]
    async fn test_a_repo_converts_back_to_the_engines_it_started_on() -> Result<(), OxenError> {
        test::run_empty_dir_test_async(|repo_dir| async move {
            let repo = seeded_repo(&repo_dir).await?;
            let commit = repositories::commit(&repo, "seed")?;
            let started_on = RepoBackends {
                key_value: repo.kv_backend(),
                merkle_node: MerkleNodeBackend::Lmdb,
            };
            drop(repo);

            migrate_repo(
                &repo_dir,
                Some(KvBackend::Redb),
                Some(MerkleNodeBackend::Redb),
            )?;
            migrate_repo(
                &repo_dir,
                Some(started_on.key_value),
                Some(started_on.merkle_node),
            )?;

            let repo = LocalRepository::from_dir(&repo_dir)?;
            assert_eq!(repo.kv_backend(), started_on.key_value);
            assert_eq!(repositories::commits::head_commit(&repo)?.id, commit.id);
            assert!(repositories::tree::get_root_with_children(&repo, &commit)?.is_some());
            Ok(())
        })
        .await
    }

    /// The name table's entries must survive a conversion, and the table must then be read on its
    /// new engine without anything being told which that is.
    #[test]
    fn test_the_name_table_converts_between_engines() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let cats = uuid::Uuid::new_v4();
            let dogs = uuid::Uuid::new_v4();
            {
                let table = name_table::NameTable::new(sync_dir);
                table.claim("ox", "cats", cats)?;
                table.claim("zoo", "dogs", dogs)?;
            }
            assert_eq!(
                name_table::name_table_backend(sync_dir),
                name_table::DEFAULT_NAME_TABLE_BACKEND
            );

            let stats = migrate_name_table(sync_dir, KvBackend::Redb)?;
            assert_eq!(stats.stores_converted, 1);
            assert_eq!(stats.entries_copied, 2);

            assert_eq!(
                name_table::name_table_backend(sync_dir),
                KvBackend::Redb,
                "the converted table must report the engine it is now on"
            );
            let table = name_table::NameTable::new(sync_dir);
            assert_eq!(table.get("ox", "cats")?, Some(cats));
            assert_eq!(table.get("zoo", "dogs")?, Some(dogs));
            drop(table);

            assert!(
                migrate_name_table(sync_dir, KvBackend::Redb)?.is_empty(),
                "a table already on the target engine has nothing to convert"
            );
            Ok(())
        })
    }

    /// A store larger than one batch must come across whole, since the copy resumes from the last
    /// key of each batch rather than re-reading from the start.
    #[test]
    fn test_a_store_larger_than_one_batch_converts_whole() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let claimed: Vec<(String, uuid::Uuid)> = {
                let table = name_table::NameTable::on(sync_dir, KvBackend::Rocksdb);
                (0..BATCH_ENTRIES + 25)
                    .map(|n| {
                        let name = format!("repo-{n:06}");
                        let uuid = uuid::Uuid::new_v4();
                        table.claim("ox", &name, uuid).map(|_| (name, uuid))
                    })
                    .collect::<Result<_, OxenError>>()?
            };

            let stats = migrate_name_table(sync_dir, KvBackend::Redb)?;
            assert_eq!(stats.entries_copied, claimed.len() as u64);

            let table = name_table::NameTable::new(sync_dir);
            for (name, uuid) in &claimed {
                assert_eq!(
                    table.get("ox", name)?,
                    Some(*uuid),
                    "{name} must survive a conversion spanning several batches"
                );
            }
            Ok(())
        })
    }

    /// A run that stops between moving the old store aside and moving the new one in leaves the
    /// only copy of the data under the aside name. The next run has to put it back rather than
    /// read the gap as a store never written and skip it.
    #[test]
    fn test_a_run_interrupted_mid_swap_is_finished_by_the_next_one() -> Result<(), OxenError> {
        test::run_empty_dir_test(|sync_dir| {
            let repo = uuid::Uuid::new_v4();
            {
                let table = name_table::NameTable::new(sync_dir);
                table.claim("ox", "cats", repo)?;
            }

            // Stand in for a run that stopped after the first of `swap_in`'s two renames.
            let dir = name_table::name_table_dir(sync_dir);
            let replaced = dir.with_file_name("name_table.replaced");
            backend::forget(&dir);
            util::fs::rename(&dir, &replaced)?;
            assert!(!dir.exists() && replaced.exists());

            let stats = migrate_name_table(sync_dir, KvBackend::Redb)?;
            assert_eq!(
                stats.entries_copied, 1,
                "the entry must be recovered, not lost"
            );
            assert!(
                !replaced.exists(),
                "the old store must be removed once the new one is in place"
            );
            assert_eq!(
                name_table::NameTable::new(sync_dir).get("ox", "cats")?,
                Some(repo)
            );
            Ok(())
        })
    }
}

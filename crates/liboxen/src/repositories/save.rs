use std::{
    fs::File,
    path::{Path, PathBuf},
};

use bytesize::ByteSize;
use flate2::Compression;
use flate2::write::GzEncoder;
use std::io::Write;
use tempfile::TempDir;
use walkdir::WalkDir;

use crate::constants::{NODES_LMDB_DIR, OXEN_HIDDEN_DIR, REFS_DIR, STAGED_DIR, TREE_DIR};
use crate::core;
use crate::core::refs::ref_manager;
use crate::core::staged::staged_db_manager;
use crate::{error::OxenError, model::LocalRepository, util};

pub fn save(repo: &LocalRepository, dst_path: &Path) -> Result<(), OxenError> {
    let output_path = if !dst_path.exists() {
        dst_path.to_path_buf()
    } else {
        match (dst_path.is_file(), dst_path.is_dir()) {
            (true, false) => dst_path.to_path_buf(),
            (false, true) => dst_path.join("oxen-archive.tar.gz"),
            _ => return Err(OxenError::basic_str(dst_path.to_str().unwrap())),
        }
    };

    // Close DB instances before we tar it.
    core::staged::remove_from_cache_with_children(&repo.path)?;
    core::refs::remove_from_cache(&repo.path)?;

    let oxen_dir = util::fs::oxen_hidden_dir(&repo.path);
    let tar_subdir = Path::new(OXEN_HIDDEN_DIR);

    // A live database's files can shift under the archiver: an LMDB env's `data.mdb` is mmapped,
    // and a key-value store rewrites its own as it compacts. Each is archived from a
    // point-in-time-consistent snapshot instead. The temp dir lives on the repo's filesystem so no
    // snapshot copy crosses a device boundary.
    let snapshot_tmp = TempDir::new_in(&repo.path)?;
    let data_file = repo
        .merkle_node_store()
        .snapshot_for_archive(snapshot_tmp.path())?;

    // The refs and staged stores are the ones written while a repository is in use. The per-commit
    // stores under `history` are written once when the commit is made and only read afterwards, so
    // the walk below archives those in place.
    let live_stores = [
        (
            REFS_DIR,
            ref_manager::refs_store(&repo.path, repo.kv_backend()),
        ),
        (
            STAGED_DIR,
            staged_db_manager::staged_store(&repo.path, repo.kv_backend()),
        ),
    ];
    let mut store_snapshots = Vec::new();
    for (name, store) in &live_stores {
        if store.exists() {
            store_snapshots.push((*name, store.snapshot_to(&snapshot_tmp.path().join(name))?));
        }
    }

    let enc = GzEncoder::new(Vec::new(), Compression::default());
    let mut tar = tar::Builder::new(enc);

    log::debug!("command::save compressing oxen dir at {oxen_dir:?} into tarball");

    println!("🐂 Compressing oxen repo at {:?}", repo.path);

    // Archive everything under `.oxen` except the live env directory, then splice the snapshot in
    // at its location so load reconstructs the store from it. Symlinks aren't tracked by Oxen, so
    // skip rather than follow them.
    let lmdb_env_dir = oxen_dir.join(TREE_DIR).join(NODES_LMDB_DIR);
    let snapshotted_dirs: Vec<PathBuf> = store_snapshots
        .iter()
        .map(|(name, _)| oxen_dir.join(name))
        .collect();
    for entry in WalkDir::new(&oxen_dir).into_iter().filter_entry(|e| {
        e.path() != lmdb_env_dir && !snapshotted_dirs.iter().any(|dir| e.path() == dir)
    }) {
        let entry = entry.map_err(|e| OxenError::basic_str(format!("save: walk error: {e}")))?;
        let path = entry.path();
        let metadata = entry
            .metadata()
            .map_err(|e| OxenError::basic_str(format!("save: metadata error: {e}")))?;
        if metadata.is_symlink() {
            continue;
        }
        let rel = path.strip_prefix(&oxen_dir).map_err(|e| {
            OxenError::basic_str(format!("save: failed to relativize {path:?}: {e}"))
        })?;
        let name = tar_subdir.join(rel);
        if metadata.is_dir() {
            tar.append_dir(&name, path)?;
        } else if metadata.is_file() {
            tar.append_path_with_name(path, &name)?;
        }
    }

    let file_name = data_file.file_name().ok_or_else(|| {
        OxenError::basic_str(format!("save: snapshot file has no name: {data_file:?}"))
    })?;
    let name = tar_subdir
        .join(TREE_DIR)
        .join(NODES_LMDB_DIR)
        .join(file_name);
    tar.append_path_with_name(&data_file, &name)?;

    // Splice each store's snapshot in at the live store's location, so a load reconstructs it
    // from a copy no write was in the middle of.
    for (store_name, snapshot) in &store_snapshots {
        tar.append_dir(tar_subdir.join(store_name), snapshot)?;
        for entry in WalkDir::new(snapshot) {
            let entry =
                entry.map_err(|e| OxenError::basic_str(format!("save: walk error: {e}")))?;
            if !entry.file_type().is_file() {
                continue;
            }
            let rel = entry.path().strip_prefix(snapshot).map_err(|e| {
                OxenError::basic_str(format!(
                    "save: failed to relativize {:?}: {e}",
                    entry.path()
                ))
            })?;
            tar.append_path_with_name(entry.path(), tar_subdir.join(store_name).join(rel))?;
        }
    }

    tar.finish()?;

    let buffer: Vec<u8> = tar.into_inner()?.finish()?;
    let total_size: u64 = u64::try_from(buffer.len()).unwrap_or(u64::MAX);
    log::debug!("command::save tarball size is {}", ByteSize(total_size));

    let mut file = File::create(output_path.clone())?;
    file.write_all(&buffer)?;

    println!("\n\n✅ Saved oxen repo to {output_path:?}\n\n");

    Ok(())
}

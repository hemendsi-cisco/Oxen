//! Reading an env whose database name is not known at compile time.
//!
//! Every store on this layer names its database as a `const`, which is what [`LmdbStore`] needs to
//! bind one at compile time. A tool pointed at a store directory has no such type: it has a path,
//! and has to work out what is inside. LMDB keeps the names of an env's named databases as the
//! keys of the unnamed database, so the name can be read back off the env itself.
//!
//! [`LmdbStore`]: super::store::LmdbStore

use bytes::Bytes;
use bytesize::ByteSize;
use heed::types::{DecodeIgnore, Str};
use std::ops::ControlFlow;
use std::path::Path;

use super::lmdb_db::LmdbDb;
use super::lmdb_env::{LmdbEnv, open_lmdb_env};
use super::lmdb_error::LmdbLayerError;
use super::txn::with_read_txn;

/// Map size an inspecting open reserves. Larger than any store's own, since the store's size is
/// not known here and a map size is an address-space reservation rather than committed memory.
/// An env opened with a map size smaller than the one that wrote it cannot read all of it.
const INSPECT_MAP_SIZE: ByteSize = ByteSize::gib(64);

/// Receives each key and value a scan visits, in key order, borrowing both for the call only.
/// Returning [`ControlFlow::Break`] ends the scan without an error.
pub type InspectVisitor<'a> =
    &'a mut dyn FnMut(&[u8], &[u8]) -> Result<ControlFlow<()>, LmdbLayerError>;

/// An env opened for reading, with the one database it holds bound.
pub struct Inspected {
    env: LmdbEnv,
    db: LmdbDb,
}

impl Inspected {
    /// Opens the env at `env_dir` and binds the database it holds.
    pub fn open(env_dir: &Path) -> Result<Self, LmdbLayerError> {
        let env = open_lmdb_env(env_dir, INSPECT_MAP_SIZE)?;
        let name = sole_database_name(&env)?;
        let db = super::lmdb_db::open_db(&env, &name)?;
        Ok(Inspected { env, db })
    }

    /// The value stored under `key`, if any.
    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>, LmdbLayerError> {
        with_read_txn(&self.env, |txn| self.db.get(txn, key))
    }

    /// Visits every entry in key order, stopping early on [`ControlFlow::Break`].
    pub fn scan(&self, visit: InspectVisitor<'_>) -> Result<(), LmdbLayerError> {
        with_read_txn(&self.env, |txn| {
            for item in self.db.prefix_iter(txn, b"")? {
                let (key, value) = item?;
                if visit(key, value)?.is_break() {
                    break;
                }
            }
            Ok(())
        })
    }
}

/// The name of the one database the env holds.
///
/// Every store on this layer puts exactly one database in an env, so finding none means the env
/// was created but never written, and finding several means something other than this layer wrote
/// it. Both are reported rather than guessed at, since picking one would print another store's
/// contents under the name the caller asked for.
fn sole_database_name(env: &LmdbEnv) -> Result<String, LmdbLayerError> {
    let names: Vec<String> = with_read_txn(env, |txn| {
        // LMDB records the names of an env's named databases as the keys of its unnamed one.
        let unnamed = env
            .open_database::<Str, DecodeIgnore>(txn, None)
            .map_err(|source| LmdbLayerError::OpenDb {
                name: "<unnamed>".to_string(),
                source,
            })?;
        let Some(unnamed) = unnamed else {
            return Ok(Vec::new());
        };
        unnamed
            .iter(txn)
            .map_err(LmdbLayerError::Read)?
            .map(|item| {
                item.map(|(name, ())| name.to_string())
                    .map_err(LmdbLayerError::Read)
            })
            .collect::<Result<Vec<_>, _>>()
    })?;

    match names.len() {
        1 => Ok(names.into_iter().next().unwrap_or_default()),
        _ => Err(LmdbLayerError::NotOneDatabase { found: names }),
    }
}

/// Opens the env at `env_dir` long enough to prove what is in it, for tests and callers that only
/// need the name.
#[cfg(test)]
pub(crate) fn database_name_at(env_dir: &Path) -> Result<String, LmdbLayerError> {
    sole_database_name(&open_lmdb_env(env_dir, INSPECT_MAP_SIZE)?)
}

/// Opens or creates `name` in the env at `env_dir`, so a type that fixes its database at compile
/// time is not needed to write one.
#[cfg(test)]
pub(crate) fn write_entry(
    env_dir: &Path,
    name: &str,
    key: &[u8],
    value: &[u8],
) -> Result<(), LmdbLayerError> {
    let env = open_lmdb_env(env_dir, INSPECT_MAP_SIZE)?;
    let db = super::lmdb_db::open_db(&env, name)?;
    super::txn::with_write_txn(&env, |txn| db.put(txn, key, value))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An env's database is found by name without the name being known up front, and its entries
    /// read back. An env holding no database, which is one created but never written, is reported
    /// rather than read as empty.
    #[test]
    fn test_the_database_name_is_read_off_the_env() {
        let dir = tempfile::tempdir().expect("create temp dir");

        let empty = dir.path().join("empty");
        std::fs::create_dir_all(&empty).expect("create dir");
        assert!(matches!(
            Inspected::open(&empty),
            Err(LmdbLayerError::NotOneDatabase { .. })
        ));

        let store = dir.path().join("store");
        std::fs::create_dir_all(&store).expect("create dir");
        write_entry(&store, "refs", b"main", b"abc123").expect("write");

        assert_eq!(database_name_at(&store).expect("name"), "refs");
        let inspected = Inspected::open(&store).expect("open");
        assert_eq!(
            inspected.get(b"main").expect("get").as_deref(),
            Some(b"abc123".as_slice())
        );
        assert_eq!(inspected.get(b"absent").expect("get"), None);

        let mut seen = Vec::new();
        inspected
            .scan(&mut |key, value| {
                seen.push((key.to_vec(), value.to_vec()));
                Ok(ControlFlow::Continue(()))
            })
            .expect("scan");
        assert_eq!(seen, vec![(b"main".to_vec(), b"abc123".to_vec())]);
    }
}

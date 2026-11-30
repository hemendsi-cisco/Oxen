//! Stands in for an engine this build was not compiled with.
//!
//! [`KvBackend`] keeps every variant whatever a build selects, so a `config.toml` naming an
//! engine still parses and a message can still name it. What a build drops is the engine's code
//! and its dependency, and [`create_kv_store`] hands back one of these in its place.
//!
//! Every operation fails with [`KvError::NotCompiled`] rather than panicking, so a build meeting
//! a repository it cannot read reports which engine it would need. Reaching one is normally
//! caught earlier: opening a repository checks its configured engine against the ones compiled
//! in, which is where an operator should see the error.
//!
//! [`KvBackend`]: super::KvBackend
//! [`create_kv_store`]: super::create_kv_store

use std::path::{Path, PathBuf};

use bytes::Bytes;

use super::{KvBackend, KvBatch, KvEngine, KvError, KvRead, KvTxn, ScanVisitor};

#[derive(Debug)]
pub(crate) struct NotCompiledKvEngine {
    backend: KvBackend,
}

impl NotCompiledKvEngine {
    pub(crate) fn new(backend: KvBackend) -> Self {
        NotCompiledKvEngine { backend }
    }

    fn err(&self) -> KvError {
        KvError::NotCompiled {
            backend: self.backend.to_string(),
        }
    }
}

impl KvRead for NotCompiledKvEngine {
    fn get(&self, _key: &[u8]) -> Result<Option<Bytes>, KvError> {
        Err(self.err())
    }

    fn prefix_scan(&self, _prefix: &[u8], _visit: ScanVisitor<'_>) -> Result<(), KvError> {
        Err(self.err())
    }
}

impl KvEngine for NotCompiledKvEngine {
    fn contains(&self, _key: &[u8]) -> Result<bool, KvError> {
        Err(self.err())
    }

    fn put(&self, _key: &[u8], _value: &[u8]) -> Result<(), KvError> {
        Err(self.err())
    }

    fn delete(&self, _key: &[u8]) -> Result<(), KvError> {
        Err(self.err())
    }

    fn open(&self) -> Result<(), KvError> {
        Err(self.err())
    }

    /// False whatever is on disk: this build cannot tell, and a caller asking an engine whether
    /// its own store is there is asking about the engine it got. Telling which engine wrote a
    /// directory is [`super::backend::backend_at`]'s job, and it reads the files rather than an
    /// engine.
    fn exists(&self) -> bool {
        false
    }

    fn sync(&self) -> Result<(), KvError> {
        Err(self.err())
    }

    fn snapshot_to(&self, _dst_dir: &Path) -> Result<PathBuf, KvError> {
        Err(self.err())
    }

    fn transact(
        &self,
        _body: &mut dyn FnMut(&mut dyn KvTxn) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        Err(self.err())
    }

    fn write_batch(
        &self,
        _body: &mut dyn FnMut(&mut dyn KvBatch) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        Err(self.err())
    }

    fn read_snapshot(
        &self,
        _body: &mut dyn FnMut(&dyn KvRead) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        Err(self.err())
    }
}

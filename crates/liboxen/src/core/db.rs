//! Interacting with the oxen databases
//!

use std::time::Duration;

pub mod backend_help;
pub mod backend_migration;
pub mod data_frames;
pub mod dir_hashes;
pub mod kv;
pub mod merkle_node;
pub mod repo_backends;

pub use repo_backends::{ConfiguredBackends, RepoBackends, backends_from_config_file};
pub(crate) mod weak_cache;

/// How long a weak-handle registry waits out a concurrent close before surfacing a LOCK error.
pub const OPEN_RETRIES: u32 = 100;
pub const OPEN_RETRY_INTERVAL: Duration = Duration::from_millis(2);

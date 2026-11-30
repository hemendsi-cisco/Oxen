//! One-shot tabular-engine extension installation.

use crate::core::db::data_frames::engine::{self, TabularConn};
use crate::error::OxenError;

/// Install the JSON extension into the tabular engine's user extensions directory so subsequent
/// connections load it without triggering the autoload flow. Does nothing in a build compiled
/// without an engine, which has no extensions to install.
///
/// Call once at startup before any parallel use of the engine. Concurrent first-use autoloads
/// race on the extension file's temp→final rename (`Could not move file: Access is
/// denied` on Windows, comparable timing hazards elsewhere); preinstalling closes that
/// window.
pub fn preload_extensions() -> Result<(), OxenError> {
    if !engine::is_compiled() {
        return Ok(());
    }
    let conn = TabularConn::open_in_memory().map_err(|e| {
        OxenError::basic_str(format!(
            "failed to open in-memory connection for extension preload: {e}"
        ))
    })?;
    conn.execute_batch("INSTALL json;")
        .map_err(|e| OxenError::basic_str(format!("failed to install the json extension: {e}")))
}

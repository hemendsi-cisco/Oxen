//! # oxen db list
//!
//! Print out values from an oxen database
//!
//! The engine a store runs on is read off the store's own files, so these commands work against a
//! repository on any of the engines a build supports without being told which.

use crate::core::db::kv::inspect;
use crate::error::OxenError;
use crate::model::merkle_tree::node::StagedMerkleTreeNode;
use crate::util::progress_bar::spinner_with_msg;

use std::ops::ControlFlow;
use std::path::Path;
use std::str;

/// List the key -> value pairs in a database
pub fn list(path: &Path, limit: Option<usize>) -> Result<(), OxenError> {
    let store = inspect::open(path)?;
    let mut count = 0;
    store.scan(&mut |key, value| {
        if limit.is_some_and(|limit| count >= limit) {
            return ControlFlow::Break(());
        }
        println!("{}\t{}", render_key(key), render_value(value));
        count += 1;
        ControlFlow::Continue(())
    })?;

    println!("{count} total entries");

    Ok(())
}

/// Count the values in a database
pub fn count(path: &Path) -> Result<usize, OxenError> {
    let store = inspect::open(path)?;
    let progress = spinner_with_msg(format!("Counting db at {path:?}"));
    let mut count = 0;
    store.scan(&mut |_, _| {
        count += 1;
        progress.inc(1);
        progress.set_message(format!("{count} entries"));
        ControlFlow::Continue(())
    })?;
    progress.finish_and_clear();
    Ok(count)
}

/// Get a value from a database
pub fn get(path: &Path, key: &str, dtype: Option<&str>) -> Result<String, OxenError> {
    let store = inspect::open(path)?;
    let encoded = match dtype {
        Some("u128") => key.parse::<u128>()?.to_le_bytes().to_vec(),
        _ => key.as_bytes().to_vec(),
    };

    match store.get(&encoded)? {
        Some(value) => Ok(match str::from_utf8(&value) {
            Ok(value) => value.to_string(),
            Err(_) => format!("<{} bytes>", value.len()),
        }),
        None => Err(OxenError::basic_str(format!(
            "Key {key} not found in the {} store at {path:?}",
            store.backend()
        ))),
    }
}

/// A key as text: its characters where it is UTF-8, the number where it is one of the 16-byte
/// little-endian `u128` keys the merkle stores use, and hex otherwise.
fn render_key(key: &[u8]) -> String {
    if let Ok(key) = str::from_utf8(key) {
        return key.to_string();
    }
    match <[u8; 16]>::try_from(key) {
        Ok(key) => u128::from_le_bytes(key).to_string(),
        Err(_) => hex::encode(key),
    }
}

/// A value as text: the staged node it frames where it is one, its characters where it is UTF-8,
/// and a placeholder otherwise, since a value's framing is the store's own and not known here.
fn render_value(value: &[u8]) -> String {
    if let Ok(node) = rmp_serde::from_slice::<StagedMerkleTreeNode>(value) {
        return node.to_string();
    }
    match str::from_utf8(value) {
        Ok(value) => value.to_string(),
        Err(_) => "<binary data>".to_string(),
    }
}

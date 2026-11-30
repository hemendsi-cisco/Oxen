//! The help text for the command-line arguments that choose a storage engine.
//!
//! Shared by `oxen` and `oxen-server` so that an argument naming a given store reads the same
//! whichever binary it is typed at, and so that the wording, and the set of engines a store
//! accepts, cannot drift between the two.
//!
//! Each argument's help is one of the store constants followed by the clause saying when this
//! command's value applies, since the same store is chosen at different moments by different
//! commands: `format!("{KEY_VALUE} {AT_CREATION}")`.

/// The value name every engine-valued argument shows, in place of clap's default, which is
/// derived from the field or argument name and so differs between two spellings of one choice.
pub const ENGINE_VALUE_NAME: &str = "ENGINE";

/// Each argument's long name is the `.oxen/config.toml` and server-config key it sets, so the
/// two spellings of a choice are the same word.
pub const KEY_VALUE_ARG: &str = "key-value-backend";
pub const MERKLE_NODE_ARG: &str = "merkle-node-backend";
pub const NAME_TABLE_ARG: &str = "name-table-backend";

pub const KEY_VALUE: &str = "The engine holding a repository's branches, staged entries, \
     workspace name index, merge conflicts, commit-count cache, and dir hashes: rocksdb, lmdb, \
     or redb.";

pub const MERKLE_NODE: &str = "The engine holding a repository's Merkle tree nodes: lmdb or redb.";

pub const NAME_TABLE: &str = "The engine holding the server's name table, which maps each \
     namespace/name to a repository UUID: rocksdb, lmdb, or redb.";

/// For a command that creates a repository.
pub const AT_CREATION: &str = "Fixed when the repository is created, since each engine writes \
     its own on-disk format. Defaults to the engine the store has always run on.";

/// For a command that converts a store already on disk.
pub const ON_CONVERSION: &str =
    "Converts what is already on disk. A store left unnamed stays on the engine it is on.";

/// For a command that may create the name table but never converts one.
pub const IF_TABLE_ABSENT: &str = "Used only if the name table does not exist yet: one already \
     on disk goes on being served on the engine that wrote it. Converting that one is \
     `oxen-server migrate-backend`.";

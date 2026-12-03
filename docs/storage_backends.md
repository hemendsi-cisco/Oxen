# Storage backends

Which engine holds which of a repository's data, which of those choices are configurable, and what a choice commits you to.

Oxen keeps four kinds of state, and each one is reached through its own seam with its own configuration key. The seams are independent: a repository can be on S3 version storage and RocksDB metadata, or local version storage and redb metadata, in any combination.

| Seam | Trait | Config key | Engines | Default |
| --- | --- | --- | --- | --- |
| Key-value metadata | `KvEngine` | `key_value_backend` | RocksDB, LMDB, redb | RocksDB |
| Merkle node store | `MerkleNodeStore` | `merkle_node_backend` | LMDB, redb | LMDB |
| Version storage | `VersionStore` | `storage` | local filesystem, S3 | local |
| Tabular query | `TabularConn` | — | DuckDB | DuckDB |

Each key-value engine, and the tabular engine, is also a Cargo feature, so a build can carry only what it runs on; see [Engines a build carries](#engines-a-build-carries) and [Tabular query (`duckdb`)](#tabular-query-duckdb).

The rest of this document covers each seam in turn, then the stores that sit outside all of them.

## Key-value metadata (`key_value_backend`)

`KvEngine` (`crates/liboxen/src/core/db/kv/engine.rs`) persists opaque bytes under opaque byte keys, ordered by key. Seven domain stores are written once over it, and none of them names a concrete engine: each asks `create_kv_store` for the engine the repository is configured for.

| Store | Holds | On disk | Engine |
| --- | --- | --- | --- |
| Refs | Branch names to commit IDs | `.oxen/refs/` | configured |
| Staged | Entries staged by `oxen add` | `.oxen/staged/` | configured |
| Merge conflicts | Conflicts left by a merge | `.oxen/merge/` | configured |
| Workspace name index | Workspace names to IDs | `.oxen/workspaces/workspace_name_index/` | configured |
| Commit-count cache | Commit counts per directory | `.oxen/cache/commit_count/` | configured |
| Dir hashes | Each directory's merkle hash, per commit | `.oxen/history/<commit>/dir_hashes/` | configured |
| Name table | Namespace/name to repository UUID, server-wide | `$SYNC_DIR/name_table/` | the engine that wrote it |

The name table is the one exception to how an engine is chosen. It is server-global rather than per-repository, so there is no repository config to read it from. Instead the engine is read off the table itself, from the marker file every engine writes, so a table already on disk goes on being served on the engine that wrote it whatever the configuration says. `name_table_backend` decides only what a table that does not exist yet is created on, and it defaults to LMDB, which is what every table written before the field was added is on. Since the engine on disk wins afterwards, every path that can create the table settles the engine before anything reads it: `oxen-server start` from its config, and the subcommands run with the server stopped from their own `--config` and `--name-table-backend` arguments.

### Changing a store's engine

Each engine writes its own on-disk format, so changing a setting converts nothing on its own — it makes the repository refuse to open, with the configured engine and the one that wrote the files both named. `oxen-server migrate-backend` (`core/db/backend_migration.rs`) is what converts a repository, and what then records the engine it is on.

It reads each store through the seam and writes the entries into a new store beside it, named `<store>.migrating-<engine>`, then swaps that in. The Merkle node store goes through the `MerkleNodeStore` trait rather than the key-value seam, since the LMDB node store has a layout of its own. Nothing is copied byte for byte, so no step depends on two engines agreeing on a file format.

The conversion needs the sync dir to itself, which `sync_dir::server_lock` enforces rather than leaving to the operator: a server holds the lock shared for as long as it runs and the migration takes it exclusively, so the two cannot overlap while servers still do not exclude each other. Nothing else would catch it — RocksDB and redb take file locks of their own, so a repository on them fails part way through, but an LMDB store is reachable from several processes at once by design and converts out from under a running server without anything failing.

Every step is re-runnable. A store already on the target engine is skipped, a half-written store is left under its `.migrating-` name for the next run to remove and start over, and a repository's config records the new engine only once every one of its stores is across — so a run interrupted part way leaves a repository that still refuses to open, which is what marks it as worth re-running.

The swap itself moves the old store aside under a `.replaced` name before moving the new one in, rather than removing it first, so the window in which a store's directory holds nothing is one rename long and the data is recoverable throughout it. A run finding a `.replaced` directory finishes the swap it belongs to: it puts the old store back if the new one never landed, and otherwise removes it. `docs/migrations.md` has the operator steps.

### Choosing an engine

A repository records its engine in its own `.oxen/config.toml`:

```toml
key_value_backend = "rocksdb"  # or "lmdb" or "redb"
```

A server sets what new repositories get, read once at startup, so no request can select the engine it is handled under. Both engines are set in the same section, and each field is independent:

```toml
[metadata]
key_value_backend = "rocksdb"   # or "lmdb" or "redb"
merkle_node_backend = "lmdb"    # or "redb"
```

For a local repository, `repositories::init_with_backends(path, backends)` takes a `RepoBackends` carrying both choices; plain `init` uses the defaults.

**`oxen clone` never chooses an engine.** It runs the clone on the engines the server reports holding that repository on, so both ends read it the same way, and takes no argument that could disagree with them. The server publishes them as `key_value_backend` and `merkle_node_backend` on `RepositoryView`, which `RemoteRepository::backends` reads. A server too old to send them leaves the clone on the defaults below, which are the engines every repository written before the fields existed is on. A clone against a server on an engine this build was compiled without fails with `KvError::NotCompiled`, naming the engine, rather than quietly landing somewhere else; see [Engines a build carries](#engines-a-build-carries).

**`oxen init` has no server to ask**, so it names the engines itself:

```bash
oxen init --key-value-backend redb --merkle-node-backend redb
oxen init --config /etc/oxen/server.toml
```

`--config` reads the `[metadata]` section of the same file and keys `oxen-server` reads, so one file serves both; sections and keys it does not recognize, including the server-only `name_table_backend`, are ignored. Each argument overrides `--config` for its own store, and a store neither names keeps its default. It is unrelated to `--config-dir`, which is where `oxen` keeps your user and auth config.

A library caller names the engines through `repositories::init_with_backends` or `init_with_storage_config`.

Every argument naming an engine, in `oxen-server`, is named for the config key it sets, so `--key-value-backend` sets `key_value_backend`. The help text is shared from `liboxen::core::db::backend_help` rather than written out per command, so the wording and the set of engines a store accepts cannot drift between them.

### What the choice commits you to

**The engine is fixed when the repository is created.** Each one writes its own on-disk format, so nothing can read another's stores. Editing `key_value_backend` on an existing repository converts nothing — it is refused on load with `OxenError::KeyValueBackendMismatch`, which the server returns as HTTP 400. The guard checks which engine actually wrote `.oxen/refs/` and compares it to the config, so a flipped setting cannot quietly present a populated repository as one with no branches and nothing staged.

**A config that predates the field reads as RocksDB**, which is what every repository created before the field existed is on.

### The engines

**RocksDB** is the default and what every pre-existing repository is on. One database per store directory. Writes have no transaction the library hands up, so `KvEngine::transact` builds a buffered overlay to give a body read-your-own-writes, and `write_batch` maps to a RocksDB write batch.

**LMDB** (through `heed`) gives a real transaction, so `transact` is one `RwTxn` and a body's reads see its own writes natively. Each store fixes a map size when it opens its env — 16 GiB for staged, 8 GiB for the name table, 4 GiB for merge conflicts, 1 GiB each for refs, the workspace name index, and the commit-count cache. LMDB rejects a zero-length key, and the seam allows one (the staged store keys the repository root as the empty path), so the LMDB engine stores the empty key under a single-NUL sentinel and decodes it back on the way out. The sentinel sorts before every key these stores use, so key order is preserved, and writing it literally is refused rather than silently aliasing.

**redb** is pure Rust and also gives a real transaction, so it works like LMDB rather than like RocksDB, with no map size to size up front. A store is one `store.redb` file inside the store's directory. Databases open in `ConcurrencyMode::MultiWriter` rather than redb's default, which locks the whole file against every other process: a redb store has to be reachable from more than one process the way an LMDB env is, or a second `oxen-server` on a sync dir could not so much as open the name table. The mode is a property of the handle rather than of the file, so every open goes through one constructor that asks for it. Opens still go through a `WeakDbCache` registry, which keeps a process to one handle per file so concurrent handles don't serialize against each other through file locking. Snapshots (used by `oxen save`) are copied entry by entry out of one read transaction rather than by copying the file, so an archive is a consistent point-in-time database even while the store stays in use.

### Shared filesystems and stale handles

Each engine caches its open handles — the redb and RocksDB registries keep 256 warm, and an engine instance holds its own until it is dropped — so a handle outlives the operation that opened it by design. On a local filesystem that is free: a file stays readable through an open descriptor even after its directory entry is removed. On NFS and EFS it is not. Once the inode is gone the kernel answers every read through that descriptor with `ESTALE`, and it never clears on its own.

Two servers on one shared sync dir reach this routinely, because the eviction that is supposed to prevent it (`forget` and `forget_prefix`, called around every move and removal) only reaches the calling process's registries. A placement, delete, or migration on one server says nothing to another server's cache.

So each engine recognizes the condition and drops the handle rather than failing the same way forever. `KvError::is_stale_handle` walks an error's source chain for an `ESTALE` `io::Error`, with a fallback to the message text for RocksDB, which stringifies its failures and keeps no chain to walk. What happens next depends on whose body the operation is running:

- An operation whose body belongs to the engine — `get`, `contains`, `put`, `delete`, `open`, and RocksDB's `sync` — drops the handle and runs once more against a freshly opened one, so the caller never sees the failure. It first checks the store still exists, since opening a store **creates** one, and a reopen after a peer removed the store would answer out of a new empty store instead of reporting what happened.
- An operation carrying a caller's body — `transact`, `write_batch`, `read_snapshot`, and the scans, whose visitor may already have been handed entries — drops the handle and returns `KvError::StaleHandle`. Re-running a body that may already have had an effect is not this layer's decision. `oxen-server` answers that with HTTP 503 rather than the 500 a read failure otherwise gets, since the next request opens the store again.

This makes a process recover on its own from a peer having moved a store. It is not coordination between the two: the repository gate in `core/repo_locks.rs`, the in-flight commit ids in `repositories/commits/commit_writer.rs`, and the upload registry in `repositories/versions/uploads.rs` are all process-local, so two servers writing to one repository are not serialized by anything above the engine's own single-writer rule.

### Engines a build carries

`rocksdb`, `lmdb`, and `redb` are Cargo features on `liboxen`, and `oxen-server`, the CLI, and the Python bindings each pass them through. All three are on by default, so an ordinary build reads a repository on any engine and nothing about an existing build or CI changes.

Dropping one drops its dependency, which is the whole saving — the code behind each engine is small, and what costs is building the engine itself. On a clean build `librocksdb-sys` takes about a minute, `lmdb-master-sys` and `heed` about twelve seconds between them, and `redb` about four, so a redb-only build compiles roughly 70 seconds less and links a good deal less. A deployment that has settled on one engine pays for one:

```bash
cargo build --no-default-features --features liboxen/duckdb,duckdb/bundled,liboxen/redb
```

`duckdb/bundled` is in that list because `--no-default-features` drops the tabular engine too; leaving it out is covered under [Tabular query (`duckdb`)](#tabular-query-duckdb). Two combinations are refused at compile time, since neither could open a repository: no key-value engine at all, and RocksDB alone, because a repository's Merkle nodes live on LMDB or redb and never on RocksDB.

What a build drops is each engine's implementation and its dependency, not the `KvBackend` variant. Every variant is present in every build, so a `config.toml` naming any engine parses, an error message can name an engine the build cannot open, and `backend_at` still tells which engine wrote a store directory — it reads the marker file each engine leaves rather than asking an engine. That is what lets a redb-only binary meeting a RocksDB repository say *this build of oxen was compiled without the rocksdb storage backend* instead of failing to parse the config or reporting an empty repository.

The check runs where every repository load already passes, `refuse_backend_mismatch` in `model/repository/local_repository.rs`, beside the engine-mismatch check and for the same reason: the engine the repository actually needs is the one on disk. Reaching an absent engine any later yields `KvError::NotCompiled` from every operation on the stand-in `NotCompiledKvEngine`, which names the feature to rebuild with.

### Dir hashes

**`dir_hashes`** (`.oxen/history/<commit>/dir_hashes/`) is on the key-value seam and follows `key_value_backend` like the other per-repository stores. The key and value encoding is the one RocksDB has always written, so an existing repository needs no migration and one on RocksDB holds byte-identical files.

Push and pull carry a commit's dir hashes as the `(path, hash)` pairs themselves (`GET /commits/{base_head}/dir_hashes` and `POST /commits/dir_hashes`), so the two ends need not be on the same engine. The endpoints they replace moved the store's own directory as a tarball, which only another RocksDB repository could read; those are deprecated, and while they remain, `dir_hashes_store::check_transferable` refuses to serve or receive through them for a repository on any other engine rather than shipping files its peer would misread. [`deprecations.md`](deprecations.md) has the removal schedule.

Two things about this store are worth knowing. A read heals the key shapes older clients wrote — backslash separators from Windows, and a trailing separator from a workspace directory move — so every caller sees the slash-based path a lookup asks for. And nothing copies its directory: giving one commit another's dir hashes reads the entries and writes them, since the files belong to whichever engine the repository runs on, and a copy taken while a handle is open can capture a state that does not stand on its own.

## Merkle node store (`merkle_node_backend`)

`MerkleNodeStore` persists Merkle tree node bytes keyed by `MerkleHash`, in a directory named for its engine: `.oxen/tree/nodes_lmdb/` or `.oxen/tree/nodes_redb/`. A node is two opaque blobs — its own metadata plus a children lookup table, and the concatenated child nodes — stored under one key each and written in a single transaction, so a node is never observable with only one blob. The msgpack framing is no engine's business; the seam isolates only where the blobs live.

```toml
merkle_node_backend = "lmdb"  # or "redb"
```

The third variant, `filesystem` (two files per node under `.oxen/tree/nodes`), is no longer readable. A repository recording it, or recording nothing while holding a filesystem node tree, is refused on load; the variant exists so that refusal can name what it found.

This is a separate key from `key_value_backend` and the two are independent — a repository can run its key-value stores on one engine and its node store on another.

As with the key-value engine, the node engine is fixed at creation, and a repository whose nodes were written by a different engine is refused with `OxenError::MerkleNodeBackendMismatch` (HTTP 400) rather than opening and reporting an empty tree.

One implementation note that matters if you touch the registries: a `LocalRepository` holds its node store for its whole lifetime, so redb's node handles live in a weak-only registry separate from the key-value stores'. The repository-wide eviction the key-value stores run when a directory moves or is removed would otherwise orphan a slot whose handle the repository still holds, leaving the next open to build a second handle on a file the repository is still writing through the first. LMDB needs no equivalent, since its registry retains only `Weak`s.

## Version storage (`storage`)

`VersionStore` holds version file content — the actual bytes of every versioned file. Two kinds: `local` (the local filesystem) and `s3`. A server declares which kinds it will host and which is the default in `[storage]`, and each repository records its own in `.oxen/config.toml`. `SelfHosting.md` is the operator-facing documentation for this one, including the bucket layout and the lifecycle rule an S3 bucket needs.

## Tabular query (`duckdb`)

DuckDB holds a data frame's rows for a workspace's edits and answers SQL over them. Unlike the other three seams this one has no configuration key: a repository does not choose a tabular engine, because there is only one, and nothing about a repository on disk depends on which engine a build carries. What it does have is a seam, `TabularConn` in `core/db/data_frames/engine.rs`, and a Cargo feature.

Everything above the seam speaks `TabularConn`, `Value`, `Row`, and `TabularError`, and no module outside `engine.rs` names a `duckdb::` type. The methods mirror SQL's own — `execute`, `execute_batch`, `query_df`, `query_rows`, `query_one` — because the callers are SQL-shaped. Results cross as a polars `DataFrame`, or as Arrow `RecordBatch`es for the embedding code that works in Arrow itself, so the engine owns the conversion out of its own row batches.

DuckDB's single-writer protection is a file lock, which only excludes other *processes*; two instances on one file within a process silently diverge, so every access goes through the connection registry in `core/db/data_frames/`.

### Leaving it out

`duckdb` is an optional dependency of `liboxen`, which makes it a Cargo feature, and `oxen-server`, `oxen-cli`, and `oxen-py` each pass it through. It is on by default, so an ordinary build indexes and queries data frames and nothing about an existing build or CI changes.

The bundled engine is vendored C++, and compiling it dominates what the feature costs: on a 10-core laptop `libduckdb-sys` takes about 1m10s of wall time and some ten CPU-minutes from clean, with the Rust bindings on top adding under ten seconds. That is roughly what `librocksdb-sys` costs, so dropping the engine saves about as much as dropping RocksDB, not an order of magnitude more. (The `arrow` crate it leans on is a direct dependency of `liboxen` in every build, so its half-minute is not part of the saving.) A build that only versions files can drop it:

```bash
cargo build --workspace --exclude oxen-py --no-default-features \
  --features liboxen/redb,oxen-server/redb,oxen-cli/redb
```

Such a build compiles every caller unchanged and refuses the work at the one place a connection is opened: `TabularConn::open` returns `TabularError::NotCompiled`, whose message names the feature to rebuild with. Nothing silently does less than it says — a `oxen df --sql`, a workspace row edit, and a data frame index all report that this build has no tabular engine rather than failing as a missing file or an empty result. `oxen-server` answers such a request with **HTTP 501**, since no change to the request can satisfy it. Reading a data frame file straight into polars (plain `oxen df`) does not go through the engine and keeps working.

As with the storage engines, what a build drops is the engine, not the vocabulary: `TabularError`, `Value`, and `Row` are in every build, and `engine::is_compiled()` is how code that only primes the engine at startup (`core::df::duckdb_setup`) skips it rather than reporting a failure.

## Adding an engine

For the key-value seam, implement `KvEngine` in a new module under `core/db/kv/`, then extend `backend.rs`: add the `KvBackend` variant, add it to `KvBackend::ALL`, `Display`, `FromStr`, and `is_compiled`, add its marker file to the `marker` module so `store_exists` recognizes it without the engine compiled, and extend `create_kv_store` and the eviction functions (`forget`, `forget_prefix`, `close`). Nothing outside that file names a concrete engine, so no domain store changes.

Give it a Cargo feature named after it, gate its module in `kv.rs` and its dependency in `crates/liboxen/Cargo.toml`, add the pass-through feature to `oxen-server`, `oxen-cli`, and `oxen-py`, and extend the combinations the lint workflow checks so each engine is left out of at least one. The workflow checks a build without the tabular engine for the same reason, in a step of its own, since every storage-engine combination has it on. A `#[cfg]` that is wrong compiles fine in the default build, and only shows up in one that drops something:

```bash
cargo clippy --workspace --exclude oxen-py --no-default-features \
  --features liboxen/duckdb,duckdb/bundled,liboxen/redb --all-targets --no-deps -- -D warnings
```

Also give `RepoBackends::default` a say in where it falls in the preference order, so a build carrying only the new engine still has an engine to create a repository on. That is deliberately separate from `KvBackend::default`, which says what an absent `config.toml` field means and so is fixed by what is already on disk.

For the node store, `KvMerkleNodeStore` already implements `MerkleNodeStore` over the key-value seam, so an engine that satisfies `KvEngine` needs only a `MerkleNodeBackend` variant and an arm in `create_merkle_node_store`.

Two things are easy to miss. Eviction must run for every engine before the `&&` in `close`, so a `false` from one engine cannot skip another's eviction. And an engine whose registry keeps handles warm after their last caller drops them has to be evicted both before and after any move or removal of a store directory, since a handle opened while the operation runs would keep the old files open.

A new engine should be covered end to end, not just by unit tests: `repositories::init::tests::repo_runs_on_backend` inits a repository on an engine and runs add, status, commit, and a reopen from disk through it. A seam implementation can pass every unit test and still fail on the first `oxen add`.

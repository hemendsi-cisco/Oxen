# Migrations

Steps to take on upgrading, for the local repositories you work with through the `oxen` CLI and for the repositories a self-hosted `oxen-server` holds. Repositories hosted on [Oxen.ai](https://oxen.ai) are migrated for you, so nothing here applies to them.

Find the rows whose versions include the release you are upgrading to. `TBD` means no release has dropped support for the step yet. Once one does, it is replaced with the last release that still supports it.

| Versions | Applies to | Step |
| --- | --- | --- |
| 0.51.4 to 0.61.1 | CLI, server | [Move a repository's Merkle nodes to LMDB](#move-a-repositorys-merkle-nodes-to-lmdb) |
| 0.58.0 to TBD | Server | [Record identity for repositories that predate it](#record-identity-for-repositories-that-predate-it) |
| 0.58.0 to TBD | Server | [Re-seed the name table after changing the sync directory by hand](#re-seed-the-name-table-after-changing-the-sync-directory-by-hand) |
| 0.59.0 to 0.63.0 | Server | [Stop starting the server with `-a`](#stop-starting-the-server-with--a) |
| 0.60.0 to TBD | Server, S3 backend | [Copy an S3-backed repository's objects to its UUID prefix](#copy-an-s3-backed-repositorys-objects-to-its-uuid-prefix) |
| 0.60.0 to TBD | Server | [Move a namespace called `repo`](#move-a-namespace-called-repo) |
| 0.61.0 to TBD | Server | [Move repositories to the directory their UUID places them in](#move-repositories-to-the-directory-their-uuid-places-them-in) |

## Move a repository's Merkle nodes to LMDB

**Versions:** 0.51.4 to 0.61.1. **Applies to:** CLI and server.

The `merkle_nodes_to_lmdb` migration moves a repository's Merkle nodes from the filesystem backend onto LMDB and keeps the filesystem copy as a backup. Releases after 0.61.1 refuse to open a repository still on the filesystem backend and no longer carry the migration, so run it with an `oxen` CLI from this range before upgrading past 0.61.1. From 0.54.0 the CLI refuses to work in a local repository still on the filesystem backend, and prints the command to run from the repository's root:

```bash
oxen migrate up merkle_nodes_to_lmdb .
```

Before 0.54.0 the migration is optional, so add `--run-optional`, which works on every release in the range.

A self-hosted server holds its own copy of every repository and needs the same move. Stop the server and run it over every repository in the sync directory:

```bash
for repo in "$SYNC_DIR"/*/*/; do
  oxen migrate up merkle_nodes_to_lmdb --run-optional "$repo"
done
```

A repository already on LMDB is left unchanged, so the loop is safe to rerun.

## Record identity for repositories that predate it

**Versions:** 0.58.0 to TBD. **Applies to:** server.

`oxen-server` refuses to create a repository under a name another repository already holds, and it learns the names that exist from the `[identity]` section of each repository's config. A repository created before `oxen-server` recorded identity has no such section, so that refusal does not cover its name until the section is written, and the server walks every config and logs a warning on each start until every repository has one. Until then, moving another repository into its namespace under the same name is not refused either, and afterwards requests for that name reach the moved repository rather than this one.

Stop the server, then run the optional `backfill_repo_identity` migration over every repository in the sync directory, using the `oxen` CLI from the same release. Repositories under `$SYNC_DIR/repo/` always record their identity, so the loop skips them:

```bash
for repo in "$SYNC_DIR"/*/*/; do
  case "$repo" in "$SYNC_DIR"/repo/*) continue ;; esac
  oxen migrate up backfill_repo_identity --run-optional "$repo"
done
```

Start the server again. It indexes the recorded names at startup and stops warning once every repository is covered. A repository that already records its identity is left unchanged, so the loop is safe to rerun.

## Re-seed the name table after changing the sync directory by hand

**Versions:** 0.58.0 to TBD. **Applies to:** server.

After restoring the sync directory from a backup or otherwise changing it behind the server's back, stop the server and run:

```bash
oxen-server seed-name-table
```

Pass `--config <path>` if the server runs with a config file, so a table that is not there yet is created on the engine that file names rather than on the default. `--name-table-backend <engine>` names the engine directly, for a server with no config file, and takes precedence over `--config`. The engine of a table already on disk always wins, so both are ignored where there is one. `oxen-server place-repositories-by-uuid` takes the same two arguments, for the same reason.

It indexes the name every repository records and prints how many it covered. It only adds names, so a repository directory removed by hand keeps its name taken, and the command reports those names as `unclaimed`.

## Stop starting the server with `-a`

**Versions:** 0.59.0 to 0.63.0. **Applies to:** server.

`oxen-server` no longer authenticates requests itself, so it refuses to start with `-a` and no longer has an `add-user` command. Before upgrading a server started with `-a`, put a reverse proxy or gateway in front of it that authenticates requests (see [Self Hosting](../SelfHosting.md)), and drop `-a` from the command that starts it.

The tokens `add-user` issued and the secret they were signed with stay in `$SYNC_DIR/.oxen/`, which nothing reads any more. Delete it:

```bash
rm -rf "$SYNC_DIR/.oxen"
```

Until it is gone, the `oxen` CLI run from a directory inside the sync directory that no repository contains takes the whole sync directory for a repository.

## Copy an S3-backed repository's objects to its UUID prefix

**Versions:** 0.60.0 to TBD. **Applies to:** server, S3 backend only.

> **Warning:** the S3 backend is not yet supported in open source, so do not use it yet. If you do, you use it at your own risk.

The server reads an S3-backed repository's objects from `repo/{repo_uuid}/` in its bucket rather than `{namespace}/{name}/`. With the server stopped, add an [`[identity]` section](../SelfHosting.md#the-identity-section) by hand to the config of any S3-backed repository that lacks one, with a new UUID and the namespace and name from its path, since the `backfill_repo_identity` migration cannot open an S3-backed repository. Then copy each S3-backed repository's objects from its old prefix to `repo/{repo_uuid}/`, using the UUID in its config. Start the server, and delete the old prefixes once the repositories read correctly.

## Move a namespace called `repo`

**Versions:** 0.60.0 to TBD. **Applies to:** server.

`oxen-server` keeps the `repo` directory at the top of the sync directory for its own use, so it refuses to start while a namespace called `repo` holds it, and refuses to create a repository in that namespace or move one into it. Before upgrading a server holding one, stop it and move the namespace to a name nothing in the sync directory uses:

```bash
mv "$SYNC_DIR/repo" "$SYNC_DIR/NEW_NAMESPACE"
```

Each moved repository records the namespace it is in, so change `namespace = "repo"` to `namespace = "NEW_NAMESPACE"` in the `[identity]` section of its `.oxen/config.toml`. For example:

```bash
for config in "$SYNC_DIR"/NEW_NAMESPACE/*/.oxen/config.toml; do
  sed -i.bak 's/^namespace = "repo"$/namespace = "NEW_NAMESPACE"/' "$config" && rm "$config.bak"
done
```

Once every moved config names the new namespace, run `oxen-server seed-name-table` to see what deleting the name table releases. Its `unclaimed` count covers the names the table holds that no repository's config records, and its warning lists the first ten of them. Besides the old `repo` names, those belong to a repository removed by hand, a create that did not finish, or a repository whose config cannot be read. Fix any such config first, so the next start records that repository's name again.

Then delete the name table, which the next start rebuilds from every repository's config, and start the server:

```bash
rm -rf "$SYNC_DIR/name_table"
```

A workspace reads its repository's config, so it needs no change. If `NEW_NAMESPACE` already exists, `mv` puts `repo` inside it rather than renaming it, so pick a name that does not.

## Move repositories to the directory their UUID places them in

**Versions:** 0.61.0 to TBD. **Applies to:** server.

`oxen-server` creates each repository at `$SYNC_DIR/repo/{uuid[0:2]}/{uuid[2:4]}/{repo_uuid}` and still serves the ones created earlier from `$SYNC_DIR/{namespace}/{name}`. A later release stops looking there, so move them while the server is stopped:

```bash
oxen-server place-repositories-by-uuid
```

It moves each repository whose config records its `repo_uuid`, removes a namespace directory once its last repository has moved out, and prints a line for every repository it leaves where it is, saying why and what to do about it. The usual reasons are a repository with no `[identity]` section, which the [identity backfill](#record-identity-for-repositories-that-predate-it) gives one, and a name missing from the name table, which `oxen-server seed-name-table` records. Fix those and run it again until it prints `every_repository_moved=true`. A repository that has moved is left alone, so running it again is safe.

## Move a server onto other storage engines

**Applies to:** server. Not an upgrade step, so it has no row above — run it only when you want to change engines.

`[metadata]` in the server's config decides which engine holds a repository's key-value stores and its Merkle nodes, and which engine a name table that does not exist yet is created on. Each engine writes its own on-disk format, so changing a setting converts nothing: repositories already on disk go on being served on the engines that wrote them, and a repository whose config you edit by hand is refused with HTTP 400 rather than opened.

Converting what already exists is a separate step, and it needs the sync directory to itself: a store is converted by being rewritten and swapped into place, and a server still holding the old one would be reading files that no longer back anything. A running `oxen-server` holds a shared lock on its sync directory and this command takes an exclusive one, so it refuses rather than running against a live server:

```
The sync directory at "/var/oxen/data" is in use by oxen-server, and this command needs it to itself.
```

Stop every server on that directory, then run it:

```bash
oxen-server migrate-backend --key-value-backend redb --merkle-node-backend redb --name-table-backend redb
```

Each flag is optional, and a store you leave out stays on the engine it is on — `--key-value-backend redb` alone moves every repository's key-value stores and leaves its Merkle nodes and the name table untouched. `--namespace NAME` limits the run to one namespace's repositories, which leaves out the name table and the repositories placed by UUID.

`--config <path>` converts onto the engines the server's own config file names, so what is already on disk ends up where that file says new repositories go:

```bash
oxen-server migrate-backend --config /etc/oxen/server.toml
```

It converts only the seams that file's `[metadata]` section actually names, so a config that sets one key moves one seam and a config with no `[metadata]` section converts nothing. The flags above override it per seam.

It converts one repository at a time, records each repository's new engines in its own config once that repository is across, and prints a line for every repository it converts or fails on, ending with a summary. A repository that fails is counted and the run carries on, so one damaged repository does not strand the rest. Run it again until it prints `every_repository_converted=true`.

Running it again is safe at any point, including after a crash or a `Ctrl-C`. A store already on the target engine is skipped, so a second run over a converted server reports `converted=0`; a repository converted part way keeps a config naming its old engines, which is what the next run picks up; and a store caught mid-swap is put back by the next run before it starts over. Nothing is deleted until its replacement is in place.

Converting rewrites every store, so give it time and disk proportional to the repositories' metadata: each store is written beside the one it replaces before the old one is removed. Back up `$SYNC_DIR` first.

## Maintaining this page

When a release asks a person to run something, add a row here giving its range as `X.Y.Z to TBD`, where `X.Y.Z` is the first release it applies to, and open the step's section with the same range. Keep the rows ordered by that first release. When a later release stops supporting the step, the PR that drops it replaces `TBD` with the last release that still supports it, in both the row and the section. [`deprecations.md`](deprecations.md) tracks when code is removed and this file tracks what a person runs, so a deprecation that removes the code a step relies on also closes that step's range.

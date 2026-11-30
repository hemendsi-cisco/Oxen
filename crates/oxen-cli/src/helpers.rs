use clap::{Arg, ArgMatches, Command, value_parser};
use liboxen::api;
use liboxen::command::migrate::ALL_MIGRATIONS;
use liboxen::config::AuthConfig;
use liboxen::constants;
use liboxen::core::db::backend_help;
use liboxen::core::db::kv::KvBackend;
use liboxen::core::db::merkle_node::MerkleNodeBackend;
use liboxen::core::db::{ConfiguredBackends, RepoBackends, backends_from_config_file};
use liboxen::error::OxenError;
use liboxen::model::LocalRepository;
use liboxen::util;
use liboxen::util::oxen_version::OxenVersion;

use colored::Colorize;

use std::path::{Component, Path, PathBuf};
use std::str::FromStr;

pub fn get_scheme_and_host_or_default() -> Result<(String, String), OxenError> {
    let config = AuthConfig::get_or_create()?;
    let mut default_host = (
        constants::DEFAULT_SCHEME.to_string(),
        constants::DEFAULT_HOST.to_string(),
    );
    if let Some(host) = config.default_host
        && !host.is_empty()
    {
        default_host.1 = host;
    }
    Ok(default_host)
}

pub fn get_scheme_and_host_from_repo(
    repo: &LocalRepository,
) -> Result<(String, String), OxenError> {
    if let Some(remote) = repo.remote() {
        let host_and_scheme = api::client::get_scheme_and_host_from_url(&remote.url)?;
        return Ok(host_and_scheme);
    }

    get_scheme_and_host_or_default()
}

pub async fn check_remote_version(
    scheme: impl AsRef<str>,
    host: impl AsRef<str>,
) -> Result<(), OxenError> {
    // Do the version check in the dispatch because it's only really the CLI that needs to do it
    match api::client::oxen_version::get_remote_version(scheme.as_ref(), host.as_ref()).await {
        Ok(remote_version) => {
            let local_version: &str = constants::OXEN_VERSION;

            if remote_version != local_version {
                let warning = format!("Warning: 🐂 Oxen remote version mismatch.\n\nCLI Version: {local_version}\nServer Version: {remote_version}\n\nPlease visit https://docs.oxen.ai/getting-started/install for installation instructions.\n").yellow();
                eprintln!("{warning}");
            }
        }
        Err(err) => {
            // Don't fully print in case they are just off network and working locally
            log::debug!("Err checking remote version:\n{err}")
        }
    }
    Ok(())
}

pub async fn check_remote_version_blocking(
    scheme: impl AsRef<str>,
    host: impl AsRef<str>,
) -> Result<(), OxenError> {
    match api::client::oxen_version::get_min_oxen_version(scheme.as_ref(), host.as_ref()).await {
        Ok(remote_version) => {
            let local_version: &str = constants::OXEN_VERSION;
            let min_oxen_version = OxenVersion::from_str(&remote_version)?;
            let local_oxen_version = OxenVersion::from_str(local_version)?;

            if local_oxen_version < min_oxen_version {
                return Err(OxenError::OxenUpdateRequired(format!(
                    "Error: Oxen CLI out of date. Pushing to OxenHub requires version >= {min_oxen_version:?}, found version {local_oxen_version:?}.\n\nVisit https://docs.oxen.ai/getting-started/intro for update instructions.\n\nOn Mac:\n\n  brew update\n  brew upgrade oxen\n\nOn Ubuntu:\n\n  For x86-64:\n    wget https://github.com/Oxen-AI/Oxen/releases/latest/download/oxen-linux-x86_64.deb\n    sudo dpkg -i oxen-linux-x86_64.deb\n\n  For ARM64:\n    wget https://github.com/Oxen-AI/Oxen/releases/latest/download/oxen-linux-arm64.deb\n    sudo dpkg -i oxen-linux-arm64.deb"
                ).into()));
            }
        }
        Err(err) => {
            return Err(err);
        }
    }
    Ok(())
}

pub fn check_repo_migration_needed(repo: &LocalRepository) -> Result<(), OxenError> {
    let migrations_needed = {
        let mut migrations_needed = vec![];
        for migration in ALL_MIGRATIONS {
            if migration.is_needed(repo)? {
                migrations_needed.push(migration);
            }
        }
        migrations_needed
    };

    if migrations_needed.is_empty() {
        return Ok(());
    }
    let warning =
        "\nWarning: 🐂 This repo needs a migration before Oxen can use it. \n\nPlease run:"
            .to_string()
            .yellow();
    eprintln!("{warning}\n");
    for migration in migrations_needed {
        eprintln!(
            "{}",
            format!("  oxen migrate up {} .\n", migration.name()).yellow()
        );
    }
    Err(OxenError::MigrationRequired(
        "Error: Migration required".to_string().into(),
    ))
}

/// Resolves a user-supplied path (current-dir-relative or absolute) to a repository-relative path.
pub fn path_relative_to_repo(repo: &LocalRepository, path: &Path) -> Result<PathBuf, OxenError> {
    let current_dir = std::env::current_dir()?;
    path_relative_to_repo_from(&current_dir, &repo.path, path)
}

/// Maps `path` to a `repo_path`-relative path, resolving `.`/`..` against `current_dir`.
fn path_relative_to_repo_from(
    current_dir: &Path,
    repo_path: &Path,
    path: &Path,
) -> Result<PathBuf, OxenError> {
    let joined = current_dir.join(path);
    // Resolve `.`/`..` lexically; canonicalizing would require the file to exist on disk.
    let mut normalized = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            component => normalized.push(component),
        }
    }
    util::fs::path_relative_to_dir(normalized, repo_path)
}

/// Adds the arguments choosing the engines a repository this command creates runs on.
///
/// Each store is named on its own. There is deliberately no argument setting every store at
/// once, because the stores do not all accept the same engines: RocksDB holds key-value stores
/// but not Merkle nodes, so such an argument would have to refuse some of its own values.
pub fn with_backend_args(cmd: Command) -> Command {
    cmd.arg(
        Arg::new("config")
            .long("config")
            .value_name("PATH")
            .help(
                "Path to a TOML config file whose [metadata] section names the engines, the \
                 same file and keys oxen-server reads. The arguments below override it, and a \
                 store neither names keeps its default. Unrelated to --config-dir, which is \
                 where oxen keeps your user and auth config.",
            )
            .action(clap::ArgAction::Set),
    )
    .arg(
        Arg::new(backend_help::KEY_VALUE_ARG)
            .long(backend_help::KEY_VALUE_ARG)
            .value_name(backend_help::ENGINE_VALUE_NAME)
            .value_parser(value_parser!(KvBackend))
            .help(format!(
                "{} {}",
                backend_help::KEY_VALUE,
                backend_help::AT_CREATION
            ))
            .action(clap::ArgAction::Set),
    )
    .arg(
        Arg::new(backend_help::MERKLE_NODE_ARG)
            .long(backend_help::MERKLE_NODE_ARG)
            .value_name(backend_help::ENGINE_VALUE_NAME)
            .value_parser(value_parser!(MerkleNodeBackend))
            .help(format!(
                "{} {}",
                backend_help::MERKLE_NODE,
                backend_help::AT_CREATION
            ))
            .action(clap::ArgAction::Set),
    )
}

/// The engines a repository this command creates runs on, from the arguments
/// [`with_backend_args`] adds: each one given, else what `--config` names, else the default.
pub fn backends_from_args(args: &ArgMatches) -> Result<RepoBackends, OxenError> {
    let configured = match args.get_one::<String>("config") {
        Some(path) => backends_from_config_file(Path::new(path))?,
        None => ConfiguredBackends::default(),
    };
    Ok(ConfiguredBackends {
        key_value: args
            .get_one::<KvBackend>(backend_help::KEY_VALUE_ARG)
            .copied()
            .or(configured.key_value),
        merkle_node: args
            .get_one::<MerkleNodeBackend>(backend_help::MERKLE_NODE_ARG)
            .copied()
            .or(configured.merkle_node),
        // A client has no name table, so a server config's setting for it is ignored.
        name_table: None,
    }
    .or_default())
}

#[cfg(test)]
mod tests {

    use super::{
        backends_from_args, check_repo_migration_needed, path_relative_to_repo_from,
        with_backend_args,
    };
    use clap::Command;
    use liboxen::core::db::RepoBackends;
    use liboxen::core::db::kv::KvBackend;
    use liboxen::core::db::merkle_node::MerkleNodeBackend;
    use liboxen::error::OxenError;
    use liboxen::test;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use tempfile::NamedTempFile;

    /// Each argument moves only its own store, `--config` supplies the stores no argument
    /// names, and a store neither names keeps its default. A server config's name table key is
    /// ignored, since a client has none.
    #[test]
    fn test_backend_args_choose_the_repositorys_engines() {
        let parse = |argv: &[&str]| {
            backends_from_args(
                &with_backend_args(Command::new("test"))
                    .try_get_matches_from(argv)
                    .expect("the arguments parse"),
            )
        };

        let defaults = RepoBackends::default();
        assert_eq!(parse(&["test"]).expect("no arguments"), defaults);

        let kv_only = parse(&["test", "--key-value-backend", "redb"]).expect("one store moves");
        assert_eq!(kv_only.key_value, KvBackend::Redb);
        assert_eq!(kv_only.merkle_node, defaults.merkle_node);

        let mut config = NamedTempFile::new().expect("a temp config");
        writeln!(
            config,
            "[storage]\nbackends = [\"local\"]\n\n[metadata]\nkey_value_backend = \"redb\"\n\
             merkle_node_backend = \"redb\"\nname_table_backend = \"rocksdb\""
        )
        .expect("the config writes");
        let path = config.path().to_str().expect("a utf-8 temp path");

        assert_eq!(
            parse(&["test", "--config", path]).expect("the config names both"),
            RepoBackends {
                key_value: KvBackend::Redb,
                merkle_node: MerkleNodeBackend::Redb,
            },
            "an unrelated [storage] section and the server-only name table key are ignored"
        );
        assert_eq!(
            parse(&["test", "--config", path, "--key-value-backend", "lmdb"])
                .expect("the argument wins for its own store")
                .key_value,
            KvBackend::Lmdb
        );
        assert!(
            parse(&["test", "--config", "/no/such/oxen-server.toml"]).is_err(),
            "a config file that cannot be read is reported, not ignored"
        );
    }

    #[test]
    fn fresh_repo_is_not_blocked() -> Result<(), OxenError> {
        test::run_empty_local_repo_test(|repo| {
            check_repo_migration_needed(&repo)?;
            Ok(())
        })
    }

    fn assert_repo_relative(current_dir: &str, repo: &str, input: &str, expected: &str) {
        let got =
            path_relative_to_repo_from(Path::new(current_dir), Path::new(repo), Path::new(input))
                .expect("path resolution should succeed for valid inputs");
        assert_eq!(
            got,
            PathBuf::from(expected),
            "cwd={current_dir} repo={repo} input={input}"
        );
    }

    #[test]
    fn maps_normal_relative_and_absolute_paths() {
        // Relative input from the repo root.
        assert_repo_relative("/repo", "/repo", "data.txt", "data.txt");
        assert_repo_relative("/repo", "/repo", "a/b.txt", "a/b.txt");
        // Relative input from a subdirectory picks up the subdirectory prefix.
        assert_repo_relative("/repo/sub", "/repo", "data.txt", "sub/data.txt");
        assert_repo_relative(
            "/repo/sub",
            "/repo",
            "nested/data.txt",
            "sub/nested/data.txt",
        );
        // Absolute input maps straight to repo-relative regardless of the current dir.
        assert_repo_relative("/repo/sub", "/repo", "/repo/a/b.txt", "a/b.txt");
    }

    #[test]
    fn resolves_dot_and_parent_dir_lexically() {
        // `.` is a no-op.
        assert_repo_relative("/repo/sub", "/repo", "./data.txt", "sub/data.txt");
        // `..` climbs out of the current subdirectory.
        assert_repo_relative("/repo/sub", "/repo", "../data.txt", "data.txt");
        // Multiple `..`.
        assert_repo_relative("/repo/a/b", "/repo", "../../data.txt", "data.txt");
        // `..` mixed with normal segments.
        assert_repo_relative("/repo/sub", "/repo", "../other/data.txt", "other/data.txt");
        // `..` embedded in an absolute input.
        assert_repo_relative("/repo/sub", "/repo", "/repo/sub/../data.txt", "data.txt");
    }
}

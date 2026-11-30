use rocksdb::{BlockBasedOptions, LogLevel, Options};

/// The block-based table format every oxen database is written in. Raising it makes new
/// databases unreadable to oxen releases built against an older RocksDB.
pub const TABLE_FORMAT_VERSION: i32 = 6;

/// Memtable size for every oxen database. On Linux a database reserves 1.1x this in disk blocks
/// for its write-ahead log from the moment it opens until it closes, so a registry of warm
/// handles ties up that much per handle whether or not it ever writes.
const WRITE_BUFFER_SIZE: usize = 4 * 1024 * 1024;

/// Disk blocks a database reserves for its MANIFEST while it is open. [`default`] rolls the
/// MANIFEST over at a single byte, so oxen's manifests stay far below this.
const MANIFEST_PREALLOCATION_SIZE: usize = 64 * 1024;

pub fn default() -> Options {
    let mut opts = Options::default();
    set_table_format(&mut opts);
    opts.set_log_level(LogLevel::Fatal);
    opts.create_if_missing(true);
    opts.set_max_log_file_size(0);
    opts.set_keep_log_file_num(1);
    opts.set_max_manifest_file_size(1);
    opts.set_write_buffer_size(WRITE_BUFFER_SIZE);
    opts.set_manifest_preallocation_size(MANIFEST_PREALLOCATION_SIZE);
    // We use a single db file per rocksdb instance, so don't launch multiple opening threads.
    opts.set_max_file_opening_threads(1);
    opts.set_skip_stats_update_on_db_open(true);
    let max_open_files = std::env::var("MAX_OPEN_FILES")
        .map_or(128, |v| v.parse().expect("MAX_OPEN_FILES must be a number"));
    opts.set_max_open_files(max_open_files);

    opts
}

/// Bits of bloom filter per key, RocksDB's own default, which costs about 1% false positives.
/// A false positive only means the lookup reads the table it could have skipped, so raising this
/// trades memory for fewer such reads and lowering it does the reverse.
const BLOOM_FILTER_BITS_PER_KEY: f64 = 10.0;

/// Writes tables in [`TABLE_FORMAT_VERSION`] for databases opened with `opts`, each carrying a
/// bloom filter.
///
/// Oxen's key-value stores are read mostly by point lookup — a ref by name, a staged entry by
/// path, a Merkle node by hash — and without a filter each of those reads every table whose key
/// range covers the key, whether or not the key is in it. The filter is also what makes
/// `key_may_exist` worth calling, since with no filter it can only answer from the memtable and
/// the block cache.
fn set_table_format(opts: &mut Options) {
    let mut table_opts = BlockBasedOptions::default();
    table_opts.set_format_version(TABLE_FORMAT_VERSION);
    // Full filters, one per table, rather than the older per-block filters: a point lookup then
    // consults one filter for the whole table instead of one per block it would otherwise read.
    table_opts.set_bloom_filter(BLOOM_FILTER_BITS_PER_KEY, false);
    opts.set_block_based_table_factory(&table_opts);
}

#[cfg(test)]
mod tests {
    use rocksdb::DB;
    use rocksdb::statistics::Ticker;

    use super::*;
    use crate::error::OxenError;
    use crate::test;

    /// Trailing eight bytes of an SST footer, marking it a block-based table.
    const BLOCK_BASED_TABLE_MAGIC: u64 = 0x88e2_41b7_85f4_cff7;

    #[test]
    fn test_tables_are_written_in_the_pinned_format_version() -> Result<(), OxenError> {
        test::run_empty_dir_test(|dir| {
            let db_path = dir.join("db");
            {
                // Statistics are what make the filter's work observable below; they are not part
                // of what a database opens with.
                let mut opts = default();
                opts.enable_statistics();

                let db: DB = DB::open(&opts, &db_path)?;
                for i in 0..1000 {
                    db.put(format!("key{i:05}"), format!("value{i}"))?;
                }

                // An open database reserves blocks for its write-ahead log and MANIFEST, and a
                // warm registry multiplies that by the handles it holds. Only a filesystem
                // honoring fallocate reserves them, so elsewhere this holds trivially.
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    let mut reserved = 0;
                    for entry in std::fs::read_dir(&db_path)? {
                        reserved += entry?.metadata()?.blocks() * 512;
                    }
                    assert!(
                        reserved < 4 * WRITE_BUFFER_SIZE as u64,
                        "an open database reserves {reserved} bytes, which should track its \
                         {WRITE_BUFFER_SIZE} byte write buffer"
                    );
                }

                db.flush()?;

                // A table carries a bloom filter, so a lookup for a key it cannot hold is
                // answered by the filter rather than by reading the table. The keys have to be
                // out of the memtable and in a table first, which the flush above does.
                for i in 0..1000 {
                    assert_eq!(db.get(format!("absent{i:05}"))?, None);
                }
                assert!(
                    opts.get_ticker_count(Ticker::BloomFilterUseful) > 0,
                    "no lookup was answered by a filter, so the tables carry none"
                );
            }

            let mut tables = 0;
            for entry in std::fs::read_dir(&db_path)? {
                let path = entry?.path();
                if path.extension().and_then(|e| e.to_str()) != Some("sst") {
                    continue;
                }

                let sst = std::fs::read(&path)?;
                let end = sst.len();
                let magic = u64::from_le_bytes(sst[end - 8..].try_into().unwrap());
                assert_eq!(magic, BLOCK_BASED_TABLE_MAGIC, "{path:?} is not an SST");
                let version = i32::from_le_bytes(sst[end - 12..end - 8].try_into().unwrap());
                assert_eq!(version, TABLE_FORMAT_VERSION, "{path:?}");
                tables += 1;
            }
            assert!(tables > 0, "flush wrote no tables under {db_path:?}");

            Ok(())
        })
    }
}

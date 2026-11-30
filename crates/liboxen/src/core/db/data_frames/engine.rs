//! The seam between Oxen's data-frame code and the SQL engine underneath it.
//!
//! Everything above this module speaks [`TabularConn`], [`Value`], [`Row`], and [`TabularError`],
//! and never names the engine's own types. That is what lets the engine be a Cargo feature: a
//! build without it still compiles every caller and refuses the work at the one place a
//! connection is opened. See `docs/storage_backends.md`.
//!
//! The method shape mirrors SQL's own (`execute`, `execute_batch`, a query that returns rows),
//! because the callers are SQL-shaped and nothing is gained by inventing a different vocabulary
//! for them to translate into. Results come back as a polars `DataFrame` or as [`Row`]s rather
//! than the engine's row batches, so the engine owns that conversion and no caller depends on
//! which columnar format it speaks.

use std::ops::Deref;
use std::path::{Path, PathBuf};

use arrow::record_batch::RecordBatch;
use polars::prelude::DataFrame;

#[cfg(feature = "duckdb")]
pub use duck::TabularConn;

#[cfg(not(feature = "duckdb"))]
pub use absent::TabularConn;

/// Whether this build carries a tabular engine. Everything below the seam refuses with
/// [`TabularError::NotCompiled`] when it does not, so this is for code deciding whether to ask
/// at all, such as startup priming.
pub const fn is_compiled() -> bool {
    cfg!(feature = "duckdb")
}

/// How much of the host a connection may use, and what it is allowed to reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOptions {
    pub mode: OpenMode,
    /// Total engine threads for this connection, the caller's own included.
    pub threads: i64,
    /// Memory ceiling for this connection, as a byte size such as `"512MiB"`. Percentages are
    /// not accepted.
    pub max_memory: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    ReadWrite,
    /// Read-only, with host file access, extension loading, and further configuration all off,
    /// so caller-supplied query text run on the connection can read the indexed tables but
    /// nothing else.
    HardenedReadOnly,
}

/// A value bound to a statement's parameter.
///
/// A query that needs a type with no variant here should gain one rather than formatting the
/// value into the SQL, which is how a parameter becomes an injection.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Text(String),
    I32(i32),
    I64(i64),
    U64(u64),
    F32(f32),
    F64(f64),
    Bool(bool),
    /// Instants since the epoch, in `TimeUnit`s of it.
    Timestamp(TimeUnit, i64),
    Null,
}

/// The resolution a [`Value::Timestamp`] counts in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl From<&str> for Value {
    fn from(text: &str) -> Self {
        Value::Text(text.to_string())
    }
}

impl From<&String> for Value {
    fn from(text: &String) -> Self {
        Value::Text(text.clone())
    }
}

impl From<String> for Value {
    fn from(text: String) -> Self {
        Value::Text(text)
    }
}

impl From<i32> for Value {
    fn from(number: i32) -> Self {
        Value::I32(number)
    }
}

impl From<i64> for Value {
    fn from(number: i64) -> Self {
        Value::I64(number)
    }
}

impl From<u64> for Value {
    fn from(number: u64) -> Self {
        Value::U64(number)
    }
}

impl From<usize> for Value {
    fn from(number: usize) -> Self {
        Value::U64(number as u64)
    }
}

impl From<f32> for Value {
    fn from(number: f32) -> Self {
        Value::F32(number)
    }
}

impl From<f64> for Value {
    fn from(number: f64) -> Self {
        Value::F64(number)
    }
}

impl From<bool> for Value {
    fn from(flag: bool) -> Self {
        Value::Bool(flag)
    }
}

/// The parameters a statement runs with, in the order its placeholders appear. A statement
/// taking none binds `&[]`.
pub type Params<'a> = &'a [Value];

/// One row of a result, read by column position.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Row {
    values: Vec<Value>,
}

impl Row {
    #[cfg(feature = "duckdb")]
    fn new(values: Vec<Value>) -> Self {
        Row { values }
    }

    /// The text at `index`, or an error where the column is null or holds another type.
    pub fn text(&self, index: usize) -> Result<String, TabularError> {
        self.opt_text(index)?
            .ok_or_else(|| TabularError::column(index, "text"))
    }

    /// The text at `index`, `None` where the column is null.
    pub fn opt_text(&self, index: usize) -> Result<Option<String>, TabularError> {
        match self.value(index)? {
            Value::Text(text) => Ok(Some(text.clone())),
            Value::Null => Ok(None),
            _ => Err(TabularError::column(index, "text")),
        }
    }

    pub fn i64(&self, index: usize) -> Result<i64, TabularError> {
        match self.value(index)? {
            Value::I32(number) => Ok((*number).into()),
            Value::I64(number) => Ok(*number),
            Value::U64(number) => {
                i64::try_from(*number).map_err(|_| TabularError::column(index, "i64"))
            }
            _ => Err(TabularError::column(index, "i64")),
        }
    }

    pub fn usize(&self, index: usize) -> Result<usize, TabularError> {
        usize::try_from(self.i64(index)?).map_err(|_| TabularError::column(index, "usize"))
    }

    pub fn bool(&self, index: usize) -> Result<bool, TabularError> {
        match self.value(index)? {
            Value::Bool(flag) => Ok(*flag),
            _ => Err(TabularError::column(index, "bool")),
        }
    }

    fn value(&self, index: usize) -> Result<&Value, TabularError> {
        self.values
            .get(index)
            .ok_or_else(|| TabularError::column(index, "a column"))
    }
}

/// What a tabular engine fails with.
///
/// Carries the engine's own message rather than its error type, so code matching on this does not
/// depend on which engine produced it.
#[derive(Debug, thiserror::Error)]
pub enum TabularError {
    /// This build has no tabular engine, so there is nothing to run the query on. The engine is a
    /// Cargo feature, so a build can be made without it; see `docs/storage_backends.md`.
    #[error(
        "This build of oxen was compiled without a tabular engine, so it cannot index or query \
         data frames. Rebuild it with the `duckdb` feature enabled, or use a build that has it."
    )]
    NotCompiled,

    #[error("{0}")]
    Engine(String),

    #[error("Could not open the data frame database at {path}: {source}")]
    Open {
        path: PathBuf,
        source: Box<TabularError>,
    },

    #[error("Column {index} of the result is not {expected}")]
    Column { index: usize, expected: String },
}

impl TabularError {
    fn column(index: usize, expected: &str) -> Self {
        TabularError::Column {
            index,
            expected: expected.to_string(),
        }
    }
}

/// A transaction on a connection, which rolls back unless [`TabularTx::commit`] is called.
///
/// Derefs to the connection, so the statements inside it are written the same way as those
/// outside. Not reentrant: a transaction opened while another is live on the same connection
/// joins it rather than nesting.
pub struct TabularTx<'conn> {
    conn: &'conn TabularConn,
    committed: bool,
}

impl TabularTx<'_> {
    pub fn commit(mut self) -> Result<(), TabularError> {
        self.conn.execute_batch("COMMIT")?;
        self.committed = true;
        Ok(())
    }
}

impl Deref for TabularTx<'_> {
    type Target = TabularConn;

    fn deref(&self) -> &TabularConn {
        self.conn
    }
}

impl Drop for TabularTx<'_> {
    fn drop(&mut self) {
        if !self.committed
            && let Err(err) = self.conn.execute_batch("ROLLBACK")
        {
            log::warn!("Failed to roll back a tabular transaction: {err}");
        }
    }
}

/// Begin a transaction on `conn`. Separate from the engine modules because `BEGIN`, `COMMIT`, and
/// `ROLLBACK` are statements like any other.
pub fn transaction(conn: &TabularConn) -> Result<TabularTx<'_>, TabularError> {
    conn.execute_batch("BEGIN TRANSACTION")?;
    Ok(TabularTx {
        conn,
        committed: false,
    })
}

/// The engine a build carrying none presents: every connection refuses to open, so no caller
/// reaches a query, and the refusal names what is missing rather than failing as a missing file.
#[cfg(not(feature = "duckdb"))]
mod absent {
    use super::{DataFrame, OpenOptions, Params, Path, RecordBatch, Row, TabularError};

    /// Uninhabited, so every method below is unreachable and the compiler knows it: a connection
    /// is only ever reached through [`TabularConn::open`], which always fails.
    pub enum TabularConn {}

    impl std::fmt::Debug for TabularConn {
        fn fmt(&self, _f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match *self {}
        }
    }

    impl TabularConn {
        pub fn open(_path: &Path, _options: OpenOptions) -> Result<Self, TabularError> {
            Err(TabularError::NotCompiled)
        }

        pub fn open_in_memory() -> Result<Self, TabularError> {
            Err(TabularError::NotCompiled)
        }

        pub fn execute(&self, _sql: &str, _params: Params<'_>) -> Result<usize, TabularError> {
            match *self {}
        }

        pub fn execute_batch(&self, _sql: &str) -> Result<(), TabularError> {
            match *self {}
        }

        pub fn query_df(&self, _sql: &str, _params: Params<'_>) -> Result<DataFrame, TabularError> {
            match *self {}
        }

        pub fn query_df_capped(
            &self,
            _sql: &str,
            _max_rows: usize,
        ) -> Result<Option<DataFrame>, TabularError> {
            match *self {}
        }

        pub fn query_batches(
            &self,
            _sql: &str,
            _params: Params<'_>,
        ) -> Result<Vec<RecordBatch>, TabularError> {
            match *self {}
        }

        pub fn query_rows(
            &self,
            _sql: &str,
            _params: Params<'_>,
        ) -> Result<Vec<Row>, TabularError> {
            match *self {}
        }

        pub fn query_one(
            &self,
            _sql: &str,
            _params: Params<'_>,
        ) -> Result<Option<Row>, TabularError> {
            match *self {}
        }

        pub fn column_names(&self, _sql: &str) -> Result<Vec<String>, TabularError> {
            match *self {}
        }

        pub fn close(self) -> Result<(), TabularError> {
            match self {}
        }
    }
}

#[cfg(feature = "duckdb")]
mod duck {
    use std::io::Cursor;

    use duckdb::types::{Value as DuckValue, ValueRef};
    use duckdb::{Config, Connection, ToSql};
    use polars::prelude::{IpcReader, SerReader};

    use super::{
        DataFrame, OpenMode, OpenOptions, Params, Path, RecordBatch, Row, TabularError, TimeUnit,
        Value,
    };

    impl From<duckdb::Error> for TabularError {
        fn from(err: duckdb::Error) -> Self {
            TabularError::Engine(err.to_string())
        }
    }

    impl ToSql for Value {
        fn to_sql(&self) -> duckdb::Result<duckdb::types::ToSqlOutput<'_>> {
            use duckdb::types::ToSqlOutput;
            Ok(match self {
                Value::Text(text) => ToSqlOutput::Borrowed(ValueRef::Text(text.as_bytes())),
                Value::I32(number) => ToSqlOutput::Owned(DuckValue::Int(*number)),
                Value::I64(number) => ToSqlOutput::Owned(DuckValue::BigInt(*number)),
                Value::U64(number) => ToSqlOutput::Owned(DuckValue::UBigInt(*number)),
                Value::F32(number) => ToSqlOutput::Owned(DuckValue::Float(*number)),
                Value::F64(number) => ToSqlOutput::Owned(DuckValue::Double(*number)),
                Value::Bool(flag) => ToSqlOutput::Owned(DuckValue::Boolean(*flag)),
                Value::Timestamp(unit, count) => {
                    ToSqlOutput::Owned(DuckValue::Timestamp(duck_unit(*unit), *count))
                }
                Value::Null => ToSqlOutput::Owned(DuckValue::Null),
            })
        }
    }

    fn duck_unit(unit: TimeUnit) -> duckdb::types::TimeUnit {
        match unit {
            TimeUnit::Millisecond => duckdb::types::TimeUnit::Millisecond,
            TimeUnit::Microsecond => duckdb::types::TimeUnit::Microsecond,
            TimeUnit::Nanosecond => duckdb::types::TimeUnit::Nanosecond,
        }
    }

    /// This process's one connection to one data frame database.
    pub struct TabularConn {
        conn: Connection,
    }

    impl std::fmt::Debug for TabularConn {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.conn.fmt(f)
        }
    }

    impl TabularConn {
        // The one sanctioned `open_with_flags` call; disallowed elsewhere (see clippy.toml).
        #[allow(clippy::disallowed_methods)]
        pub fn open(path: &Path, options: OpenOptions) -> Result<Self, TabularError> {
            let open = || -> Result<Connection, duckdb::Error> {
                let config = Config::default()
                    .threads(options.threads)?
                    .max_memory(options.max_memory)?;
                let config = match options.mode {
                    OpenMode::ReadWrite => config,
                    OpenMode::HardenedReadOnly => config
                        .access_mode(duckdb::AccessMode::ReadOnly)?
                        .enable_external_access(false)?
                        .enable_autoload_extension(false)?
                        .with("lock_configuration", "true")?,
                };
                Connection::open_with_flags(path, config)
            };
            match open() {
                Ok(conn) => Ok(TabularConn { conn }),
                Err(err) => Err(TabularError::Open {
                    path: path.to_path_buf(),
                    source: Box::new(err.into()),
                }),
            }
        }

        pub fn open_in_memory() -> Result<Self, TabularError> {
            Ok(TabularConn {
                conn: Connection::open_in_memory()?,
            })
        }

        pub fn execute(&self, sql: &str, params: Params<'_>) -> Result<usize, TabularError> {
            Ok(self.conn.execute(sql, duckdb::params_from_iter(params))?)
        }

        pub fn execute_batch(&self, sql: &str) -> Result<(), TabularError> {
            Ok(self.conn.execute_batch(sql)?)
        }

        /// Every row `sql` selects, as a data frame.
        pub fn query_df(&self, sql: &str, params: Params<'_>) -> Result<DataFrame, TabularError> {
            let mut stmt = self.conn.prepare(sql)?;
            let batches: Vec<RecordBatch> = stmt
                .query_arrow(duckdb::params_from_iter(params))?
                .collect();
            record_batches_to_df(&batches)
        }

        /// Like [`Self::query_df`], but `None` once the result passes `max_rows`, having stopped
        /// reading there rather than materializing the rest.
        pub fn query_df_capped(
            &self,
            sql: &str,
            max_rows: usize,
        ) -> Result<Option<DataFrame>, TabularError> {
            let mut stmt = self.conn.prepare(sql)?;
            let mut batches: Vec<RecordBatch> = Vec::new();
            let mut rows = 0usize;
            for batch in stmt.query_arrow([])? {
                rows += batch.num_rows();
                batches.push(batch);
                if rows > max_rows {
                    return Ok(None);
                }
            }
            Ok(Some(record_batches_to_df(&batches)?))
        }

        /// Every row `sql` selects, as the engine's own Arrow batches, for a caller that works
        /// in Arrow itself rather than in data frames.
        pub fn query_batches(
            &self,
            sql: &str,
            params: Params<'_>,
        ) -> Result<Vec<RecordBatch>, TabularError> {
            let mut stmt = self.conn.prepare(sql)?;
            Ok(stmt
                .query_arrow(duckdb::params_from_iter(params))?
                .collect())
        }

        pub fn query_rows(&self, sql: &str, params: Params<'_>) -> Result<Vec<Row>, TabularError> {
            let mut stmt = self.conn.prepare(sql)?;
            let rows = stmt
                .query_map(duckdb::params_from_iter(params), |row| Ok(read_row(row)))?
                .collect::<duckdb::Result<Vec<_>>>()?;
            Ok(rows)
        }

        /// The first row `sql` selects, or `None` where it selects none.
        pub fn query_one(
            &self,
            sql: &str,
            params: Params<'_>,
        ) -> Result<Option<Row>, TabularError> {
            let mut stmt = self.conn.prepare(sql)?;
            let mut rows = stmt.query(duckdb::params_from_iter(params))?;
            Ok(rows.next()?.map(read_row))
        }

        /// The names of the columns `sql` returns, in order, without reading its rows.
        pub fn column_names(&self, sql: &str) -> Result<Vec<String>, TabularError> {
            let mut stmt = self.conn.prepare(sql)?;
            let batches: Vec<RecordBatch> = stmt.query_arrow([])?.collect();
            let Some(first) = batches.first() else {
                return Ok(Vec::new());
            };
            Ok(first
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect())
        }

        /// Close the connection, folding any write-ahead log into the database file.
        pub fn close(self) -> Result<(), TabularError> {
            self.conn.close().map_err(|(_, err)| err.into())
        }
    }

    /// A whole row, read by column position. The engine knows a statement's column count only
    /// once it has run, so this reads it off the row rather than off the statement, which panics
    /// when asked before execution.
    fn read_row(row: &duckdb::Row<'_>) -> Row {
        let columns = row.as_ref().column_count();
        Row::new((0..columns).map(|index| read(row, index)).collect())
    }

    /// One column of a row, as the nearest [`Value`]. A type with no variant reads as its text,
    /// which is what the callers of [`TabularConn::query_rows`] want of one.
    fn read(row: &duckdb::Row<'_>, index: usize) -> Value {
        match row.get_ref(index) {
            Ok(ValueRef::Null) | Err(_) => Value::Null,
            Ok(ValueRef::Boolean(flag)) => Value::Bool(flag),
            Ok(ValueRef::Text(bytes)) => Value::Text(String::from_utf8_lossy(bytes).into_owned()),
            Ok(other) => match other.to_owned() {
                DuckValue::TinyInt(n) => Value::I64(n.into()),
                DuckValue::SmallInt(n) => Value::I64(n.into()),
                DuckValue::Int(n) => Value::I64(n.into()),
                DuckValue::BigInt(n) => Value::I64(n),
                DuckValue::UTinyInt(n) => Value::U64(n.into()),
                DuckValue::USmallInt(n) => Value::U64(n.into()),
                DuckValue::UInt(n) => Value::U64(n.into()),
                DuckValue::UBigInt(n) => Value::U64(n),
                DuckValue::Float(n) => Value::F32(n),
                DuckValue::Double(n) => Value::F64(n),
                value => Value::Text(format!("{value:?}")),
            },
        }
    }

    /// The engine's row batches as a data frame, so that the batch format stays inside the
    /// engine. Arrow IPC is the shared format: the batches are written to an in-memory stream
    /// and read back by polars.
    fn record_batches_to_df(batches: &[RecordBatch]) -> Result<DataFrame, TabularError> {
        let Some(first) = batches.first() else {
            return Ok(DataFrame::default());
        };

        let buf = {
            let mut buf = Vec::new();
            let mut writer = arrow::ipc::writer::FileWriter::try_new(&mut buf, &first.schema())
                .map_err(engine_error)?;
            for batch in batches {
                writer.write(batch).map_err(engine_error)?;
            }
            writer.finish().map_err(engine_error)?;
            buf
        };

        IpcReader::new(Cursor::new(buf))
            .finish()
            .map_err(engine_error)
    }

    fn engine_error(err: impl std::error::Error) -> TabularError {
        TabularError::Engine(err.to_string())
    }
}

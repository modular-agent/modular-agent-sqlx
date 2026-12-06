use std::ffi::{c_char, c_int};
use std::sync::OnceLock;

use im::{Vector, hashmap};
use modular_agent_core::{
    AsModule, Error, ModularAgent, Module, ModuleContext, ModuleData, ModuleOutput, ModuleSpec,
    Result, Value, async_trait, modular_agent,
};
use sqlx::any::{AnyArguments, AnyRow, AnyValueRef};
use sqlx::{Any, AnyPool, Arguments, AssertSqlSafe, Column, Decode, Row, ValueRef};

use crate::modules::{
    add_value_param, get_pool, rows_affected_to_table, sqlx_value_ref_to_value, tensor_to_blob,
};

static CATEGORY: &str = "DB/SQLx";

static PORT_DOC: &str = "doc";
static PORT_EMBEDDING: &str = "embedding";
static PORT_ID: &str = "id";
static PORT_TABLE: &str = "table";

static CONFIG_AUXILIARY: &str = "auxiliary";
static CONFIG_COLUMNS: &str = "columns";
static CONFIG_DB: &str = "db";
static CONFIG_DISTANCE_METRIC: &str = "distance_metric";
static CONFIG_FILTER: &str = "filter";
static CONFIG_LIMIT: &str = "limit";
static CONFIG_METADATA: &str = "metadata";
static CONFIG_TABLE: &str = "table";

const ID_COLUMN: &str = "id";
const EMBEDDING_COLUMN: &str = "embedding";
const RESERVED_COLUMNS: [&str; 4] = [ID_COLUMN, EMBEDDING_COLUMN, "distance", "k"];
const COLUMN_TYPES: [&str; 4] = ["text", "integer", "float", "boolean"];
const DISTANCE_METRICS: [&str; 3] = ["cosine", "l2", "l1"];

static SQLITE_VEC_REGISTERED: OnceLock<std::result::Result<(), String>> = OnceLock::new();

type ExtensionEntryPoint = unsafe extern "C" fn(
    *mut libsqlite3_sys::sqlite3,
    *mut *mut c_char,
    *const libsqlite3_sys::sqlite3_api_routines,
) -> c_int;

/// Registers sqlite-vec with every SQLite connection opened afterwards. It has to
/// run before the first pool connects: connections opened earlier never see it.
pub(crate) fn register_sqlite_vec() -> Result<()> {
    SQLITE_VEC_REGISTERED
        .get_or_init(|| {
            // sqlite-vec declares its entry point without parameters; SQLite calls
            // it with the extension-init signature, which is what it really has.
            let rc = unsafe {
                let entry_point = std::mem::transmute::<*const (), ExtensionEntryPoint>(
                    sqlite_vec::sqlite3_vec_init as *const (),
                );
                libsqlite3_sys::sqlite3_auto_extension(Some(entry_point))
            };
            if rc == libsqlite3_sys::SQLITE_OK {
                Ok(())
            } else {
                Err(format!("Failed to register sqlite-vec (code {rc})"))
            }
        })
        .clone()
        .map_err(Error::IoError)
}

/// Stores documents and their embeddings in a SQLite vector table, replacing any
/// existing document with the same `id`.
///
/// The table is created on first use, sized to the length of the first embedding.
/// Columns listed in `metadata` can be used to filter searches; columns listed in
/// `auxiliary` are stored and returned but cannot be filtered on. Every `metadata`
/// column must be present in each document; a missing `auxiliary` column is stored
/// as null. Fields of the document that match neither are ignored.
///
/// # Ports
/// - Input `doc`: A document object, or an array of them. Each needs an `id` string
///   and an `embedding` (as produced by the Embeddings module, or an array of numbers)
/// - Output `table`: Table with a single `rows_affected` column
///
/// # Configuration
/// - `db`: Database connection string; must be SQLite (default: in-memory)
/// - `table`: Name of the vector table
/// - `metadata`: Filterable columns as `name type` pairs separated by commas, e.g.
///   `kind text, ts integer`. Types: `text`, `integer`, `float`, `boolean`
/// - `auxiliary`: Stored-only columns, in the same form, e.g. `text text`
/// - `distance_metric`: `cosine`, `l2` or `l1` (default: `cosine`)
///
/// Changing `metadata`, `auxiliary` or `distance_metric` has no effect on a table
/// that already exists.
///
/// # Example
/// With `metadata` = `kind text` and `auxiliary` = `text text`, the input
/// `{"id": "a", "embedding": [0.1, 0.2], "kind": "note", "text": "Hello"}`
/// stores one row and outputs `rows_affected` = 1.
#[modular_agent(
    title = "Vector Upsert",
    category = CATEGORY,
    inputs = [PORT_DOC],
    outputs = [PORT_TABLE],
    string_config(name = CONFIG_DB),
    string_config(name = CONFIG_TABLE, default = "vectors"),
    string_config(name = CONFIG_METADATA),
    string_config(name = CONFIG_AUXILIARY),
    string_config(name = CONFIG_DISTANCE_METRIC, default = "cosine"),
)]
struct VectorUpsertModule {
    data: ModuleData,
}

#[async_trait]
impl AsModule for VectorUpsertModule {
    fn new(ma: ModularAgent, id: String, spec: ModuleSpec) -> Result<Self> {
        Ok(Self {
            data: ModuleData::new(ma, id, spec),
        })
    }

    async fn process(&mut self, ctx: ModuleContext, _port: String, value: Value) -> Result<()> {
        let config = self.configs()?;
        let schema = TableSchema::parse(
            &config.get_string_or_default(CONFIG_METADATA),
            &config.get_string_or_default(CONFIG_AUXILIARY),
            &config.get_string_or(CONFIG_DISTANCE_METRIC, "cosine"),
        )?;
        let table = config.get_string_or_default(CONFIG_TABLE);
        let docs: Vec<&Value> = match value.as_array() {
            Some(arr) => arr.iter().collect(),
            None => vec![&value],
        };
        let pool = get_pool(self.ma(), &config.get_string_or_default(CONFIG_DB)).await?;

        let rows_affected = upsert_docs(&pool, &table, &schema, &docs).await?;
        self.output(ctx, PORT_TABLE, rows_affected_to_table(rows_affected))
            .await
    }
}

/// Deletes documents from a SQLite vector table by `id`.
///
/// Ids that are not in the table are skipped without an error.
///
/// # Ports
/// - Input `id`: A document id string, or an array of them
/// - Output `table`: Table with a single `rows_affected` column
///
/// # Configuration
/// - `db`: Database connection string; must be SQLite (default: in-memory)
/// - `table`: Name of the vector table
///
/// # Example
/// Given `["a", "b"]` where only `a` exists, deletes `a` and outputs
/// `rows_affected` = 1.
#[modular_agent(
    title = "Vector Delete",
    category = CATEGORY,
    inputs = [PORT_ID],
    outputs = [PORT_TABLE],
    string_config(name = CONFIG_DB),
    string_config(name = CONFIG_TABLE, default = "vectors"),
)]
struct VectorDeleteModule {
    data: ModuleData,
}

#[async_trait]
impl AsModule for VectorDeleteModule {
    fn new(ma: ModularAgent, id: String, spec: ModuleSpec) -> Result<Self> {
        Ok(Self {
            data: ModuleData::new(ma, id, spec),
        })
    }

    async fn process(&mut self, ctx: ModuleContext, _port: String, value: Value) -> Result<()> {
        let config = self.configs()?;
        let table = config.get_string_or_default(CONFIG_TABLE);
        let ids = ids_of(&value)?;
        let pool = get_pool(self.ma(), &config.get_string_or_default(CONFIG_DB)).await?;

        let rows_affected = delete_ids(&pool, &table, &ids).await?;
        self.output(ctx, PORT_TABLE, rows_affected_to_table(rows_affected))
            .await
    }
}

/// Finds the documents nearest to a query embedding in a SQLite vector table.
///
/// Results come nearest first, each with its `distance` from the query. The
/// `embedding` column, when selected, is returned as an embedding value.
///
/// # Ports
/// - Input `embedding`: The query embedding (as produced by the Embeddings module, or
///   an array of numbers), or an object `{"embedding": ..., "params": [...]}` whose
///   `params` fill the `?` placeholders in `filter`, in order
/// - Output `table`: Table with `headers` and `rows`: the selected columns followed
///   by `distance`
///
/// # Configuration
/// - `db`: Database connection string; must be SQLite (default: in-memory)
/// - `table`: Name of the vector table
/// - `limit`: Maximum number of results (default: 10)
/// - `filter`: SQL condition on `metadata` columns, e.g. `kind = 'note' AND ts >= ?`.
///   Supports `=`, `!=`, `<`, `<=`, `>`, `>=` and `IN`. Empty means no filter
/// - `columns`: Columns to return (default: `*`, every column including `embedding`)
///
/// # Example
/// With `filter` = `kind = ?` and `columns` = `id, text`, the input
/// `{"embedding": [0.1, 0.2], "params": ["note"]}` outputs the nearest `note`
/// documents with the headers `id`, `text`, `distance`.
#[modular_agent(
    title = "Vector Search",
    category = CATEGORY,
    inputs = [PORT_EMBEDDING],
    outputs = [PORT_TABLE],
    string_config(name = CONFIG_DB),
    string_config(name = CONFIG_TABLE, default = "vectors"),
    integer_config(name = CONFIG_LIMIT, default = 10),
    string_config(name = CONFIG_FILTER),
    string_config(name = CONFIG_COLUMNS, default = "*"),
)]
struct VectorSearchModule {
    data: ModuleData,
}

#[async_trait]
impl AsModule for VectorSearchModule {
    fn new(ma: ModularAgent, id: String, spec: ModuleSpec) -> Result<Self> {
        Ok(Self {
            data: ModuleData::new(ma, id, spec),
        })
    }

    async fn process(&mut self, ctx: ModuleContext, _port: String, value: Value) -> Result<()> {
        let config = self.configs()?;
        let (query, params) = match value.get(EMBEDDING_COLUMN) {
            Some(embedding) => (embedding, value.get_array("params")),
            None => (&value, None),
        };
        let query = embedding_of(query)?;
        let search = SearchOptions {
            limit: config.get_integer_or(CONFIG_LIMIT, 10),
            filter: config.get_string_or_default(CONFIG_FILTER),
            columns: config.get_string_or(CONFIG_COLUMNS, "*"),
        };
        let pool = get_pool(self.ma(), &config.get_string_or_default(CONFIG_DB)).await?;

        let table = search_nearest(
            &pool,
            &config.get_string_or_default(CONFIG_TABLE),
            &query,
            params,
            &search,
        )
        .await?;
        self.output(ctx, PORT_TABLE, table).await
    }
}

struct ColumnDef {
    name: String,
    ty: String,
}

struct TableSchema {
    metadata: Vec<ColumnDef>,
    auxiliary: Vec<ColumnDef>,
    distance_metric: String,
}

impl TableSchema {
    fn parse(metadata: &str, auxiliary: &str, distance_metric: &str) -> Result<Self> {
        let distance_metric = distance_metric.trim().to_ascii_lowercase();
        if !DISTANCE_METRICS.contains(&distance_metric.as_str()) {
            return Err(Error::InvalidConfig(format!(
                "Unknown distance_metric '{distance_metric}': expected one of {}",
                DISTANCE_METRICS.join(", ")
            )));
        }
        Ok(Self {
            metadata: parse_columns(metadata)?,
            auxiliary: parse_columns(auxiliary)?,
            distance_metric,
        })
    }

    fn columns(&self) -> impl Iterator<Item = &ColumnDef> {
        self.metadata.iter().chain(self.auxiliary.iter())
    }

    fn create_sql(&self, table: &str, dimensions: usize) -> String {
        let mut defs = vec![
            format!("{ID_COLUMN} text primary key"),
            format!(
                "{EMBEDDING_COLUMN} float[{dimensions}] distance_metric={}",
                self.distance_metric
            ),
        ];
        defs.extend(self.metadata.iter().map(|c| format!("{} {}", c.name, c.ty)));
        defs.extend(
            self.auxiliary
                .iter()
                .map(|c| format!("+{} {}", c.name, c.ty)),
        );
        format!(
            "CREATE VIRTUAL TABLE IF NOT EXISTS \"{table}\" USING vec0({})",
            defs.join(", ")
        )
    }

    fn insert_sql(&self, table: &str) -> String {
        let mut names = vec![ID_COLUMN, EMBEDDING_COLUMN];
        names.extend(self.columns().map(|c| c.name.as_str()));
        let placeholders = vec!["?"; names.len()].join(", ");
        format!(
            "INSERT INTO \"{table}\" ({}) VALUES ({placeholders})",
            names.join(", ")
        )
    }
}

fn parse_columns(spec: &str) -> Result<Vec<ColumnDef>> {
    spec.split(',')
        .map(str::trim)
        .filter(|def| !def.is_empty())
        .map(|def| {
            let parts: Vec<&str> = def.split_whitespace().collect();
            let [name, ty] = parts[..] else {
                return Err(Error::InvalidConfig(format!(
                    "Invalid column definition '{def}': expected 'name type'"
                )));
            };
            validate_identifier(name)?;
            if RESERVED_COLUMNS.contains(&name.to_ascii_lowercase().as_str()) {
                return Err(Error::InvalidConfig(format!(
                    "Column name '{name}' is reserved"
                )));
            }
            let ty = ty.to_ascii_lowercase();
            if !COLUMN_TYPES.contains(&ty.as_str()) {
                return Err(Error::InvalidConfig(format!(
                    "Unknown column type '{ty}' for '{name}': expected one of {}",
                    COLUMN_TYPES.join(", ")
                )));
            }
            Ok(ColumnDef {
                name: name.to_string(),
                ty,
            })
        })
        .collect()
}

// Table and column names are spliced into SQL, so they are limited to plain
// identifiers instead of being quoted.
fn validate_identifier(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let valid = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(Error::InvalidConfig(format!(
            "Invalid name '{name}': use letters, digits and underscores, not starting with a digit"
        )))
    }
}

fn embedding_of(value: &Value) -> Result<Vec<f32>> {
    if let Some(tensor) = value.as_tensor() {
        return Ok(tensor.clone());
    }
    value
        .as_array()
        .and_then(|arr| arr.iter().map(|v| v.as_f64().map(|f| f as f32)).collect())
        .ok_or_else(|| {
            Error::InvalidValue("Embedding must be an embedding or an array of numbers".into())
        })
}

fn ids_of(value: &Value) -> Result<Vec<String>> {
    let invalid = || Error::InvalidValue("Id must be a string or an array of strings".into());
    if let Some(id) = value.as_str() {
        return Ok(vec![id.to_string()]);
    }
    value
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|v| v.as_str().map(str::to_string).ok_or_else(invalid))
        .collect()
}

fn sqlx_error(e: sqlx::Error) -> Error {
    Error::IoError(format!("SQLx Error: {e}"))
}

async fn upsert_docs(
    pool: &AnyPool,
    table: &str,
    schema: &TableSchema,
    docs: &[&Value],
) -> Result<u64> {
    validate_identifier(table)?;
    let records = docs
        .iter()
        .map(|doc| {
            let id = doc
                .get_str(ID_COLUMN)
                .ok_or_else(|| Error::InvalidValue("Document is missing an 'id' string".into()))?;
            let embedding = doc.get(EMBEDDING_COLUMN).ok_or_else(|| {
                Error::InvalidValue(format!("Document '{id}' is missing an 'embedding'"))
            })?;
            // vec0 rejects NULL in metadata columns; name the field instead of
            // passing on its "received NULL" error.
            if let Some(column) = schema
                .metadata
                .iter()
                .find(|c| doc.get(&c.name).is_none_or(|v| matches!(v, Value::Unit)))
            {
                return Err(Error::InvalidValue(format!(
                    "Document '{id}' is missing metadata '{}'",
                    column.name
                )));
            }
            Ok((id, embedding_of(embedding)?))
        })
        .collect::<Result<Vec<_>>>()?;
    let Some((_, first)) = records.first() else {
        return Ok(0);
    };

    sqlx::query(AssertSqlSafe(schema.create_sql(table, first.len())))
        .execute(pool)
        .await
        .map_err(sqlx_error)?;

    let delete_sql = format!("DELETE FROM \"{table}\" WHERE {ID_COLUMN} = ?");
    let insert_sql = schema.insert_sql(table);
    let mut tx = pool.begin().await.map_err(sqlx_error)?;
    let mut rows_affected = 0;
    for (doc, (id, embedding)) in docs.iter().zip(&records) {
        // vec0 supports neither UPSERT nor INSERT OR REPLACE.
        sqlx::query(AssertSqlSafe(delete_sql.clone()))
            .bind(id.to_string())
            .execute(&mut *tx)
            .await
            .map_err(sqlx_error)?;

        let mut args = AnyArguments::default();
        args.add(id.to_string())
            .map_err(|e| sqlx_error(sqlx::Error::Encode(e)))?;
        args.add(tensor_to_blob(embedding))
            .map_err(|e| sqlx_error(sqlx::Error::Encode(e)))?;
        for column in schema.columns() {
            add_value_param(&mut args, doc.get(&column.name).unwrap_or(&Value::Unit))?;
        }
        rows_affected += sqlx::query_with(AssertSqlSafe(insert_sql.clone()), args)
            .execute(&mut *tx)
            .await
            .map_err(sqlx_error)?
            .rows_affected();
    }
    tx.commit().await.map_err(sqlx_error)?;
    Ok(rows_affected)
}

async fn delete_ids(pool: &AnyPool, table: &str, ids: &[String]) -> Result<u64> {
    validate_identifier(table)?;
    let sql = format!("DELETE FROM \"{table}\" WHERE {ID_COLUMN} = ?");
    let mut tx = pool.begin().await.map_err(sqlx_error)?;
    let mut rows_affected = 0;
    for id in ids {
        rows_affected += sqlx::query(AssertSqlSafe(sql.clone()))
            .bind(id.clone())
            .execute(&mut *tx)
            .await
            .map_err(sqlx_error)?
            .rows_affected();
    }
    tx.commit().await.map_err(sqlx_error)?;
    Ok(rows_affected)
}

struct SearchOptions {
    limit: i64,
    filter: String,
    columns: String,
}

async fn search_nearest(
    pool: &AnyPool,
    table: &str,
    query: &[f32],
    params: Option<&Vector<Value>>,
    options: &SearchOptions,
) -> Result<Value> {
    validate_identifier(table)?;
    let filter = options.filter.trim();
    let filter_clause = if filter.is_empty() {
        String::new()
    } else {
        format!(" AND ({filter})")
    };
    let sql = format!(
        "SELECT {}, distance FROM \"{table}\" WHERE {EMBEDDING_COLUMN} MATCH ? AND k = ?{filter_clause} ORDER BY distance",
        options.columns
    );

    let mut args = AnyArguments::default();
    args.add(tensor_to_blob(query))
        .map_err(|e| sqlx_error(sqlx::Error::Encode(e)))?;
    args.add(options.limit)
        .map_err(|e| sqlx_error(sqlx::Error::Encode(e)))?;
    for param in params.into_iter().flatten() {
        add_value_param(&mut args, param)?;
    }

    let rows: Vec<AnyRow> = sqlx::query_with(AssertSqlSafe(sql), args)
        .fetch_all(pool)
        .await
        .map_err(sqlx_error)?;

    let headers: Vector<Value> = rows
        .first()
        .map(|row| {
            row.columns()
                .iter()
                .map(|c| Value::string(c.name()))
                .collect()
        })
        .unwrap_or_default();
    let rows = rows
        .iter()
        .map(search_row_to_value)
        .collect::<Result<Vector<Value>>>()?;
    Ok(Value::object(hashmap! {
        "headers".into() => Value::array(headers),
        "rows".into() => Value::array(rows),
    }))
}

fn search_row_to_value(row: &AnyRow) -> Result<Value> {
    row.columns()
        .iter()
        .map(|column| {
            let raw = row.try_get_raw(column.ordinal()).map_err(sqlx_error)?;
            if column.name() == EMBEDDING_COLUMN && !raw.is_null() {
                return blob_to_tensor(raw);
            }
            Ok(sqlx_value_ref_to_value(raw))
        })
        .collect::<Result<Vector<Value>>>()
        .map(Value::array)
}

fn blob_to_tensor(raw: AnyValueRef<'_>) -> Result<Value> {
    let bytes = <Vec<u8> as Decode<Any>>::decode(raw)
        .map_err(|e| Error::IoError(format!("SQLx Error decoding embedding: {e}")))?;
    let tensor = bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect();
    Ok(Value::tensor(tensor))
}

#[cfg(test)]
mod tests {
    use modular_agent_core::Resource;

    use super::*;

    async fn test_pool(name: &str) -> Resource<AnyPool> {
        let path = std::env::temp_dir().join(format!(
            "modular-agent-sqlx-vec-{name}-{}.db",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        get_pool(&ModularAgent::new(), &path.display().to_string())
            .await
            .unwrap()
    }

    fn doc(id: &str, embedding: &[f32], kind: &str, ts: i64, text: &str) -> Value {
        Value::object(hashmap! {
            "id".into() => Value::string(id),
            "embedding".into() => Value::tensor(embedding.to_vec()),
            "kind".into() => Value::string(kind),
            "ts".into() => Value::integer(ts),
            "text".into() => Value::string(text),
            "ignored".into() => Value::string("not a column"),
        })
    }

    fn schema() -> TableSchema {
        TableSchema::parse("kind text, ts integer", "text text", "cosine").unwrap()
    }

    fn options(limit: i64, filter: &str, columns: &str) -> SearchOptions {
        SearchOptions {
            limit,
            filter: filter.into(),
            columns: columns.into(),
        }
    }

    fn column(table: &Value, index: usize) -> Vec<Value> {
        table
            .get_array("rows")
            .unwrap()
            .iter()
            .map(|row| row.as_array().unwrap()[index].clone())
            .collect()
    }

    fn ids(table: &Value) -> Vec<String> {
        column(table, 0)
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    }

    async fn seed(pool: &AnyPool) {
        let docs = [
            doc("a", &[1.0, 0.0, 0.0], "note", 100, "A"),
            doc("b", &[0.9, 0.1, 0.0], "chat", 200, "B"),
            doc("c", &[0.0, 1.0, 0.0], "note", 300, "C"),
        ];
        let docs: Vec<&Value> = docs.iter().collect();
        assert_eq!(
            upsert_docs(pool, "docs", &schema(), &docs).await.unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn search_returns_nearest_first() {
        let pool = test_pool("nearest").await;
        seed(&pool).await;

        let result = search_nearest(
            &pool,
            "docs",
            &[1.0, 0.0, 0.0],
            None,
            &options(2, "", "id, text"),
        )
        .await
        .unwrap();

        let headers: Vec<&str> = result
            .get_array("headers")
            .unwrap()
            .iter()
            .map(|h| h.as_str().unwrap())
            .collect();
        assert_eq!(headers, ["id", "text", "distance"]);
        assert_eq!(ids(&result), ["a", "b"]);
        let distances: Vec<f64> = column(&result, 2)
            .iter()
            .map(|v| v.as_f64().unwrap())
            .collect();
        assert!(distances[0] < 1e-6 && distances[0] < distances[1]);
    }

    #[tokio::test]
    async fn search_filters_with_params() {
        let pool = test_pool("filter").await;
        seed(&pool).await;

        let params = Vector::from(vec![Value::string("note"), Value::integer(200)]);
        let result = search_nearest(
            &pool,
            "docs",
            &[1.0, 0.0, 0.0],
            Some(&params),
            &options(10, "kind = ? AND ts >= ?", "id"),
        )
        .await
        .unwrap();

        assert_eq!(ids(&result), ["c"]);
    }

    #[tokio::test]
    async fn boolean_metadata_is_filterable() {
        let pool = test_pool("boolean").await;
        let schema = TableSchema::parse("done boolean", "", "l2").unwrap();
        let docs = [
            Value::object(hashmap! {
                "id".into() => Value::string("x"),
                "embedding".into() => Value::tensor(vec![0.0, 1.0]),
                "done".into() => Value::boolean(true),
            }),
            Value::object(hashmap! {
                "id".into() => Value::string("y"),
                "embedding".into() => Value::tensor(vec![0.0, 0.9]),
                "done".into() => Value::boolean(false),
            }),
        ];
        let docs: Vec<&Value> = docs.iter().collect();
        upsert_docs(&pool, "tasks", &schema, &docs).await.unwrap();

        let result = search_nearest(
            &pool,
            "tasks",
            &[0.0, 1.0],
            None,
            &options(10, "done = 0", "id"),
        )
        .await
        .unwrap();

        assert_eq!(ids(&result), ["y"]);
    }

    #[tokio::test]
    async fn upsert_replaces_existing_id() {
        let pool = test_pool("replace").await;
        seed(&pool).await;

        let replacement = doc("a", &[0.0, 0.0, 1.0], "chat", 999, "A2");
        upsert_docs(&pool, "docs", &schema(), &[&replacement])
            .await
            .unwrap();

        let result = search_nearest(
            &pool,
            "docs",
            &[0.0, 0.0, 1.0],
            None,
            &options(1, "", "id, kind, text"),
        )
        .await
        .unwrap();
        let row = result.get_array("rows").unwrap()[0].clone();
        assert_eq!(
            row.as_array()
                .unwrap()
                .iter()
                .take(3)
                .cloned()
                .collect::<Vec<_>>(),
            [
                Value::string("a"),
                Value::string("chat"),
                Value::string("A2")
            ]
        );

        let all = search_nearest(
            &pool,
            "docs",
            &[1.0, 0.0, 0.0],
            None,
            &options(10, "", "id"),
        )
        .await
        .unwrap();
        assert_eq!(ids(&all).len(), 3);
    }

    #[tokio::test]
    async fn deleted_ids_are_not_found() {
        let pool = test_pool("delete").await;
        seed(&pool).await;

        let deleted = delete_ids(&pool, "docs", &["a".into(), "missing".into()])
            .await
            .unwrap();
        assert_eq!(deleted, 1);

        let result = search_nearest(
            &pool,
            "docs",
            &[1.0, 0.0, 0.0],
            None,
            &options(10, "", "id"),
        )
        .await
        .unwrap();
        assert_eq!(ids(&result), ["b", "c"]);
    }

    #[tokio::test]
    async fn embedding_column_is_returned_as_tensor() {
        let pool = test_pool("tensor").await;
        seed(&pool).await;

        let result = search_nearest(&pool, "docs", &[0.0, 1.0, 0.0], None, &options(1, "", "*"))
            .await
            .unwrap();

        let headers = result.get_array("headers").unwrap();
        let index = headers
            .iter()
            .position(|h| h.as_str() == Some("embedding"))
            .unwrap();
        assert_eq!(
            column(&result, index)[0],
            Value::tensor(vec![0.0, 1.0, 0.0])
        );
    }

    #[tokio::test]
    async fn array_embeddings_are_accepted() {
        let pool = test_pool("array").await;
        let doc = Value::object(hashmap! {
            "id".into() => Value::string("j"),
            "embedding".into() => Value::array(Vector::from(vec![Value::number(0.5), Value::integer(1)])),
        });
        let schema = TableSchema::parse("", "", "cosine").unwrap();
        upsert_docs(&pool, "plain", &schema, &[&doc]).await.unwrap();

        let result = search_nearest(&pool, "plain", &[0.5, 1.0], None, &options(1, "", "id"))
            .await
            .unwrap();
        assert_eq!(ids(&result), ["j"]);
    }

    #[tokio::test]
    async fn missing_columns_are_null_or_rejected() {
        let pool = test_pool("null").await;
        let no_metadata = Value::object(hashmap! {
            "id".into() => Value::string("m"),
            "embedding".into() => Value::tensor(vec![1.0, 0.0, 0.0]),
            "kind".into() => Value::string("note"),
        });
        let err = upsert_docs(&pool, "docs", &schema(), &[&no_metadata])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("missing metadata 'ts'"), "{err}");

        let doc = Value::object(hashmap! {
            "id".into() => Value::string("n"),
            "embedding".into() => Value::tensor(vec![1.0, 0.0, 0.0]),
            "kind".into() => Value::string("note"),
            "ts".into() => Value::integer(1),
        });
        upsert_docs(&pool, "docs", &schema(), &[&doc])
            .await
            .unwrap();

        let result = search_nearest(
            &pool,
            "docs",
            &[1.0, 0.0, 0.0],
            None,
            &options(1, "", "id, kind, ts, text"),
        )
        .await
        .unwrap();
        let row = result.get_array("rows").unwrap()[0].clone();
        assert_eq!(
            row.as_array()
                .unwrap()
                .iter()
                .take(4)
                .cloned()
                .collect::<Vec<_>>(),
            [
                Value::string("n"),
                Value::string("note"),
                Value::integer(1),
                Value::unit()
            ]
        );
    }

    #[test]
    fn invalid_config_is_rejected() {
        assert!(parse_columns("kind").is_err());
        assert!(parse_columns("kind blob").is_err());
        assert!(parse_columns("embedding text").is_err());
        assert!(parse_columns("bad-name text").is_err());
        assert!(TableSchema::parse("", "", "dot").is_err());
        assert!(validate_identifier("docs\"; DROP TABLE x; --").is_err());
        assert!(validate_identifier("1docs").is_err());
        assert_eq!(parse_columns(" kind TEXT , ts integer ").unwrap().len(), 2);
    }

    #[test]
    fn ids_accept_string_or_array() {
        assert_eq!(ids_of(&Value::string("a")).unwrap(), ["a"]);
        let arr = Value::array(Vector::from(vec![Value::string("a"), Value::string("b")]));
        assert_eq!(ids_of(&arr).unwrap(), ["a", "b"]);
        assert!(ids_of(&Value::integer(1)).is_err());
    }
}

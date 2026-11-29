# SQLx Modules for Modular Agent

SQLx-based database modules for Modular Agent. Supports SQLite, MySQL, and PostgreSQL.

## Database Connection

The `db` configuration specifies the database connection. The format depends on the database type:

| Format                                  | Database              |
|-----------------------------------------|-----------------------|
| (empty)                                 | SQLite in-memory      |
| `path/to/db.sqlite`                     | SQLite file (default) |
| `sqlite:path/to/db.sqlite`              | SQLite file           |
| `mysql:user:password@host/database`     | MySQL                 |
| `postgres:user:password@host/database`  | PostgreSQL            |

When no prefix is specified, the path is treated as a SQLite file path.

### Examples

```yaml
# SQLite in-memory (default)
db: ""

# SQLite file
db: "data.db"
db: "sqlite:data.db"

# MySQL
db: "mysql:root:password@localhost/mydb"
db: "mysql://root:password@localhost/mydb"

# PostgreSQL
db: "postgres:user:password@localhost/mydb"
db: "postgres://user:password@localhost/mydb"
```

## Modules

### SQLx Script

Executes SQL statements against the database.

- **Inputs**: `value` - Parameters for the SQL statement
- **Outputs**: `table` - Query results with `headers` and `rows`
- **Config**:
  - `db` - Database connection string
  - `script` - SQL statement to execute

### Rows

Extracts the `rows` array from a table result.

- **Inputs**: `table`
- **Outputs**: `array`

### Row

Extracts a single row by index from a table result.

- **Inputs**: `table`
- **Outputs**: `array`
- **Config**:
  - `index` - Row index (0-based)

### Select

Selects specific columns from a table result.

- **Inputs**: `table`
- **Outputs**: `array`
- **Config**:
  - `cols` - Comma-separated column names

## Vector Search (feature `vec`)

With the `vec` feature, [sqlite-vec](https://github.com/asg017/sqlite-vec) is
linked statically and registered with every SQLite connection, so `vec0` virtual
tables are available to all modules, `SQLx Script` included. Embeddings are bound
as little-endian `f32` blobs, the format `vec0` stores.

These modules work with SQLite databases only.

### Vector Upsert

Stores documents and their embeddings, replacing any document with the same `id`.
The table is created on first use, sized to the first embedding.

- **Inputs**: `doc` - A document object (or array) with `id`, `embedding`, and column fields
- **Outputs**: `table` - `rows_affected`
- **Config**:
  - `db` - Database connection string
  - `table` - Vector table name (default: `vectors`)
  - `metadata` - Filterable columns, e.g. `kind text, ts integer` (required in every document)
  - `auxiliary` - Stored-only columns, e.g. `text text`
  - `distance_metric` - `cosine` (default), `l2`, or `l1`

### Vector Delete

Deletes documents by `id`.

- **Inputs**: `id` - An id string or an array of them
- **Outputs**: `table` - `rows_affected`
- **Config**: `db`, `table`

### Vector Search

Finds the nearest documents to a query embedding.

- **Inputs**: `embedding` - A query embedding, or `{"embedding": ..., "params": [...]}`
  where `params` fill the `?` placeholders in `filter`
- **Outputs**: `table` - The selected columns plus `distance`, nearest first
- **Config**:
  - `db`, `table`
  - `limit` - Maximum number of results (default: 10)
  - `filter` - SQL condition on metadata columns, e.g. `kind = ? AND ts >= ?`
  - `columns` - Columns to return (default: `*`)

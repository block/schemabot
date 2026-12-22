---
paths:
  - "pkg/schema/**"
  - "pkg/storage/**"
  - "pkg/api/ensure_schema*.go"
---

# SchemaBot's storage schema

SchemaBot's storage schema is self-bootstrapping via `EnsureSchema` (`pkg/api/ensure_schema.go`), which runs on every server startup before accepting traffic and routes to a per-dialect bootstrapper. On MySQL it reads all embedded SQL files from `pkg/schema/mysql/`, diffs them against the live database using Spirit, and applies any DDL needed — adding a new table or column to `pkg/schema/mysql/` is all that's needed; the next deploy picks it up automatically. On PostgreSQL (`pkg/api/ensure_schema_postgres.go`) it plans the embedded files from `pkg/schema/postgres/` through the PostgreSQL engine (pg-sprite), the same engine that runs schema changes on managed databases, and applies the plan one table at a time under the bootstrap advisory lock, so a new index is built with `CREATE INDEX CONCURRENTLY` and an index left invalid by a failed build is rebuilt. PostgreSQL convergence is additive-only: only new tables, added columns, and indexes the files declare run; a change to or removal of an existing object is logged and left alone. A change the engine would not run online, such as a `NOT NULL` column with no `DEFAULT` on a table that has rows, fails startup with the engine's reason, as do a constraint added to an existing table and a live index that is non-unique where the schema requires uniqueness. A boot whose storage already matches its files skips the engine's plan, which needs `CREATE` on the storage database for its scratch schema. Keep the two dialect directories in lockstep; the schema parity tests in `pkg/schema` pin this.

**Document every column you retire.** A column the code stops writing gets an entry under [Retiring a column](../../docs/storage-schema.md#retiring-a-column) in the same PR. The entry says what replaced the column, why it is still read, how to check that nothing is left in it, and what is lost if something is. Retire a column in the three steps that section lays out, and never assume an operator ran every release in between: OSS deployments skip releases.

## SQL Schema

- **Every CREATE TABLE** must use the canonical `SHOW CREATE TABLE` format that Spirit expects (see `pkg/statement.ParseCreateTable`): `ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`.
- Use `BIGINT UNSIGNED AUTO_INCREMENT` for primary keys.
- **No redundant indexes.** A single-column index is redundant if it's a left-prefix of a composite index (e.g., `INDEX (a)` is redundant when `INDEX (a, b)` exists).

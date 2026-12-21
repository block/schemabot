---
paths:
  - "pkg/ddl/**"
  - "pkg/engine/**"
  - "pkg/tern/**"
  - "pkg/lint/**"
  - "pkg/localscale/**"
  - "**/go.mod"
  - "deploy/local/**"
---

# Schema change engines, SQL parsing and lint

**A lint finding's message says what is wrong; its suggestion says what to change.** Keep the two apart on every engine. A finding SchemaBot will not fix for the operator is only actionable with the advice, and the advice is what the operator reads first, so burying it inside the message — or leaving it off on one dialect — gives the same schema defect a different UX depending on the database behind it. Carry the linter's own `Suggestion` through rather than composing one here, and where a rule has a MySQL and a PostgreSQL implementation, both either offer advice or neither does. `TestSuggestionParityAcrossEngines` (`pkg/lint/suggestion_parity_test.go`) enforces that over every rule the PostgreSQL audit's source can report, so a rule added without a cross-engine case fails rather than quietly diverging.

Wording follows the engine that already states the rule, with one exception: advice whose reasoning is false on the other engine is restated, not copied. Spirit explains a primary-key prefix by way of InnoDB's clustered index; PostgreSQL has no such thing, so that case gives the reason that holds there.

**Instant DDL terminology:** In MySQL, "instant DDL" has a specific meaning — `ALTER TABLE` operations that only modify metadata (e.g., adding a column with `ALGORITHM=INSTANT`). `CREATE TABLE` and `DROP TABLE` are **not** instant DDL even though they complete quickly. Don't describe them as instant in code or comments.

## SQL Parsing: Real-Parser Requirement

All SQL statements processed by SchemaBot **must be parseable by the dialect's real parser**. For the MySQL family (MySQL/Vitess/Strata) that is the TiDB parser (via Spirit's `statement.New()` and `statement.ParseCreateTable()`); for PostgreSQL it is libpg_query (via the `pkg/ddl` `StatementParser` obtained from `ParserForDialect`). This is a hard requirement, not a best-effort behavior, and the same discipline applies to both grammars.

- **Do not** add fallback logic (e.g., `strings.Split(content, ";")`) when the parser fails. If a statement cannot be parsed, that is an error that must be surfaced to the caller.
- **Do not** silently skip unparseable statements with patterns like `if err != nil { continue }` unless the error is an expected type-filtering condition (e.g., `ParseCreateTable` returning an error for an `ALTER TABLE` statement).
- Schema files are expected to contain DDL valid for their target dialect. If the dialect's parser cannot handle a valid construct, that is a bug to fix in the parser dependency (the TiDB parser / Spirit, or libpg_query), not something to work around with string splitting.

## Upstream First: Fix the Engine, Not the Consumer

The rule above is one instance of a general one. **When a change reaches into a dependency's territory, first ask whether the fix belongs in the dependency.** Parser semantics, DDL diffing and canonicalization, schema introspection, progress and checkpoint state, and anything that has to know how an engine works internally are the domain of [`block/spirit`](https://github.com/block/spirit) and [`block/pg-sprite`](https://github.com/block/pg-sprite), not of SchemaBot. Both are ours to change. A fix that lands upstream fixes every consumer, gets the engine's own test suite behind it, and stays correct when the engine evolves. A fix that lands here has to re-derive the engine's behavior from the outside and breaks the next time the engine changes it.

Prefer the upstream change whenever it makes consumption simpler: a new exported function or option, a typed error instead of an error string to match on, a field on a status or result struct instead of a value to infer, a hook where SchemaBot currently peeks. Shortcuts that reach around the dependency are brittle by construction and are the last resort, not the first draft:

- parsing the engine's log lines or error text to recover a fact the engine already knows
- re-implementing part of its parser, differ, or introspection on our side, or string-manipulating DDL it already parses
- copying a private helper out of it instead of asking for it to be exported
- inferring engine state from side effects (table names, sentinel rows, timing) instead of from an API

When the upstream fix is right but cannot wait for a release, land the smallest workaround here with a comment stating what upstream capability retires it, and open the upstream change in the same sitting so the workaround has an expiry. The Vitess fork (see *Vitess Dependency*) follows the same rule for the code we carry on top of upstream Vitess.

## Spirit Integration

- Use `status.State.String()` for Spirit state names instead of maintaining a separate mapping function.
- Use `utils.CloseAndLog(runner)` for Spirit runner cleanup instead of `_ = runner.Close()`.
- Use `table.LoadSchemaFromDB(ctx, db)` (from `github.com/block/spirit/pkg/table`) to load all table schemas from a database instead of manual `SHOW TABLES` + `SHOW CREATE TABLE` loops. Pass `table.WithoutUnderscoreTables` to leave out Spirit's working tables. When code has to name a working table, such as to drop one, build the name with Spirit's naming functions in `github.com/block/spirit/pkg/utils` (`NewTableName`, `OldTableName`, `CheckpointTableName`) rather than matching a prefix or suffix, which also matches tables Spirit did not create.
- **Use `statement.New()` for DDL parsing** (from `github.com/block/spirit/pkg/statement`). Never hand-parse ALTER TABLE statements with string splitting — use Spirit's `AbstractStatement` which gives you `Table`, `Alter`, `Type`, and `Schema` fields. Use `statement.Classify()` for lightweight type detection without full parsing.
- **Use `ddl.ClassifyStatement()` for DDL type detection on MySQL-family SQL only.** Returns `(ddl.StatementType, tableName, error)` — handles the `Classify()` boilerplate (nil check, empty results). It classifies with the package's default parser (the TiDB/Spirit implementation), so it must never be used where the target's dialect is not fixed to the MySQL family: resolve the target's parser with `ddl.ParserForDialect` (or `LocalClient.statementParser` in `pkg/tern`) and call its `Classify` for anything dialect-sensitive. Use the typed constants (`ddl.StatementCreateTable`, `ddl.StatementAlterTable`, `ddl.StatementDropTable`) for branching, and convert between types and strings at storage/API boundaries via `ddl.StatementTypeToOp()` / `ddl.OpToStatementType()`.

## Vitess Dependency

- This project uses a fork of Vitess at [`github.com/block/vitess`](https://github.com/block/vitess), branch `release-24.0`, with per-shard sidecar database support for vtcombo.
- The fork is referenced via a `replace` directive in `go.mod`. When updating, point it at the fork's newest release tag in Go's form: `github.com/block/vitess v0.<minor>.<patch>`, for example `v0.24.6`. The fork tags each release twice on one commit (`v24.0.6` and `v0.24.6`); Go accepts only the `v0` form, because the module path has no `/v24` suffix.
- `e2e/consumermodule/go.mod` carries its own copy of that replace — replaces do not propagate across module boundaries — so bump both together. `TestReplaceDirectivesMirrorParent` fails if they drift.
- Bump the `FROM ghcr.io/block/vitess/vttestserver:v<upstream version>-mysql84` tag in `deploy/local/Dockerfile.localscale` with the `replace`, for example `v24.0.6-mysql84`, so both come from the same release tag. The vtcombo binary LocalScale runs comes from that image, not from `go.mod`. The fork's GHCR workflow publishes the image when the release tag is pushed, so wait for that build to finish before you bump.
- The fork adds three features on top of upstream Vitess release-24.0, plus smaller fork-only fixes (in vtgate and `sqlparser`) that this list does not enumerate; compare the fork's `release-24.0` with upstream's for the full set. Only the first feature is one schemabot links (via `go/vt/vttest`); the rest ship in the fork regardless, so they are still part of what a bump brings in:
  - vtcombo VReplication/OnlineDDL support, including the `--per-shard-sidecar` flag for vtcombo/vttestserver, which gives each shard its own `_vt_{keyspace}_{shard}` sidecar database — required for online DDL and VReplication to work correctly in multi-shard test environments.
  - The `ALLOW_CROSS_SHARD` vtgate query directive, which changes vtgate planning behaviour.
  - GHCR image publishing and arm64 vttestserver builds — this is where the `ghcr.io/block/vitess/vttestserver` image `pkg/localscale` pulls comes from.

---
paths:
  - "**/*.go"
  - "**/*.proto"
---

# Go rules

**Engine-agnostic interfaces:** The engine interface (`pkg/engine`), tern proto (`pkg/proto`), and API types (`pkg/apitypes`) must not contain engine-specific fields (e.g., PlanetScale branch names, Spirit checkpoint details). Use generic `Metadata map[string]string` fields for engine-specific data. Engine-specific types belong in the engine package (e.g., `pkg/engine/planetscale/`). The `engine-neutral` depguard rule in `.golangci.yaml` keeps engine imports out of these packages.

**Never silently fail:** Prefer returning errors over silently swallowing them. If a function encounters a condition it can't handle, return an error — don't log and continue. Callers should decide how to handle errors, not the callee. The `Canonicalize` / `FormatDDL` functions in `pkg/ddl/format.go` are an exception: they are best-effort display formatters where returning the original string on parse failure is acceptable.

**Error early, never swallow.** Functions must return errors, not log and swallow them. A function that logs an error and returns void forces every caller to silently proceed as if nothing went wrong — this leads to corrupted state and subtle bugs. Patterns to avoid:
- `func doThing() { if err != nil { log(err) } }` — should be `func doThing() error`
- `if err != nil { log(err); continue }` in loops — return error unless the iteration is truly independent (e.g., polling different databases where one failure should not block others)
- `_ = someFunc()` — never discard errors; check and propagate them
- Background goroutines that cannot return errors to callers should transition to an error state (e.g., `dr.Error`) and return, not silently continue with partial results

**Do not conflate causes in one branch.** Avoid guards like `if err != nil || value == nil` when the two cases have different meanings, severity, or log fields. Separate handling is always better for triage: operators should be able to tell whether storage failed, a row was missing, ownership changed, or an invariant was violated. This also avoids misleading logs such as `"error": nil`.

**Do not dedupe unrelated branches with `||`.** A shared implementation is only better when the reasons for taking the branch are the same. If different engines, states, or modes need the same action for different reasons, prefer separate branches that call a shared helper, or extract a named policy helper that explains why the cases belong together.

**Name compound predicates.** When a conditional combines several checks, especially state-machine checks or 3+ boolean terms, consider extracting a small helper with a behavior-focused name. Keep error handling separate from state predicates so the caller can log or return the right cause, and the helper can read like the invariant being checked.

**Wrap errors with context:** Always wrap errors with `fmt.Errorf("context: %w", err)` instead of returning bare `err`. The context should include *what was being done* and *key identifiers* — not just the method name. For example, `fmt.Errorf("proxy query %s: %w", query, err)` tells you which query failed, while `fmt.Errorf("exec query: %w", err)` just restates the function name. Include the data that will help someone debug the issue from the error message alone.

**Info logging on critical paths:** Add `slog.Info` logging at key decision points and state transitions in critical-path code (server startup, request handling, background processors). Logs should include relevant identifiers (org, database, keyspace, branch) so operators can trace the flow. Don't log in hot loops or purely internal helpers — focus on boundaries and state changes.

**No silent branch cases.** Every `continue`, `return`, or early-exit in a conditional branch must have a log statement explaining why. Use `slog.Debug` if the case is expected and frequent (e.g., polling loops), `slog.Warn` if it indicates a surprising or degraded condition. Never silently skip work — someone debugging a production issue needs to see why a code path was taken. This includes:
- `if !ok { return }` after helper calls — the helper must log, or the caller must
- `if err != nil { continue }` in loops — always log the error before continuing
- `_ = someFunc()` — never discard errors silently; log them even if the operation is best-effort
- Fallback branches (e.g., "assume changed on error") — log why the fallback was taken

**No ambiguous log messages.** Log messages must state what *will* happen, not what *might* happen. During a sev, operators need to know the impact immediately — "may be blocked" wastes time investigating whether it actually is. Use definitive language: "check gate will block PR applies" not "PR applies may be blocked".

**Never render untrusted error strings in PR-/operator-facing markdown.** Raw error text — dial failures, DSN fragments, hostnames, IPs, driver internals — leaks internal infrastructure detail into a public PR comment and can break table layout. In PR comments, check summaries, and previews, show a fixed sanitized line (e.g. `"diff failed (see the server logs)"`) and log the raw error server-side with the deployment/target identifiers so the root cause is still triageable. When a short summary must include caller-influenced text, sanitize it first — collapse newlines, neutralize the `|` cell separator, and clamp to the column width (see `sanitizeSummaryCell` in `pkg/webhook/plan_drift.go`). This is a corollary of *error early, never swallow*: the error is still surfaced (in logs), just never rendered raw to a public surface.

**No bug references in code:** When fixing a bug, write code and tests as if the correct behavior always existed. Don't add comments like `// this is where the bug was`, `// regression test for #123`, or `// without this fix, X breaks`. The git history has the context. Code and test comments should describe *what* and *why*, not the history of what was wrong.

**No "what changed" comments:** Don't add comments explaining what was removed, moved, or changed. Comments like `// Previously this was X, now it's Y` or `// The first progress poll transitions to the correct state` describe the change, not the code. If the code is clear without the comment, omit it. The git diff shows what changed.

**No PR/issue links in code comments.** Don't reference GitHub issues or PRs (e.g., `// fixes #147`) in code comments — they go stale and provide no value to future readers. The git history links commits to issues; code comments should describe *what* and *why*, not *when* or *which ticket*.

**Preserve useful comments.** When moving or refactoring code, move the relevant comments with the code or update them to match the new structure. Delete comments only when they are truly out of date, misleading, or redundant after the change. Comments that explain operational behavior, invariants, or rationale should not be dropped just because the code moved.

**No fragile comments.** Don't include specific counts, thresholds, external project names, or implementation details that will go stale when the code changes. For example, `// 100k rows` will be wrong when someone changes the count. `// uses the misk pattern` means nothing to someone who doesn't know misk. Comments should describe *intent* — the *what* and *why* — not restate the code or reference external context that may not persist.

**No `nolint` directives.** If a linter flags code, change the code. `pkg/analyzers/nolint` fails on any `//nolint` comment.


## State Comparisons

- **Always use `pkg/state` constants and helpers** for state comparisons. Never use raw string matching (`strings.Contains(strings.ToUpper(s), "STOPPED")`).
  - Use `state.Apply.Stopped`, `state.Apply.Running`, etc. for apply states.
  - Use `state.IsState(s, state.Apply.Stopped)` for case-insensitive, normalized comparison (handles proto prefixes like `STATE_STOPPED`).
  - Use `state.IsTerminalApplyState(s)` to check if a state is terminal.

## Logging

- **Use the `LogAttrs()` helpers for apply/operation/task logs.** When a `*storage.Apply`, `*storage.ApplyOperation`, or `*storage.Task` is in scope, build the triage attributes with its `LogAttrs()` method instead of hand-listing identifiers:
  ```go
  logger.Error("failed to drive apply", append(apply.LogAttrs(), "error", err)...)
  ```
  The helpers (`pkg/storage/logattrs.go`) return the canonical triage set — apply/operation/task identifier, database, database type, environment, deployment, state, and (when set) repo, pr, external id(s), caller. This keeps key names consistent and lets a failed or stalled apply be triaged from logs alone. Append call-specific attrs (`"error", err`, etc.) after the spread, and don't repeat identifiers the helper already provides (avoid duplicate keys).
- **Never log the internal numeric row ID** (`apply.ID`, `op.ApplyID`, `task.ApplyID`) — it is confusable with the user-facing string identifier and is not a useful triage handle. Log the string identifier (`apply_id` = `ApplyIdentifier`), which the helpers already do. When only an `apply_operation` is in scope (parent apply not loaded), `ApplyOperation.LogAttrs()` is sufficient on its own.
- **The operation's own deployment is the routing key.** When a log is scoped to an `apply_operation` but uses the parent `Apply.LogAttrs()` (whose `deployment` is the apply's), also add `"operation_deployment", op.Deployment` — the two can differ.

## Imports

- **No re-exports or wrapper functions.** Don't create functions that just delegate to another package (e.g., `func FormatNumber(n int64) string { return ui.FormatNumber(n) }`). Callers should import the source package directly. Re-exports add indirection without value. Exception: wrappers that add transformation or special-case handling beyond a plain delegation are fine.

## Resource Cleanup

- **Database resources and Spirit objects** (`*sql.DB`, `*sql.Rows`, `*sql.Conn`, Spirit runners, services): **always** use `defer utils.CloseAndLog(x)` (from `github.com/block/spirit/pkg/utils`). Never use `defer func() { _ = x.Close() }()` — it silently discards errors.
- **HTTP response bodies**: use `defer resp.Body.Close()`, never `utils.CloseAndLog(resp.Body)`. The `bodyclose` linter only sees a direct close, so it flags the helper, and a `//nolint` to silence it fails `pkg/analyzers/nolint`. Nothing is lost: a response body's close error only says whether the connection could be reused, never whether the request succeeded.
- **One owner closes a handle; redundant closers must not assert.** A handle (`*sql.DB` etc.) passed to a constructor that closes it in its own `Close()` is owned by that component — e.g. a store built with `New(db)` closes `db` when the service holding the store is closed. Assert `Close()` only on that sole owner. If a second site also closes the same handle — commonly a test's open-time `t.Cleanup`, registered so an early failure can't leak the handle — the two closers double-close it and the later one returns `sql: database is already closed`. That redundant close must discard its error with plain `_ = x.Close()` — do **not** use `utils.CloseAndLog` or an assertion (`require.NoError`) on it, since both would surface the guaranteed `sql: database is already closed` as a spurious teardown failure or as log noise. Only the sole owner asserts/logs its close; every redundant closer discards. This is the one sanctioned exception to the "never `_ = x.Close()`" and "always `utils.CloseAndLog`" rules above: prefer a single owner per handle, and use a redundant discarded close only for early-exit leak safety.

## Concurrency

- Use `wg.Go(func() { ... })` instead of `wg.Add(1); go func() { defer wg.Done(); ... }()`.
- For background goroutines that must outlive the request context, use `context.WithCancel(context.WithoutCancel(ctx))` to preserve context values (tracing) without inheriting the request deadline.
- Protect shared state with mutex: snapshot all fields needed from a struct in a single lock acquisition rather than multiple lock/unlock cycles.

## Database Connections

- Open SchemaBot-managed connections with `mysqlconn.Open()` or `postgresconn.Open()`, which normalize the DSN and require TLS for RDS targets. Reserve `postgresconn.OpenReloadable()` for the single long-lived storage pool. The linter rejects a raw `sql.Open` outside the connection packages, local test infrastructure, and the PlanetScale engine, which manages its own mTLS config.
- After opening a database with `mysqlconn.Open()`, `postgresconn.Open()`, or raw `sql.Open(...)`, always call `db.PingContext(ctx)` to verify the connection works (Go's sql driver lazy-loads connections). An immediately error-checked `db.Conn(ctx)` right after open also satisfies this rule — for a freshly opened pool it is equivalent to a ping, since the empty pool forces a real dial and auth handshake. Outside that right-after-open window `db.Conn(ctx)` can hand back an already-pooled connection and verifies nothing, so it is not a general ping substitute.
- Always backtick-quote SQL identifiers: `` USE `db` ``, `` SHOW CREATE TABLE `tbl` ``.
- **Never manipulate DSN strings with `strings.Replace`.** Use `mysql.ParseDSN()` / `cfg.FormatDSN()` from `github.com/go-sql-driver/mysql` to parse, modify fields, and re-serialize. String manipulation is fragile and breaks on DSNs with passwords containing `/` or other special characters.

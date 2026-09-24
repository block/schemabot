# Handoff: tern Strata engine must refuse `drop_tables`

**Repo:** squareup/gap · **Area:** `apps/tern/internal/strataengine` · **Priority:** follow-up to the v0.1.88 bump (gap#12617); not a production blocker.

## Problem

schemabot v0.1.88 added `PlanRequest.DropTables` (`pkg/engine/engine.go`, about line 541). It carries the live tables that a repo's `drop_tables` config in `schemabot.yaml` asks the planner to drop. The engine contract says:

> Only the MySQL engine honors the list; every other engine refuses a plan that carries one.

The schemabot engines follow that contract:
- **Spirit:** plans the drop.
- **PlanetScale:** refuses, in `pkg/engine/planetscale/plan.go:86`.
- **Postgres:** refuses, in `pkg/engine/postgres/postgres.go:228`.

tern's Strata engine, `(*Engine).Plan` in `apps/tern/internal/strataengine/plan.go:39`, never reads `req.DropTables`. A Strata repo that lists a table under `drop_tables` gets a plan with no DROP and no error. The table stays, and the operator gets no explanation.

Flagged by the builderbot-code-review P2 on gap#12617 ("Strata engine silently ignores the new drop_tables plan field"). That thread is still unresolved.

## Why it is not a safety issue (and so not a release blocker)

- Nothing unrequested changes on the database. The listed table is simply left in place.
- The control plane already expects a data plane that drops the list. `reportDropTablesNotPlanned` in schemabot `pkg/api/plan_handlers.go:1320` logs a warning and keeps the table disclosed as skipped. Its doc comment says the plan is deliberately not refused.
- `drop_tables` is new in v0.1.88, so no Strata repo can be using it yet.

What's wrong is the UX: the user should get a clear refusal, not a silent non-drop.

## Fix

At the top of `(*Engine).Plan`, right after the `req == nil` check and before any topo work, add:

```go
if err := schemabotengine.RefuseDropTables(e.Name(), req.DropTables); err != nil {
    return nil, fmt.Errorf("strata engine plan: %w", err)
}
```

- `e.Name()` returns `storage.EngineStrata` (see `engine.go:76`). Check that the rendered message reads well, for example "drop_tables is supported only on MySQL, and this is a strata target. Remove drop_tables from schemabot.yaml". If the constant is lowercase or awkward, pass the literal `"Strata"`, as PlanetScale and Postgres pass display names.
- The refusal must come before `topoDSN` and the target pings. A bad config should fail without touching the cluster, and a unit test can then reach it without a topo.

## Tests

Add a unit test in `apps/tern/internal/strataengine/plan_test.go`. Use testify, `t.Context()`, and no containers.

1. **Refused.** `Plan` with `DropTables: []string{"_orders_old"}` and an engine with no topo DSN. Assert:
   - The error contains `drop_tables is supported only on MySQL`.
   - The error does **not** contain `no topo DSN`, which proves the refusal comes first.
2. **Empty list unchanged.** `Plan` with `DropTables: nil` on the same engine still fails with the existing `no topo DSN` error, so the guard is a no-op when the list is empty.

Include a one-line scenario comment above the test, per the repo convention.

## Also check while you're in there (verify; don't assume)

`apps/tern` doesn't mention `IgnoreTables` or `ExemptTables` anywhere either. The same engine contract says "Every engine honors [ignore_tables], discloses what it actually withheld through ExemptTables". Verify whether Strata quietly ignores `ignore_tables` too.

If it does, check whether a live table that a Strata repo names under `ignore_tables` but no schema file declares would come out of the Strata differ as a planned `DROP TABLE`. If yes, that is a real safety problem and outranks this ticket: raise it first, as its own PR. If the differ never plans drops for undeclared tables, record that finding in the PR body.

## Done when

- A gap PR, drafted from current `master` (gap#12617 is merged), that adds the guard and the tests.
- CI is green and the PR's review threads are resolved.
- The gap#12617 P2 thread gets a reply linking the fix commit, then is resolved.
- A tern image with the fix rolls out through the normal staging → production DORC flow. It doesn't need to ride the v0.1.88 train.

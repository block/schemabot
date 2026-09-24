# Handoff spec: settle check rows for an environment removed from a database's config

**Repo:** `block/schemabot` (OSS). Branch from `origin/main` (spec written against `ca8c74b49`).
**Suggested branch:** `<handle>/settle-removed-environment-checks`
**Suggested title:** `fix(github): settle check rows for an environment the database no longer has`
**Deploy:** this is a production control-plane change. Release and roll out on a weekday only.

## Problem

If an environment is removed from a database's server config while a PR is open, the PR's merge gate is stuck in progress for good.

The trigger is a server config change, not a change in the PR. In our case the database's `sandbox` environment was re-registered as a second target of `production`. After that:

1. The PR's old commit still has a stored row `sandbox/<db>`, a plan-only row with no `apply_id` that concluded `failure`.
2. A new commit re-plans the database. The plan stores rows only for the environments the database still has (`staging`, `production`), so nothing ever writes `sandbox/<db>` again.
3. `normalizeStaleContributions` (`pkg/webhook/check_aggregate.go`) folds any row on an older commit as `in_progress`, so the `production` rollup stays `in_progress` indefinitely.
4. Nothing settles the row:
   - `cleanupStaleChecks` (`pkg/webhook/pull_request.go`) skips it, because the PR still plans that database under the same type.
   - `settleChecksReplacedByNewType` only handles rows under a different database type.
   - `schemabot plan -e sandbox` is refused with `environmentNotConfiguredError`.
   - `checks backfill` only recreates missing Check Runs.

   The only remedy left is a manual delete in SchemaBot's storage.

`checks show` currently reports the row as `awaiting_plan` with remedy "comment `schemabot plan -e <environment>`". That plan can never run.

This breaks **MG-10** (a blocked aggregate converges without an external event). Here no event at all, internal or external, can make it converge.

## Fix

Generalize the existing old-type settle to cover a removed environment. **This is the precedent:** `settleChecksReplacedByNewType` already settles old-type rows "in an environment this deployment does not plan the database in, since nothing will replace it there". The same reasoning applies to a row of the same type whose environment the database no longer has.

In `pkg/webhook/pull_request.go`, either extend `settleChecksReplacedByNewType` or add a sibling called from the same place (`settleChecksReplacedByNewTypeBeforeFold`, called from `pkg/webhook/plan.go` at the three plan paths: lines ~272, ~347 and ~501 on `ca8c74b49`).

When a plan of database D (name + type) has stored its rows on `headSHA`:

- Select rows that are not the aggregate, belong to D under the **same** name and type, are on a commit other than `headSHA`, and are in an environment **not** in `h.allowedDatabaseEnvironments(D)`.
- Before writing, re-read the PR head with `FetchPullRequestNoCache`. Settle nothing if the head moved. This mirrors the existing function. Only make the GitHub call when there is a candidate row, to keep **AV-15**.
- Settle each candidate through `settleStaleCheckState`:
  - A started apply (`checkHasStartedApply`) gets `BlockStaleStartedApply` with `schema_removed_after_apply_started`. It keeps blocking; that is **MG-6**.
  - A plan-only row gets `MarkStalePlanSuccessful`, guarded in storage against an apply claiming it after the read.
- If resolving the config fails (`allowedDatabaseEnvironments` errors), settle nothing and return the error. The wrapper already logs it and keeps blocking (**MG-1**).
- Log each settle at Info, with repo, pr, head_sha, database, database_type, environment, check_id, previous status/conclusion and apply_id. That matches the existing settle logs.

Rename the wrapper and doc comment so they describe both cases, for example `settleChecksNothingWillReplace...`. Keep the existing comments on old-type behavior.

### Why this is safe (state in the PR)

- **MG-2 (a gate can't be removed by the change it guards).** Environments come from the server's config, never from the PR. A PR cannot drop an environment to clear its own gate.
- **MG-6 / MG-5.** Rows owned by an apply are never cleared. They move to `schema_removed_after_apply_started`, the same as when a PR vacates a database. The plan-only success write keeps its storage guard.
- **MG-4.** The settled row is rewritten onto `headSHA` only after verifying the head, and nothing is settled on a superseded commit.
- **MG-3.** Unchanged. The rollup still folds every row; this changes only what is stored.

### Invariant dispositions for the PR summary

- **MG-10: extends enforcement.** Add `settle...` in `pkg/webhook/pull_request.go` to its *Enforced* line, or note it under stale-check reconciliation.
- **MG-6: upholds.** Its *Enforced* line names `settleChecksReplacedByNewType`. Update the citation if you rename or split it.
- **MG-1, MG-2, MG-4, MG-5: uphold.**

## Optional, same PR

Make `checkstate.Diagnose` (`pkg/checkstate/checkstate.go`) tell the truth for such a row. Today its `awaiting_plan` remedy names a plan that will be refused. If the environment is unknown to the database's config, the remedy should be "re-plan any configured environment (or push a commit) to settle it". This needs the config passed in, so skip it if it widens the signature too far, and say so in the PR.

## Tests

Add these to `pkg/webhook/check_cleanup_integration_test.go`, next to the `...DatabaseTypeChanged...` tests, and reuse their helpers. Each test gets a scenario comment, per AGENTS.md.

1. **Plan-only row in a removed environment settles.** Rows on the old commit for `staging`, `production` and `sandbox` (failure, no apply). Config now has only staging/production. A plan on the new head stores staging/production. Then `sandbox` is `completed/success` on the new head, and the aggregate folds to the plan's real result: `success` when the plans are clean, `action_required` when one has changes.
2. **Apply-owned row in a removed environment keeps blocking.** The `sandbox` row has `apply_id` set. After the plan it is blocked with `schema_removed_after_apply_started`, and the aggregate does not pass.
3. **Plan on a superseded commit settles nothing.** The PR head moved before the settle, and the row is unchanged.
4. **No candidate rows means no PR read.** Mirror `TestE2EStaleCheckCleanupPlanWithoutOldTypeRowsReadsNoPullRequest`.
5. **A configured environment the plan didn't store keeps blocking.** For example, a single-env `plan -e staging`: the `production` row on the old commit stays blocking. This guards against settling environments the database still has.

Run `make test-integration` for `./pkg/webhook/...`, or the full `make test`. Run `scripts/test-flaky.sh <TestName> 5 ./pkg/webhook/...` on the new tests.

## PR summary

Follow `origin/main:.github/pull_request_template.md`. Draft PR. Include a before/after diagram from one concrete example:

> A PR planned `orders` in `staging`, `sandbox` and `production`; sandbox failed. The operator then removes `sandbox` from `orders`' config, and the author pushes a new commit.

```
Before                                    After

┌────────────────────────────┐            ┌────────────────────────────┐
│ new commit planned:        │            │ new commit planned:        │
│ staging ✓  production ✓    │            │ staging ✓  production ✓    │
└─────────────┬──────────────┘            └─────────────┬──────────────┘
              │ fold                                    │ settle, then fold
              ▼                                         ▼
┌────────────────────────────┐            ┌────────────────────────────┐
│ sandbox row, old commit    │            │ sandbox row: plan-only,    │
│ folds as in_progress       │ ✗ forever  │ settled success on new     │
│ no plan can replace it     │            │ commit (apply-owned: stays │
└─────────────┬──────────────┘            │ blocked)                   │
              ▼                           └─────────────┬──────────────┘
┌────────────────────────────┐                          ▼
│ SchemaBot (production)     │            ┌────────────────────────────┐
│ in_progress, can't merge   │            │ SchemaBot (production)     │
└────────────────────────────┘            │ success                    │
                                          └────────────────────────────┘
```

Check the alignment in a second pass after pasting. Do not use internal names; `orders` is fictional.

## Internal context (keep out of the PR and commits)

- **Live cases.** squareup/java#521241 (featurama) and squareup/go-square#106841 (vandelay). Their sandbox rows were stored on commits `2aac92a6` and `6e02ca14`, before block-platform-core-infrastructure#59219 / #59220 re-registered `-002` as a multi-target member.
  - `sq schemabot checks show squareup/java 521241 -e production` shows `sandbox/featurama ... failure awaiting_plan`.
  - `checks backfill squareup/go-square -e production --dry-run` reports `go-square#106841` as stuck, waiting on an operator.
- **Unsticking those PRs once the fix is deployed.** Comment `schemabot plan -e production` on each PR, or push a commit. The plan stores production, settles sandbox, and folds. Don't run plans or applies on a weekend.
- **Interim, if the merge is needed before the fix ships.** An operator deletes the two stale `sandbox` rows from production storage. That needs explicit approval from Armand.
- **Rules.** No `--no-verify`, no "migration", no Co-Authored-By trailer. Request Copilot once at open, and reply to every review comment.

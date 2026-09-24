# Handoff: list finished schema changes by when they finished

## Problem

`schemabot status` lists finished schema changes under **Recent schema changes**, newest first by when each one **started**. A long apply that just finished sinks below the ones that started after it.

Real example, production, 11-19: the privacyvault apply `apply-bb446aabcdb3494e` ran for 1 day 8 hours and had just finished. It did not appear in the default 20 rows, because about 20 short applies started after it and finished before it. It only showed up with `-d privacyvault`.

The list's `--last` window already uses last activity, so it treats a two-day copy as recent. Only the sort order ignores it.

## Goal

The finished section of `schemabot status` lists applies newest first by **finish time**, and shows that time in the table.

Out of scope:
- The active section. Its rows have no finish time.
- Single-request views (`--state`, `--failed`, and `--last` alone). They can mix active and finished rows, so they keep the current order.
- `GET /api/history/{database}`.

## Constraint: no index

This is done **without adding an index**. Index builds on the production storage are a risk we don't want for a display change.

No index is needed, because every status call already reads every matching row:

- `CountRecentByState` (`pkg/storage/internal/sqlstore/applies.go`) runs on every `GET /api/status`. It is `SELECT state, COUNT(*) ... GROUP BY state` with the same WHERE as the list, and no index covers `environment` or `state`, so it reads every matching row.
- Today the list query `ORDER BY id DESC LIMIT n` can stop early. The new query sorts the finished rows by `completed_at` and keeps the top `n`. MySQL does this with a small in-memory top-N sort, not a temp table.
- So the new list query reads the same rows the count query already reads on the same call. Production has about 1,400 applies in total today.

If the table grows large enough for this to matter, the count query hits the limit first. That is a separate decision.

## Design

### Storage: `GetRecent` with `FinishedOnly`

When `filter.FinishedOnly` is set, order by finish time:

```sql
ORDER BY completed_at DESC, id DESC
```

Every other filter keeps `ORDER BY id DESC`. Tie finish order to `FinishedOnly` because it is the only filter under which every row has a finish time. Explain that in the `GetRecent` doc comment. The current comment there explains why the order must not move, and it needs rewriting. The reasoning below replaces it.

Why the order stays stable for paging:
- `completed_at` is set once. Every terminal write is `completed_at = COALESCE(completed_at, NOW())`, so a finished apply's key never moves.
- A newly finished apply lands above every page already read, like a newly created one does today.
- Three paths clear `completed_at` when an apply goes back to running: the claim transition (around line 2734) and the two retryable resets (around lines 2988 and 3034). Such an apply leaves the finished set. When it finishes again it lands on top. If it does this in the middle of a page walk that hasn't reached its old place yet, the walk misses it. A fresh first page shows it. Document this in `docs/schema-intelligence.md`.

**Check before coding:** are there terminal rows with `completed_at IS NULL`, from old code or a path that skips the COALESCE?

```sql
SELECT state, COUNT(*) FROM applies WHERE completed_at IS NULL AND state IN (<terminal states>) GROUP BY state;
```

Run it on staging yourself. Armand runs it on production. If any rows come back, order by `COALESCE(completed_at, created_at)` and use the same expression in the cursor. Don't use `updated_at`, because it can move.

### Cursor

`starting_after` stays an apply ID, so the API shape doesn't change.

- `statusListAnchor` (`pkg/api/progress_handlers.go`) returns the anchor's sort key as well as its row id.
- Add the cursor time to `RecentAppliesFilter` (for example `AfterCompletedAt`). Under `FinishedOnly` the WHERE becomes:

  ```sql
  (completed_at < ? OR (completed_at = ? AND id < ?))
  ```

  `completed_at` is `datetime` with second precision, so same-second ties are common. The `id` tiebreak handles them.
- If the anchor has since gone back to running, its `completed_at` is NULL. Return `400` with an actionable message, for example: `starting_after apply X is running again; start from the first page`. Don't guess a position.

### API and docs

`GET /api/status` keeps the same shape. Its order changes for `active=false`. Update `docs/schema-intelligence.md` in the same PR, as AGENTS.md requires:
- "Applies are listed newest first, in the order they were created": `active=false` is now ordered by finish time.
- The paging paragraph: "The order never changes ..." needs the reopen case above.

### CLI

Sorting by finish time while showing STARTED would look shuffled, with "1 day ago" between "21 minutes ago" rows. The finished section should show **FINISHED** (relative time) in place of STARTED, so the visible column is the sort key.

- Check that `ActiveApplyData` carries the completed time, and add it if not.
- Update the TEMPLATES.md preview for the status list.
- If a CLI GIF shows `schemabot status`, regenerate it with fictional fixture data, per AGENTS.md.

An older CLI talking to a newer server gets rows in finish order under a STARTED column. That looks odd but is harmless. Say so in the PR.

## Tests

Storage tests go in `pkg/storage/storagetest/applies.go`, which runs against both MySQL and Postgres:
- An apply created first but finished last comes first under `FinishedOnly`. This is the privacyvault case with fictional names.
- Two applies finished in the same second come out by id, newest first.
- A paged walk with `limit=1` across several finished applies lists each one exactly once.
- An apply reset to running leaves the finished list. When it finishes again, it is first.
- Lists without `FinishedOnly` keep id order.

API (`pkg/api`):
- `starting_after` continues in finish order.
- An anchor that is running again returns `400` with the message.

CLI:
- A template test for the FINISHED column in the sectioned view.

## Invariants

`docs/invariants.md` has no entry for status list order or paging. This doesn't touch check state, leases, apply states, or control requests. Say that in the PR.

## Rollout

- No change to the storage schema, so nothing to bootstrap.
- Ship in a normal release. The server change and the CLI column change can land in one PR.

## Open questions

1. Should `--failed` also use finish order? Failures are always finished, so it could. It goes through the single-request path, so it is a separate change.
2. Should the FINISHED cell include duration, as `schemabot status -d <db>` already shows?

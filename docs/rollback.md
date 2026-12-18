# Roll back a schema change

A rollback undoes an apply by running a new schema change. SchemaBot plans the
database back toward the schema it saved when it planned that apply. You review
that plan, then confirm it. This page covers when to roll back, how it works,
and what to do with the pull request afterwards.

**In short:**

- **The pull request hasn't merged.** Roll back from the pull request with
  `schemabot rollback <apply-id> -e <environment>`, then make the pull
  request's schema files match the database.
- **The pull request has merged.** A rollback is the wrong tool. Open a new
  pull request with the inverse change; it plans, applies and merges like any
  other change.
- **The change deleted data.** Neither path brings it back. Rolling back a
  dropped column or table adds it back empty, so restore the rows from a
  backup.

## Pick the right path

| Situation | What to do |
|---|---|
| You tried a change in staging and decided against it | Roll it back from the pull request, then [make the pull request match](#make-the-pull-request-match). |
| An apply on an open pull request caused a problem | Roll it back from the pull request, then fix the change, or drop it and [make the pull request match](#make-the-pull-request-match). |
| The pull request has merged | Open a new pull request with the inverse change. |
| The apply is still running | `stop` or `cancel` it instead; see the [CLI guide](cli.md). |
| A Vitess apply is still in its revert window | `schemabot revert <apply-id> -e <environment>`; see [Rollback and revert on Vitess](#rollback-and-revert-on-vitess). |
| Another apply has run on the database since yours | A rollback undoes only the latest apply. [Undo the change with an apply](#undo-the-change-with-an-apply) instead. |
| The apply ran on more than one target, such as several shards | A rollback plans against a single target. [Undo the change with an apply](#undo-the-change-with-an-apply) instead. |

### When rollback helps

Rollback is most useful before a change merges, while you are still finding out
whether you want it:

- **Experiments in staging.** Try an index against a slow query, or a column
  for a feature you're prototyping. If it doesn't pan out, roll it back and
  drop it from the pull request, and staging looks as it did before.
- **A staging apply that went wrong.** The application broke against the new
  schema, or the change was heavier than expected. Roll it back, then fix the
  change on the same pull request.

### Once the pull request has merged

Open a new pull request that changes the schema files back. SchemaBot refuses
a rollback comment on a merged pull request: the base branch still declares
the change, so the next pull request that plans this database would propose it
again. A new pull request keeps the schema files and the database in
agreement, and it goes through the usual review, environment order and checks.

If the merged pull request still holds the database lock, for example from a
rollback planned before the merge, the refusal says so. Comment
`schemabot unlock` on the merged pull request to release it, so the new pull
request can apply.

### Undo the change with an apply

When a rollback is refused, undo the change the ordinary way: make the schema
files describe the schema you want, and apply that.

- **The pull request has merged.** Open a new pull request that changes the
  schema files back, as above.
- **The pull request hasn't merged.** Remove the change from the pull
  request's schema files. The pull request then no longer changes that
  database's files, so SchemaBot wouldn't plan the database. Add a
  [nonce edit](pre-merge-workflow.md#reconciling-drift-with-a-nonce-edit) to
  its `schemabot.yaml` as well. The plan then compares the files with the
  database and lists what it takes to match them. Apply that plan.

## How a rollback works

When SchemaBot plans a change, it saves the schema of the database's tables as
they are before the change. A rollback plans from those saved files against the
database as it is now. That makes a rollback an ordinary plan: you see its DDL,
its lint findings and its unsafe changes before anything runs, and it runs as a
new apply with its own apply ID.

Suppose `apply-example-73` added the index `idx_status` to `orders` in staging,
and you want it gone:

```
┌────────────────────────────────────────────────┐
│ schemabot rollback apply-example-73 -e staging │
│ plans orders back toward the saved schema:     │
│   ALTER TABLE `orders` DROP INDEX `idx_status` │
│ takes the database lock, pins this plan        │
└───────────────────────┬────────────────────────┘
                        │ you review the plan, make idx_status
                        │ invisible, and check that queries still
                        │ perform without it
                        ▼
┌────────────────────────────────────────────────┐
│ schemabot rollback-confirm -e staging          │
│   --allow-unsafe                               │
│ runs the pinned plan as apply-example-74       │
└───────────────────────┬────────────────────────┘
                        │ apply-example-74 completes
                        ▼
┌────────────────────────────────────────────────┐
│ staging check: action_required                 │
│ the PR still adds idx_status; the database     │
│ no longer has it                               │
└────────────────────────────────────────────────┘
```

Dropping an index is an unsafe change, so this rollback needs `--allow-unsafe`,
exactly as an apply would. The plan also says what to check before you pass it:
make the index invisible, and confirm that the application's queries still
perform without it.

The rollback plan covers every table that differs from the saved schema. If
someone changed the database outside SchemaBot after the apply, that change
shows up in the rollback plan too, so read the plan before you confirm it.

## Roll back from the pull request

![A rollback on a pull request: the rollback plan, its confirmation, the blocked check, and the commit and plan that clear it](../assets/pr-rollback-demo.gif)

1. **Find the apply ID.** The apply's progress and summary comments on the pull
   request show it, for example `apply-example-73`.
2. **Plan the rollback.** Comment
   `schemabot rollback <apply-id> -e <environment>`. SchemaBot posts a
   *Schema Rollback Plan* comment with the DDL, takes the database lock, and
   pins that plan. Nothing runs yet, and the check doesn't change.
3. **Confirm it.** First do what the plan's confirmation steps ask. For a
   dropped index, make the index invisible and check that the application's
   queries still perform without it. Then comment
   `schemabot rollback-confirm -e <environment>`, adding `--allow-unsafe` when
   the plan lists unsafe changes, such as dropping a table or an index the
   apply created. Progress comments follow, as they do for an apply.
4. **Make the pull request match.** The check now blocks the merge, because
   the pull request still asks for the change. See
   [Make the pull request match](#make-the-pull-request-match).

To back out before you confirm, comment `schemabot unlock`. That drops the
pinned rollback plan and releases the lock.

SchemaBot also re-plans other open pull requests for the database once the
rollback completes, as it does after any apply, so their checks reflect the
schema the rollback left. [Check runs](check-runs.md#rollback) has the full set
of check states.

### Make the pull request match

1. Push a commit that removes the change from the schema files.
2. Comment `schemabot plan -e <environment>`. What it does depends on what the
    pull request still changes:
    - **Other schema files.** The plan compares them with the database. It
      clears the block once they match, and otherwise lists what still differs.
    - **No schema files.** The plan says so and refreshes the check as passing.
      That check confirms only that the pull request no longer changes the
      schema files. It compares nothing with the database. To confirm the
      database matches the files, add a
      [nonce edit](pre-merge-workflow.md#reconciling-drift-with-a-nonce-edit)
      and plan again: an empty plan means they match.

Name the environment but not the database: a plan for one named database looks
for that database's files in the pull request, and finds none once the change
is gone.


## Roll back from the CLI

`schemabot rollback <apply-id> -e <environment>` shows the same plan in the
terminal and asks for confirmation, then follows the new apply to completion.
See [Review a rollback before running it](cli.md#review-a-rollback-before-running-it)
for the full output.

![CLI rollback previews the index change, accepts confirmation, and completes a new apply](../assets/cli-rollback.gif)

## If a rollback fails

A failed rollback leaves part of the change it was undoing in place. Don't
start a new apply of the schema files as they stand: they still declare the
change, so the apply would plan it again. Fix the failure, then
[undo the change with an apply](#undo-the-change-with-an-apply): make the
schema files describe the schema you want, and apply them. That apply plans
from the live schema, so it runs only what the rollback didn't finish. The
failure output on the pull request and in the CLI gives the same steps.

## Who can roll back

- **The people who can apply to the database.** A rollback runs DDL, so it
  checks the same authorization as an apply.
- **No approving review, passing checks, or earlier environment first.**
  A rollback is the recovery path, so it skips the gates an apply waits on.
- **During a freeze, from the pull request.** A freeze never holds a pull
  request rollback. It does hold a CLI or API rollback; see
  [Freeze an environment](freeze.md).

## Which applies can be rolled back

A rollback is refused, with the reason and what to do instead, unless the
apply:

- **has completed.** A running or stopped apply is stopped or cancelled
  instead.
- **is the latest completed apply** on its database and environment.
- **ran from this pull request**, when you roll back with a comment, and the
  pull request hasn't merged. A closed pull request that never merged can
  still roll back.
- **saved the schema when it was planned.** If it couldn't, the refusal names
  the tables and why.
- **ran on one target, in an environment that routes to one target.** A
  rollback is one plan, made against one target. An apply that reached
  several targets, an apply narrowed to one of several with `--target`, and
  any apply in an environment that now routes to several are refused.
  [Undo the change with an apply](#undo-the-change-with-an-apply) instead.

## What a rollback doesn't undo

- **Data.** A rollback restores the schema, not the rows. Rolling back an
  added column or table drops it, along with everything written to it since,
  which is why that rollback needs `--allow-unsafe`. Rolling back a dropped
  column or table adds it back empty. Restore lost rows from a backup.
- **PostgreSQL types.** A rollback reverses table changes only. Types the
  apply created or changed stay in place, and PostgreSQL can't remove an enum
  label at all. The rollback plan lists what it keeps. When the types are all
  that changed, it says there is nothing else to roll back.
- **Tables in `ignore_tables`.** They stay out of the rollback, as they stayed
  out of the apply.
- **Changes the engine refuses.** When the rollback plan contains a change the
  engine can't run, the plan says why and nothing runs.
  [Undo the change with an apply](#undo-the-change-with-an-apply) instead,
  with the fix the refusal names.

## Rollback and revert on Vitess

On Vitess through PlanetScale, an apply that copies rows keeps a revert window
open after cutover. While the window is open,
`schemabot revert <apply-id> -e <environment>` undoes the deploy request inside
PlanetScale, without planning a new change. Once the window closes, or when you
close it with `skip-revert`, a rollback is the way to undo it. Instant DDL
never opens a window, so a rollback is the only way to undo one. See
[Vitess on PlanetScale](vitess.md).

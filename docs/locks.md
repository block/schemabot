# Database locks

SchemaBot runs one schema change per database at a time, and the database lock
is how it keeps that rule. This page covers when a lock ends on its own and the
two cases where you should end one yourself.

**In short: finish the change and merge the PR. Release a lock by hand only when
the work is being abandoned or someone else is taking it over.**

## What a lock covers

- An apply takes the lock for its database. The lock covers every environment
  of that database, so a PR that applied to staging also holds production.
- A PR keeps its lock after its apply finishes, until the PR merges or closes.
  Until then the change is live but not yet on the base branch, so another PR
  planned from the base branch would undo it.
- A CLI apply keeps its lock after it finishes, unless it ran with `--yield`.
  The holder runs `schemabot unlock -d <database>` once the change is done.
- `schemabot locks` lists every lock that is held, who holds it, and since when.
  See [Check locks](schema-intelligence.md#check-locks) for the API.

## Finish by merging

The normal way to end a lock is to finish the change: apply it to every
environment, then merge the PR. Merging releases the lock, and the base branch
now matches what the database runs, so the next PR plans against the real
schema.

If another PR holds the lock you need, wait for it to merge. Then rebase onto
the base branch and plan again. Your plan should show only your change; if it
also undoes theirs, your branch is still stale.

Releasing a lock does not make two schema changes safe to run together. A plan
is a diff against the live schema, so a second change running at the same time
makes it wrong. Don't release a lock to get a change in sooner.

## Release a lock only to abandon or take over the work

### Abandoning a change

You have decided not to ship the change, or not as written.

1. If an apply is still running, end it first with `cancel`, or with `stop`
   where the engine supports it. A lock is never released while its apply is
   running or stopped.
2. If the change already applied in an environment, roll it back while the PR
   is still open: `schemabot rollback <apply-id> -e <environment>`, then
   `schemabot rollback-confirm -e <environment>`. Otherwise the database keeps
   a change the base branch doesn't have, and the next plan for that database
   includes undoing it. A rollback is a new schema change, so review its plan.
3. Close the PR. Closing releases its locks. If you want to keep the PR open
   and rework it, comment `schemabot unlock` instead.

### Taking over someone else's work

The holder can no longer finish the change: they are away, their CLI session is
gone, or the work has moved to someone else.

1. Ask the holder to release it. On their PR they comment `schemabot unlock`;
   from their CLI they run `schemabot unlock -d <database>`.
2. If they can't, someone with write access runs
   `schemabot unlock -d <database> --force`. It shows who holds the lock and
   since when, and asks you to answer `yes` first. This is an administrative
   action, not a routine retry. A PR comment can never release another PR's
   lock.
3. Before applying anything, look at what the previous holder left behind:
   `schemabot status` and the old PR's comments. Then plan again.

## What unlock does not do

- **It does not release a lock an apply still needs.** While an apply for the
  database is running or stopped, `unlock` keeps the lock and names the apply.
  Wait for it or cancel it if it is running; resume or cancel it if it is
  stopped.
- **It does not pass the check.** If the PR still has unapplied schema changes,
  its SchemaBot check keeps blocking until the changes are applied or a new
  plan shows none.
- **On a PR, it releases every database lock the PR holds**, across all
  environments, and discards the PR's locked plans.

See [check runs](check-runs.md#unlock-and-close) for how unlock and close
affect the check, and the [CLI guide](cli.md) for `unlock` and `apply --force`
flags.

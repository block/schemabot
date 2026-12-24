# Database locks

SchemaBot runs one schema change per database at a time, and the database lock
is how it keeps that rule. This page covers when a lock ends on its own and the
two cases where you should end one yourself.

**In short: finish the change and merge the PR. Release a lock by hand only when
the work is being abandoned or someone else is taking it over.**

## What a lock covers

- An apply takes the lock for its database on the SchemaBot server that ran
  it. That lock covers every environment the server handles, so when one
  server handles both staging and production, a PR that applied to staging
  also holds production. When staging and production run on separate
  servers, each with its own GitHub App, each server keeps its own lock.
- A PR keeps its lock after its apply finishes, until the PR merges or closes.
  Until then the change is live but not yet on the base branch, so another PR
  planned from the base branch would undo it.
- A CLI apply keeps its lock after it finishes, unless it ran with `--yield`.
  The holder runs `schemabot unlock -d <database> -t <type>` once the change
  is done.
- `schemabot locks` lists every lock that is held, who holds it, and since when.
  It lists the locks held on the server you point it at. See
  [Check locks](schema-intelligence.md#check-locks) for the API.

## Lock through the interface that owns the change

A lock records who owns the next change to a database, so take and release it
through the same interface the change comes from.

- **When pull requests are your source of truth,** the PR owns the lock. It
  takes the lock when it applies, holds it until it merges or closes, and
  releases it with `schemabot unlock` on the PR. A lock taken or released from
  the CLI on the side doesn't know about the PR, so it can hand the database to
  a change the PR still expects to hold, or leave the PR holding a plan nobody
  is guarding. Keep CLI applies and `schemabot unlock` from the terminal for
  break glass: a GitHub outage, or a holder who can no longer finish.
- **When the CLI is how you work,** for one person or a small team running
  changes from a terminal, the CLI owns the lock: a CLI apply takes it, and
  `schemabot unlock` releases it. Nothing else expects to hold it.

The more people and databases share a server, the more it matters to keep to
one interface. Access settings can enforce it: the PR command check decides
who may run `unlock` on a PR, and releasing a lock from the CLI needs write
access, with forcing a release reserved for administrators (see
[access rules](auth.md#what-read-and-write-access-include)). Locks are not part
of the [control commands](auth.md#control-commands), so a team allowed to stop
and start its changes from the CLI cannot release locks there.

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

1. If an apply is still running or stopped, comment
   `schemabot cancel <apply-id> -e <environment>` on the PR and wait for the
   apply to finish cancelling. Don't use `stop`: it pauses the apply, and a
   paused apply keeps its lock, so the next steps can't release it.
2. If the change already applied in an environment, roll it back while the PR
   is still open, with these comments on the PR:
   `schemabot rollback <apply-id> -e <environment>`, then
   `schemabot rollback-confirm -e <environment>`. Otherwise the database keeps
   a change the base branch doesn't have, and the next plan for that database
   includes undoing it. A rollback is a new schema change, so review its plan.
3. Close the PR. Closing releases its locks. If you want to keep the PR open
   and rework it, comment `schemabot unlock` instead.

### Taking over someone else's work

The holder can no longer finish the change: they are away, their CLI session is
gone, or the work has moved to someone else.

1. Run `schemabot status` and settle any apply still running or stopped on the
   database, with the holder if you can reach them. A CLI release does not
   check for one, so releasing first can leave an apply running with no lock.
2. Ask the holder to release the lock. On their PR they comment
   `schemabot unlock`; from their CLI they run
   `schemabot unlock -d <database> -t <type>`.
3. If they can't, a SchemaBot administrator runs
   `schemabot unlock -d <database> -t <type> --force`. Access to a database
   is not enough: forcing a release needs the server's admin access (see
   [access rules](auth.md#what-read-and-write-access-include)). The command
   shows who holds the lock and since when, and asks you to answer `yes` first.
   This is an administrative action, not a routine retry. A PR comment can
   never release another PR's lock.
4. Before applying anything, read the old PR's comments to see what the
   previous holder left behind. Then plan again.

## What unlock does not do

- **On a PR, it does not release a lock an apply still needs.** While an apply
  for the database is running or stopped, the `unlock` comment and closing the
  PR both keep the lock, and the comment names the apply. Wait for it or cancel
  it if it is running; resume or cancel it if it is stopped. A PR closed while
  its apply runs releases its locks when the apply finishes. The CLI's
  `unlock` makes no such check, so run `schemabot status` and settle any apply
  before you release a lock from the terminal.
- **It does not pass the check.** If the PR still has unapplied schema changes,
  its SchemaBot check keeps blocking until the changes are applied or a new
  plan shows none.
- **On a PR, it releases every database lock the PR holds**, across all
  environments, and discards the PR's locked plans.

See [check runs](check-runs.md#unlock-and-close) for how unlock and close
affect the check, and the [CLI guide](cli.md) for `unlock` and `apply --force`
flags.

# Releasing SchemaBot

A release is a `vX.Y.Z` tag. This document covers what a tag does and does not
guarantee, what gets checked before one is pushed, and how the release then rolls
out.

It is written for maintainers, but published on purpose. If you run SchemaBot,
the checks below are the ones that decide whether moving from one tag to the next
is safe for you too.

**Upgrading?** Read the release notes for every tag you are skipping past, not
just the one you are landing on. They are the only place a required config edit,
a changed default, or a deploy ordering constraint is written down.

Two terms recur below. SchemaBot can run **everything in one process**, which is
the simplest way to deploy it and where most people start: one binary talks to
GitHub, owns its storage, and connects to your databases itself. That is *local
mode*. It can also be split in two, which is *gRPC mode*: a **control plane**
serves the API, receives GitHub webhooks, and owns storage, while one or more
**data planes** connect to the databases and drive the schema change, reached by
the control plane over gRPC. The modes can be mixed per database environment, and
[configuration.md](./configuration.md) covers both.

If you run local mode there is one process to upgrade, so
[Two planes, and deploy ordering](#two-planes-and-deploy-ordering) does not apply
to you. Everything else here does.

## Every release is deployed to production

SchemaBot is developed by Block and runs Block's own schema changes, so every tag
in this repository is a tag Block deploys. Releases are not cut on a calendar. A
tag goes out when merged work is ready to roll, reaches a pre-production (e.g.
staging) control plane and its data planes first, then production, and anything
found along the way is fixed forward in the next tag.

Note the order, because it is easy to read too much into it: **the tag comes
first and the rollout follows it.** Publishing a tag says nothing about how the
version behaves in production, since at that moment it has not run there. The
[pre-tag checks](#pre-tag-checks) are all a fresh tag has behind it, and they are
static checks rather than evidence from a running system.

What the arrangement gives you is a project under continuous production load. The
maintainers depend on the same code you do, on the same day you can get it, so
regressions surface against real schema changes fast and the fix ships as the next
tag rather than waiting on a report from the field.

The one practical caveat: production exposure builds up with a tag's age, so the
newest tag has the least of it. Take the newest tag for the newest work, and an
older one when you would rather have the mileage.

### What Block deploys

Kubernetes, with Helm, from a GitOps repository where the deployed version is a
checked-in value and a rollout is a pull request that changes it.

**The same container image this repository publishes.** No internal fork, no
separately built binary. The image comes from `ghcr.io/block/schemabot` at the
released tag, by way of a registry mirror that changes where the bytes are
fetched from but not which image runs. A bug you hit in the published image is a
bug in the image Block is running.

That covers the control planes and most of the data planes, including a
multi-region deployment that runs one control plane driving three regional data
planes entirely on the published image. A few data planes are instead existing
in-house services that embed SchemaBot as a Go module, which is the second shape
described under [deploy ordering](#two-planes-and-deploy-ordering).

**The same Helm chart this repository publishes**, via a thin wrapper chart that
declares the published chart as a dependency. The templates that render the
workload are the ones in [`charts/schemabot`](../charts/schemabot). The wrapper
only supplies deployment-specific values and the surrounding cluster resources
(networking and service mesh policy) that are specific to Block's environment and
have no business in a general-purpose chart.

**The same CLI.** Block engineers reach SchemaBot through an internal developer
CLI that embeds the published SchemaBot CLI rather than reimplementing it, so the
commands in these docs are the commands people actually run. Bumping that wrapper
is the last step of a rollout.

Control planes go first, then the data planes, except when the release is an
engine fix. See [Two planes, and deploy ordering](#two-planes-and-deploy-ordering)
for why.

## What a release produces

Pushing a `vX.Y.Z` tag triggers two workflows:

| Workflow | Artifacts |
| --- | --- |
| `Release` (GoReleaser) | `schemabot` binaries for linux/amd64, linux/arm64, darwin/arm64, plus checksums, attached to a GitHub Release; then a formula update opened in `block/homebrew-tap` |
| `Docker & Helm` | `ghcr.io/block/schemabot:vX.Y.Z`, and the Helm chart `oci://ghcr.io/block/charts/schemabot` version `X.Y.Z`, whose default image is `vX.Y.Z` |

A prerelease tag such as `vX.Y.Z-rc.N` publishes the image `vX.Y.Z-rc.N` and the chart `X.Y.Z-rc.N`, which `helm install` skips unless you pass `--devel`. Only builds of `main` move the image's `latest` tag.

Nothing else is required. There is no manual artifact step.

## Update Homebrew

The `Release` workflow's `homebrew` job updates the formula in
[block/homebrew-tap](https://github.com/block/homebrew-tap) on every tag. It triggers the tap's
bump workflow, which downloads each platform archive, records its checksum, and opens a formula
update for review. Merge that PR after its checks pass. Users then receive the release with
`brew upgrade block/tap/schemabot`; Homebrew maintains the `schemabot` command on PATH.

A pre-release tag, one with a hyphen such as `v1.2.0-rc.1`, skips the job, so it never moves the
stable formula.

If the `homebrew` job fails, the `Release` run turns red and GitHub notifies whoever pushed the
tag. The release itself is already published. Fix the cause, then re-run the job, or trigger the
bump by hand:

```bash
gh workflow run bump-formula.yaml --repo block/homebrew-tap \
  -f repo=block/schemabot -f formula=schemabot -f tag=vX.Y.Z
```

The formula supports Apple Silicon macOS and Linux arm64/amd64, matching the published
archives. Verify `schemabot init` from a fresh application directory before advertising a
new onboarding flow in the quick start.

## What the version number means

Every version is a deployment. There are no tags cut and shelved, no numbers
skipped over, no builds that existed only to be published: each version in the
history is one Block rolls out to production, so the sequence reads as a record of
deployments in order.

What the number is not is a semver compatibility promise. SchemaBot is pre-1.0, so
a patch bump tells you a release is newer, not that it is a drop-in replacement,
and it can carry a behavior change.

The compatibility signal lives in two places instead. The
[pre-tag checks](#pre-tag-checks) below are what every release has to clear, and
the release notes spell out anything a release asks of an operator: a config edit,
a changed default, a deploy ordering constraint, a storage schema change. Read the
notes as the contract.

Nothing makes an install take the releases in order, either. An install can skip
from any release straight to the latest one, and in gRPC mode it can roll its
planes in either order. Every release is built to be safe for that upgrade: a
change never relies on an earlier release having been rolled out first. The one
exception is a boundary this page names, such as the storage time zone pin in
[Two planes, and deploy ordering](#two-planes-and-deploy-ordering): builds on
either side of it must not share storage, so crossing it is a stop-then-start
rather than a roll. The release boundaries below keep a rollback decision about one change from dragging
others along; they are never what makes an upgrade safe.

## Cadence and release boundaries

A release usually carries several merged commits. Every tag has to be rolled out
through pre-production and then production, so batching amortizes that time rather
than paying it per change.

There is no minimum number of commits however, and a single commit is still a
perfectly good release. If the next rollout step needs code that is only on `main`,
cut the next patch release instead of deploying an unreleased commit or sitting on
the fix until more work piles up.

What a batch should not do is put changes together that constrain each other. A
release cannot be rolled back in parts, so trouble in one change forces a decision
about all of them, and a change that needs its own rollout ordering drags the rest
of the batch along with it.

**Prefer the tip of `main`.** It is the default and usually the right release
commit. Everything merged since the last tag goes out together.

**When not to choose `main`:** when the range since the last tag holds a commit
that needs its rollout done a particular way. Bundling one of those makes every
other change in the tag inherit its constraint. So read the commits in the range
before tagging, and look for:

- Storage schema column renames or removals, which follow the rename rules
  below
- Protobuf or API changes whose new behavior starts only once the data planes
  run them
- Config shape changes, where the new binary rejects the deployed config or the
  running binary rejects the new one
- Data-plane changes that are not backward compatible with the deployed control
  plane

Found one? Tag the commit before it and let that release roll out, then give the
constrained change a tag of its own. That keeps our own rollout simple, but it
does not make the change safe for an install that skips both tags. A change that
is only safe after another release has rolled out is not ready to merge: make it
safe on its own first, as the checks below describe.

Column renames deserve special care, because an install can jump from a release
that knows only the old column straight to one that reads only the new one. So
the release that switches reads to the new column also carries the data into it,
and every later release keeps doing so, so an upgrade from any earlier release
finds its rows where the code looks. Decide whether the old column can go from
the storage itself and the running pods, never from which tags have rolled out:
a drop is safe only when no row still holds data only in the old column and
every running pod is on a release that no longer names it, because a pod whose
code still names the column fails every query on its table. The bootstrap's
refusal of destructive statements (below) keeps the drop from running until an
operator opts in; [Retiring a column](./storage-schema.md#retiring-a-column)
gives the steps. Keep the contraction step away from unrelated fixes, so an operator can
choose a pre-contraction release without giving up the fix they came for.

## Two planes, and deploy ordering

The two shapes, side by side:

```
local mode
  GitHub ──► schemabot ──► your databases
             API, webhooks, storage, engine: all one process

gRPC mode
  GitHub ──► control plane ──┬─gRPC─► data plane ──► databases
             API, webhooks,  ├─gRPC─► data plane ──► databases
             storage         └─gRPC─► data plane ──► databases
```

A data plane owns the connection to the databases it is responsible for and runs
the engine that drives the schema change. The control plane never touches those
databases; it decides what should happen and asks a data plane to do it. That is
what makes a fleet possible: one control plane, and a data plane per region,
account, or network boundary that the control plane could not reach itself.

This section is about gRPC mode. In local mode there is one process and one
artifact, so there is no ordering question: upgrade it and you are done.

In the usual gRPC-mode deployment both boxes above are **the same published
image**, started with different config. Nothing is embedded and nothing is
custom-built.

```
tag vX.Y.Z
  ├─ container image ──► control plane
  └─ container image ──► data planes     (same image, gRPC server mode)
```

Both therefore wait on the same artifact. They are still separate deployments
that you roll one at a time, so between the first roll and the last the two
planes are running different versions. Call that the skew window. When both
planes are the same image you control both rolls, so you can make the skew window
as short as back-to-back deploys allow.

A data plane does not have to be that image, though. A service can embed
SchemaBot as a Go module and provide its own data plane instead. The upgrade then
reaches it differently: rather than pulling a new image, its owners have to bump
the dependency, rebuild, and ship on whatever release schedule that service
follows. You control when your control plane rolls; you do not control that. The
skew window can be much longer, and you should assume it will be.

The ordering rules below are the same either way. What changes is how long you
live inside them.

**Control plane first, normally.** The gRPC contract is additive only (new
fields, never removed or renumbered), so a newer control plane and an older data
plane interoperate: unknown fields are ignored on the way in, absent fields read
as zero values on the way out. That tolerance is the gRPC surface's alone — the
control plane's HTTP JSON API rejects request fields it does not know, so a new
request field the CLI sends needs the control plane upgraded before the CLI.
The wrapper-last rule above already orders exactly that; this is why it is a
rule rather than a convention.

**Data plane first when the change is in the engine.** In gRPC mode the plan and
its diff are computed by the data plane, not the control plane, so a release whose
point is a diffing or engine fix does nothing until a data plane runs it. The
control plane's own copy of the engine does not affect plan output in gRPC mode at
all. Upgrade a data plane first for those, and often it is the only plane that
needs the release.

Anything else that changes the order for a particular release is called out in its
release notes.

**No skew window at all across the storage time zone pin.** Builds that run
their MySQL storage sessions in UTC and builds that do not must not share a
storage server whose default time zone is not UTC while any apply is in flight:
the pinned side reads the other side's lease heartbeats as stale by the zone
offset and reclaims live applies. Crossing that line in either direction, by
upgrade or by rollback, is a stop-then-start of the plane that owns the storage
pool, not a roll. The server logs the rule at storage connect when it applies;
see [MySQL storage sessions run in
UTC](./configuration.md#mysql-storage-sessions-run-in-utc).

All of which is why mixed versions have to be genuinely tolerable, and the
additive-only rule is what buys that. Outside the boundaries named above, an
install can stay mixed for as long as it needs to. A skew window still holds
back whatever the newer plane brings, so close it once the rollout is done.

## Pre-tag checks

Run these against the commit range since the previous tag
(`git diff <previous-tag>..<release-commit>`, where the release commit is normally
the tip of `main`, or whichever earlier commit was chosen under
[Cadence](#cadence-and-release-boundaries)). Each one is here because it has caught
a real problem.

### 1. Removed or renamed config keys

The server config is decoded with `KnownFields(true)`, so an unknown key is a
hard startup error. Remove or rename a key here and every deployed config that
still sets it becomes a crashloop at boot, before the process can report anything
useful.

Diff the config structs. Additions are safe. A removal or rename retires the old
key rather than deleting it, because an install can upgrade straight from a
release that still documented it. A retired key keeps parsing: the server ignores
it and logs a startup warning that names the key and says to delete it. The
release notes name the exact key so operators can grep their own configs.

Startup fails on a retired key only when ignoring it would quietly replace a
choice the operator made about how their databases are changed. The error then
names the key and says what to do instead, as the removed `spirit` run settings
do: Spirit's defaults would otherwise replace the thread and checksum behavior
the operator asked for.

### 2. Storage schema changes

SchemaBot bootstraps its own storage schema at startup (`EnsureSchema`), diffing
the embedded schema files against the live database and applying what is missing.
It **refuses destructive statements by default** — both those that lose data and
those that only remove a schema object, such as a `DROP INDEX`: the offending
statement is skipped with a warning and a metric, startup continues, and the
live schema keeps the old shape until an operator opts in with
`storage.allow_destructive_schema_changes` (see
[configuration.md](./configuration.md)). That means a release that drops a column
still starts, running against a database where the drop never happened, so the
code in that release has to tolerate the old shape too.

Diff the embedded schema files. On MySQL, a new table or column converges on
its own, but a new index does not come for free: the engine runs an index add
as a table copy, inside the same startup budget, so on a deployment with a long
history it belongs in the release notes with its statement. On PostgreSQL, new
tables, metadata-only columns, and standalone indexes land automatically. A new
index builds as a plain `CREATE INDEX` under the startup budget, so on a
deployment with a long history it belongs in the release notes with its
statement so operators can pre-create it — finish the `CREATE INDEX
CONCURRENTLY` before rolling the release, since a pod that starts while the
build is still running fails closed until it completes. A new column whose shape
needs manual remediation — `NOT NULL` without a `DEFAULT`, generated or
identity, `serial`, `UNIQUE`, `REFERENCES` with a `DEFAULT` — fails startup until an
operator creates it by hand, so it always belongs in the release notes with its
statement (see [storage-schema.md](./storage-schema.md)). A destructive
change is a coordinated operation and belongs in the release notes with
instructions, not in a routine patch release.

A column the code stops writing, or stops naming at all, is a step in
[Retiring a column](./storage-schema.md#retiring-a-column). Check that its entry
there is up to date, and when the release takes step 2, put the entry's check
query and the drop instructions in the release notes.

The diff does not have to be read out of the files by hand. Name the release
being tested and the command answers it against the live database:

```bash
schemabot storage plan --deployment west -e production --release v1.4.0
```

`storage plan` requires the release to be named — `--release`, or `--schema-dir`
pointed at a checkout — so there is no way to get an answer about a release you
did not choose. `storage apply` takes the same selectors and converges what they
name, which is how an operator readies the storage before the release that needs
it rolls; naming one is confirmed at a terminal and refused with
`--auto-approve`. Operators pre-creating an index ahead of the roll should also
read [Deploying a release that changes the
storage
schema](./storage-schema.md#deploying-a-release-that-changes-the-storage-schema)
— on MySQL an index drop is refused like any other destructive statement, but
only by a binary carrying that behavior, so a pre-created index is still removed
again by any boot of a release from before it. PostgreSQL's convergence is
additive-only and leaves it alone.

### 3. The public Go API

SchemaBot is importable as a Go library, not only runnable as a binary, so its
exported declarations are part of what a release ships. Removing one, or changing
its signature, breaks an importer's build at compile time, and almost nothing in
this repository will notice: the consumer-module tests (`e2e/consumermodule`)
build against the public startup surface the way a host binary does, but they
cover only that surface.

Diff the exported declarations across the range, and read the diff carefully: a
symbol can look removed when it was only moved between files, regenerated
(protobuf), or given a type alias that leaves the signature identical for
callers. Check what it looks like on the new tag before concluding anything.

A green `go build ./...` proves nothing on this point, since it only compiles
this module's own call sites. Something that builds cleanly here can still break
a call site we never see. When a break is unavoidable, name the package and
symbol in the release notes so anyone importing SchemaBot can find their call
sites quickly.

### 4. Resume compatibility for in-flight schema changes

**This one is specific to the MySQL engine**, which uses
[Spirit](https://github.com/block/spirit). Skip it when a release does not move
the Spirit dependency. The other engines do not have this exposure: a Vitess
change is a PlanetScale deploy request that the Vitess side owns and tracks, so
there is no checkpoint on SchemaBot's side that has to stay compatible.

How much an app restart costs depends on the change. Adding a column is usually
instant DDL and completes in milliseconds, so there is nothing to pick up. (Spirit
asserts `ALGORITHM=INSTANT` and lets MySQL decide, so when a table cannot take the
change instantly it falls back to the copy path below.) A change that needs
a table copy, such as adding an index, can run for hours to weeks on a large table.
To prevent an app restart from losing progress, Spirit keeps a small checkpoint
table alongside the table being changed and rewrites a single row in it as the copy
progresses: how far the copy has reached, how far verification has reached, the
binlog position, and the statement being applied. On restart it reads that row and
picks up from there instead of copying the table again.

This is typically safe, but when the Spirit dependency upgrades, it is important
to verify the checkpoint format is the same between the old and new versions:
diff Spirit's `pkg/checkpoint` between the two pins. A checkpoint format change
means the checkpoint table gets rebuilt from scratch, losing all table copy
progress and starting the copy over from the beginning. The best mitigation is to
ensure all long-running schema changes finish before doing the upgrade (e.g. via
the `schemabot status` CLI command).

### 5. Wire protocol

Only relevant to gRPC mode, but checked every release, since the two planes run
different versions during a rollout. Protobuf changes must be additive: new
fields with new numbers, no removals, no renumbering, no type changes. Diff the
`.proto` sources rather than the generated code, where regeneration noise buries
the field-level change.

Additive is not enough on its own when the field decides whether data is kept.
A plane older than the field never sends it, and a false bool or an empty string
looks the same as a field never sent. Check that a new plane can tell "not
stated" from both answers, and that on "not stated" it keeps the behavior the
older plane expected. Apply options stored as JSON follow the same rule.

### 6. New GitHub App permissions

Installs upgrade without changing their GitHub App, so a release that needs a
permission they do not already grant loses plans, Check Runs, or commands on
every install that has not granted it (AV-17 in
[invariants.md](./invariants.md)). Diff the permission tables in
[github-app-setup.md](./github-app-setup.md). A new permission must be marked
optional and name the server config key that turns on the behavior needing it,
and that key must be off by default; `TestGitHubAppPermissionsAreRequiredOrGatedByConfig`
fails otherwise. The release notes' upgrade notes name the permission and the key,
so operators know to grant one before turning on the other.

### 7. Error baseline

Record the deployed version's error rate before the tag goes out. Without a
baseline, pre-existing noise reads as a regression and a real regression hides
inside it.

## Cutting the tag

1. Confirm the exact commit, per
   [Cadence](#cadence-and-release-boundaries). Re-read the SHA immediately before
   tagging, since `main` may have moved while you were running the checks.
2. Tag and push:
   ```bash
   git tag -a vX.Y.Z <sha> -m "vX.Y.Z"
   git push origin vX.Y.Z
   ```
3. Watch both workflows finish. `Release` and `Docker & Helm` run independently,
   so one can pass while the other fails.
4. Confirm the image actually published:
   ```bash
   docker manifest inspect ghcr.io/block/schemabot:vX.Y.Z
   ```
5. Write the release notes. Open them with an **Upgrade notes** section that
   lists every operator action the pre-tag checks found, before any other
   change: config keys added or removed, changed defaults, new GitHub App
   permissions with the config key that needs each one, deploy ordering
   constraints, and storage schema changes. Name each key and permission
   exactly, so operators can search their own configs and App settings for it.
   When a release asks nothing of operators, say so in that section instead of
   leaving it out.

## Fixing a bad release

Never delete or move a published tag. By the time you notice, image caches, Go
module proxies, and deployment tooling have already pulled it, and moving it
leaves two different builds answering to one version.

Ship the fix as the next patch release instead, and say in its notes what was
wrong with its predecessor so operators know whether they need to skip it.

The publish workflow enforces this for images. Rerunning a release whose
server and LocalScale images are already published from the same commit skips
their push and keeps the published digests. A version tag already published
from another commit fails the run on purpose
(`scripts/ci/release-image-published.sh`).

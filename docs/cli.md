# Use the CLI

Inspect your databases, review the SQL a change needs, and follow it to
completion from your terminal. Start with one database; use the same commands
to see what is changing across your fleet.

| What would you like to do? | Start here |
|---|---|
| Try SchemaBot for the first time | [Initialize your database](#initialize-your-database) or [try the demo](../README.md#quick-start) |
| Plan every pull request | [Connect GitHub](#connect-github) |
| See what is in a database | [Read the live schema](#read-the-live-schema) |
| Recover a dropped table | [List quarantined tables](#list-quarantined-tables) |
| Make a schema change | [Plan and apply a change](#plan-and-apply-a-change) |
| Check an ongoing change | [Follow progress and control the apply](#follow-and-control-a-change) |
| Manage a PlanetScale deploy request | [Deploy, follow shards, and control cutover](#manage-planetscale-deploy-requests) |
| Understand a merge check that will not clear | [Explain a blocked check](#explain-a-blocked-check) |
| Build an integration | [Use structured output](#use-the-cli-from-scripts-and-agents) |
| Converge SchemaBot's own storage schema | [Storage schema guide](storage-schema.md) |

The examples use a MySQL database named `shop`, the database the
[sample](init.md) creates, in `staging`. Substitute a database and environment
from your server's inventory.

## Initialize your database

`init` connects to your database, imports its schema, and stores a plan proving
that the files match. It does not apply changes to the application database.
Paste a connection string or enter connection details directly in the wizard. Existing
`DATABASE_URL` and `SCHEMABOT_STORAGE_DSN` variables are detected when available.
Choose Integrated to create a separate `schemabot` database on the same server, or
connect an existing state database with Standalone. A standalone
connection must name an existing database dedicated to SchemaBot’s own data. In a terminal,
the wizard asks for everything else:

```console
$ schemabot init
```

[Initialize a database](init.md) walks through each step. Scripts and agents
pass the same decisions as flags:

```console
$ schemabot init -d shop -e staging --type mysql --dsn env:APP_DSN --storage-dsn env:STATE_DSN --namespace shop --schema-dir schema --json
{"database":"shop","environment":"staging","profile":"default","schema_dir":"/home/dev/shop/schema","plan_id":"plan-example-01","tables":4,"verified":true}
```

Keep the connection variable names stable on retries. Correct their values for
credential or address mistakes. A runtime keeps one state database and never
replaces it. A second database on the server that holds the runtime's
`--integrated` state joins that runtime: run `init --integrated` again with its
own `--dsn`, naming the same host and port. Every database's connection
variable then has to be set wherever the runtime starts. To keep a database's
state somewhere else, choose a new `--runtime` and `--profile`.
Use a local filesystem that supports exclusive directory rename for `--schema-dir`.

## Connect GitHub

To have SchemaBot plan every pull request, follow the
[GitHub App setup guide](github-app-setup.md#create-the-app-from-the-cli).
It starts with `schemabot github create-app`, which creates and installs the
App for you.

## Manage a local runtime

`local status` and `local stop` use the selected profile’s local runtime. Profile selection
follows `--profile`, `SCHEMABOT_PROFILE`, then the configured default. Without any configured
profile, they use the runtime named `local`.

For a stopped default runtime:

```console
$ schemabot local status
{"id":"local","generation":"","binary":"","config":"","version":"","pid":0,"state":"stopped"}
$ schemabot local stop
{"state":"stopped"}
```

A runtime that exited with an error reports that error and the generation it ended:

```console
$ schemabot local status
{"id":"local","generation":"7f3c2a","binary":"","config":"","version":"","pid":0,"state":"stopped","failure":"parse config: field validate_max_duration not found"}
```

An explicit runtime name overrides the profile, including a remote profile:

```console
$ schemabot local stop my-project
{"state":"stopped"}
```

A selected remote, missing, or mixed local/remote profile requires an explicit runtime name
or an unambiguous local profile.
Neither command starts a runtime. Stopping retains its configuration and durable state.

The runtime runs in the background. It stops itself once it has gone 30 minutes with no
command and no apply running, waiting, or stopped on it, and the next command starts it again.
An apply in any of those states keeps it running, and the 30 minutes start over when the apply
finishes or is cancelled.

After you upgrade the CLI, a runtime another build started keeps running, so an apply it
is driving is never cut off. Commands still work against it, and each one names both versions
when they differ and says how to move to the new build:

```console
$ schemabot locks
Warning: local runtime local is running SchemaBot v0.1.88, and this is v0.1.90. Once no apply is running on it, run `schemabot local stop local`. The next command starts this build
No active locks.
```

`init` needs the runtime on its own build, so it stops there with the same command to run.

## Connect to a server

Install a [released CLI binary](../README.md#releases). If you have not set
up a server yet, the [local quick start](../README.md#quick-start) starts one
with demo databases. For your own installation, follow the
[server and access guide](auth.md#where-schemabot-runs).

A **profile** saves a server URL and its login settings. A profile is not a
database environment: one server can manage staging and production, and
`-e staging` selects the environment for a command.

`plan` and `apply` select a profile with `--profile`, then `SCHEMABOT_PROFILE`, then
the `profile` key in the schema directory's `schemabot.yaml`, then the configured
default. Only `init --sample` writes that key, because a sample project belongs to the
machine that runs its sample. When the key selects a profile other than your default,
`plan` and `apply` name it above their output. If your CLI configuration has no profile
by that name, as on another machine, they stop and ask you to pass `--profile` or to
rerun `init --sample` in that directory. They never fall back to the default profile,
which may reach another database. An explicit `--endpoint` or `SCHEMABOT_ENDPOINT`
already names the server, so they run against it without the missing profile.

### Save your endpoint

Create `~/.schemabot/config.yaml` and its parent directory if needed:

```yaml
default_profile: demo
profiles:
  demo:
    endpoint: http://localhost:13370
```

Use the quick start's URL above for local testing, or your own server's HTTPS
URL. The endpoint is SchemaBot's address, not a database connection string.
Database credentials belong in the server's configuration; the CLI does not
need them to call the API.

Check the saved settings:

```console
$ schemabot configure show
SchemaBot Configuration

  Config file: /home/alex/.schemabot/config.yaml

  Active profile: demo (from config default_profile)
  Endpoint: http://localhost:13370 (from profile)

  Profiles:
    * demo: http://localhost:13370
```

The config path depends on your machine. You can also use the interactive
`configure` prompt; it saves the same file. When a profile contains a token,
keep the file private to your user (mode `0600`).

### Check the connection

If you followed the local quick start, no login is needed. For an authenticated
server, complete [sign-in](#authenticate-when-the-server-requires-it) first.

Check that the CLI can reach your server:

```console
$ schemabot databases
DATABASE  TYPE   ENVIRONMENTS  DEPLOYMENTS
shop      mysql  staging       -
```

A successful response confirms the connection and lists the database names
and environments available on this server. An empty list means the connection
works, but no databases are visible to this caller. Use the listed names in
the commands below.

| If you see… | What to check |
|---|---|
| Connection refused or a timeout | The server is running, the endpoint and port are correct, and your terminal can reach it |
| A certificate error | The endpoint uses the server's HTTPS hostname and your machine trusts its certificate |
| `401 Unauthorized` | Your token or login has expired, or the server expects a different sign-in method |
| `403 Forbidden` | The caller needs permission for this operation; check the [server's access rules](auth.md#what-read-and-write-access-include) |

### Authenticate when the server requires it

Use the setup that matches your server. Local quick-start users can continue
to [Explore your databases](#explore-your-databases).

<details>
<summary>Sign in with an identity provider (OIDC, alpha)</summary>

First [register your provider and configure the server](auth.md#connect-your-identity-provider).
Then add the provider settings to your CLI profile:

```yaml
default_profile: demo
profiles:
  demo:
    endpoint: https://schemabot.example.com
    oidc:
      issuer: https://issuer.example.com
      client_id: schemabot-cli
```

Then sign in:

```console
$ schemabot login --profile demo
Open this URL in your browser to log in:

  https://issuer.example.com/authorize?...

Logged in as alex@example.com. Token cached for profile "demo".
```

The authorization URL above is abbreviated; use the full URL the CLI prints.
Login opens your browser and returns to `http://127.0.0.1:8765/callback` on
the machine running the CLI. `--no-browser` prints the URL without opening
it; it does not move the callback to another machine. The CLI caches an ID
token and, when the provider issues one, a refresh token. See the
[authentication guide](auth.md#connect-your-identity-provider) for scopes,
groups, and refresh requirements.

</details>

For **an authenticating proxy**, use the proxy's supported terminal login
method. A browser session does not automatically authenticate the CLI, and
`schemabot login` handles OIDC, not arbitrary proxy logins. If the proxy
accepts bearer tokens, it may work with `SCHEMABOT_TOKEN`. See
[proxy access](auth.md#use-your-existing-proxy) before configuring it.

For **local access or a tunnel**, network access and API authentication are
separate. A tunnel does not bypass an enabled authentication check. With auth
disabled, anyone who can reach the API can run commands; keep the endpoint
restricted to the intended callers.

### Choose a profile for a command

Settings resolve independently, using the first available value:

| Setting | Precedence |
|---|---|
| Profile | `--profile` → `SCHEMABOT_PROFILE` → `default_profile` → `default` |
| Endpoint | `--endpoint` → `SCHEMABOT_ENDPOINT` → the profile's `endpoint` |
| Token | `--token` → `SCHEMABOT_TOKEN` → the profile's cached token |

A cached token is bound to its profile's endpoint. Changing the endpoint
through `configure` clears the cached login; sign in again for the new server.
When supplying a token explicitly, use the endpoint it was issued for.

## Explore your databases

These commands read schemas and change history without applying database
changes. For a shared server, read access is enough to start exploring.

### Read the live schema

```sh
schemabot pull -d shop -e staging
```

SQL excerpt, formatted for readability:

```sql
-- Namespace `shop` — 1 table

CREATE TABLE `orders` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `status` varchar(32) NOT NULL DEFAULT 'new',
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

`pull` prints SQL by default. It reads the environment's primary deployment;
it is not a comparison of every replica or shard. An environment that lists
`targets` is the exception: its members each hold their own schema, so a pull
reads every one of them and reports how they differ. Use the
[schema intelligence guide](schema-intelligence.md#whats-in-this-database)
for namespace and table filters, structured columns and indexes, and lint
findings, each with output examples.

### Find recent changes and plans

![Explore databases, inspect live schemas and lint findings, list recent changes, and follow logs](../assets/cli-ops.gif)

```console
$ schemabot status -e staging
1 active apply

  APPLY ID          DATABASE  ENV      STATE    STARTED         SOURCE
  apply-example-73  shop      staging  Running  10 minutes ago  https://github.com/acme/store/pull/42

Recent applies
3 total: 2 Completed · 1 Failed

  APPLY ID          DATABASE  ENV      STATE      STARTED      SOURCE
  apply-example-72  billing   staging  Completed  1 hour ago   https://github.com/acme/billing/pull/18
  apply-example-71  catalog   staging  Failed     2 hours ago  https://github.com/acme/store/pull/40
  apply-example-70  accounts  staging  Completed  3 hours ago  https://github.com/acme/accounts/pull/12

Use 'schemabot status <apply_id>' to view details
```

Every active schema change is listed first, however long ago it started. The
finished ones follow, newest first. Raise `--limit` to see more of them. Past
the server's cap (1,000 applies, 200 plans), `status` and `list-plans` name the
ID to pass to `--after` for the next page; `--all` follows every page for you. The [schema intelligence guide](schema-intelligence.md#whats-running-across-the-fleet)
shows a paged walk.

Inspect one apply with `status <apply_id>` for a single snapshot, or use
`progress <apply_id>` to keep watching. The [progress example](#follow-and-control-a-change) shows the live view.
Stored plans have their own inventory:

```console
$ schemabot list-plans -e staging
Recent plans

  PLAN ID          DATABASE  ENV      CHANGES   CREATED         SOURCE
  plan-example-42  shop      staging  1 alter   10 minutes ago  acme/store#42
  plan-example-41  billing   staging  1 create  1 hour ago      acme/billing#18
  plan-example-40  catalog   staging  1 alter   2 hours ago     acme/store#40
```

Read [a stored plan](schema-intelligence.md#inspect-a-stored-plan) to see
its DDL, or [change history](schema-intelligence.md#what-changed-in-this-database)
to follow what actually ran. A plan and an apply have separate identifiers.

### List quarantined tables

When [pending drops](pending-drops.md) is on, a `DROP TABLE` moves the table
into the `_pending_drops` database instead of dropping it. List what the
quarantine holds for a database in one environment:

```console
$ schemabot pending-drops -d orders -e staging
Pending drops on the server that hosts orders (staging): 2 quarantined tables

  20261208143022123_refunds
    ID:          drop-3e9b0c7d21a4f586
    Source:      orders.refunds
    Apply:       apply_7f3c9a21
    Quarantined: 1 hour ago
    Expires:     in 6d 22h (2026-12-15 14:30 UTC)
    Size:        ~48.2k rows, ~9.4 MB

  20261201090000000__line_items_new
    Source:      not recorded
    Quarantined: 7 days ago
    Expires:     due now (2026-12-08 09:00 UTC). This deployment does not drop it, so drop it by hand when you no longer need it.
    Size:        ~0 rows, ~16.4 KB
```

`Source` and `Apply` come from the quarantine log. A copy with no log row, such
as a cancelled apply's shadow table that a release from before cancels dropped
their copies quarantined, shows `not recorded`. Once a copy is
past retention, `Expires` says whether the control plane drops it or keeps it
in dry-run mode. A copy no control plane recorded is one SchemaBot never
drops, so `Expires` says to drop it by hand. The quarantine belongs to the
server, so the list shows every database's copies there, and targets that
share a server list the same copies under each target's own count. Pass `--json` for the same
list in a script. The list covers databases whose engine quarantines dropped tables, which today is MySQL.

### Restore a quarantined table

Restore a dropped table by its ID. The command renames every copy of the drop
back, on every target of the database whose apply dropped it:

```console
$ schemabot pending-drops restore drop-3e9b0c7d21a4f586 -e staging
Restored orders.refunds.
Now restore refunds.sql in the schema repository. Without it, the next plan drops the table again.
```

You name only the ID and the environment. SchemaBot finds the database from the
apply that dropped the table and checks that you may change it. It checks every
target before it renames on any, so a problem it can see in advance, such as a
new `orders.refunds` already in place, restores nothing and says what to fix. A
rename that fails after the checks leaves that target holding its copy. The
output names it, the command exits non-zero, and running it again restores the
rest. While an apply of the database can still run, the restore is refused,
because the apply could drop the table again.

## Plan and apply a change

This walkthrough adds an index to an existing `orders` table. You edit the
schema you want; SchemaBot works out the `ALTER TABLE` statement. Planning
and applying require write access to the chosen database and environment.

### Start from the live schema

If your repository already has schema files, use that directory. Otherwise,
run `onboard` from your repository root to create a new `schema` directory:

```console
$ schemabot onboard -d shop -e staging -s ./schema
Pulled 1 tables from shop/staging.
Wrote declarative schema files:
  schema/schemabot.yaml
  schema/shop/orders.sql

Verifying pulled schema against the source environment...
Verified: pulled schema produces no schema changes in the source environment.

Onboarding complete for shop from staging.
Next: open a normal PR with these files. SchemaBot will reconcile other configured environments.
```

`onboard` writes local files and verifies them with a plan; it does not apply
DDL. It refuses to overwrite existing files by default. Keep the complete
schema for the namespaces you manage: omitting an existing table can propose
a drop. See [namespace scope](namespaces.md) for shared databases. When the
`-s` directory has an [environment schema root](namespaces.md#per-environment-schema-roots)
for the source environment, `onboard` writes the namespace files there and
keeps `schemabot.yaml` in the `-s` directory. `plan` and `apply` read that root
for the environment too. Without one, `onboard` refuses a namespace named for
the environment, because writing it would create the environment's root and
hide the other namespaces. It also refuses namespaces whose directories are
symlinks to one directory unless the pull returns the same schema for each.
It also refuses when an existing `drop_tables` entry names a table the target
still has, because writing that table's file would make every later plan
refuse the repository. Apply the drop first, or remove the entry.

The command's PR hint is for GitHub automation. You can also use the generated
files directly with the CLI, as shown below.

#### Recovering from onboarding formatting errors

Onboarding reports every table-formatting failure together and writes no files
if any table fails. Existing files stay untouched. `--force` only permits
overwrites; it does not bypass formatting checks. Editing a local file and
rerunning `onboard` does not fix the refusal, because the command pulls the live
schema again.

To build the schema root manually, retrieve the original definitions with
`pull --json`, using the same database, environment, profile or endpoint,
type override, and concrete namespace selection as the failed onboarding.
Omit `--table`: recovery needs the complete managed schema, including namespace
artifacts. For example, a one-table MySQL database returns:

```console
$ schemabot pull -d shop -e staging --json
{
  "database": "shop",
  "type": "mysql",
  "environment": "staging",
  "namespaces": {
    "shop": {
      "tables": {
        "orders": "CREATE TABLE orders (id bigint NOT NULL) /*!50100 PARTITION BY HASH (id) PARTITIONS 4 */"
      }
    }
  },
  "table_count": 1
}
```

Create `schema/schemabot.yaml` with the returned `database` and `type`:

```yaml
database: shop
type: mysql
```

Preserve any existing `ignore_namespaces`, `ignore_tables` and `drop_tables` settings. For
each managed table, copy its decoded SQL string to
`schema/<namespace>/<table>.sql`, adding line breaks outside quoted content
without changing options, comments, or statements. The example becomes
`schema/shop/orders.sql`:

```sql
CREATE TABLE orders (
    id bigint NOT NULL
) /*!50100 PARTITION BY HASH (id) PARTITIONS 4 */;
```

Copy namespace artifacts such as `vschema.json` into the same namespace
directory. Include every managed table, not just the tables named in the
error; omit tables explicitly withheld by the preserved exclusions. If you
used `--template-env-suffix`, apply the same namespace-directory mapping
described in [namespace scope](namespaces.md).

For a managed namespace with no tables or artifacts, keep its scope explicit
with a `schema.sql` file containing exactly:

```sql
-- This namespace is empty. Add CREATE TABLE declarations here.
```

Run `schemabot plan -s ./schema -e staging` with the same connection settings.
Before committing, require `✓ No schema changes detected.` as shown in the
[plan walkthrough](#plan-and-apply-a-change). Resolve every error or proposed
change against the original pull; do not apply changes to make the live
database match an incorrectly copied baseline. If the original SQL itself
cannot pass the dialect parser, report that parser limitation instead of
removing the unsupported schema definition.

### Review an index change

Plan output uses the target database dialect, including PostgreSQL identifier
quoting. Statements for other dialects are kept separate instead of being
combined with MySQL syntax.

For this example, `schema/schemabot.yaml` contains:

```yaml
database: shop
type: mysql
```

For the one-table example, edit `schema/shop/orders.sql` to include the new
`idx_status` index. Keep the rest of the table definition as pulled:

```sql
CREATE TABLE `orders` (
  `id` bigint unsigned NOT NULL AUTO_INCREMENT,
  `status` varchar(32) NOT NULL DEFAULT 'new',
  PRIMARY KEY (`id`),
  KEY `idx_status` (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

Ask SchemaBot to compare those files with staging:

```console
$ schemabot plan -s ./schema -e staging
╭─────────────────────────────────────────────╮
│  MySQL Schema Change Plan                   │
│                                             │
│  Database: shop                             │
│  Schema name: schema                        │
╰─────────────────────────────────────────────╯

Staging
     ~ orders
       ALTER TABLE `orders`
           ADD INDEX `idx_status` (`status`);

📋 Plan: 1 table to alter
```

Planning does not apply DDL, but it stores a proposed change and requires
write access. Leaving out `-e` plans for all environments registered for the
database. Specify it when you want to review one target.

Planning time grows with the number of tables, so a schema with thousands of
tables can take minutes to plan. A plan, apply, or rollback plan may take up to
10 minutes. One that takes longer stops, and the server answers that it ran out
of time rather than failing with a bare timeout.

![CLI plan and progress through a completed schema change](../assets/cli-plan-apply.gif)

### Apply and verify

Apply the schema directory when you are ready. The CLI generates a fresh
plan, shows it, asks for confirmation, acquires the database lock, and watches
the accepted apply. Example prompt excerpt:

```console
$ schemabot apply -s ./schema -e staging
...
Do you want to apply these changes? Only 'yes' will be accepted: yes
```

The animation shows the progress after confirmation. `-y` skips the prompt;
it does not grant permissions or bypass safety checks. Without a terminal, as
under an agent, in CI, or with output sent to a file, `apply`, `rollback`,
`start`, `release`, and `progress` follow progress as log lines, the same as `-o log`.
That changes only how progress is shown. A PlanetScale apply or rollback
still holds its deploy request for review, and the log names the `start`
command that deploys it. To deploy without review, choose `-o log` or
`-o json` explicitly.

After the apply completes, plan again against the same environment:

```console
$ schemabot plan -s ./schema -e staging
╭─────────────────────────────────────────────╮
│  MySQL Schema Change Plan                   │
│                                             │
│  Database: shop                             │
│  Schema name: schema                        │
╰─────────────────────────────────────────────╯

Staging
✓ No schema changes detected.
```

This confirms that the live schema matches your files. Commit the files so
your repository records the schema you now run. If your team uses GitHub
merge gates, follow the [PR workflow](pre-merge-workflow.md) instead.

### Apply to one target of a rollout

An environment can fan out to several targets, from a `targets:` list or a
`deployments:` map. `plan` and `apply` cover the whole rollout by default.
Pass `--target` to plan and apply one member only, for example to land a
change on one target before the rest:

![Plan and apply an index to one target of a multi-target environment](../assets/cli-target.gif)

```console
$ schemabot apply -s ./schema -e production --target payments-002
...
Target: prod/payments-002 (this plan covers only this rollout member)

Do you want to apply these changes? Only 'yes' will be accepted: yes
```

`--target` takes the target's name, or `deployment/target` when two
deployments address a target of the same name; an ambiguous bare name is
refused. An unknown name is refused with the list of valid targets. `plan`
takes the same flag and needs `-e` with it.

A narrowed plan speaks for its one target. It shows only that target's
changes, never the whole rollout's split of what applies where, and it is
never gated on another target that needs attention. It never records a GitHub
check result, so a narrowed plan or apply cannot pass a PR merge gate while
other targets still need the change. On a pull request, `schemabot plan -e
<env> --target <target>` and `schemabot apply -e <env> --target <target>`
narrow the same way. A narrowed plan comment leaves the schema check as it
was; a narrowed apply blocks it with `narrowed_apply` from the moment it is
dispatched, and an apply or plan of the whole environment lifts that block
once every target has the change. `apply-confirm` takes no `--target`: it confirms the
target its apply named. The server records the narrowing on the
stored plan and refuses to apply it anywhere but the target it was made for,
and `rollback` isn't supported for schema changes across multiple targets
yet: undo one by applying schema files without the change, or restore a
narrowed apply's target by planning and applying the previous schema with the
same `--target`.
In an environment with a single target, `--target` names the whole rollout,
so the plan and apply are not narrowed.

A plan of the whole rollout plans every target beside the first one and shows
what applies where. Applying it fans the change out to every target and
follows each target's copy in the same watcher:

![Apply an index to four targets of one environment and follow their copies in parallel](../assets/cli-multi-target.gif)

The plan reports no changes only when every target is at the
desired schema, so a re-run of an `apply` that already landed, or the
verification step of `onboard`, reads as up to date. When the first target is
already at the desired schema, for example after an apply narrowed to it,
another target can still need the change, and the plan says so rather than
reading as up to date from the first target alone. A target planned against
its own schema shows that work under its own heading. A deployment expected to
mirror the first target is listed as needing attention instead, with the
`--target` that applies it on its own, since its plan differs from the one it
mirrors. A target that cannot be planned is listed as needing attention too.
`apply` of the whole rollout refuses while any target needs attention, and
`onboard` fails its verification.

A plan or apply of a whole rollout of more than one target needs a CLI that
renders every target's plan. The server refuses one from an older CLI, which
would show only the first target's plan, with `upgrade the schemabot CLI to
plan or apply a multi-target environment`; `--target` still works from it.
Upgrade the server before the CLI, as [releases](release.md) describes: an
older server refuses a request from a newer CLI as an unknown field.

A targeted apply checks for a schema change already in progress on its
target's deployment, which every target of a `targets:` list shares, and
refuses to start while one that has not finished holds it, whether it is
queued, running, paused, retrying or in its revert window.

`rollback` runs the same check on its database and environment, before it asks
for confirmation or takes a lock, and gives the same refusal. If the check
itself cannot run, `apply` and `rollback` both go on, since the server refuses
a conflicting apply when it is created, and log that the check did not run.

A rollback of a rollout-wide apply is made against the first target the apply
ran from. If the rollout order changed since, the rollback is refused rather
than reverting that one target alone: restore the order the apply ran under,
then retry it. A rollout of a `targets:` list plans each target against its own
schema, and a rollback is one plan, so its rollback is refused before anything
is planned: restore each target by planning and applying the previous schema
with `--target`. The refusal follows how the apply ran, as recorded with its
plan, not how the environment is configured now, so respelling the targets as
mirrored deployments, or removing all but the first, does not let the rollback
through. An apply that ran one plan on every target is refused only if its
targets are now each planned against their own schema.

### Apply to some shards first

A sharded target applies a schema change to every shard by default. When its
engine can apply a plan to some shards before the rest, pass `--shard` to try
the change on those shards first, then apply again without it to finish:

```console
$ schemabot apply -s ./schema -e production --shard=-80
...
Shards: -80. An apply of this plan runs on these shards alone. Apply again without --shard to finish.

Do you want to apply these changes? Only 'yes' will be accepted: yes
```

`--shard` takes a comma-separated list, as in `--shard=-80,80-c0`, and can
also be repeated. A shard name that starts with `-` is joined to the flag with
`=`. `plan` takes the same flag and needs `-e` with it. A shard name selects
that shard in every namespace the plan changes it in. The PR comment commands
take it the same way: `schemabot apply -e production --shard=-80,80-c0`.

The apply runs on the named shards alone and holds back the work that has to
wait until every shard has the change. The apply without `--shard` plans again,
finds the first shards already done, and runs the rest of the shards and the
held work. Like a narrowed target, a plan or apply narrowed to shards never
records a passing GitHub check result.

The server refuses `--shard` when the engine applies every shard together, when
the environment has more than one target, together with `--target`, for a
shard the plan does not change, and when the shards named are every shard the
plan changes, since then nothing is left for a second apply. The CLI refuses
`plan --shard` and `apply --shard` together with `--repository` and
`--pull-request` before anything is sent, and names the PR comment to use
instead, since only an apply from the comment keeps the pull request's check
blocked until every shard has the change. A space after a comma in the list is
not part of a
shard name.

An apply narrowed to shards cannot be rolled back. To undo it, take the change
out of the schema files and apply that without `--shard`: only the shards the
narrowed apply changed differ from those files, so that apply changes only
them.

### Understand a refusal

Changes classified as unsafe require an explicit `--allow-unsafe` opt-in.
Review the exact DDL and its consequences before providing it. On Vitess, a
column drop approved this way runs as instant DDL, so it takes effect at once
and has no revert window. Apply with `--defer-cutover` to keep one; see
[The revert window](vitess.md#the-revert-window). Some changes
are unsupported or blocked by the engine; the flag does not make them valid.
`apply` and `rollback` refuse a blocked plan before they check or take a lock
or ask for confirmation, for a single target, the whole rollout, or `--target`
alike. The plan ends with every blocked table and the engine's reason, one
line per cause, and the refusal counts them. With `-o json` the refusal lists
them itself. Fix what each reason names:
the statement, a grant on the target, or the server's policy. `--yield` has no
lock to release on this refusal.

An apply of the whole rollout runs each target's own plan, but holds every
target to what the first target's plan discloses, since that is the plan you
review and consent against. So the server refuses, whatever the flags,
`--allow-unsafe` included, a target whose own plan carries an unsafe change
the first target's plan does not, a change the engine runs as direct-execution
DDL there, or work the apply, laid out from the first target's plan, has no
operation to run. It returns those targets with the plan, and `apply` refuses
before it takes a lock or prompts. For each target it prints the
`apply --target <target>` that applies that target's own plan, with
`--allow-unsafe` when that plan is unsafe; once those have landed, apply the
rollout again for the rest. A target whose plan no apply runs, because its
engine refuses a change or its own plan's work has no operation to run from,
gets no such command: change the schema files instead. These refused targets
are listed only once no target needs attention, since a target needing
attention refuses the apply first. So after you fix a target that needed
attention and plan again, the plan can still list a target the apply refuses.

A database lock can also block a new apply. Inspect the owner and ongoing
work before releasing it. `apply` and `rollback` send the lock they hold with
the schema change. If that lock was released, or released and taken again,
before the server records the apply, the server refuses it and queues nothing,
rather than running it with no lock; run the command again, and it takes the
lock again. `apply` and `rollback` release a lock they took
themselves when the schema change was never submitted: the server refused it,
or you pressed Ctrl-C before it was sent. A server error or a lost connection
leaves it unknown whether the apply started, so the lock stays held. A lock
you already held before the command started also stays held. The release, and
the one `apply --yield` sends once its apply settles, names the lock the
command took, so a lock another of your commands started an apply under stays
held for that apply, and a lock released and taken again since stays with
whoever holds it now; the command says which happened. Only a started apply
counts: another of your commands that has found the lock but not yet started
its apply does not keep it, so wait for that command before you release. A
server too old to
name the lock gets no release at all: the command keeps the lock and tells you
to check `schemabot locks` and run `schemabot unlock` if nothing of yours runs
under it. Locks span the
database's environments; forcing one away from its owner is an administrative
action, not a routine retry. `unlock --force` and `apply --force` show who holds
the lock and since when, then ask you to answer `yes` before they take it from
another owner. A lock you hold yourself, or no lock, brings no question. `-y`
skips the question, so scripts keep working. With no terminal to answer on and
no `-y`, the command refuses, names the holder, and changes nothing.
On a server that can pin a forced release to a lock ID, a lock released and
taken again before the release arrives is not released, and the command names
the lock held now, or says none is, so you can review it and run the command
again. A server that cannot releases whichever lock is held when the release
arrives.
See [locks](schema-intelligence.md#check-locks) for the inspection request and
response, and [access rules](auth.md#what-read-and-write-access-include) for
who may act.

For changes that need PR approval and merge checks, use the
[PR workflow](pre-merge-workflow.md). Direct CLI access is a separate path;
it does not create a PR review trail.

### Freeze an environment

An environment freeze holds new schema changes in its scope until it ends or
someone lifts it. The [freeze guide](freeze.md) explains how freezes work, the
pull request and API forms, and what an agent may do. Setting or lifting one is
a write, and
[`freeze.groups`](configuration.md#freeze-groups-forward-auth) members may do
so without any other write access.

![Freeze production, an apply the freeze refuses with nothing started, then lift the freeze](../assets/cli-freeze.gif)

```console
$ schemabot freeze -e production --reason "Holiday code freeze"
$ schemabot freeze -e production --reason "holiday freeze" --planned \
    --start 2026-12-20T00:00:00Z --end 2027-01-03T00:00:00Z
$ schemabot freeze list -e production
$ schemabot freeze show freeze-abc123
$ schemabot unfreeze freeze-abc123 --reason "Holidays are over"
```

`--deployment` and `--database` narrow a freeze and repeat; without them it
covers the whole environment. `--running` says what happens to applies
already pending or running in scope: `continue` (the default) lets them finish,
and `stop` stops each one when the freeze is set, including a rollout paused
after a failure, and withdraws a start queued on a stopped apply. The confirmation lists the applies it asked to stop; a stop
takes effect as its driver delivers it, so confirm each one with
`schemabot status <apply-id>`. The CLI waits up to 15 minutes for the
confirmation, since each stop can wait on its engine. It also lists any apply it could not stop, which
keeps running, with the reason and what to do: a PlanetScale apply has no stop,
and cancel ends it permanently. While a `stop` freeze is in effect, SchemaBot
also stops an apply instead of starting work on it that has not started, so a
planned `stop` freeze holds what has not started once it begins. A PlanetScale
deploy queued before the freeze waits until it ends. A planned `stop` freeze
stops an apply already running when it starts only at the apply's next
checkpoint: when a rollout starts its next deployment, or when SchemaBot
recovers a drive that crashed or failed. An apply that reaches neither keeps
running. `schemabot status <apply-id>`, the watch view and the pull request
comment say which freeze stopped an apply, and once that freeze has ended, that
a plain start resumes it. A stopped apply resumes with
`schemabot start` once the freeze ends, or with an approved
override. Times are RFC3339 and print in UTC. `freeze list` shows the freezes in effect, the scheduled ones,
and the ones that recently ended, each once.

On a server whose `freeze.override_policy` is `approval`, a second person
approves a request to let one change through a freeze. Read it with
`freeze override <ovr-id>` and approve it with `freeze approve <ovr-id>`.
Only a verified member of `freeze.groups` other than the requester may approve.
A request asked for on a pull request is approved there instead, by a
`freeze.github_teams` member commenting `schemabot freeze approve <ovr-id>`.
Each command prints the server's reason when it refuses.

A freeze refuses every `apply`, `start` and `cutover` it covers unless an
override for you covers that change. Without one, the command exits 1 with
nothing started:

```console
$ schemabot apply -s schema -e production
❄️ production is frozen. This change did not start.
   freeze-abc  Holiday code freeze  (until lifted)
If this change can't wait, run the same command with --override "<reason>".
```

`--override "<reason>"` on `apply`, `start` and `cutover` overrides the freeze
for that one change. It needs a verified caller, and the reason is at most 500
characters. Under the default `freeze.override_policy`, `reason`, `start` and
`cutover` with `--override` also need a deployment write group, or an operator
group of the database with the environment in `operator_environments`. A caller
admitted only through `control_groups` gets a `403` that names those groups,
even when no freeze is in effect, and a freeze refusal does not offer them
`--override`. Under the default `freeze.override_policy`, `reason`, the command
runs at once and SchemaBot records the reason. The reason covers that command
only: run it again during the freeze and give `--override` again. On a server
set to `approval`,
it asks a freeze approver instead, and the refusal names the request:

```console
$ schemabot apply -s schema -e production --override "Hotfix: checkout needs the gift_note column"
❄️ production is frozen. This change did not start.
   freeze-abc  Holiday code freeze  (until lifted)
Override requested: ovr-123. A freeze approver other than you must run 'schemabot freeze approve ovr-123', then run this command again.
```

Once an approver approves it, run the same command again: the approval admits
it, and it runs instead of exiting 1. When SchemaBot could not check the
freezes, nothing started and the command says to try again.

## Follow and control a change

An apply can outlive your terminal. Keep its apply ID to inspect it or
reattach to progress. A single status snapshot and a live watch read the
same underlying change.

```console
$ schemabot progress apply-example-73
⣾ Running...

  ── shop ──

     ~ orders: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜ 60.00% (throttled)
       ALTER TABLE `orders`
           ADD INDEX `idx_status` (`status`);
       • Rows: 6,000,000 / 10,000,000 · ETA: 8m
       • ℹ️ Throttled: commit-latency 120ms >= 100ms · backing off while database writes commit slowly

  📖 Docs: https://github.com/block/schemabot/blob/main/docs/mysql.md#throttling



ESC detach • s stop
```

The live view refreshes until completion or a state that needs your decision.
It includes rows copied, ETA when available, and the reason for throttling.
Press **Esc** to detach while copying; the apply keeps running and the
command exits 130, the status that tells a script the watch ended without an
outcome. **s** requests a stop for this MySQL example. At deferred cutover,
**Enter** requests the swap. During cutover, the watcher asks you to wait and
disables Esc/stop. When a rollout then waits for its next cutover, the keys
work again and **Enter** requests it, even when the cutover ran between two
refreshes. If the apply refuses the cutover, the watcher says why and
**Enter** asks again.

For progress bar colors, phase labels, and keyboard controls, see the
[progress display reference](#progress-display-reference).

### Understand throttling

When copying is throttled, the live view explains why. This MySQL example
pauses when commits are slow, then continues as conditions improve. Recognized
signals include a short explanation beside each affected table. One shared
link to the [MySQL throttling guide](mysql.md#throttling) appears below the tables.
The link shows the page's path, `docs/mysql.md`, in supported terminals and
the full URL in plain output, matching how `list-plans` and `status` link a PR.

![MySQL progress shows a commit-latency throttle signal, its docs link, and completion](../assets/cli-mysql-throttle.gif)

### Stop and resume a change

For a MySQL online copy, press **s** in the live view to request a stop.
Once the watcher confirms **Stopped**, run the displayed `start` command
to resume from the checkpoint and reopen live progress.
**Esc** only detaches your terminal and leaves the change running.

![Press s, wait for Stopped, then run start and follow the change to completion](../assets/cli-stop.gif)

On a [multi-target environment](mysql.md#multi-target-environments), stop
and start act on the whole apply. Every target still copying stops at its
checkpoint, a target that already finished stays finished, and `start`
resumes each stopped target from its own checkpoint:

![Press s to stop a four-target rollout, then start resumes each stopped target from its checkpoint](../assets/cli-multi-target-stop.gif)

### Choose when to run the cutover

For engines that support deferred cutover, start the apply with
`--defer-cutover` to hold the final swap. Copying can finish while the live
table continues to accept writes. When the apply is ready, request cutover
from the watch or with the cutover command. The CLI acknowledges the request
and then watches progress. Initial output:

```console
$ schemabot cutover apply-example-73 -e staging
✓ Cutover requested successfully.
🔄 Cutting over...
...
```

Keep watching until the state is `Completed`; acceptance alone does not mean
the swap has finished.

On an apply started with `--defer-cutover` under `cutover_policy: barrier` or
`parallel`, each `schemabot cutover` runs the cutover of every deployment whose
turn it is. Once those have all run and the next deployment waits, the command
stops watching and prints the command for the next cutover:

```console
To run the cutover for eu:
  schemabot cutover apply-example-73 -e staging
```

It does the same when the next deployment's deploy request is ready for
review. Without `--defer-cutover`, SchemaBot runs the next cutover itself and
the command keeps watching.

When the cutover opens a revert window, the command prints the `revert` and
`skip-revert` commands once and keeps watching until the window closes. When a
deployment fails under `on_failure: pause`, the command prints the `release`
command and exits with an error. If the apply refused the cutover, the command
fails, says why the cutover request failed, and names the command to try again.

When a [freeze](#freeze-an-environment) covers the change, **Enter** in the watch is
refused like the command, and the change does not start. The watch's keys
send no override reason, so the refusal names the exact command that asks for
one and stays on screen while the watch keeps following the apply:

```console
Press Enter to proceed with cutover (or ESC to detach)

❄️ production is frozen. This cutover did not start.
   freeze-abc  Holiday code freeze  (until lifted)
If this change can't wait, override the freeze with a reason:
  schemabot cutover apply-example-73 -e production --override "<reason>"
Run that in another terminal: it starts the change at once, and this watch follows it.
```

Run that command from another terminal. Under the default override policy it
starts the change at once, and the watch follows it. On a server set to
`approval` it records a request instead, and the last line says so: once an
approver approves it, press **Enter** in the watch again, and the approval
admits it with no reason attached. **Enter** on a waiting deploy works the same
way and names `schemabot start`.

![CLI progress shows copying, deferred cutover, and completion](../assets/cli-cutover.gif)

### Manage PlanetScale deploy requests

For a Vitess database using PlanetScale, use the CLI to deploy, run the cutover,
revert, or close the revert window while following progress across shards.
This example uses
`shop` registered as a Vitess database, `type: vitess` in `schema/schemabot.yaml`,
and table files under `schema/commerce/` for the `commerce` keyspace.

![CLI creates a PlanetScale deploy request, deploys with Enter, follows four shards, and closes the revert window](../assets/cli-vitess.gif)

Use `--defer-deploy` to review the deploy request before starting deployment.
The animation confirms the apply with `yes`, then uses **Enter** at the deploy
prompt. During copying, **Esc** detaches and **c** cancels the deploy request
permanently; PlanetScale cancellation cannot be resumed. Because of that, **c**
asks first, and **y** cancels. Any other key keeps the deploy request running,
and **Ctrl+C** detaches as usual.

The CLI and PlanetScale console control the same deployment, with PlanetScale
as the source of truth. You can run the cutover, revert, or close the revert window
from either interface. If you act in the console, the CLI watcher follows
along automatically; there is no need to repeat the action.

You can attach to the same apply later. Each shard reports its own progress,
rows, and ETA, so you can see which shard is still working:

```console
$ schemabot progress apply-example-84
⣾ Running...
  Deploy Request:  https://app.planetscale.com/acme/shop/deploy-requests/42

  ── commerce ──

     ~ orders: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜ 72.50%
       ALTER TABLE `orders`
           ADD INDEX `idx_status` (`status`);
       • Rows: 2,900,000 / 4,000,000 · ETA: 2m 45s
       • Shards: 4 (3 copying, 1 complete)
           ✓ -40: 1,000,000 rows
           ◉ 40-80: 80.00% · 800,000 / 1,000,000 rows · ETA: 1m
           ◉ 80-c0: 65.00% · 650,000 / 1,000,000 rows · ETA: 1m 45s
           ◉ c0-: 45.00% · 450,000 / 1,000,000 rows · ETA: 2m 45s


ESC detach • c cancel
```

Per-shard rows and ETA require a server-side SQL connection to vtgate, where
SchemaBot reads migration progress. Without that connection, the CLI reports
the deploy-request state instead.

After deployment, the watcher shows the open revert window. **Esc** leaves
that window open; **Enter** closes it when you are ready to finalize. The
animation takes the latter path. To undo the deployment while its window is
open, use the [revert operation](engines.md); closing the window gives up
that option. The deploy-request URL stays visible during the live workflow.

### Respond to a change that needs attention

Pick the operation for the current state and engine:

| Command | When to use it |
|---|---|
| `stop` | Request a pause where the engine supports it |
| `start` | Resume a stopped apply |
| `cutover` | Request the final swap for a ready, deferred apply |
| `cancel` | End the apply permanently; it cannot be resumed |
| `revert` | Undo a completed Vitess/PlanetScale apply while its revert window remains open |
| `skip-revert` | Close that Vitess/PlanetScale revert window |
| `release` | Let a rollout continue after a failure paused later deployments |
| `rollback` | Plan a new change toward the schema stored before an earlier apply |

Support and timing differ by engine; see the [engine capability matrix](engines.md).

`cancel` waits up to 30 seconds for the apply to end. It prints `Schema change
cancelled` only once the apply is `cancelled`. If the cancel has not acted by
the deadline, it prints `Cancel requested` and the `progress` command that
watches it end. That includes a rollout that ended `failed` while the cancel
was still pending to end its other parts. A new apply is refused until then. When the engine declines
the cancel, for example a PostgreSQL step that commits or fails on its own, it
prints `Cancel did not take effect` with the engine's reason: the change keeps
running and finishes on its own, and the command exits 1. When the apply's
progress already says the running step cannot be cancelled and no table is
pending behind it, `cancel` prints `Cancel not sent` with the engine's reason
before asking for confirmation, and sends nothing. That reads the progress the
drive last saved, so the output also names `cancel -y`, which sends the cancel
anyway for the engine to decide. With a table still pending, it asks as usual:
the cancel waits for the running table and ends the change before the next one
starts. It also exits 1 when
the confirmation is not answered `yes`, since nothing is cancelled. When another part of a rollout had already
failed, the cancel ends the parts still running and the apply ends `failed`; it
prints `Cancel took effect` and the `progress` command that shows what failed.
The counts are tables, not steps.
A request being accepted does not mean its effect has landed. `revert` and
`skip-revert` say so directly: each reports the operation as requested, not
done, and prints the `progress` command that follows it. Repeating a request
that is already pending reports it as already requested:

```console
$ schemabot revert -e staging apply-example-73
Revert requested for shop/staging (apply apply-example-73) — SchemaBot will undo this schema change
To watch and manage: schemabot progress apply-example-73 -e staging

$ schemabot skip-revert -e staging apply-example-73
Skip-revert requested for shop/staging (apply apply-example-73) — SchemaBot will close the revert window and make this schema change permanent
To watch and manage: schemabot progress apply-example-73 -e staging

$ schemabot skip-revert -e staging apply-example-73
Skip-revert already requested for shop/staging (apply apply-example-73) — SchemaBot will finish the existing request
To watch and manage: schemabot progress apply-example-73 -e staging
```

Check progress until you see the resulting state. For example, a completed
apply returns:

```console
$ schemabot status apply-example-73
┌──────────────────────────────────┐
│  Apply ID:     apply-example-73  │
│  Database:     shop              │
│  Environment:  staging           │
│  State:        Completed         │
└──────────────────────────────────┘


  ── shop ──

     ~ orders: 🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩 ✓ Complete
       ALTER TABLE `orders`
           ADD INDEX `idx_status` (`status`);
```

### Review a rollback before running it

[Roll back a schema change](rollback.md) covers when to roll back and what to
do with the pull request afterwards. This section shows the CLI output.

The preview and live progress format SQL using the target database dialect,
preserving quoted names and values. If the server omits the database type or
returns an unrecognized type, both views preserve the original SQL.

Here is a rollback of the index added earlier. Dropping the index is an unsafe
change, and rollback needs `--allow-unsafe` for unsafe changes exactly as
`apply` does. Without the flag it stops before the confirmation prompt, with
or without `-y`, and nothing changes:

```console
$ schemabot rollback -e staging apply-example-73
Rollback Plan
┌───────────────────────────────────┐
│  Database:      shop              │
│  Environment:   staging           │
│  Source apply:  apply-example-73  │
└───────────────────────────────────┘

The following changes will be applied to rollback:

  orders (alter):
    ALTER TABLE `orders`
        DROP INDEX `idx_status`;
⛔ Apply blocked: 1 unsafe change(s) detected
  1. orders: Index "idx_status" on columns ("status") should be made invisible before dropping to ensure it's not needed

🚨 To proceed with these destructive changes, re-run with --allow-unsafe:

  schemabot rollback apply-example-73 -e staging --allow-unsafe
```

With `--allow-unsafe`, the unsafe changes are listed again and the confirmation
still follows. This example declines it, so nothing changes:

```console
$ schemabot rollback apply-example-73 -e staging --allow-unsafe
Rollback Plan
┌───────────────────────────────────┐
│  Database:      shop              │
│  Environment:   staging           │
│  Source apply:  apply-example-73  │
└───────────────────────────────────┘

The following changes will be applied to rollback:

  orders (alter):
    ALTER TABLE `orders`
        DROP INDEX `idx_status`;

🚨 Unsafe Changes (--allow-unsafe enabled)

The following unsafe changes will be applied:
  1. orders: Index "idx_status" on columns ("status") should be made invisible before dropping to ensure it's not needed

Do you want to apply this rollback? Only 'yes' will be accepted: no
Rollback cancelled.
```

When you are ready, answer `yes`. For a separate example, suppose
the completed `apply-example-85` removed an index you now need again. This animation restores
that index, using fictional local API responses:

![CLI rollback previews the index change, accepts confirmation, and completes a new apply](../assets/cli-rollback.gif)

After you confirm, rollback opens the live watcher automatically. Stay in the
same terminal until it confirms completion.

```console
$ schemabot rollback -e staging apply-example-85
Rollback Plan
┌───────────────────────────────────┐
│  Database:      shop              │
│  Environment:   staging           │
│  Source apply:  apply-example-85  │
└───────────────────────────────────┘

The following changes will be applied to rollback:

  orders (alter):
    ALTER TABLE `orders`
        ADD INDEX `idx_status` (`status`);

Do you want to apply this rollback? Only 'yes' will be accepted: yes
🔒 Lock acquired for shop (mysql)

Applying rollback...

Rollback started: apply-example-86
Watching progress...
...progress updates...
✓ Apply complete! Changes: 1 altered. Apply ID: apply-example-86
```

The watcher follows the **new** apply ID (`apply-example-86`). Wait for
`Apply complete!`; reaching 100% of the copy alone does not
confirm that the apply has finished. In this example, completion means the
index has been restored.

Rollback uses the stored schema and current database to produce a new plan.
It changes only the tables the rolled-back apply changed. A table that has
changed since for another reason is left as it is, and the plan lists it under
`Not part of this rollback`. Only the latest schema change on a database can be
rolled back; to undo an older one, revert its schema files in a new pull
request. A rollback is not a data restore, and feasibility depends on the engine, intervening
changes, and retained history. Review the generated DDL and confirmation
before running it. Recreating a dropped column cannot recover its old data.

### Read the logs

```console
$ schemabot logs apply-example-73
2026-03-15 11:47:07 UTC [INF] Apply queued: apply-example-73
2026-03-15 11:47:07 UTC [INF] [orders] Starting spirit migration
2026-03-15 11:47:07 UTC [INF] [orders] acquired advisory lock
...
```

The default is the newest 50 entries, printed oldest first. `-n` changes that
window; `-f` follows new entries. Follow mode is text output and cannot be
combined with `--json`.

The first read is not retried: if it fails, the command fails at once. After
that, following stops with a non-zero exit when the server gives an answer a
retry cannot change, such as an apply ID the server never stored, or a refused token. A server it
cannot reach is retried with backoff, the same way the watchers retry, and
following stops with a non-zero exit once polls have kept failing for a few
minutes in a row. Run the same `logs` command again to keep following: it
prints the newest entries again and does not resume from the last line shown.
Ctrl-C ends following normally. Without `-f`, Ctrl-C abandons the read and
exits 130, as other commands do when interrupted before their output.

With `--deployment`, a source whose logs could not be read is reported once as
a warning while the other sources keep printing. A poll in which no source can
be read counts as a failed poll. If every source is refused for a reason a
retry cannot change, such as a data plane that has no log for the apply or
needs an upgrade, following stops at once with a non-zero exit and the error
names the reason. If any source failed in a way that can clear, the poll is
retried with backoff like a server it cannot reach, and following stops after
the same run of failed polls.

In local mode, omit `--deployment`: the stored log includes engine activity.
In gRPC mode, add it with a deployment name from the apply's progress to read
remote engine details such as copying, throttling, or cutover. It requires an
explicit apply ID. See [deployment log examples](schema-intelligence.md#read-deployment-logs).

A multi-target apply logs every target into one history. `--target` narrows
either read to one target: its own entries plus the entries about the apply as
a whole, such as state changes.

```console
$ schemabot logs apply-example-73 --target shop-002
2026-03-15 11:47:07 UTC [INF] Apply queued: apply-example-73
2026-03-15 11:48:12 UTC [INF] [orders] acquired advisory lock
2026-03-15 11:52:40 UTC [INF] [orders] Table complete
...
```

A target the apply never ran on is refused, and the error lists the targets it
did run on.

`--shard` narrows a sharded apply's read to one shard, such as `-80`. Shard
names repeat across targets, so add `--target` to read one target's shard. A
shard name that starts with `-` has to be joined to the flag with `=`, since
`--shard -80` reads `-80` as a flag of its own:

```console
$ schemabot logs apply-example-73 --target shop-002 --shard=-80 --follow
Following logs for apply-example-73, target shop-002, shard -80... (Ctrl+C to stop)
```

A shard the apply never ran on is refused, and the error lists the shards it did
run on. An apply not divided by shard, such as an unsharded target's, is refused
too; read it without `--shard`. A shard read keeps the entries about the apply
as a whole, but not those of a namespace's group finalizer, the step that runs
once the namespace's DDL has landed on every shard. They belong to no one
shard, so read them with `--target` alone or with no scope.

### Explain a blocked check

`schemabot checks show` explains why a pull request's SchemaBot check will
not clear. It prints the Check Run GitHub shows, then one row per database
from SchemaBot's own record of the check, and says what each blocking row is
waiting on. The command only reads, so any token that can see the pull
request's status can run it.

Name the pull request however you have it. A URL pasted from the browser
works, with any trailing path, query or fragment, and so do `acme/store#412`
and the repository with the number beside it:

```bash
schemabot checks show https://github.com/acme/store/pull/412
schemabot checks show acme/store#412
schemabot checks show acme/store 412
```

```console
$ schemabot checks show acme/store 412
acme/store#412 is open at 43da12bb.
Check Run "SchemaBot (staging)" on 43da12bb: in_progress (started 2026-09-10T05:16:44Z).
Missing on 43da12bb: SchemaBot (production). `schemabot checks backfill acme/store` will not recreate it while "SchemaBot (staging)" (in_progress) has not concluded: the backfill holds a pull request whose head still carries an uncompleted Check Run.

ENVIRONMENT  DATABASE    COMMIT            STATUS       CONCLUSION       DISPOSITION
staging      _aggregate  43da12bb          in_progress  -                aggregate_rollup
staging      inventory   43da12bb          completed    action_required  reconciliation_owed
staging      orders      e22e4cef (older)  completed    success          awaiting_replan_after_apply
staging      shipments   43da12bb          in_progress  -                apply_stopped

Waiting on SchemaBot:
  staging/_aggregate: The rollup is holding the merge gate open.
    do: Read the rows below: the rollup clears when every one of them does.
  staging/orders: An apply succeeded, but its result is recorded for an earlier commit, so the gate holds it as blocking.
    apply: apply-example-73 (completed)
    do: SchemaBot re-plans this database when the apply settles. If it has not, comment `schemabot plan -e <environment>` on the pull request to record a result for the current commit.

Waiting on an operator:
  staging/inventory: A terminal outcome left this check blocking, and the target may not match the pull request.
    apply: apply-example-68 (rolled_back)
    blocking reason: rollback_completed
    do: Once the apply has settled, change the pull request to match the target. Then comment `schemabot plan -e staging` on the pull request. The plan clears this block once the two match, and otherwise lists what still differs. With no SchemaBot files left in the pull request, the plan only refreshes this check and compares nothing. To compare, add or toggle a `# nonce` comment line in that database's `schemabot.yaml` and plan again. An empty plan means the two match.
  staging/shipments: The apply holding this check is stopped, so the gate stays closed.
    apply: apply-example-81 (stopped)
    do: Run one of these. To resume the stopped apply, run `schemabot start apply-example-81 -e staging`. To end it, run `schemabot cancel apply-example-81 -e staging`. To apply the pull request's current schema instead, comment `schemabot apply -e staging` on the pull request. If the pull request changes more than one database, add `-d shipments` to apply only this one. The new apply takes over the stopped copy, and asks before it throws one away. The apply does not settle on its own, and a plan does not clear this row.
```

#### Read the output

- **The two headings decide what to do.** Rows under "Waiting on SchemaBot"
  clear on their own, or with a `schemabot plan` comment on the pull request.
  Rows under "Waiting on an operator" need a person: no plan and no new
  commit clears them. Each row ends with a `do:` line that says what to do.
- **An `_aggregate` row marked `aggregate_rollup` needs nothing of its
  own.** It rolls up the other rows of its environment and blocks for as long
  as any of them does, so read those. An `_aggregate` row with any other
  disposition, such as `guard_blocked`, is a failure of the whole pull
  request: act on it like any other row.
- **`(older)` marks a row recorded for an earlier commit.** The gate treats
  such a row as blocking whatever it concluded, which is why a successful
  apply can leave the gate shut until a plan records a result for the current
  commit.
- **"Missing on" lines name Check Runs GitHub does not have.** Branch
  protection requires each name on its own, so a staging run never stands in
  for a missing production one. The line says whether
  [`checks backfill`](#recover-missing-github-checks) will recreate it. While
  another SchemaBot run on the same commit has not concluded, the backfill
  skips the pull request, and the line says so instead of naming the command.
- **A name another GitHub App also reports under gets its own line.** Branch
  protection reads whichever run it picked, and the backfill never touches the
  other app's run. Fix it on GitHub: remove or rename the other run, or add its
  app to the trusted apps.
- **When the answer is unclear, the row blocks.** A row whose apply cannot be
  read, or whose blocking reason this version does not recognize, is reported
  as blocking and waiting on an operator, so the command never tells you to
  wait out something that may not resolve.
- **"Nothing is holding the merge gate open"** means SchemaBot is not what
  blocks the pull request. With `-e`, the message covers only that
  environment, and says the others were not read.

`-e` narrows the output to one environment. A deployment that publishes one
check for every environment refuses it, since there is nothing to narrow.
`--json` gives each row a stable `reason` code for a script or an agent to
branch on. The codes are the dispositions below. Each caller has a
[request budget](configuration.md#check-inspection) for these reads, and a
loop that exceeds it is refused with a retry delay, so it cannot spend the
GitHub quota the merge gate needs.

#### Dispositions

The `DISPOSITION` column, and the `reason` field in `--json`, is one of these
codes. "Waits on" is the heading the row appears under.

| Disposition | Waits on | What it means | What to do |
|---|---|---|---|
| `resolved` | Nothing | The plan for this commit passed. | Nothing. |
| `blocked` | An operator | The plan for this commit concluded blocking. | Read the Check Run's summary, which says what blocks the merge. |
| `guard_blocked` | An operator | A guard failed the check closed and recorded why. A plan that does not re-run the guard cannot clear it. | Fix what the Check Run's summary names. Then push a commit, or comment `schemabot plan -e <environment>`, to run the guard again. On the `_aggregate` row, re-run the check or push a commit. |
| `apply_running` | SchemaBot | An apply is running on the commit the pull request is gated on. | Follow it with `schemabot status`. If it completes, the check clears. If it fails or stops, run `checks show` again: the row moves to `reconciliation_owed` or `apply_stopped`. |
| `apply_running_on_older_commit` | SchemaBot | An apply started on an earlier commit is still running, and it owns the check. | Wait for it to end. A plan cannot replace a running apply's result. If the apply completes, the check clears once a plan for the current commit lands. If it fails or stops, run `checks show` again for the new disposition. |
| `apply_stopped` | An operator | The apply that owns the check is stopped. It does not settle on its own, and a plan does not clear the row. | Pick one, and use the exact commands the row prints. To resume the apply, run `schemabot start <apply-id> -e <environment>`. To end it, run `schemabot cancel <apply-id> -e <environment>`. To apply the pull request's current schema instead, comment `schemabot apply -e <environment>` on the pull request, adding `-d <database>` only if the pull request changes more than one database. The new apply takes over the stopped copy, and asks before it throws one away. If a start or cancel is already pending on the stopped apply, a new apply is refused until that request takes effect. |
| `apply_owner_unknown` | An operator | An apply owns the check, but it could not be read from storage. | Find the apply for this database and environment with `schemabot status`. Treat the row as blocking until you know its state. |
| `awaiting_plan` | SchemaBot | No plan result covers the current commit yet. | Wait for the plan. If none arrives, comment `schemabot plan -e <environment>` on the pull request. |
| `awaiting_replan_after_apply` | SchemaBot | An apply succeeded, but its result is recorded for an earlier commit. | SchemaBot plans the database again once the apply settles. If it has not, comment `schemabot plan -e <environment>`. |
| `awaiting_participant_result` | SchemaBot | The check is built from another deployment's result, which has not arrived. | Follow the deployment that owes the result. The block lifts when it reports. |
| `environment_not_configured` | An operator | The row is for an environment this database is no longer configured for, so no plan of that environment can replace it. | Push a commit, or comment `schemabot plan -e <environment>` for an environment the database is configured for. The next plan of the database removes the row. |
| `reconciliation_owed` | An operator | An apply ended in a way that may leave the target different from the pull request: for example, it failed or was rolled back, or it started before the pull request stopped changing the database. | Once the apply has settled, make the two agree: apply the change again, or change the pull request to match the target. Then comment the `schemabot plan` command the row names. After a rollback, or once the pull request no longer changes the database, change the pull request. The row says which. |
| `aggregate_rollup` | Its rows | The `_aggregate` row, which rolls up the environment's per-database rows. | Read the other rows. The rollup clears when they all do. An `_aggregate` row with a different disposition has a problem of its own. |

### Recover missing GitHub checks

SchemaBot has [automatic reconciliation](webhook-recovery.md) for missing checks.
When you need an
explicit recovery sweep, `checks backfill` finds missing checks and recreates
them through the normal server flow. Start with a bounded dry run once GitHub
is reachable; it cannot repair a GitHub outage while the API is unavailable.

```console
$ schemabot checks backfill acme/store -e staging --last 2h --dry-run
Scanned 8 open PRs updated in the last 2h in acme/store for SchemaBot (staging).
No missing SchemaBot Check Runs found.
```

Review the findings before running the same sweep without `--dry-run`.
Existing unfinished checks are reported for investigation, not overwritten.
A long-running apply can legitimately own one. The command returns nonzero
when findings remain; do not treat every nonzero exit as a transport error.
This is an admin operation. See [PR recovery](pre-merge-workflow.md) for the
workflow and automatic recovery behavior.

`checks backfill` replaces the removed `webhooks redrive` command and its
`POST /api/webhooks/redrive` endpoint. To recover missing Check Runs, run
`checks backfill`, then run the `--plan --pr` command it prints for deferred
schema PRs. To inspect or redeliver one specific failed delivery, use
**Recent Deliveries** on the GitHub App's **Advanced** settings page. Scripts
that sent delivery IDs to the removed endpoint should move to that page or to
GitHub's App delivery API.

A missing check on a PR that changes no managed schema costs a few GitHub
requests to recreate. A PR that does change managed schema needs a plan, and
a plan reads every changed database's schema once per environment, so one
large PR can spend thousands of requests. Without `--plan`, the backfill
recreates the cheap checks and defers the schema PRs. A deferred PR keeps its
missing check, so its merge stays blocked, and the report prints the command
that plans it:

```console
$ schemabot checks backfill acme/store -e production
Scanned 3 open PRs in acme/store for SchemaBot (production).
PR                                      MISSING CHECKS          OUTCOME
https://github.com/acme/store/pull/412  SchemaBot (production)  no schema files in PR
https://github.com/acme/store/pull/418  SchemaBot (production)  deferred: changes schema in 1 database (orders) across 2 changed files
https://github.com/acme/store/pull/431  SchemaBot (production)  deferred: changes schema in 4 databases (billing, catalog, orders and 1 more) across 409 changed files

2 PRs change managed schema and were not planned, so their Check Runs are still missing and the merge stays blocked. Each plan reads every changed database's schema once per environment. To plan them:
  schemabot checks backfill acme/store -e production --plan --pr 418,431
Error: checks backfill left 2 deferred schema PRs needing attention
```

`--pr` scans only the named PRs instead of paging the repository, and
`--plan` requires it, so every plan the backfill runs is one an operator
asked for by number. Plan the PRs whose merges matter most first. The
printed command keeps the run's `-e` and `--check-name` filters, so it plans
for the same missing checks.

A server older than the CLI may not defer schema PRs or read named PRs. Each
scan reports what the server supports, and the command stops before it
recreates anything the server would handle differently: it refuses `--pr`
unless the server reads named PRs, and refuses a run without `--dry-run`
unless the server defers schema PRs. Upgrade the server, or use `--dry-run`
to report the missing checks without recreating them.

The server checks the GitHub budget before each PR. When the budget falls
below `--rate-limit-floor` (20% by default), it stops the batch and returns
the PRs it did not start. The command waits for the budget to reset and sends
them again, so live webhook traffic keeps its headroom.

A blocked merge queue holds every PR queued behind it, so a sweep of a
repository also reads its merge queue. A merge group missing its SchemaBot
check gets that check, before any PR's check is recreated. The check is the one the
`merge_group` webhook would post now. It passes only when the queued PR's
stored check state passes, and it fails when that PR has a blocking result, a
running apply, or no stored state, so a backfill never lets a blocked PR
merge. The server lists the queue again first and
posts only on groups it still holds. It posts only the checks in the run's
`-e` and `--check-name` that the group is missing, and leaves the group's
existing checks as they are. The outcome column says whether the checks it
posted were passing or failing. A failing check says on the check itself what
to fix before queueing the PR again:

```console
$ schemabot checks backfill acme/store -e production
Scanned 1 open PRs and 3 queued merge groups in acme/store for SchemaBot (production).
2 merge groups are missing SchemaBot Check Runs, blocking the PRs queued behind them:
MERGE GROUP                             BASE  MISSING CHECKS          OUTCOME
https://github.com/acme/store/pull/431  main  SchemaBot (production)  posted passing merge queue check
https://github.com/acme/store/pull/436  main  SchemaBot (production)  skipped: no longer in the merge queue

PR                                      MISSING CHECKS          OUTCOME
https://github.com/acme/store/pull/418  SchemaBot (production)  created 1 Check Run
```

A scan of named PRs (`--pr`) leaves the merge queue out. If the server
cannot read a repository's merge queue, because it is older or because the
read failed, the backfill still recreates the PRs' checks. The report names
the repositories whose queue went unchecked, and the run exits nonzero,
since an unchecked queue may still be blocked. A request to post merge queue
checks that fails does not stop the sweep either: the PRs' checks are still
recreated, the groups in that request are reported as failed, and the run
exits nonzero.

A request to recreate a batch of PRs' checks that fails does not stop the
sweep. The remaining batches are still sent, and the report lists every PR in
the failed batch as failed, because the server may have recreated some of
their Check Runs before the request failed. The run prints the full report and
then exits nonzero. Run the command again to recreate the Check Runs still
missing.

`--skip-repo` leaves repositories out of an `--all-repos` sweep, for example
one you have already backfilled by hand. Separate names with commas or repeat
the flag. A name the server does not declare stops the sweep, so a typo
cannot sweep the repository you meant to skip.

```console
$ schemabot checks backfill --all-repos -e staging --last 2h --dry-run --skip-repo acme/monorepo
Scanned 6 open PRs updated in the last 2h in acme/ledger, acme/store for SchemaBot (staging).
Skipped repositories named by --skip-repo: acme/monorepo.
No missing SchemaBot Check Runs found.
```

A Ctrl-C or SIGTERM stops `checks backfill` where it is. It says on stderr
that it was canceled and exits 130, the status a
shell reports for an interrupted process, so a script can tell an interrupted
run from one that failed or left findings.

What an interrupted run reports depends on where it stopped:

- `checks backfill` interrupted during its scan, with or without `--dry-run`,
  prints what the scan found so far and recreates nothing. A line under the
  headline says the list is partial. Every PR listed was fully inspected; the
  PRs and repositories the scan had not reached are left out. A scan
  interrupted before its first page came back prints no report.
- `checks backfill` interrupted while recreating checks prints its report with
  a line under the headline saying it was interrupted. Every PR the server
  answered keeps its outcome. PRs are sent to the server in batches. A PR in
  the batch the interrupt cut off reads
  `not confirmed: interrupted before the server answered`, because the server
  may have acted on the request in flight. A PR in a later batch reads
  `not attempted: interrupted before this PR was sent`, because it never
  reached the server.

```console
$ schemabot checks backfill acme/store -e production
^C
checks backfill canceled
Scanned 12 open PRs in acme/store for SchemaBot (production).
Interrupted while recreating Check Runs: a PR whose outcome is "not confirmed" may or may not have its Check Run yet. Run the command again to finish. It recreates only the Check Runs still missing.
PR                                     MISSING CHECKS          OUTCOME
https://github.com/acme/store/pull/1   SchemaBot (production)  created 1 Check Run
...
https://github.com/acme/store/pull/10  SchemaBot (production)  created 1 Check Run
https://github.com/acme/store/pull/11  SchemaBot (production)  not confirmed: interrupted before the server answered
https://github.com/acme/store/pull/12  SchemaBot (production)  not confirmed: interrupted before the server answered
```

With `--json`, the report carries a top-level `interrupted` field, `false` on
a run that finished and `true` on one an interrupt cut short. A PR the server
never answered has the same `not confirmed` or `not attempted` value in its
`outcome`. A PR in an interrupted scan has no `outcome`, since nothing was
sent for it. The same interrupted run, cut down to two of its PRs:

```json
{
  "repos": ["acme/store"],
  "check_names": ["SchemaBot (production)"],
  "scanned": 12,
  "dry_run": false,
  "interrupted": true,
  "stuck_after": "1h",
  "actions": [
    {"repo": "acme/store", "pr": 10, "url": "https://github.com/acme/store/pull/10", "title": "add index", "head_sha": "4c1e9a07", "missing_names": ["SchemaBot (production)"], "outcome": "created 1 Check Run"},
    {"repo": "acme/store", "pr": 11, "url": "https://github.com/acme/store/pull/11", "title": "drop legacy column", "head_sha": "9b2d5f31", "missing_names": ["SchemaBot (production)"], "outcome": "not confirmed: interrupted before the server answered"}
  ]
}
```

Checks already recreated are not undone. Run `checks backfill` again to finish
the sweep; it only acts on PRs whose Check Runs are still missing.

If `checks backfill` cannot write its interrupted report to stdout, for
example because the disk behind a redirect is full, it says so on stderr,
along with whether any Check Run was recreated, and still exits 130.

An `--all-repos` sweep skips a declared repository the server's GitHub App is
not installed on, names it, and keeps scanning the rest. The skip still makes
the run exit nonzero, because that repository was never read. Any other scan
failure stops the sweep.

```console
$ schemabot checks backfill --all-repos -e staging --last 2h --dry-run
Scanned 6 open PRs updated in the last 2h in acme/ledger, acme/store for SchemaBot (staging).
Skipped repositories the server's GitHub App is not installed on: acme/payroll. Install the App on each, or remove it from the server's repos config.
No missing SchemaBot Check Runs found.
Error: checks backfill left 1 repository without the GitHub App installed needing attention
```

A sweep that does find unfinished checks says what each one is waiting on, so
the report can be triaged without opening every pull request in it:

```console
$ schemabot checks backfill --all-repos --dry-run
Scanned 148 open PRs in acme/ledger, acme/store for SchemaBot (staging), SchemaBot (production).

Stuck Check Runs — uncompleted for over 1h (backfill does not act on existing Check Runs, so investigate the apply or plan that owns each):
PR                                      CHECK                   STATUS       AGE      WAITING ON  REASON
https://github.com/acme/ledger/pull/88  SchemaBot (production)  in_progress  31h0m0s  operator    reconciliation_owed
https://github.com/acme/ledger/pull/91  SchemaBot (production)  queued       unknown  -           -
https://github.com/acme/store/pull/412  SchemaBot (staging)     in_progress  5h12m0s  schemabot   awaiting_replan_after_apply

A run waiting on an operator will not clear on its own. Read the stored rows behind one with `schemabot checks show <owner/repo> <pr>`.

No missing SchemaBot Check Runs found.
```

`WAITING ON` is `schemabot` when every blocking stored row behind the run
resolves on its own, and `operator` as soon as one of them does not. A `-`
means no stored row explains that run, either because the server could not
read any or because none of the rows it read is blocking. Neither is the same
as nothing needing a person. `REASON` lists the blocking rows' `reason` codes,
the same ones `checks show` prints, so an entry worth opening is visible from
the sweep itself.

Each row is read against the environment its own Check Run gates, so a pull
request with a clean staging gate and a production reconciliation shows the
reconciliation only on the production line.

The stored rows are read only for runs old enough to reach the report, since
a fleet sweep would otherwise pay a storage read per pull request for runs
that started minutes ago and never get printed. `--stuck-after` sets that
threshold, and a run whose start time cannot be read is always explained.

### Progress display reference

<details>
<summary>MySQL progress bars, phase labels, and keyboard controls</summary>

The TUI and CLI use emoji progress bars to convey state at a glance. Each color maps to a
specific state. The bar is 20 squares wide; filled squares represent percent complete.

#### Progress bar colors

| Color | Emoji | Meaning | Used when |
|-------|-------|---------|-----------|
| Blue  | `🟦`  | In progress | Engine actively working: copying rows, cutting over, recovering state |
| Yellow | `🟨` | Not final | Waiting for cutover, revert window open, reverting, skipping revert, or retrying after a recoverable failure |
| Green | `🟩`  | Complete | Table finished successfully |
| Orange | `🟧` | Stopped | Stopped mid-progress (partially complete) |
| Red   | `🟥`  | Failed | Table failed |
| White | `⬜`  | Empty | Remaining (unfilled portion of any bar) |

#### Per-table display by state

**Copying rows** — blue bar with percent, row counts, and ETA while the estimate still holds:
```
  orders: 🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ 32% (71,436/221,193 rows) ETA 5m 30s
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
```

**Copying rows after estimate exceeded** — full-width activity indicator with no percentage:
```
  orders: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦 Finalizing copy
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
       • Rows copied: 145,000 so far
       • ℹ️ More rows than initially estimated, copying is still active and will continue
```

**Catching up** — blue bar at 100% with the first-drain label:
```
  orders: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦 ⏩ Catching up on accumulated changes...
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
       • Rows copied: 1,466,232
```

**Checksumming** — blue bar tracking verify progress once Spirit reports a total
(indeterminate "Checksumming to verify data..." before that):
```
  orders: 🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ 🔍 Checksumming to verify data (21%)
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
       • Rows verified: 321,450 / 1,466,232
```

**Post-checksum** — blue bar at 100% with the second-drain label:
```
  orders: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦 ⏩ Data verified, applying final changes...
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
       • Rows copied: 1,466,232
```

**Queued** (pending, not yet started) — empty bar:
```
  products: ⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ queued
            ALTER TABLE `products`
                ADD COLUMN `weight` decimal(10,2)
```

**Starting** (running but no row data yet):
```
  users: ⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ starting...
         ALTER TABLE `users`
             ADD COLUMN `phone` varchar(20)
```

**Waiting for cutover** — yellow bar at 100%:
```
  orders: 🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨 Waiting for cutover
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
```

**Cutting over** — blue bar at 100% with spinner (the engine is working again, so the
bar returns to blue):
```
  orders: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦 🔄 Cutting over...
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
```

**Complete** — green bar at 100%:
```
  orders: 🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩 ✓ Complete
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
```

**Stopped** — orange bar at the progress when stop occurred:
```
  orders: 🟧🟧🟧🟧🟧🟧⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ ⏹️ Stopped at 32%
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
```

**Failed** — red bar at the progress when failure occurred:
```
  orders: 🟥🟥🟥🟥🟥⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ ❌ Failed
          ALTER TABLE `orders`
              ADD COLUMN `discount` int NOT NULL DEFAULT 0
```

**Cancelled** (sequential mode — earlier table failed, this one never ran):
```
  products: ⏭️ Not run
            ALTER TABLE `products`
                ADD COLUMN `weight` decimal(10,2)
```

#### Status line (above tables)

The TUI shows a single status line above the table list. It varies by overall state:

| State | Status line |
|-------|-------------|
| Starting | `⠋ Loading...` |
| Pending | `⠋ Queued, starts automatically` |
| Running | `⠋ Running...` |
| Stopping | `⠋ Stopping...` |
| Waiting for cutover | *(cutover prompt shown in footer instead)* |
| Cutting over | `⠋ Cutting over...` |
| Completed | *(no status line — completion message shown after tables)* |
| Stopped | *(no status line — stopped message shown after tables)* |

A rollout of several targets uses the same status line and adds its counts to it, such as `⠋ Running... 1 completed · 3 running (4 targets)`, or `⠋ Running on all 4 targets...` while every target is in the same state. A stop that has not landed yet keeps the counts too, such as `⠋ Stopping on all 4 targets...`. A finished rollout has no status line either: its outcome follows the tables with the same counts, such as `⏹️ Apply stopped: 1 completed · 3 stopped (4 targets)`.

The `⠋` is a Braille spinner (animated in the TUI, static here).

#### Footer

| State | Footer |
|-------|--------|
| Running | `ESC detach • s stop` |
| Waiting for cutover (with `--cutover`) | `Press Enter to proceed with cutover (or ESC to detach)` |
| Waiting for cutover (no `--cutover`) | `To proceed: schemabot cutover <id> -e <env>` |
| Cutting over | `Cutover in progress - please wait...` |
| Stopped | `To resume from where it stopped:` followed by `schemabot start <id> -e <env>` |

A rollout of several targets offers the same keys: `s` stops every target still copying, and the footer reads `ESC detach • s stop` while it does. Above the keys, the rollout's own footer names its next step, such as the target whose cutover SchemaBot runs next, and a stopped rollout ends on the same resume command as a single target. When the rollout waits for a cutover you run, the keys line reads `Press Enter to run the cutover for <deployment>`.

</details>

## Use the CLI from scripts and agents

`schemabot version` prints the build, the same line as `--version`, without a
server or credentials:

```console
$ schemabot version
v0.1.91 (commit: 8b7a085f12fcf56cc7a288a316e95f29a916fa92)
```

`status`, `logs` and `progress` find an apply by its ID alone and show the
environment it ran in, so they need no `-e`. If you pass an `-e` that is not
the environment the apply ran in, they still show it and, in text output, print
one line on stderr saying where it ran. JSON output prints no line; it carries
the environment the apply ran in. The commands that change an apply
(`stop`, `start`, `cutover`, `cancel`, `release`, `revert`, `skip-revert` and
`rollback`) still need `-e`, so a stale ID cannot act on the wrong
environment. Without it they refuse and name the environment the apply ran in:

```console
$ schemabot cancel apply-0000000000000001 -y
Error: apply apply-0000000000000001 ran in development. Rerun with -e development.
```

Prefer structured output when another program consumes the result:

| Commands | JSON option |
|---|---|
| `databases`, `status`, `progress`, `list-plans`, `logs`, `locks`, `plan`, `pull`, `init`, `settings`, `freeze list`, `freeze show`, `freeze override`, `checks show` | `--json` |
| `cutover`, `start`, `stop`, `cancel`, `release`, `revert`, `skip-revert`, `unlock` | `--json`, one acknowledgement of the request |

For example:

```console
$ schemabot databases --json
{
  "databases": [
    {
      "database": "shop",
      "type": "mysql",
      "environments": [
        {"environment": "staging"}
      ]
    }
  ]
}
```

A command run with `--json` or `-o json` that fails exits non-zero and writes
the error to stdout as JSON, in place of the text error on stderr. That includes a failure to
resolve the server or its token before the command runs. A command whose
response already carries the failure, such as a refused `storage apply`, a
`checks backfill` that needs attention, or a `plan` that apply would refuse,
writes only that response on stdout, and still writes the reason on stderr for
the person at the terminal. Flags the CLI cannot parse are still reported as
text on stderr. `code` is the API's
error code when there is one, and is left out otherwise:

```console
$ schemabot status apply-0000000000000000 --json
{
  "error": {
    "code": "not_found",
    "message": "no schema change found for apply \"apply-0000000000000000\" on this server. Check the ID against the applies schemabot status lists"
  }
}
$ echo $?
1
```

`apply -o json` and `rollback -o json` write only JSON on stdout. The plan,
the lock lines, the confirmation prompt and the progress notes go to stderr,
for the person at the terminal. With `--no-watch`, stdout is one object naming
the new apply. A watch writes one object per poll, one per line. A plan with
nothing to change writes `{"database": "…", "environment": "…", "outcome":
"no_change"}`. A rollback with nothing to run because it keeps some of the
apply's changes or leaves tables as they are also lists them, in
`rollback_keeps`, `rollback_keeps_plan_id` and `rollback_leaves_alone`, as the
rollback plan does. A refusal or failure ends stdout with the JSON error above,
written on one line like the stream's other objects. An unsafe
change without `--allow-unsafe` is refused with the code
`unsafe_opt_in_required`, the same code the API gives it. A change a freeze
refuses carries the code `change_gate_refused`, and the error also carries
`blockers` and, when SchemaBot recorded one, `override_request`, as the API's
own refusal does (see [Freezes](freeze.md#read-a-refusal)):

```console
$ schemabot apply -s schema -e production -y -o json 2>/dev/null
{"error":{"code":"change_gate_refused","message":"❄️ production is frozen. This change did not start. freeze-3f9a1c2e7b4d8a06  Holiday code freeze  (until lifted) If this change can't wait, run the same command with --override \"<reason>\".","blockers":[{"gate":"freeze","id":"freeze-3f9a1c2e7b4d8a06","reason":"Holiday code freeze"}]}}
```

An apply or rollback refused because another owner holds the database lock
carries the code `database_locked`, the same code the API's lock acquire gives
it. The error also carries `current_lock`, the lock that refused it, with its
owner and, for a pull request, its repository and number:

```console
$ schemabot apply -s schema -e production -y -o json 2>/dev/null
{"error":{"code":"database_locked","message":"shop is locked by another owner. Wait for their schema change to finish, or ask them to release the lock with `schemabot unlock -d shop`.","current_lock":{"id":7,"database":"shop","database_type":"mysql","owner":"github:octo/shop#42","repository":"octo/shop","pull_request":42,"created_at":"2026-12-20T09:14:02Z"}}}
```

`progress --json` prints one snapshot of the change and never opens the
interactive watcher.

A control command with `--json` prints one acknowledgement and never opens
the watcher. It says what SchemaBot did with the request, not that the change
has taken effect, so follow the apply with `progress --json` to see the
effect. `cancel --json` is the exception: it waits briefly for the cancel to
settle and reports what happened, as described below. `unlock --json` has no
apply to follow:

```console
$ schemabot cutover apply-example-73 -e staging --json
{
  "operation": "cutover",
  "apply_id": "apply-example-73",
  "database": "shop",
  "environment": "staging",
  "outcome": "requested",
  "state": "waiting_for_cutover"
}
```

| `outcome` | Meaning |
|---|---|
| `requested` | SchemaBot recorded the request |
| `already_requested` | An earlier request for the same operation is pending or under way |
| `start_withdrawn` | `stop` withdrew a start still queued behind a stopped change, which stays stopped |
| `no_change` | The apply is already where the command would put it, so nothing was recorded |

`state` is the apply's state when the command read it, before the request.
A server older than the CLI does not report an earlier pending request, so a
`cutover` that joins one reports `requested`.
A refused command prints no acknowledgement. It writes the refusal to stdout
as the JSON error shown above and exits non-zero.

`cancel --json` needs `--auto-approve`, since it cannot ask, and a cancel
cannot be undone. The step running now may decline a cancel. In that case,
without `--auto-approve`, it sends nothing and reports `declined` with the
step's `reason` rather than asking for the flag. Once it sends the cancel, it
waits briefly for the cancel to settle, as it does without `--json`, and
reports the state the apply ended in as `end_state`:

| `outcome` | Meaning |
|---|---|
| `cancelled` | The apply ended cancelled |
| `took_effect` | The cancel ended every part still running, and the apply ended `failed` because another part had already failed |
| `overtaken` | The apply ended on its own before the cancel acted |
| `declined` | The schema change declined the cancel and keeps running; `reason` says why. The command exits 1 |
| `requested` | The cancel is recorded and had not acted when the wait ran out. `end_state` is set when the apply already ended `failed` and the cancel has yet to end the parts still running |

`unlock --json` names the database and type rather than an apply. Its
`outcome` is `released`, with `previous_owner` when `--force` released
another owner's lock, or `no_lock`, with `locked_as_type` when the database
is locked under another type. Releasing another owner's lock with `--json`
needs `--auto-approve`. `--force` releases only the lock it checked: when that
lock was released and taken again before the release arrived, nothing is
released and the command fails with the error code `lock_replaced`.

`plan` exits non-zero when any environment's plan is one `apply` refuses
whatever its flags: the plan reports errors, a rollout member needs attention,
or a change is blocked by the engine. stdout still carries the whole plan, as
text or as the single `--json` document, and nothing is added to it. Refusals a
flag or a narrowed apply lifts, such as unsafe changes or rollout members that
run under their own plans, leave the exit status at 0, as does a plan that
finds changes to apply.

For agents and automated processes, `apply --no-watch` and `rollback --no-watch`
return after submission without opening an interactive watcher. Retain the new
apply ID and check its status; submission alone does not confirm completion.
With `-o json`, either command ends its stdout with one JSON object naming the
new apply, its database, and its environment. Interactive operators should
keep the default automatic watcher.

A watching `apply` or `rollback` run with `-o log` or `-o json` returns as
soon as the apply reaches a final state. It exits 0 only when the apply completed, and non-zero
when it was stopped, failed, was cancelled, or was reverted, because in each of
those the schema change is not on the target. For a stopped apply the error
names the `start` command that resumes it. The interactive watcher follows
the same exit rule once the apply ends, and exits 130, the status a Ctrl-C
ends a log watch with, when you leave it while the apply is still running:
with Esc, q, or Ctrl-C, with a SIGINT or SIGTERM sent to the process, or
before its first poll has answered. A watcher that cannot reach the server
retries with backoff, and exits non-zero once polls have kept failing
for a few minutes in a row; the interactive watcher gives up on the same
schedule. Giving up does not affect the apply. The error tells the operator to
run `progress` with the apply ID to watch it again. That command names the
environment and any `--profile` or `--endpoint` the watch was started with, so
pasting it reaches the same server. When a refused poll
carries a `Retry-After` header, as a proxy or rate limiter in front of
SchemaBot may send, a watcher waits at least that long before polling again,
up to 5 minutes per poll, so a watcher held off this way takes longer to give
up. When the header asked for more than that, the retry line says so, for
example `retrying in 5m0s (server asked for 1h0m0s, capped)`, and the `-o log`
retry line carries the asked-for delay as `retry_capped_from`; a delay past a
day is given only as `more than 24h`.

A single Ctrl-C or SIGTERM ends only the watch. The command prints a notice to
stderr saying the apply continues and how to watch it again with `progress`,
and exits 130, the status a shell reports for an interrupted process, so a
script can tell an interrupted watch from an apply that failed. The apply
itself runs on unaffected. A Ctrl-C that lands before the apply or rollback
has been submitted ends the command before anything is started, with a notice
saying so, and the same exit status. A Ctrl-C at any confirmation prompt also
exits 130, after the prompt's own cancellation line. Answering anything other
than `yes`, or closing stdin without an answer, declines the prompt and exits 0,
except for `cancel`, which exits 1 because the schema change was not cancelled.

A Ctrl-C or SIGTERM during the convergence of `storage apply`, during the `init`
wizard, during the connection checks `init` runs before it registers its
runtime, or after it has registered it also exits 130, with a notice on stderr
instead of an error. So does the cancel key of an `init` screen: a terminal
hands Ctrl-C to those screens as a key, the same as Esc. The notice says what
the stop left behind and what to run next. A direct convergence cancels the
statement in flight, while one running on a server carries on there (see
[storage schema](storage-schema.md)); after either, the notice names the
command that shows what is left. The wizard has changed nothing, and a stop
during the connection checks leaves no runtime registered. A registered runtime
is kept, so running `init` again with the same flags finishes it. Any other
failure of either command, including a timeout or a setup display that fails,
still exits 1 with its error.

Do not scrape colored tables or progress bars. Check the exit status and the
returned payload, and retain plan/apply IDs for follow-up reads. An accepted
apply may still be running. Use [schema intelligence](schema-intelligence.md)
for response shapes and [agent access](ai-agents.md) to choose credentials
and boundaries.

### Wrap the CLI for your team

A wrapper can resolve your server URL and perform your terminal login before
launching SchemaBot. Keep those organization-specific steps in the wrapper;
use the upstream CLI for plans and operations.

An exec-style wrapper passes `--cli-name "acme schemabot"` so generated hints
lead back through the wrapper. Set the server's
[`cli_name`](configuration.md#cli-name) to the same value so the CLI hints in
PR comments lead back through it too. It can supply the endpoint with `--endpoint`
and a bearer token through `SCHEMABOT_TOKEN`. Avoid placing credentials in
shell history or printing them in diagnostics.

For a Go wrapper, embed the command types from `pkg/cmd/commands` and set
`cliname.Set("acme schemabot")` before parsing. See the
[command package](../pkg/cmd/) for the upstream wiring. Wrapper routing and
authentication remain your integration's responsibility; changing the
printed name does not grant permissions.

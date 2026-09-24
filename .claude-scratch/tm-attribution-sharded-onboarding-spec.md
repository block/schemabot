# Spec: onboarding tm-attribution (sharded Rails) to SchemaBot

**Status:** 2026-11-03. Two PRs merged or ready to merge, three DRAFTs open, one PR not yet written.
**DRI:** Armand. **Work driven by:** Claude Code (Opus 5.5).

## Goal

Move `squareup/tm-attribution` schema changes from Shift to SchemaBot as **one
multi-target database**: one declarative schema root in the app repo, and one
SchemaBot registration whose targets fan a change out to the main schema and to
every shard. This is the first sharded **Rails** app on SchemaBot.

## The database

| Env        | Main schema                               | Shards                                         |
|------------|-------------------------------------------|------------------------------------------------|
| staging    | `tm-attribution_staging` (cluster 001)    | `tm-attribution_{0..3}_staging` (002..005)     |
| sandbox    | `tm-attribution_sandbox` (cluster 002)    | `tm-attribution_{0..3}_sandbox` (035..038)     |
| production | `tm-attribution_production` (cluster 001) | `tm-attribution_{0..31}_production` (003..034) |

The main schema and the shards have **different** table sets: the main schema
uses `db/migrate`, and the shards use `db/migrate_sharded`. All shards share one
schema. Each shard has a distinct physical schema name, so each target selects
its namespace explicitly. The dsid number equals the cluster number.

Shard clusters also host a `tm-attribution_{env}` schema of their own. No shard
target selects it, so SchemaBot leaves it alone; the drift comment says so.

## Deliverables

```
1. squareup/github-settings#2376              DRAFT   App access for both SchemaBot Apps
2. fleet record                               DONE    registered_envs [staging], schemabot_database
3. squareup/ruby-sq-database_tasks#62         DRAFT   gem 0.7.0: one structure dump per Rails database
4. BPCI #52733                                MERGED  staging registration
   BPCI #52734                                DRAFT   production + sandbox registration
5. squareup/tm-attribution (not opened)       DRAFT   declarative schema root + Rails wiring + docs
        ├── needs 1 merged, 3 released, 4 merged and rolled
        └── sequenced against owner PR squareup/tm-attribution#1660
6. tm-attribution master branch protection            require SchemaBot (staging) + (production)
```

Order:

```
github-settings#2376 ─┐
BPCI #52734 merged ───┼─> rolled ─> baseline pull ─> app PR (DRAFT) ─> drift comment ─> required checks ─> merge
gem #62 released ─────┘                                  ▲
#1660 merged + run on Shift ─────────────────────────────┘
```

### 1. GitHub App access (squareup/github-settings#2376)

Both `apps/squareup/schemabot-block.yaml` (production) and
`schemabot-block-staging.yaml` use `repository_selection: selected`, and neither
listed `tm-attribution`. Without it the Apps never receive the repo's webhooks
and no check appears. The PR adds the bare name to both `repos:` lists, at the
top like the precedent PRs.

### 2. Fleet record

`registered_envs` is `[staging]` and `schemabot_database` is `tm-attribution`
(guarded write, 2026-11-03). Add `production` when #52734 merges. Run
`record-review` when the app PR opens.

### 3. Gem: multi-database structure dumps (squareup/ruby-sq-database_tasks#62)

The SchemaBot↔Rails bridge generates `db/structure.sql` from the SchemaBot
table files, so Rails can build local and test databases. Before this change it
supported one namespace directory and one dump. tm-attribution's Rails app also
loads `db/shard_0_structure.sql` and `db/shard_1_structure.sql`, so the gem
needs to support several dumps. The fix goes into the gem rather than into the
app ("upstream first").

- New option: `c.databases = { 'primary' => 'tables/tm-attribution', 'shard_0' => 'tables/tm-attribution_shard', 'shard_1' => 'tables/tm-attribution_shard' }`.
  It maps each Rails database name to its namespace directory.
- Each mapped database gets its own:
  - dump, at the path Rails loads it from;
  - scratch database and `GET_LOCK` generation lock;
  - stamped `schema_migrations` versions and `-- Checksum:` line, both taken from that database's own `migrations_paths` (matching `Sq::Common::Db::TaskEnhancer`);
  - freshness checks (`structure_stale?`, `database_stale?`, the checksum note).
- The `dump`, `verify`, and `regenerate_if_stale` tasks, the stale-DB warning, and the spec boot hook all iterate the databases.
- A mapped name that no environment configures is refused. `namespace_dir` and `databases` are mutually exclusive.
- Apps that don't set `databases` are unchanged.
- Specs: 151 pass, up from 133. Rubocop is clean and Kochiku is green. **Not yet exercised against a real MySQL with tm-attribution;** that happens in step 5.

### 4. BPCI registration (#52733 merged, #52734 DRAFT)

- Registration key `tm-attribution`, matching the tm-notifications precedent; the fleet row says `tm_attribution`.
- `allowed_dirs: db/mysql/schema`, matching the Rails precedent. The repo entry is added in the same PRs.
- One database with per-target `namespaces:` selection: the main target selects `tm-attribution_{env}`, and each shard target selects `tm-attribution_N_{env}`.
- **Merge order: production (#52734) merges before the app PR is built.** The baseline is pulled from production, and the pull needs the production registration merged and rolled (`sq schemabot databases -e production` lists it). A registration with no schema root in the repo plans nothing, so merging it early changes nothing for the team.
- **Tern version gate.** Per-target `namespaces` needs a Tern deployment that understands `unselected_namespaces`. An older one plans the unselected namespaces' tables as `DROP TABLE`; SchemaBot refuses that plan, so it fails closed, but the check goes red. Support landed in schemabot v0.1.74; gap-ski main pins v0.1.81 and the v0.1.80 train finished rolling 2026-10-23, so this is met. Re-check only if a data-plane rollback happens before the app PR.

### 5. App repo PR (squareup/tm-attribution, to be opened as a DRAFT)

**Layout.** A shared `tables/` tree plus per-environment symlinks, as in
`block/schemabot` `docs/namespaces.md` → *Per-Environment Schema Roots*:

```
db/mysql/schema/
├── schemabot.yaml                        database: tm-attribution, type: mysql
├── tables/
│   ├── tm-attribution/*.sql              main-schema tables
│   └── tm-attribution_shard/*.sql        shard tables
├── staging/
│   ├── tm-attribution_{env}         -> ../tables/tm-attribution
│   └── tm-attribution_{0..3}_{env}  -> ../tables/tm-attribution_shard
├── sandbox/                              same as staging
└── production/
    ├── tm-attribution_{env}          -> ../tables/tm-attribution
    └── tm-attribution_{0..31}_{env}  -> ../tables/tm-attribution_shard
```

- Every namespace a target selects exists in that environment's root, and no extra ones exist. `requireNamespaceCoverage` refuses a plan with a declared namespace that no target selects.
- Both trees include `schema_migrations.sql` and `ar_internal_metadata.sql`. Rails creates and writes both tables, so leaving them out would plan them as `DROP TABLE` (uhura precedent).

**Baseline.** The table files are pulled from **production**, not converted from
`db/structure.sql` or the shard dumps. Those dumps are Rails' view of the
schema, not the live one, and any difference becomes DDL on the first plan.

```bash
sq schemabot onboard -d tm-attribution -e production -s db/mysql/schema \
  --namespace tm-attribution_production --namespace tm-attribution_0_production \
  --template-env-suffix --dry-run
```

Then run it without `--dry-run`, move the two namespaces into `tables/`, and
replace them with the symlinks above. `onboard`'s "no schema changes" line
covers only the source environment, so also compare each registered target
before trusting the shared tree:

- every production shard against `tm-attribution_0_production`;
- staging main and shards against production;
- sandbox main and shards against production. **Sandbox reads need Armand's authorization first.**

The production plan must be **empty** on all 33 targets.

**Rails wiring.**
- Gemfile: `sq-database_tasks` is in `group :development` only, locked at 0.5.2. Move it to `group :development, :test` and pin `>= 0.7.0`.
- `config/application.rb`: set `c.databases` (local names `primary`, `shard_0`, `shard_1`) and `config.active_record.dump_schema_after_migration = false`, matching uhura. Without the second, a local `db:migrate` rewrites the dumps from the local database.
- `spec/rails_helper.rb`: add the spec boot hook.
- CI: run `schemabot:structure:verify`.
- Regenerate `db/structure.sql` and both shard dumps from the table files.
- `db/migrate` and `db/migrate_sharded` stay, because the bridge stamps their versions into each dump.

**Retire the Shift workflow.** These files tell authors to write a migration or
open a Shift request, and change in the same PR:

| File | Change |
|---|---|
| `ai-rules/repo-instructions.md` | Schema is declarative; changes go through the SchemaBot PR workflow; agents use the `schemabot` skill (ask the user to install it, don't install it) |
| `ai-rules/.generated-ai-rules/ai-rules-generated-repo-instructions.md` | Regenerated from the above, not hand-edited |
| `.github/workflows/add-checklist-pr.yaml` | Drop the Shift reminder from the PR checklist |
| `docs/runbooks/create_shift_requests.md` | Replace with how a schema change works now: edit the table file, review the plan comment, apply from the PR |
| `README.md` (~lines 125-126) | Replace the `sq mysql dump` step with regenerating the dumps from the table files |

The docs describe the PR workflow. They do not tell teams to run
`sq schemabot plan` or `apply` by hand.

**Drift comment** on the PR covers:
- any non-empty staging or sandbox plan, with where it came from and why it's safe;
- the `tm-attribution_{env}` schema on each shard cluster, which no target selects;
- stale PENDING Shift requests (41297, 41339, 46819–46843). These are leftovers: merchant_token landed everywhere via Shift request 46864;
- sequencing with owner PR squareup/tm-attribution#1660 (below).

### 6. Required checks

tm-attribution's master uses classic branch protection for Kochiku, plus
rulesets for Owner Owl and the two github-security checks. Add
`SchemaBot (staging)` and `SchemaBot (production)` to the classic protection,
next to Kochiku. Sandbox is not required, matching the precedent for sandbox
environments. Do this once the checks have reported on the app PR, so the
context names are exact.

## Rollout behavior to expect

A multi-target rollout runs table by table: each table lands on every target
before any target starts the next. A target whose plan doesn't change a table
runs nothing for it, so a shard-table change skips the main target and a
main-table change skips the shards.

The deployed `max_drivers_per_apply` is 4. A shard-table change therefore copies
on 4 of the 32 production shard targets at a time, about 8 waves per table, and
in 1 wave in staging and sandbox. Under the default `on_failure: halt`, a
failed shard stops the queued ones and holds the cutovers of the ones already
copying.

## Constraints

- No applies are run by the agent. No `--allow-unsafe`. New PRs are DRAFT only.
- Don't clean up Shift artifacts. Every database is treated as tier-0 for safety.
- Production and sandbox database reads go through `ods-aurora-connect` (reader) only with Armand's authorization.

## Open questions / risks

1. **Gem release gate:** the app PR's CI can't go green until 0.7.0 is published.
2. **#1660 race:** it is open, not a draft, adds 2 `migrate_sharded` files, and edits both shard dumps; its DDL hasn't run. If it merges after the app PR, its DDL lands in files that no longer drive anything. Recommended: let it merge and run on Shift first, then pull the baseline. The alternative is to re-express it as table-file edits after onboarding.
3. **Production fan-out UX:** 33 targets per apply. Check comment length and progress rendering on a real sharded plan before the first production apply.
4. **Local shard count:** development and test define `primary`, `shard_0`, and `shard_1` in `config/tm-attribution-{development,test}.yaml` under `db.databases`. The repo has no `config/database.yml`. The local bridge maps only those two shards.

### Baseline results (2026-11-03, v0.1.82)

Baseline pulled from production (`onboard` main + shard 0), arranged as the layout above, then planned:

| Env | Members | Plan |
|---|---|---|
| production | 33 | empty |
| staging | 5 | empty (ten shard tables spell `CHARACTER SET utf8mb4` on utf8mb4 columns; planner treats it as no change) |
| sandbox | 5 | 4 shards empty; main plans 2 unsafe ALTERs on Rails tables |

- All 32 production shards are identical to shard 0, and sandbox shards match production (ignoring `AUTO_INCREMENT`).
- Sandbox main drift: `ar_internal_metadata` is `utf8mb4_unicode_ci` + `ROW_FORMAT=DYNAMIC` in sandbox vs `utf8mb4_general_ci` in production; `schema_migrations.version` is utf8mb4 in sandbox vs `utf8mb3_unicode_ci` in production.
- Decision (Armand, 11-03): **sandbox converges to production.** Sandbox uses the shared tree like every other environment. Its first plan carries the two ALTERs: both unsafe (primary key collation change), both `direct` (16 KB tables), plus an `allow_charset` warning for utf8mb3, which production already has. A human applies them in sandbox; call them out in the drift investigation comment.

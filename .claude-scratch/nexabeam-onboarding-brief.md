# Agent spec: onboard nexabeam to SchemaBot (staging)

**For:** a coding agent working in a checkout of `squareup/nexabeam`, on behalf of a nexabeam engineer ("the user").
**Output:** one draft PR, plus a report to the user in the format of the last section.

## Outcome

Today Alembic owns nexabeam's schema: `alembic upgrade head` runs at startup and changes the database. After this PR:

- The table files under `db/mysql/schema/nexabeam_{env}/` are the only source of the schema.
- Schema changes are made by editing those files in a PR, and SchemaBot applies them.
- Nothing deployed runs Alembic, and the Alembic code is gone.
- Tests and local dev build their databases from the same files, using `py-schemabot`.
- CI fails if the SQLAlchemy models and the table files disagree.

**Done** means the PR's `SchemaBot (staging)` check passes with the title `Schema up to date` and no plan comment, and the repo's tests and `py-schemabot check` pass.

## Facts (don't rediscover these)

| | |
|---|---|
| SchemaBot database | `nexabeam`, type `mysql` |
| Environment | `staging` only. Production is added later (see the appendix). |
| Schema root | `db/mysql/schema/`, holding `schemabot.yaml` |
| Table files | `db/mysql/schema/nexabeam_{env}/*.sql`. `{env}` is part of the directory name; SchemaBot substitutes the environment, giving `nexabeam_staging`. |
| Expected files | 40 tables, `alembic_version.sql` included |
| Collation in staging | `utf8mb4_general_ci` on every table |
| PR check | `SchemaBot (staging)`, already required to merge into `main` |

Already done, so don't redo any of it: the database is registered with SchemaBot, SchemaBot's GitHub App is installed on the repo, and the check is required.

## Rules

1. **No applies.** Don't run `sq schemabot apply` or any other `sq schemabot` command that changes something, and never pass `--allow-unsafe`. The only `sq schemabot` commands this spec uses are `databases` and `onboard`.
2. **Don't touch staging directly.** Don't run Alembic, SQL or `py-schemabot load` against any database other than a local or CI one.
3. **Generated SQL is the truth.** Don't hand-edit the `.sql` files that `onboard` writes. If the models or the PR check disagree with them, report it.
4. **Keep `alembic_version.sql`.** The table stays in the database, and without the file SchemaBot would plan a `DROP TABLE`.
5. **Report seed data; don't change it.** Rows that Alembic revisions insert are inventoried (Phase 1), not moved or deleted.
6. **Don't merge.** The user marks the PR ready and merges it.
7. **Use the `schemabot` skill** for SchemaBot questions. If it isn't installed, ask the user to run `sq agents skills add schemabot`; don't install it yourself.
8. **STOP means STOP.** At a STOP, report what you found to the user and end. Don't look for a workaround.

## Phase 0: Preflight

```bash
sq schemabot databases -e staging --name nexabeam
```

| Result | Action |
|---|---|
| A header and one row: `nexabeam  mysql  staging  staging: ski` | Continue. |
| `sq` not found | STOP. Ask the user to install the standard `sq` pack. |
| Connection refused, a timeout or a TLS error | Ask the user to connect to WARP, then retry once. |
| 401 or 403 | STOP. The user needs [schemabot--users](https://registry.sqprod.co/groups/schemabot--users) in Registry. If they were just added, they may need to sign in again. |
| No `nexabeam` row | STOP and report. |

Then branch:

```bash
git fetch origin
git switch -c "$(gh api user --jq .login)/schemabot-onboard" origin/main
```

## Phase 1: Inventory (read only, change nothing)

Write down the answers. The later phases and the report need them.

1. **Models.** Where are the SQLAlchemy models registered? Give the module and the `MetaData` attribute, such as `nexabeam.db:Base.metadata`, plus the modules that must be imported for every model to register.
2. **Deployed Alembic calls.** Every place that runs Alembic outside tests: `start.sh`, entrypoints, Dockerfiles, Helm or deploy config, CI deploy steps.

   ```bash
   grep -rn -i 'alembic' --exclude-dir=.git --exclude-dir=alembic .
   ```

3. **Schema builds for tests and local dev.** Every place that creates tables: Alembic runs in fixtures, `metadata.create_all(...)`, docker-compose init scripts, Makefile or `script/` targets.

   ```bash
   grep -rn -E 'create_all|alembic|command\.upgrade' --exclude-dir=.git --exclude-dir=alembic .
   ```

4. **Seed data.** Every Alembic revision that writes rows, with the file, the table and what the rows are for.

   ```bash
   grep -rn -i -E 'bulk_insert|op\.execute|insert into' alembic/versions/
   ```

5. **Dependency tooling.** Does the repo use uv (`uv.lock`), and does it have Hermit (`bin/hermit`)?

Before writing code, read the file lists and diffs of two or three past Alembic onboardings. They did this same conversion.

```bash
gh pr view 376 -R squareup/daim-backend --json files --jq '.files[].path'
gh pr diff 376 -R squareup/daim-backend
```

daim-backend#376, exposium-v2#269, catworks-studio-api#56, samba#73, snowchange-api#7, goosemcp#1275, partner-payout#119, data-watermark-service#196, datawatcher#135, dq-calculator#211 (all in `squareup/`). datawatcher and dq-calculator use py-schemabot the same way this spec does.

## Phase 2: Generate the table files

From the repo root:

```bash
sq schemabot onboard -d nexabeam -e staging -s db/mysql/schema --template-env-suffix --skip-verify
```

`--skip-verify` skips a local plan that needs SchemaBot write access. The PR check runs the same verification in Phase 5.

Verify:

```bash
cat db/mysql/schema/schemabot.yaml                        # database: nexabeam, type: mysql
ls 'db/mysql/schema/nexabeam_{env}' | wc -l                # 40
test -f 'db/mysql/schema/nexabeam_{env}/alembic_version.sql' && echo ok
git status --porcelain | grep -v '^?? db/mysql/schema/'    # empty: onboard wrote nothing else
```

If any line differs from its comment, STOP and report the output.

## Phase 3: Convert

Make these changes, using what Phase 1 found.

**3a. Stop Alembic in deployed code.** Remove every call from inventory item 2. Afterwards, nothing that runs in staging or production can change the schema.

**3b. Add py-schemabot.** It's published to block-pypi, and its [README](https://github.com/squareup/py-schemabot) is the reference.

```bash
uv add --dev py-schemabot      # use py-schemabot[asyncio] if the app uses an async driver
bin/hermit install spirit      # `py-schemabot check` needs Spirit on PATH
```

Without uv, add it as a dev dependency the way the repo manages dependencies. Configure it in `pyproject.toml`, filling `metadata` and `import` from inventory item 1:

```toml
[tool.py-schemabot]
metadata = "<module>:<MetaData attribute>"
import = ["<models module>", "..."]
unmodeled = ["alembic_version"]
charset = "utf8mb4"
collation = "utf8mb4_general_ci"
database = "nexabeam_development"
```

Add any other table that deliberately has no model to `unmodeled`, and list it in the report.

**3c. Repoint tests and local dev.** Replace every schema build from inventory item 3:

| Where | Use |
|---|---|
| Local dev setup | `uv run py-schemabot load --rebuild` |
| A bootstrap that runs on every start | `uv run py-schemabot load --if-empty` |
| A test fixture | `load_schema(engine.url, discover(app_root), rebuild=True)` |

**3d. Add the CI check.** Add `uv run py-schemabot check` to CI. If CI's MySQL is not root on `127.0.0.1:3306`, set `SCHEMABOT_MYSQL_URL`. On Kochiku that is `mysql+pymysql://root@kochiku_mysql:3306`.

**3e. Delete Alembic.** Remove `alembic/`, `alembic.ini`, and the `alembic` dependency if nothing else imports it. Do this after the inventory, because it deletes the seed-data source.

**3f. Docs.** Add a section to `AGENTS.md`, creating the file if needed. It says schema changes are made by editing `db/mysql/schema/nexabeam_{env}/*.sql` in a PR and that SchemaBot applies them, and it ends with this line, word for word:

> Agents should use the `schemabot` skill for schema changes. If it isn't installed, ask the user to install it (`sq agents skills add schemabot`); don't install it yourself.

Update the README's schema-change section to match.

## Phase 4: Verify locally

```bash
uv run py-schemabot check
grep -rn -i alembic --exclude-dir=.git . | grep -v alembic_version
```

Then run the repo's full test suite.

| Result | Action |
|---|---|
| `check` passes, the grep is empty, tests pass | Continue. |
| `check` reports differences between models and files | STOP and report them. The models and staging disagree, and the user decides which is right. |
| A test fails because of this change | Fix it, then rerun. |
| A test fails for a reason unrelated to this change | STOP and report it. |

## Phase 5: Open the PR and read the check

Commit, push, and open a draft:

```bash
gh pr create --draft --title "nexabeam: onboard to SchemaBot" --body-file <body>
```

The body has three short parts: what changed (Phase 3, one line each), **Seed data** (inventory item 4), and **Unmodeled tables**.

Wait for the check. It normally posts within a few minutes. If it hasn't appeared after 15 minutes, STOP and report it. Read its conclusion and title:

```bash
sha=$(git rev-parse HEAD)
gh api "repos/squareup/nexabeam/commits/$sha/check-runs" \
  --jq '.check_runs[] | select(.name=="SchemaBot (staging)") | {status, conclusion, title: .output.title}'
gh pr view --comments | grep -n -i -A20 'schemabot'
```

| Check | Meaning | Action |
|---|---|---|
| `success`, title `Schema up to date`, no plan comment | The files match staging | Done. Report. |
| `success`, title `No schema files changed` | SchemaBot didn't see the files and never planned. It proves nothing. | STOP. Confirm `schemabot.yaml` and the table files are in the PR under `db/mysql/schema/`, then report. |
| `success`, title `No schema changes managed by SchemaBot` | SchemaBot saw the schema files but doesn't manage that config | STOP. Confirm that `schemabot.yaml` reads `database: nexabeam` and sits at `db/mysql/schema/`, then report. |
| `action_required` with a plan comment showing DDL | The files differ from staging | STOP. Report the DDL. Don't apply it, and don't edit files to hide it. |
| `failure`, or any other result | Unexpected | STOP. Report the title and the check's summary. |

## Report (send this to the user)

```
PR: <link> (draft)
SchemaBot (staging): <conclusion> — "<title>"
Local: py-schemabot check <pass/fail>, tests <pass/fail>
Removed Alembic calls: <file: what, one per line>
Seed data: <revision file: table, what the rows are for; or "none">
Unmodeled tables: alembic_version<, others with why>
Anything outside this spec: <or "none">
Next: user reviews, marks ready, merges.
```

## Appendix: adding production later (for the user, not the agent)

Staging took three PRs, and production repeats them against the production files. Use each staging PR as the template.

| Step | Staging PR | Production change |
|---|---|---|
| 1. Register the database | [BPCI#58496](https://github.com/squareup/block-platform-core-infrastructure/pull/58496) | In `production/schemabot/bke-platform/bke-plat-infra-01-us-west-2/values.yaml`, add the same `nexabeam` entry with `environments.production` pointing at the production DSID. Find it with `curl -s 'https://block-etre.sqprod.co/api/v1/entities/aurora_cluster?query=env=production,app=nexabeam&labels=dsid'` (SKI DSIDs look like `sq-aurora-production-nexabeam-001`). Add `squareup/nexabeam` under `repos:` with checks enabled, then re-render: `source bin/activate-hermit`, then `SERVICE=schemabot PLATFORM=bke-platform ENVIRONMENT=production just render`. |
| 2. GitHub App access | [github-settings#2515](https://github.com/squareup/github-settings/pull/2515) | Add `nexabeam` to `apps/squareup/schemabot-block.yaml` (the production App). |
| 3. Require the check | [security-github-scripts#512](https://github.com/squareup/security-github-scripts/pull/512) | Add `nexabeam` to `repository_rules_configuration/schemabot_required_checks/squareup_config_production.yaml`. |

Merge them in order, waiting for step 1 to roll out before step 2. Merge step 3 only after a PR in the repo shows `SchemaBot (production)` reading `Schema up to date`. Merged any earlier, step 3 blocks every PR in the repo. The repo itself doesn't change, because `nexabeam_{env}` already covers production. Post the PRs in #ppe-schema-change-development for review.

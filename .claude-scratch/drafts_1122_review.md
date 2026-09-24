---
### cookie-builder-35

🤖 **Why the staging plan is safe to apply**

The staging plan is one statement, planned from `aee8c5a`, and production is up to date. The commits after it, up to `df687a0`, change no schema files, and the SchemaBot checks on `df687a0` report the same plans.

```sql
ALTER TABLE `parameters` MODIFY COLUMN `created_at` varchar(50) COLLATE utf8mb4_general_ci NULL DEFAULT '2023-01-26 18:10:44';
```

- **Only the default changes.** Existing rows keep their values, and the column's type and nullability stay the same. The only effect is which fixed string a new staging row gets when an insert leaves `created_at` out.
- **Neither default is a real time.** The model used to compute the default with `datetime.now()` when the module was imported, so each environment kept the time its table was created: `'2022-12-14 22:02:55'` in staging and `'2023-01-26 18:10:44'` in production. The model now declares production's value, so the two stay aligned.
- **Production already runs this definition.** Its plan is empty, so merging changes nothing there.
- **It is quick.** `parameters` is about 33 KB.

**In flight:** nothing. No apply has run for `cookiebuilder`.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### capital-reports-1471

🤖 **Why the staging plan is safe to apply**

The declared files match production table for table, so production is up to date. Staging has 8 objects production doesn't: 4 extra indexes and 4 leftover copy tables. The staging plan, planned from `9d9ce9a`, removes them and nothing else. It adds or changes no column, and no data in a live table changes. The commit after it, `fe4cfa1`, changes no schema files, and the SchemaBot checks on it report the same plans.

| Statement | Where the object came from |
|---|---|
| `plan_snapshots` drop index `index_plan_snapshots_on_cra_eligible_plan_token` (cra_eligible, plan_token) | Added by hand: no Shift record and no commit. Shift added an index on the same columns named `…_cra_eligible_and_plan_token` (2019), and #1192 dropped it in both environments on 2024-10-17. This copy has a different name, so that drop left it behind in staging. |
| `report_instances` drop indexes `…_on_status`, `…_on_status_and_report_config_id`, `…_on_status_and_report_config_id_2` | Added by hand: no Shift record and no commit. |
| drop `ptosc_report_config_to_recipients_1655932634`, `…_1655998780` | Left over from staging copies on 2022-06-22 and 06-23 that failed. They were Shift requests making `splitter_class` NOT NULL (17742, 17754, 17759); the change later completed in staging (17816). |
| drop `ptosc_delivery_receipts_1658960239`, `…_1659019234` | Left over from staging copies on 2022-07-27 and 07-28 that failed. They were Shift requests making `filename` NOT NULL (18787, 18793 to 18795); the change later completed in staging (18797). |

- **The application already runs without these indexes.** Production has none of the four. The three `report_instances` indexes all start with `status`, and each is a left prefix of the next. `index_report_instances_on_report_config_id_and_status_and_times`, which both environments keep, covers the same columns. The `plan_snapshots` index is the one #1192 removed on purpose.
- **The copy tables were never live.** A `ptosc_` table is the copy Shift builds during a schema change, and it replaces the live table only at cutover. A leftover one means cutover never happened, and both live tables exist. The leftovers hold 2022 snapshots (18 and 17 rows against 114 live; 2,167 and 2,167 against 5,993 live). The staging schema has no triggers, and nothing in `app/`, `lib/` or `config/` refers to a `ptosc_` table.
- **We back up first.** The plan flags the `DROP TABLE`s as unsafe, so we back up the four tables before the staging apply.
- **It is quick.** Both tables are small in staging (`plan_snapshots` about 130 MB, `report_instances` about 8 MB), and dropping an index or a table copies nothing.

**In flight**

- **Shift:** three old requests are still open and never ran: 7427 and 18020 (pending since 2020) and 17756 (staging, retryable failure, 2022). None touches an object this plan removes.
- **#1463** adds `index_plan_snapshots_on_applicant_token_and_as_of` as a Rails change script, which overlaps nothing dropped here. Whichever PR merges second picks up the other's change.
- No apply has run from this PR.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### go-square-106525

🤖 **Why the sandbox plan is safe to apply**

The declared files were pulled from production (`customermappings_production` on cluster 001) and match it exactly, so production and staging have nothing to change. The sandbox plan, planned from `d8f93b7`, is one statement. The commits after it, up to `7989654`, change no schema files, and the SchemaBot checks on `7989654` report the same plans.

```sql
ALTER TABLE `feed_consumer_cursors`
    MODIFY COLUMN `feed_config_key` varchar(191) COLLATE utf8mb4_general_ci NOT NULL,
    MODIFY COLUMN `cursor_token` varchar(255) COLLATE utf8mb4_general_ci NOT NULL,
    DEFAULT COLLATE = utf8mb4_general_ci;
```

**Where the drift came from:** the versioned file says only `DEFAULT CHARSET=utf8mb4`, so each server's default collation decided it. Shift 17426 (2022-06-06) created the table in staging and production on the old MySQL hosts, whose default was `utf8mb4_general_ci`. Shift 39263 (2025-07-09) created it in sandbox on Aurora cluster 002, whose MySQL 8 default is `utf8mb4_0900_ai_ci`. Nothing has changed the table since.

- **Production and staging already run this collation** with the same code.
- **It is quick.** The table holds feed consumer cursors, about 16 KB, so the statement runs as native DDL and blocks writes to the table only for the moment it takes.
- **It cannot merge two keys silently.** `feed_config_key` is part of the primary key, and the two collations compare a few strings differently (trailing spaces, some accented letters). If two existing keys became equal under the new collation, the statement would fail with a duplicate key error and change nothing. We run this read-only check on sandbox (cluster 002) before the apply. It should return no rows:

```sql
SELECT feed_config_key COLLATE utf8mb4_general_ci AS k, shard, shard_count, COUNT(*)
FROM feed_consumer_cursors
GROUP BY k, shard, shard_count
HAVING COUNT(*) > 1;
```

**In flight:** no open PR touches customermappings' schema, and every Shift request for the app has finished.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-520332

🤖 **Why the sandbox plan is safe to apply**

The declared files were pulled from production (`buyer_production` on cluster 001) and match it exactly, so production and staging have nothing to change. The sandbox plan for `c6e1544` is one statement:

```sql
DROP TABLE `schema_version`;
```

**Where the table came from:** version bookkeeping from the service's old dbmigrate, in Flyway's old column layout (`version_rank`). Shift 28611 (2023-10-02) carried a final insert into `schema_version`. It failed in production and staging with "table doesn't exist" and in sandbox with "Field 'version_rank' doesn't have a default value", which shows the table existed only in sandbox. The follow-up requests 28612, 28619 and 28620 dropped the insert.

- **Nothing reads it.** Production and staging run the same code with no `schema_version` table, and the jOOQ config has always excluded `SCHEMA_VERSION` from the generated model.
- **Nothing will write it.** With `migrations_format: DECLARATIVE`, the migrator only converges local and test databases and never touches sandbox.
- **We back up first.** Sandbox lives on a production cluster (008), so its row count and last write haven't been read yet. We back the table up before the sandbox apply.

**In flight:** no other open PR touches buyer's schema. Shift request 8221 (2021) still shows a pending staging target for `emails_backfill`, a table that no longer exists anywhere, so it can't run. Shift 28620 (the `phones` change) failed in production as stale in 2023, but production's `phones` already has the final shape, so the plans have nothing left from it.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### ods-backups-133

🤖 **Why the staging and production plans are safe to apply**

The declared files were pulled from production and verified against it: `backups` and `RDSSnapshotBackup` match production exactly, and staging has the same two tables with the same definitions. The only difference in either environment is a dead pt-online-schema-change copy table, which the files leave out. So each plan for `e422262` is the same single statement, applied in staging first:

```sql
DROP TABLE `ptosc_backups_1606847646`;
```

**Where the table came from:** a pt-osc copy of `backups` left behind by Shift 7697, created 2020-12-01T18:34:06Z (the table's epoch suffix). That request added `runtime`, `aws_account`, `s3_bucket` and `s3_key`.

- **It is a copy, not the live table.** Its columns are the pre-2020 `backups` shape (`metacluster varchar(50)`, `NOT NULL` tags), which the app no longer matches.
- **Nothing reads or writes it.** The stores in `data/store.go` and `data/rds_store.go` only touch `backups` and `RDSSnapshotBackup`.
- **We back up first.** We back up the table in each environment before its drop.
- **It is quick.** A single `DROP TABLE` copies nothing.

**In flight:** no SchemaBot apply is open, and Shift's last request for this app was in 2023.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-520017

🤖 **Why the staging and sandbox plans are safe to apply**

The files match production byte for byte (`giftcard` on cluster 001, `giftcard_pans` on cluster 003), so both production plans are empty and `giftcard_pans` has nothing to apply anywhere. Every statement below, planned from `2c073d2` (the head commit), moves staging or sandbox onto the schema production already runs, with the same code.

| Env | Statement | Why it's safe |
|---|---|---|
| staging | `ALTER TABLE events DROP INDEX merchant_token` | Added by hand on staging (no versioned file, no Shift request). Production runs every `events` query without it, on far more rows, including the nine queries that filter on `EVENTS.MERCHANT_TOKEN`. |
| staging, sandbox | `ALTER TABLE load_fee_events ADD COLUMN fee_amount_cents` | Nullable with a default, and no code has read or written it since #371051. Production has it, re-added by hand after Shift 36075 dropped it. |
| staging | `DROP TABLE fundraising_contributions` | Shift 14272 (2021-12) created it in staging only. No code references it. It has 49 rows, which we back up before the apply. |
| staging | `DROP TABLE ptosc_egift_order_details_1710879109` | An empty pt-osc copy left by the failed Shift 31470 run (its rerun, 31507, completed). |
| sandbox | `ALTER TABLE egift_themes ADD COLUMN rank, ADD INDEX egift_themes_rank` | Nullable with a default, and nothing reads or writes it. Production has both. Sandbox lost them with no Shift record, a hand change. |
| sandbox | make `events_gift_card_token_type_idempotence` unique | Production already enforces this key. If sandbox had duplicate rows, the statement would fail and change nothing, but we check first (below). |

- **No data is lost.** The only table with rows to drop is backed up first, and the column and index adds keep every row.
- **Duration:** staging `events` is 10.5 GB and `load_fee_events` 736 MB; the index drop and nullable column adds are online. The sandbox unique index is the only full copy, on about 2.7 GB of `events`.
- **Open check before the sandbox apply:** this read-only query should return no rows.

```sql
SELECT gift_card_token, type, idempotence_token, COUNT(*)
FROM events
GROUP BY gift_card_token, type, idempotence_token
HAVING COUNT(*) > 1;
```

**In flight:** no other open PR touches the giftcard schema. Shift request 45031 (`encrypted_pan_segment_reservations`) still shows pending on the `giftcard_pans` targets, but the table already exists on all of them.

**Afterwards:** `fee_amount_cents` and `egift_themes.rank` are unused in production too. Once this merges, a normal PR that removes them from the files drops them everywhere.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-515541

🤖 **Why the staging and production plans are safe to apply**

passes has two shards that share one schema root. The files were pulled from shard 0 (`passes_0_production`), and shard 0 plans no changes in either environment. Shard 1 (`passes_1_staging`, `passes_1_production`) is identical except that it never got `feed_cursors`, so each plan for `d052a54` (the head commit) is one statement on shard 1 only:

```sql
CREATE TABLE `feed_cursors` (
    `id` bigint NOT NULL AUTO_INCREMENT,
    `consumer` varchar(255) COLLATE utf8_bin NOT NULL,
    `token` varchar(255) COLLATE utf8_bin DEFAULT NULL,
    `last_fetched_at` timestamp NULL DEFAULT NULL,
    `shard` int NOT NULL DEFAULT '0',
    `shard_count` int NOT NULL DEFAULT '1',
    `enabled` tinyint(1) NOT NULL DEFAULT '1',
    PRIMARY KEY(`id`)
) ENGINE InnoDB,
  CHARSET utf8,
  COLLATE utf8_bin;
```

- **It only adds an empty table.** No existing table, column or row changes on either shard.
- **Nothing uses it.** `jooq-model/jooq_config.xml` excludes `feed_cursors` from code generation, and nothing under `passes/` references it, so the app behaves the same with or without it.
- **It is the shape shard 0 already runs.** The definition is `v014__feed_cursors.sql`, as shard 0 has it.
- **The alternative is the unsafe one.** Both shards share these files, so they can't match both as they are. Leaving `feed_cursors` out would plan a `DROP TABLE` on shard 0 instead.
- **It is quick.** Creating an empty table copies nothing.

The plan's linter flags `last_fetched_at` as a `TIMESTAMP` (2038 overflow). The column is copied unchanged from shard 0, and this PR does not change its type.

**In flight:** no other open PR touches the passes schema, and every Shift request for the app has finished.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-515606

🤖 **Why the staging and sandbox plans are safe to apply**

The files were pulled from production (`balance_production_100` for the unsharded database, `balance_0_production` for the shards), and production plans no changes on any of its nine targets. Every statement below, planned from `3477bfb` (the head commit), moves staging or sandbox onto the schema production already runs, with the same code.

| Env | Statement | Why it's safe |
|---|---|---|
| staging (`balance-005`) | `DROP TABLE ptosc_punch_card_program_1683584450` | A pt-osc copy of `punch_card_program` left by a 2023-05-08 online schema change. No code references it, and production has no such table. We back it up before the apply. |
| staging (`balance-005`) | `feed_cursors.last_fetched_at` → nullable | Only relaxes `NOT NULL` to match production, with the same default, so every row stays valid. The table is about 377 KB and runs as native DDL. |
| staging (4 shards, `balance-006` to `-009`) | `payg_processed_bill_server_tokens.created_at` → nullable | Same as above: matches production and keeps every row valid. |
| sandbox (`balance-011`) | `loyalty_account`, `loyalty_account_mapping`: drop column comments | The columns keep their types and data. Only comments production's copies don't have go away. |
| sandbox (all 5 targets) | `schema_version` to production's definition | Flyway's history table, which SchemaBot doesn't use. It narrows `installed_by` to `varchar(30) NOT NULL`, so we check it first (below). |

- **No data is lost.** The one dropped table is a backed-up copy, the nullable changes only relax constraints, and the comment changes touch metadata only.
- **Open check before the sandbox apply:** on each sandbox target, this read-only query should return no rows. If it does, we widen `installed_by` in the files instead of applying.

```sql
SELECT installed_by FROM schema_version
WHERE installed_by IS NULL OR CHAR_LENGTH(installed_by) > 30;
```

**In flight:** no other open PR touches the balance schema, and every Shift request for the app has finished.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### tm-attribution-1688

🤖 **Why the sandbox plan is safe to apply**

The table files are pulled from production. Production (33 targets) and staging (5 targets) plan no changes, and so do the 4 sandbox shards. The sandbox main database (tm-attribution-002), planned from `76c6887` (the head commit), has two statements on Rails' bookkeeping tables:

```sql
ALTER TABLE `ar_internal_metadata`
    MODIFY COLUMN `key` varchar(255) COLLATE utf8mb4_general_ci NOT NULL,
    MODIFY COLUMN `value` varchar(255) COLLATE utf8mb4_general_ci NULL DEFAULT NULL,
    DEFAULT COLLATE = utf8mb4_general_ci;
```
```sql
ALTER TABLE `schema_migrations` MODIFY COLUMN `version` varchar(255) CHARACTER SET utf8 COLLATE utf8_unicode_ci NOT NULL;
```

**Where the drift came from:** sandbox was created with `utf8mb4_unicode_ci` on these two tables, where production uses the collations above.

- **Only character sets and collations change.** No column is added, dropped or retyped. `schema_migrations.version` moves from utf8mb4 to utf8mb3, which holds every value in it (timestamp digits).
- **No keys can collide.** SchemaBot flags both as unsafe only because each changes the collation of a `varchar` primary key. The values are ASCII (Rails setting keys like `environment`, and timestamp versions), and ASCII compares the same under every one of these collations.
- **Production already runs this.** The app reads and writes these tables the same way in every environment.
- **It is quick.** Both tables are about 16 KB and run as native DDL.

**In flight:** Shift requests 41297, 41339 and 46819 through 46843 still show pending, but the `merchant_token` change they carry landed everywhere through 46864. #1660 adds `db/migrate_sharded` scripts that haven't run yet and touches `bills` and `attribution_feed_entries`, not these tables. If it runs on Shift first, this branch re-pulls those two tables and re-plans before leaving draft.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### go-square-104641

🤖 **Why the staging and sandbox plans are safe to apply**

The table files were pulled from production (`payapi_production`, 8 tables), and production plans no changes. The staging and sandbox plans, planned from `9327e26` (the head commit), bring each environment to production's table set. No statement touches a table the service uses.

| Env | Statement | Where it came from |
|---|---|---|
| staging | `CREATE TABLE pre_auth_card_data` | Production and sandbox have it. Staging never got it. |
| staging | `DROP TABLE bank_instrument_data` | Exists only in staging. |
| staging | `DROP TABLE ptosc_charges_1566405398` | A pt-osc copy of `charges` left behind on 2019-08-21 (the epoch in its name). Exists only in staging. |
| sandbox | `DROP TABLE hosted_checkouts` | Exists only in sandbox. |
| sandbox | `DROP TABLE checkout_confirmation_emails` | Exists only in sandbox. |
| sandbox | `DROP TABLE schema_version` | Flyway's history table, which SchemaBot doesn't use. Exists only in sandbox. |

- **Nothing references any of them.** None of the six table names appears anywhere in go-square, and none has a versioned file. The service runs in production on exactly the 8 tables these files declare.
- **The create is harmless.** `pre_auth_card_data` arrives empty in staging, matching production.
- **We back up before each drop.** Every table these plans drop is backed up from its environment before the apply, so nothing is lost even if one turns out to matter.
- **It is quick.** A `CREATE TABLE` and `DROP TABLE` copy nothing.

**In flight:** no other open PR touches the payapi schema.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-519635

🤖 **Why the sandbox plan is safe to apply**

The files were pulled from production (`multipass_production`), and production and staging plan no changes. Sandbox, planned from `a9c6316` (the head commit), differs in one column of Flyway's history table, which SchemaBot doesn't use:

```sql
ALTER TABLE `schema_version` MODIFY COLUMN `installed_by` varchar(30) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL;
```

| | `installed_by` |
|---|---|
| production, staging | `varchar(30) NOT NULL` |
| sandbox today | `varchar(100) NOT NULL` |

- **Only one column of a bookkeeping table changes.** `schema_version` records which versioned files Flyway ran. With this PR, the migrator no longer runs them outside local and test databases, so nothing writes to it in sandbox, and no app code reads it.
- **Production and staging already run this width**, with the same code.
- **It cannot truncate silently.** The statement narrows the column, so a value longer than 30 characters would make it fail with "Data too long" and change nothing. We check first anyway. This read-only query on sandbox should return no rows:

```sql
SELECT version, installed_by FROM schema_version WHERE CHAR_LENGTH(installed_by) > 30;
```

- **It is quick.** The table holds one row per versioned file.

This comment changes nothing on the PR, so the existing approval stands.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-519995

🤖 **Why the staging plan is safe to apply**

The files were pulled from production, where both targets (`sq-aurora-production-cuscal-001` and `-002`) run the same schema, so production plans no changes. Both staging targets, planned from `c91b916` (the head commit), differ only in Flyway's history table:

```sql
ALTER TABLE `schema_version`
    MODIFY COLUMN `installed_by` varchar(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL,
    ADD PRIMARY KEY(`version`);
```

| | `installed_by` | primary key |
|---|---|---|
| production | `varchar(100) NOT NULL` | `version` |
| staging today (`cuscal_staging1`, `cuscal_staging2`) | `varchar(30) NOT NULL` | none |

- **It only widens and adds a key.** Widening `installed_by` keeps every value, and `exchanged_keys`, the table the service uses, doesn't change.
- **Production already runs this definition**, with the same code.
- **The key cannot drop rows.** `version` is already `NOT NULL`. If two rows shared a version, the statement would fail with a duplicate key error and change nothing. We check first anyway. On each staging target, this read-only query should return no rows:

```sql
SELECT version, COUNT(*) FROM schema_version GROUP BY version HAVING COUNT(*) > 1;
```

- **It is quick.** The table holds one row per versioned file (ten of them), so rebuilding it for the primary key takes moments.

**In flight:** no other open PR touches the cuscal schema.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### registry-7023

🤖 **Why the staging and production plans are safe to apply**

Every table file except one matches production's live definition. The plans were made from `c57d650`. The commits after it, up to `d45a581`, change no schema files, and the SchemaBot checks on `d45a581` report the same plans.

| Env | Statement | Why it's safe |
|---|---|---|
| staging, production | `DROP TABLE ptosc_app_dependency_grants_1570808427` | A pt-osc copy of `app_dependency_grants` left behind on 2019-10-11 (the epoch in its name). The app reads and writes only `app_dependency_grants`, and no code references the copy. The operator backs up its rows in each environment before the apply. |
| staging | `ALTER TABLE app_egress ADD INDEX index_app_egress_on_app_destination_state` | `20260402161734_remove_app_slug_and_add_egress_indexes.rb` added three indexes. Production has all three, and staging has two of them. Adding the third is online and only speeds up reads production already serves with it. |
| staging | `ALTER TABLE cost_centers MODIFY COLUMN workday_code ... AFTER updated_at` | Only moves the column. Its type, default, data and unique index stay the same. `20240820231447` added `workday_code` before `workday_name`, which is production's order. Staging has them swapped. ActiveRecord addresses columns by name, so the order doesn't change app behavior. |

- **Production changes only by the drop.** Its one statement removes a copy table, after a backup.
- **No data is lost.** The only dropped table is backed up first. The index add and column move keep every row.
- **Staging goes first.** Production applies only after staging's check is green on the same commit.

**In flight:** no other open PR changes registry's schema. Master's newer changes (`archived_membership_suppressions`, the two new indexes, `app_dependency_requests.mode`, and the dropped `applications` columns) are already in the table files as production runs them, so they add nothing to either plan.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### bank-recon-570

🤖 **Re-planned at `5e8452b`: the investigation above still holds**

The staging plan is the same 19 `ALTER TABLE` and 2 `CREATE TABLE` statements the investigation covers, and production is still up to date. The one commit after it, `d094273`, bumps `sq-database_tasks` in the Gemfile and changes no schema files.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### cash-nacho-chip-factory-2359

🤖 **Re-planned at `192d7af`: the investigation above still holds**

The staging plan is the same 4 `ALTER TABLE` statements the investigation covers (`ach_entry`, `ach_entry_metadata`, `ach_state_names`, `schema_version`), and production is still up to date. The commit after it, `daddd55`, merges `main` and changes no schema files.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### gondola-1634

🤖 **Re-planned at `1a6b5fa`: the investigation above still holds**

The staging plan is the same `ALTER TABLE events` and `DROP TABLE events_original` the investigation covers, and production is still up to date. The commit after it, `3266ae6`, changes only `go.mod` and no schema files.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-508675

🤖 **Re-planned at `86204a9`: the investigation above still holds**

Production still drops only `ptosc_chits_1578339384`, and staging is the same 2 `ALTER TABLE` and 5 `DROP TABLE` statements the investigation covers. `86204a9` renames the schema directory to `kds_{env}` and changes no table definitions.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### java-516540

🤖 **Re-planned at `78e6e45`: the investigation above still holds**

The sandbox plan is the same 2 `ALTER TABLE` statements on both targets (`dispute_events` and `schema_version`) that the investigation covers, and production and staging are still up to date. The commit after it, `b99c740`, regenerates jOOQ classes and changes no schema files. The investigation's check on sandbox `schema_version` still runs before that apply.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._

---
### keywhiz-567

🤖 **Re-planned at `fc4c35c`: the investigation above still holds**

The staging plan still drops only the `expiry` index on `secrets`, and production is still up to date. The commits after it, up to `2d58ccc`, change no schema files.

_Comment by Claude Code (Claude Opus 5.5) on behalf of @aparajon._


# Audit: tm-attribution sharded SchemaBot onboarding (2026-11-03)

An independent, read-only audit (Claude Sonnet subagent) of
[the spec](tm-attribution-sharded-onboarding-spec.md), the gem PR
squareup/ruby-sq-database_tasks#62, and the BPCI PRs #52733 and #52734.
Nothing was edited, pushed, posted or applied.

**Verdict:** the BPCI registration, the per-environment layout and the gem design hold up. The open items all sit in the app PR, which isn't written yet.

## Blocking

**B1. Sequencing against squareup/tm-attribution#1660.**
- **What's there:** #1660 is open and blocked on review. It adds two `db/migrate_sharded` scripts and edits the shard dumps. The app's `config/initializers/migration_checker.rb` runs `check_all_pending!` in deployed environments.
- **Risk:** if the baseline table files are cut on the wrong side of #1660, one of two things breaks:
  - the first plan wants to drop #1660's columns;
  - the version stamps in the dumps disagree with `db/migrate_sharded`.
- **Fix:** either
  - wait until #1660 has merged and its Shift requests are COMPLETE in staging, sandbox and production, or
  - re-express #1660 as table-file edits inside the app PR.

  Re-run the production plan against live right before taking the PR out of draft, and state the chosen order in the drift comment.

## Should fix

**S1. Guard `c.databases` in `config/application.rb`.**
- **Why:** the gem is in the `:development` group only, so referencing it unconditionally raises NameError at boot in deployed environments.
- **Fix:** wrap the config in `if defined?(Sq::DatabaseTasks)`, and add the gem to the `test` group as well.

**S2. GitHub App repo access.**
- **What's missing:** tm-attribution isn't listed in `apps/squareup/schemabot-block.yaml` or `schemabot-block-staging.yaml` in `squareup/github-settings`, so webhooks won't arrive.
- **Fix:** open github-settings PRs for both files, then confirm deliveries under Recent Deliveries after they merge.

**S3. Shift and agent-doc leftovers.**
- **What's left:** `config/osc.yaml`, `ai-rules/repo-instructions.md`, `docs/runbooks/create_shift_requests.md`, and the Shift JS snippet in `script/generate_db_config.rb`.
- **Fix:** remove or update them. Point the AI rules at table-file edits, and keep `db/migrate*`.

**S4. GitHub API fan-out.**
- **Estimate:** `pkg/github/schema.go` makes one GET per file per namespace, with no dedupe across symlinks. That comes to roughly 946 GETs per production plan.
- **Symlink cap:** 33 symlinks, under `maxSchemaSymlinkReads` (64).
- **Fix:** measure plan latency and rate-limit headroom on the staging PR first, and check the large-fleet UX section of the multi-target design doc.

**S5. Table files must be live-canonical.**
- **Why:** the Rails dumps use `utf8mb4_unicode_ci`/`utf8mb4_bin` collations and `ROW_FORMAT=DYNAMIC`, and they include `ar_internal_metadata` and `schema_migrations`.
- **Fix:**
  - Generate the table files from live `SHOW CREATE TABLE` (`sq schemabot onboard`/`pull`), not from the dumps. Run `pull` against a server that has block/schemabot#1870 (the release being deployed 2026-11-03). Older servers print only the first cluster's namespaces and report every shard cluster as drifted.
  - Decide explicitly whether the Rails bookkeeping tables belong in the table directories, following earlier precedent.
  - If they're excluded, confirm the gem's dump generation still creates them locally.

**S6. Prove the baseline per member.**
- **Fix:**
  - Run plans for all 44 members (staging 1+4, sandbox 1+4, production 1+32).
  - Require every shard to have the same schema, since one `tables/tm-attribution_shard` serves them all.
  - Production must be empty, apart from documented exceptions in the drift comment.

**S7. Bookkeeping the spec leaves out.**
- **Fix:** add these steps:
  - required-status-check updates (read twice);
  - fleet record updates;
  - merge order for the production BPCI (#52734);
  - verification of the staging deploy first.

## Nits
- The `_common_sharded_database` anchor in `config/tm-attribution-development.yaml` is unused, and `db/migrate_sharded_only` doesn't exist.
- The registration key `tm-attribution` doesn't match the fleet row's `tm_attribution`. Keep a note so lookups don't fail.

## Verified correct
- **BPCI #52733/#52734:**
  - `allowed_dirs`, the repo entry and `environment_order` are correct.
  - The mapping from target to dsid matches `DATABASE_CLUSTER_MAPPING` in `script/generate_db_config.rb`, checked programmatically (production 33 pairs, sandbox 5).
- **Layout:** per-environment roots with `../tables/...` symlinks are valid under `docs/namespaces.md` and `pkg/schema/environment_root.go`.
- **Namespace coverage:** `requireNamespaceCoverage` fails closed in both directions. `targets:` gives each member its own plan, and under MG-12 a check passes only when no member has work.
- **Gem design:**
  - per-database dump, scratch database and `GET_LOCK`;
  - version stamping through `MigrationContext`;
  - the `-- Checksum:` line matches TaskEnhancer in sq-common 19.1.0 and 20.0.0.

## Not verified by the auditor
- **End-to-end MySQL run of the gem:** not done. The auditor couldn't run the gem specs because bundler 4.0.16 isn't available to it; the parent session ran them (151 pass, rubocop clean, Kochiku green).
- **Etre names / SKI version:** not checked.
- **Live bookkeeping tables:** not checked.
- **Identical schema across all 44 members:** not checked.
- **The rate-limit estimate in S4:** not measured.

# Morning prep — C5 overnight 11-20 → 11-21

## Needs Armand
- **ecom_ds (ecom-ds-service#70):** two things block it.
  - SchemaBot (staging) fails with "2 etre aurora_cluster entities matched dsid=sq-aurora-staging-ecom-ds-001,is_writer=true". Both rows say writer: `ecom-ds-staging-aurora-usw2-001` (last updated 10-02) and `ecom-ds-staging-aurora-usw2-001-green` (11-14). This looks like a blue/green leftover in Etre; it needs the Etre row fixed or the target narrowed.
  - The production check, last planned 10-09, shows 3 creates. It needs a fresh plan before anyone can call it clean.
  - Kochiku `build_container` fails deterministically: the Debian 11 base image's security mirror returns 404 for `jq 1.6-2.1+deb11u3`, even with an in-layer `apt-get update`. Main would fail the same way, since its last build was 08-05. Fixing it needs a newer `block-python` base image or an archive.debian.org source, which is the owner's change and outside this onboarding.
- **banking_balances (java#500594):** the owner closed it because the service is being decommissioned. Your call: exclude it from the C5 goal?
- **nacho_chip_factory#2359:** changes requested, so it needs you.
- **hw_trim (hw-trim#425):** the onboarding is fine, but it is waiting on the owner's two-part change.
  - #430 (merged 11-11) added `dut_products`, `dut_types` and two `audit_logs` columns as an Alembic revision only. Its models ship in #431, open, by the owner.
  - Our schema-verify step fails until those models exist (`--unmapped` covers tables but not columns).
  - Production plan: 2 creates and 3 alters, because #430 has not run in production yet. Staging is up to date.
  - Next step: once #431 merges, merge main into #425, then re-check production. Don't copy their models into our PR.

- **capital_consumer (capital-consumer#4009): the service is decommissioned.** The README warning added in #4015 (10-27) says REPLICAS has been 0 in staging and production since 07-06; it is started only for regulatory data pulls. The fleet row is still `started` with DRI Jash. The DB is a candidate for `excluded`, which is your call because it changes the goal's scope. Its CI failure (`schemabot:structure:verify` boot hits a LoadError for `cap/rpc/clients/connected_users_client`, the same on retry) looks like a stale Kochiku bundle cache for the new lock hash. Not worth chasing if the DB gets excluded.
- **plato_app (plato#683):** the frontend test `MenteeOnboarding.test.tsx:205` fails the same way on retry. The PR touches no frontend files and is 0 commits behind main, and main last built on 11-02. It looks like a main-side or time-dependent test break, not ours.

- **hub_ski staging plan grew from 39 to 51 alters, plus 3 drops, after the master merge.**
  - The 12 new alters are collation converts. Staging created master's new performance-cycle tables with `utf8mb4_general_ci`, while production (the files) uses `utf8mb4_unicode_ci`. That is the same class as the existing 39.
  - The 3 drops are staging-only tables: `ai_assistants`, `slack_channels`, `slack_summaries`. Back them up before any staging apply.
  - Production: "Schema up to date". Fleet: `risky` at e5a8e580.

- **squaremason and secengops_lab:** both have Kiran as DRI, so I left them alone. Kiran raised BPCI #58105 for squaremason on 11-19.
- **ospo (ospo#1141):** the production plan creates `ospo_tickets`. That is deliberate and explained in the PR's 10-08 drift comment: goose never ran `create_ospo_tickets` in production, and the app reads the table.

## Plans on the workable PRs (current heads)
Staging needs applies on: bank-recon#570 (2 creates, 19 alters), am-hub#1029 (1 create, 6 alters, 1 drop), badactors#3868 (5 alters, 7 drops), datainfra-snowfort#2389 (1 alter), go#7844 (51 alters, 3 drops), hyperloop#883 (4 creates, 20 alters, 4 drops), ospo#1141 (11 creates, 1 drop), risk-ato#112 (5 creates, 2 alters, 1 drop), sqr-3p-tst-prtnr#114 (1 drop), solidshop#9929 (75 alters, 5 drops), cash-nacho-chip-factory#2359 (4 alters), capital-reports#1471 (2 alters, 4 drops), cookie-builder#35 (1 alter), plato#683 (1 alter), capital-consumer#4009 (2 alters, 1 drop), java#506692 dgft (1 alter).
Production is not clean on: ospo#1141 (1 create, deliberate) and hw-trim#425 (2 creates, 3 alters, waiting on the owner's #430 and #431). Sandbox only: java#520332 buyer (1 drop), go-square#106525 customermappings (1 alter).
Clean everywhere: florin java#520627, sfs-file-infra java#520628, secure-drives#48, feed2kafka java#506693.
Every drop needs a backup first.

## Done overnight
- **keywhiz:** production BPCI merged (BPCI #58115). Draft app PR squareup/keywhiz#567, with schema files from the production pull; tests pass locally. Checks: production "Schema up to date"; staging has 1 apply pending, dropping `secrets.expiry`, which duplicates `expiry_idx`. Fleet: record-review shows `risky` at fd9be02.
- **dgft (java#506692):** dropped the Flyway-only `mysql_database_snapshot` rule (72a521a4). Kochiku is green.
- **hub_ski (go#7844):** merged master, resolving the conflict.
  - Declared 16 new tables and 5 changed tables from production; all of them come from master's own schema changes since 10-12.
  - Regenerated `db/structure.sql` with `rake schemabot:structure:dump`. It has the same table and column counts as master's copy.
  - Pushed e5a8e580. Local clone: `~/Development/square-go` (the existing `~/Development/go` is a GOPATH).
- **florin (java#520627) and sfs_file_infra (java#520628):** rebuilt as drafts. Fleet record-review shows `safe`.
- **Marked onboarded:** canon, payroll, risk_int_api, sandcastle, sandcastle_sandbox.
- **Fleet `registered_envs` backfill:** 39 guarded writes, each conditioned on the observed value, status and lock.
  - Five of them were on locked, onboarded rows: gso-scheduler, knox, scrip and srim went from staging to staging + production; prospie went from empty to staging + production.
  - Skipped: excluded and quarantined rows (16 + 1), Kiran-DRI rows, and the 9 rows where the fleet lists more environments than BPCI (decommissioned or excluded, plus risk_bureau, which lives on another control plane).
- **am-hub#1029:** the production check from 10-08 was stale. All 20 files match production, so I updated the branch from main; production now says up to date. Fleet: `risky` at the new head.
- **Rebuilt failed CI parts:** plato#683 (frontend test, and the PR touches no frontend files), capital-consumer#4009 (every spec chunk hit a LoadError for `cap/rpc/clients/connected_users_client`; the lockfile matches main apart from the DEPENDENCIES line, and main is green), and ecom-ds-service#70 (infra).

## Local clones and worktrees for cleanup once merged (don't delete before)
- `~/Development/square-go` (new clone for go#7844, plus Ruby 3.4.10 gems installed)
- `~/Development/java/.worktrees/{florin-onboard,sfs-file-infra-onboard,dgft-onboard}`
- `~/Development/keywhiz` (branch armand/schemabot-onboard, PR #567)

# Handoff: the multi-target onboardings

Snapshot taken 2026-11-16. Everything below was read live from GitHub and the fleet API at that time. Re-check any PR before acting on it.

## What this is

Eleven sharded MySQL databases in `squareup/java` are onboarding to SchemaBot as **multi-target** databases. A multi-target database has one schema root that SchemaBot plans and applies against several Aurora clusters (targets), each holding one or more shard schemas. Armand (`aparajon`) is the DRI on every fleet record.

| Phase | State |
|---|---|
| Register on the control planes (BPCI) | **Done.** [staging #53901](https://github.com/squareup/block-platform-core-infrastructure/pull/53901) and [production + sandbox #53902](https://github.com/squareup/block-platform-core-infrastructure/pull/53902) merged 2026-11-05. |
| Onboarding PR per database in `squareup/java` | **All 11 opened and marked ready for review.** None merged. |
| Fleet record `candidate → started → onboarded` | All 11 are `started`. None onboarded. |

The two earlier multi-target onboardings, consentsys ([java#514186](https://github.com/squareup/java/pull/514186)) and privacyvault ([java#511669](https://github.com/squareup/java/pull/511669)), are merged and `onboarded`. They are the reference layouts. Nine of the eleven use consentsys's `base/unsharded` + `base/sharded` split; passes and payattr have only `base/sharded`.

## Done means, per database

1. The owning team approves and **merges** the onboarding PR. You never merge it.
2. The `SchemaBot (<env>)` checks are required on `squareup/java`'s default branch. That is already true for the repo (org rulesets, security-github-scripts#492), so there is nothing to do here beyond verifying it before step 3.
3. The fleet record is moved to `onboarded` with `POST :mark-onboarded`. That call sets `onboarded_lock=true` and `tool=SchemaBot`.

Before merge, every SchemaBot check on the PR head must be green. A check that reads "apply pending" goes green only after the owners apply from the PR (see the rules: you never apply).

## Rules you must follow

These come from Armand and override defaults.

- **Never run an apply, never post an apply comment, and never use `--allow-unsafe`.** Don't put `--allow-unsafe` in a copy-paste block either. The owning team applies.
- **Never merge an onboarding PR.** Never enable auto-merge.
- **Never tag a real person with a bare `@handle`** on GitHub. Slack messages are drafts only, start with 🤖, and outreach is previewed in Armand's private channel `C0AM7N6JS4S` before it goes anywhere else.
- **PR replies** start with 🤖 and end with the plain footer `Addressed by [Claude Code](https://claude.com/claude-code)`. Post them without asking. Reply in the same step as the fix, and fix review feedback on the PR itself, never as a follow-up.
- **Don't edit a PR body a human has edited.**
- **Production plans stay clean.** No `ignore_tables` to hide drift. Leftover `ptosc_*` copy tables are cleaned up (dropped by the owners' apply), not ignored.
- **Write "schema change", never "migration"**, in anything you author.
- **Commits** carry no `Co-Authored-By: Claude` trailer. No `--no-verify`. Force-push only with `--force-with-lease`. Never a bare `git stash`; use a named stash with paths.
- **No `rm` of local files or worktrees.** Hand cleanup commands to Armand.
- **Disk floor is 30 GB.** Run `df -h ~` before anything that clones or builds.
- **Fleet writes** go to the production table only (`onboarding`, us-west-2, profile `schemabot-fleet-production--operators`). A raw `update-item` conditions on every attribute it overwrites plus `onboarded_lock = false`, followed by a consistent read. Never use the admin or staging tables. Never delete a fleet record. Prefer the API calls (`:record-review`, `:mark-onboarded`) over raw writes.
- **No subagents.**

## Per-database state

| PR | Database | Tier | Shards | SchemaBot checks on head | Fleet safety on record | Open review threads | Approvals |
|---|---|---|---|---|---|---|---|
| [515549](https://github.com/squareup/java/pull/515549) | pushv2 | 0 | main + 2 | all green | safe @ b10b22e | none | none |
| [515567](https://github.com/squareup/java/pull/515567) | identityverifier | 1 | main + 4 | all green | safe @ 3749170 | 1 BuilderBot, already answered | none |
| [515581](https://github.com/squareup/java/pull/515581) | emailregistry | 1 | main + 8 | all green | safe @ 078b0c9 | none | none |
| [515587](https://github.com/squareup/java/pull/515587) | deviceregistry | 0 | main + 8 | all green | safe @ e962b1d | none | none |
| [515546](https://github.com/squareup/java/pull/515546) | exemplar | 3 | main + 2 | staging: apply pending on both targets | **unknown** @ e78faf7 | **1 BuilderBot P2, unanswered** | none |
| [515551](https://github.com/squareup/java/pull/515551) | payattr | 1 | 4 | staging + production: apply pending | **unknown** @ 8ab6d6a | none | `zandt-square` approved |
| [515541](https://github.com/squareup/java/pull/515541) | passes | 2 | 2 | staging + production: apply pending on shard 1 | **unknown** @ e73761e | none | none |
| [515556](https://github.com/squareup/java/pull/515556) | idmatch | 1 | main + 4 | sandbox: apply pending; production waits on sandbox | **unknown** @ e41f5b0 | none | none |
| [515558](https://github.com/squareup/java/pull/515558) | legalentities | 1 | main + 4 | sandbox: apply pending; production waits on sandbox | **unknown** @ 1f8c73a | 1 BuilderBot, already answered | none |
| [515600](https://github.com/squareup/java/pull/515600) | cashdrawers | 1 | main + 4 | staging + sandbox: apply pending; production waits | **unknown** @ fae34a3 | 3 BuilderBot, all answered | none |
| [515606](https://github.com/squareup/java/pull/515606) | balance | 1 | main + 4 | staging + sandbox: apply pending on all 5 targets; production waits | dangerous @ 33bc744 | none | none |

passes and balance also fail the **Task List Completed** check. That check reads the checkboxes in the PR body. Find out which boxes are unchecked and whether ticking them is the owners' call before touching them, and don't edit a body a human has edited.

### Why each pending apply exists

Each PR has a 🤖 **Drift investigation** comment that explains every difference between the live schemas and the committed files. Read it before replying to anyone about that PR. In short:

| Database | What the pending apply does | Needs `--allow-unsafe` (owners) |
|---|---|---|
| exemplar | Staging shards only: `CREATE TABLE schema_version`, widen `outbox_deadletter` datetimes to `(6)`, align two tables' collation to production | yes (the `CREATE`'s `TIMESTAMP` and `varchar` PK) |
| payattr | Shards 1–3: `CREATE TABLE feed_cursors` and `sequences` (they exist only on shard 0) | unconfirmed: the linter flags a `TIMESTAMP` column; check the plan comment for an unsafe marker |
| passes | Shard 1: `CREATE TABLE feed_cursors` (exists only on shard 0) | unconfirmed: the linter flags a `TIMESTAMP` column; check the plan comment for an unsafe marker |
| idmatch | Sandbox shards: create `backfill_batches` / `backfill_runs`; relax `underwriting_requests.attempt_count` to nullable | yes |
| legalentities | Drop the 2019 `ptosc_documents_1571948999` copy table on every production and sandbox shard; relax one sandbox column | yes. **Back the table up from the reader before the production apply.** |
| cashdrawers | Staging: rename an index back to production's name (drop + add); sandbox: create `backfill_batches` / `backfill_runs` | yes |
| balance | Staging: drop `ptosc_punch_card_program_1683584450` (back it up first), relax two `TIMESTAMP` columns; sandbox: drop column comments, align `schema_version` | yes |

These applies are the owning teams' to run. Your job is to make sure they know what each one does and that nothing else stands between them and the merge.

## Next actions, in order

1. **Answer exemplar's open BuilderBot P2** ([thread](https://github.com/squareup/java/pull/515546#discussion_r4483643653): Spirit isn't packaged for the dev-container database bootstrap). Fix it on the PR or explain why it doesn't apply, then reply per the rules above.
2. **Re-post the fleet review** for every record whose safety reads `unknown`: exemplar, payattr, passes, idmatch, legalentities, cashdrawers. BuilderBot's onboarding review overwrote them. Read the latest SchemaBot plan comment on each PR to pick the value: exemplar, idmatch, legalentities and cashdrawers need `--allow-unsafe`, so they are `dangerous`. For passes and payattr, check whether the plan marks the `CREATE TABLE` unsafe (`dangerous`) or only lints it (`risky`). Post against the PR's current head SHA, and post again whenever the head moves:

   ```bash
   sq curl -s -X POST "https://schemabot-fleet.sqprod.co/api/v1/onboarding/databases:record-review" \
     -H 'Content-Type: application/json' \
     -d '{"schemabot_database":"<db>","engine":"mysql","pr_url":"<pr url>","analysis":{"commit_sha":"<full head sha>","safety":"dangerous"}}'
   ```

   Safety values: `safe` = no diff, `risky` = a diff that needs no dangerous flag, `dangerous` = needs `--allow-unsafe`, `unknown` = no usable plan evidence.
3. **Resolve the answered BuilderBot threads** on identityverifier, legalentities and cashdrawers, after checking that each reply really closed the finding against the current code.
4. **Look into Task List Completed** on passes and balance (see above).
5. **Owner outreach.** No fleet record has an `outreach_thread`, and only payattr has an approval. Draft one Slack message per owning team that links the PR, says what its pending apply does and whether it needs a backup first, and asks for review. Preview the drafts in `C0AM7N6JS4S` and give them to Armand; don't send them. Owner channels from the fleet records:

   | Database | Owner Slack channel |
   |---|---|
   | passes, balance | `neighborhoods-help` |
   | exemplar | `frameworks` |
   | pushv2 | `gtm-plat-comms-eng` |
   | payattr | `acquiring-help` |
   | idmatch, legalentities, identityverifier | `sq-identities-permissions` |
   | emailregistry | `communications-infra` |
   | deviceregistry, cashdrawers | `device-platform` |

   Record each reach-out in the fleet record (`outreach_thread`) the same day.
6. **Keep the PRs green.** Nothing is watching them right now. The old watcher script is gone. Bind each PR for Auto-fix in your own session, or write a new watcher, and re-check after every owner push or base-branch move. Re-post the fleet review whenever a head moves.
7. **After each merge:**
   - Run the stale versioned-file sweep from the onboard reference (step 12) a day later.
   - Confirm the checks are required on the default branch.
   - Backfill any missing earlier-milestone fields (`onboarding_pr`, `outreach_thread`).
   - Then call `:mark-onboarded` with the PR URL and `merged_at`.

   Don't hold the transition for a deploy.

## Parked, not started

pago, persimmon and esperanto were left out of the batch because their writer clusters differ by region within one environment. They need a decision from Armand on how targets map across regions before any registration work. They have no fleet records under those SchemaBot database names.

## Adjacent, not yours

Kiran is onboarding **clinton** (`squareup/payx-clinton`) as three SchemaBot databases, because one database name holds three table sets in production. His plan is in [his README](https://github.com/squareup/personal-kmuddukrishna/tree/main/onboarding/schemabot/square/clinton), and he asked Armand to review it in Slack `#ppe-schema-change-development` (thread `1794799105.416049`). Armand has a drafted reply that he hasn't posted yet. Don't act on clinton unless Armand hands it to you.

## References

- Onboarding procedure, including fleet bookkeeping and `mark-onboarded`: `~/Development/schema-change-notes/skills/schemabot-operator/references/onboard.md`. Read it from `origin/main`.
- Multi-target targets and namespaces: `docs/namespaces.md` in `block/schemabot`.
- Fleet API: `https://schemabot-fleet.sqprod.co`. Resolve a record with `GET /api/v1/onboarding/databases:resolve?schemabotDatabase=<db>&engine=mysql`.
- Each PR's branch is `armand/<db>-schemabot-declarative`.

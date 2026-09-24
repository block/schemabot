# Overnight 11-04: Strata and multi-target at 100+ shards

Rules: new PRs start as drafts and are marked ready when CI is green. Copilot threads get a reply and are resolved. **NO MERGES, NO QUEUEING, NO AUTO-MERGE (Armand, late 11-04).** OSS PRs never mention Strata.

## Done tonight
- #1896: Jash P1 fixed (3eb248601, ordered command ids; a delayed earlier command never re-arms), reply posted.
- #1881: Jash no-findings acked. Was briefly in the merge queue, now removed (open, unmerged). Refusal reworded in fleet drivers (ab01a0edf + doc commit); summary updated.
- #1897: merged #1881 in (no rebase), data-plane refusals reworded the same way; summary updated.
- R1 opened as DRAFT #1904, Autofix on. 42211bed2: pending stop/cancel skips the redispatch backoff (Copilot CO-2 finding) + expiry test seeds ops at final attempt; both Copilot threads replied + resolved. Prior Vitess Matrix 'failure' = job cancelled after all steps passed: its full checkout took up to 62s against a 1-minute budget. Fixed for all 3 matrix jobs by sparse checkout in DRAFT #1907 (Autofix on). #1897 and #1904 E2E gates fail on this until #1907 lands or a rerun is lucky.
- #1907 SUPERSEDED by Kiran's #1914 (merged 11-04 03:27Z, same sparse checkout + explicit `filter: blob:none`). Merged main in taking main's side (3b68e0f05): PR is now 0 files. CLOSED by Armand.
- #1907 marked READY (all 47 checks green, Copilot approval recommended). #1904 K8s E2E fail on 42211bed2 = same matrix checkout cancel (steps passed, 1m12s); failed jobs rerun. #1906 E2E fail on ffb1e7549 = same cancel on Vitess Matrix (1m10s); rerun. Attempt 2 cancelled again (1m7s); attempt 3 started. If it fails again, cherry-pick #1907's commit onto #1906 and say so in the summary.
- #1897 bf9c66c09: data plane reports a pool ID (settings `driver_pool_id`), admission counts deferred applies per pool across every route; pushed.
- Item 0 (roll forward) opened as DRAFT #1906 (e303d3c27), Autofix on. ffb1e7549: consent recorded copy by copy per target (new nullable `locks.disclosed_copies`, flag kept for older builds), Copilot high (RV-3) + test race fixed, new 3-target scenario, mutation-checked; threads resolved, summary updated. LocalScale fail on e303d3c27 = matrix checkout timeout (#1907). Supersedes #1900 (CLOSED by Armand 11-04). 3 rewritten integration tests pass locally; one cold-start run of the wider Copy/Rollout set failed once (test not identified), 4 reruns green.

- #1881 REWORKED 11-04 (845bce34f, Armand: "deferred drivers are just drivers", no apply-confirm in the wording): reservation model gone; refuse only when width > max_drivers_per_apply or > live fleet drivers (drivers-1 per pod); checked at PR `apply` before confirmation + again at creation; 409 only for no live servers. Summary rewritten. Was APPROVED before the rework, needs re-review. #1897 (stacked) still per-pool counting, rework next.
- #1906: Kiran fb addressed (34b2002ba), 47/47 green, APPROVED, CLEAN, off the queue. Armand requeues.

## Build (in order)

0. **#1900 rework: an apply rolls forward, everything** (Armand 11-04: "id rather not hold back", "an apply should roll forward", "everything"). Never hold a target back. Every target's discarded copies are disclosed in the plan comment, the existing two-step apply-confirm covers them, and every target runs. Re-plan re-checks every target's discards; a successor stamp on a stopped apply on any target. Only refusal kept: a data plane that cannot report its copies.
1. **Per-operation retry budget plus backoff**: DRAFT #1904.
   - Each operation gets its own budget of `MaxRecoveryAttempts`. The apply records the highest attempt of any of its operations, so it still fails once one operation spends its budget.
   - The first retry is immediate. After that, each retry waits twice as long as the last (5s, then 10s, and so on, up to 5 minutes), so the budget lasts through a data-plane restart.
   - Tests: storagetest parity (MySQL + Postgres) and updated sqlstore redispatch tests. Check the RC entries in invariants.md.
2. **One progress poller per data plane** (block/schemabot, DRAFT with the design in the PR). Today each operation holds a control-plane driver and polls every 500ms, so 100 shards means 100 drivers and about 200 RPC/s to one data plane. This is the biggest scale blocker. Draft only, for Armand to review.
3. **Hold check** (B2 part 2, stacked on #1897 in stack #1882): an optional engine capability, "can this target hold a deferred cutover for D?". It is asked at plan time and again at start, and an engine that does not implement it cannot defer. Spirit answers from `sentinel.WaitLimit`, which needs the Spirit pin bump.
4. **PR comment at 100+ shards**: render a 128-shard fixture (and a 3-target × 100-shard one) through the production templates. If either goes over GitHub's 65,536-char limit, fix it in its own PR.
5. **Claim-path load test**: an integration test or benchmark of FindNextApplyOperation with 100+ operations on one apply. Report the latency, and fix the query if it degrades.
6. **Stopping a single target** (multi-target): verify whether it shipped. If not, write it up as the next item; don't build it overnight.

## Babysit (CI + Copilot only)

block/schemabot #1881, #1896, #1897, #1894, #1898, #1899, #1900; squareup/gap #12499 (new tern deploy gate, 938543153e), #12508.

## Needs Armand (not overnight)

- Merge #940, #941, #942 (approved, clean).
- Capacity config for the 100-shard database: `max_drivers_per_apply` >= shard count, and enough deferred drivers on the control plane and the data plane (SKI pods are capped at 8 today).
- S2: what proves the old Strata writer stopped, so a claim can be released on cancel or fail.
- gap#12499 blocks tern deploys until a release with #1895/#1896 is pinned and item 1 ships.
- Delete `~/Development/gap/.worktrees/strata-k8s-e2e/strata-fixture` (a stray build binary).

## Dropped

- Lifting the multi-target `--defer-cutover` refusal: it stays refused (Armand, 11-04).

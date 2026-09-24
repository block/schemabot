# Deferred cutover per shard: work items

Last updated 2026-11-04. Stack #1882 = #1881 -> #1897 (linked 11-04, no rebase); #1896 stays off main. Strata items are private: never put them in an OSS PR.

## Open PRs

| # | What | State | Next |
|---|---|---|---|
| block/schemabot#1895 | Fan-out A: cut over a deferred apply's shards together once all are ready | MERGED (353f48970) | none |
| block/schemabot#1896 | B1: one cutover command sent as a set to a remote apply | READY; 6093470cf adds `command_id` (data plane records a command once and answers re-sends with the settled outcome; drives re-send each tick to an echoing data plane), revision-fenced mapping failures, N-of-M accounting on remote refusals; 4 Copilot threads replied + resolved; summary updated | CI, then review. B2's capacity report should imply command-id support |
| block/schemabot#1881 | Deferred cutover admission (operator_servers capacity, max_drivers_per_apply) | Ready; 9658b7074 restores the up-front refusal of a deferred apply wider than max_drivers_per_apply (422), main merged in; follow-up posted to Kiran explaining the reversal | CI, then review. Base of B2 |
| block/schemabot#1897 | B2: admit a deferred apply against its data plane's capacity (generic `DriverCapacity` RPC, renamed 57f274053; storagetest ByDeployment fix 9e543ec3b) | DRAFT, Autofix on; bf9c66c09 counts by data-plane pool ID (`DriverCapacity.pool_id`, stored in settings, recorded per apply in options.deferred_cutover_pools) | CI green, then ready. Merges after #1896 and #1881 |
| squareup/gap#12499 | Strata k8s e2e suite in CI (`apps/tern/.buildkite/pipeline.yml`, `test-paths` = root go.mod/go.sum, Hermit kubectl+minikube) | READY, Autofix on; pins SchemaBot v0.1.82 + Spirit ca08c603 | Review fb fixed 2932108ff9 (e2e_k8s tag, per-shard stop/cancel asserts, overlap assert, seed set -e, logs on any failure), 5 threads resolved. Build 65157: 6/7 pass, only the expected defer test fails. Pod restart test failed in 65155 (R1), passed in 65157, so R1 is timing-dependent. 86488a60c3 = one copy predicate (running + rows grew since last poll). Build 65159: create-keyspace hung 2m in pod restart test setup (cause unknown, artifacts need a browser); stop/start now ~85s vs ~27s. f0f78e8dd1 prints events + pod WARN/ERROR into the job log and puts the fixture timeout (90s) under the harness's (2m). 0bec143be2: step soft_fail on exit 1 (P1 review: root go.mod runs it and the parent waits before deploying all apps). 938543153e (Armand: block tern's deploy, not all apps): shared `.buildkite/apps/pipeline.yml` gets an optional default-branch pre-deploy hook (`.buildkite/apps/pre-deploy-tests` uploads `apps/<app>/.buildkite/pre-deploy.yml`) ahead of publish; tern's runs the suite hard-fail; PR-side step skips default branch, stays soft_fail on PRs. ⚠️ tern deploys BLOCKED until the defer release is pinned + R1 fixed; cash/tern agent queue must run minikube (unverified) |

## B2 (branch `armand/data-plane-deferred-capacity`, stacked on #1881)

Part 1: data-plane capacity: DRAFT block/schemabot#1897 (a129b16ad, base #1881, merge AFTER #1896), Autofix on; mark ready when CI green
- [x] Dedicated `DeferredCutoverCapacity` RPC (not Health): live_servers, drivers, max_drivers_per_apply. Answering = supports apply_operation_ids sets + command_id, so B2 merges AFTER #1896
- [x] `tern.WithDeferredCutoverCapacity(registry, maxDriversPerApply)` wired in serve.go from the resolved cap
- [x] Older data plane answers Unimplemented -> unreported -> 422 refusal; registry read failure -> Unavailable -> apply creation error, Health unaffected
- [x] Per-deployment width uncapped, refused (422) above the data plane's own max_drivers_per_apply
- [x] Apply creation counts other deferred applies on the same deployment + environment against the data plane's drivers, in #1881's transaction and lock
- [x] Webhook refusal names the deployment (Unreported / cap / no servers / too wide / crowded)
- [x] Docs: configuration.md (data-plane check, upgrade data planes first, one control plane per data plane assumption) + apply-lifecycle.md (409/422)
- [x] Tests: api (carries capacity, 3 refusals, read failure), storagetest parity MySQL + Postgres, tern server+gRPC client (sums, Unimplemented, Unavailable), webhook messages

Part 2: the hold check
- [ ] Optional engine capability: "can you hold a deferred cutover on this target for D?", answered nil or with a refusal. An engine that does not implement it cannot defer.
- [ ] Asked on the data plane at plan time, so the whole apply is refused before any shard starts. Asked again when the apply starts, as a backstop.
- [ ] Spirit engine answers from `sentinel.WaitLimit`
- [ ] Bump SchemaBot's Spirit pin to include fe1116ce (the 720h limit), or to v0.20.0 once tagged. v0.19.0 is 48h.
- [ ] Test: Spirit's limit is longer than `waitingForManualActionTimeout` (14 days)

## R1 Control plane spends a sharded apply's whole retry budget during a data-plane restart (found by gap#12499, 11-03)
- Both ternd pods deleted mid-copy: data plane completed all 4 shards, control plane marked the apply failed (`retry_budget_exhausted`, 10/10 in ~30s), group finalizer never ran.
- Cause (origin/main): a failed_retryable operation is reclaimable immediately (no delay gate in the claim query), each operation-lease redispatch charges the APPLY's shared budget of 10, and a progress poll streak is 10 x 500ms = 5s. Wider applies lose it faster (64 shards: one streak).
- [x] Fix in SchemaBot: DRAFT #1904 (backoff + per-op budget; 42211bed2 stop/cancel bypass the backoff). CI, then ready.

## B5 Queue a deferred apply until capacity frees (follow-up, Armand 11-03)
- [ ] For multi-target (and wide sharded) deferred applies, queue the apply and wait for driver capacity instead of refusing it, when the refusal is transient (409: other deferred applies hold the capacity, or no server has reported yet).
- [ ] Never for the 422 cases: wider than `max_drivers_per_apply` or than every live deferred driver can never fit, so those stay refused up front.
- [ ] Needs: a queued state the claim ladder skips until admission passes, admission re-run under #1881's lock when a deferred apply settles, PR/CLI UX showing "queued for deferred cutover capacity" with the holding applies, and a bound on how long it queues.
- [ ] Already named as a follow-up in #1881's summary.

## B3 CANCELLED (Armand 11-04)
- `--defer-cutover` STAYS REFUSED on multi-target applies (`RefuseUnsupportedRolloutShape`). Do not lift it, do not list it as a gap. #1897's summary line "lifting the refusal of `--defer-cutover` on multi-target applies" as a follow-up must be removed.

## B4 Cut over a chosen set of shards (from Armand's Slack plan, 11-03)
- [ ] `schemabot cutover <apply> <shard_group>` cuts over only the named shards, once every shard is waiting. Today `CutoverCmd` takes only an apply ID, and the API/proto have no shard selector (`CutoverRequest.apply_operation_id` is a single internal operation ID).
- [ ] Granularity is a whole shard, never one table: the cutover sentinel is shared per shard schema, so cutting over one table on a shard releases its siblings on that shard too.
- [ ] Needs an API field, a CLI arg, PR comment syntax, and a test that unselected shards stay waiting.

## S5 VSchema removals land BEFORE the DDL (Armand committed to Morgan in Slack, 11-03 09:10 ET)
HANDED OFF 11-03 to a separate session via chip task_a655322f, so this stack is not sidetracked. Do not work it here.
Morgan: Vitess always applies VSchema after; that is wrong for drops, which should be apply-before. Armand: "I'll make sure the strata engine does the vschema apply before".
Today (gap origin/master): VSchema is applied only by the keyspace's group finalizer, which SchemaBot promotes after every shard's DDL succeeded. `strataengine/vschema.go` states "VSchema must land only after every shard's DDL" as its safety invariant, so a DROP TABLE leaves the table routed in VSchema until after it is gone on every shard.
- [ ] SchemaBot (OSS, engine-agnostic): a group operation that runs on a namespace BEFORE its shard work, the counterpart of `needs_finalizer` (nothing like it exists today). Needs: plan marker, operation scheduling and the gate (shard work waits for it), progress/PR rendering, stop/cancel/recovery handling, tests. Word it without Vitess/VSchema.
- [ ] SCOPE (Armand 11-03): only applies whose plan both DROPs a table AND removes that table from vschema.json. For those tables the VSchema removal lands before the DROP. Every other VSchema change (adds, edits, vindex changes, tables dropped from VSchema but not from the schema) stays in the finalizer after the DDL, as today.
- [ ] Strata engine: in that case the before-step applies the live VSchema minus exactly those tables; the finalizer then applies the full desired VSchema as today.
- [ ] Interaction with `--defer-cutover`: the before-step runs before any shard starts; the finalizer still waits for every shard's cutover.
- [ ] Tests: table dropped from both applies the VSchema removal first; table dropped from the schema only (or VSchema only) keeps today's order; keyspace with that drop plus other VSchema edits splits correctly; a failed before-step starts no shard work.

## Plan as stated to Strata owners (Slack, 11-03)
1. With `--defer-cutover`, no shard cuts over until every shard waits. Without it, shards cut over on their own. (#1895)
2. `schemabot cutover` cuts over every shard in parallel. (#1895 + #1896)
3. `schemabot cutover <shard_group>` cuts over chosen shards. (B4, not started)
4. `apply --defer-cutover` is refused up front without enough driver capacity. (#1881 control plane, B2 data plane)

## Strata (gap `apps/tern/internal/strataengine`, plus squareup/strata `pkg/handoff` if needed)
- [~] S1 Schema writer claim leaks on data-plane restart. READY (13/13 green) squareup/gap#12508 (e39e852d83, Autofix on): claim ID is now `schema-change:<spirit context>`, so a resumed drive adopts its predecessor's claim and releases it on completion. Asks Strata owners to confirm the Spirit advisory lock is enough evidence. Tests need GTID MySQL (local 3306 has it off), so CI only. Mark ready when green.
- [ ] S2 Claims are never released on cancel or fail. `progress.go` only releases on Completed. Needs a decision on what proves the old writer stopped.
- [ ] S3 Implement the B2 hold check (Spirit's answer) once B2 ships
- [ ] S4 Bump gap's SchemaBot pin with the release train. Gap already pins Spirit ca08c603, which has the 720h limit.

## Decisions
- A long deferred cutover blocking Strata moves is legitimate: schema changes and moves never run at the same time. No Strata-side cap.
- Each data plane serves exactly one control plane, so the control plane books data-plane capacity (Option 1).
- The Spirit configurable-wait-limit PR was dropped: 30 days against our 14 is enough.
- The hold check is optional with fail-closed behaviour, worded engine-agnostically so it fits future sharded Postgres on pg-sprite (that limit will be slot and WAL retention, not a timer).

## Housekeeping (Armand runs these)
- [ ] Delete stale remote branches `armand/park-deferred-cutover-off-pool` and `armand/slow-parked-poll-restack`
- [ ] Remove the dropped Spirit worktree `~/Development/spirit-sentinel-wait-limit`
- [ ] Remove worktrees once their PRs merge (deferred-cutover-fan-out is merged)

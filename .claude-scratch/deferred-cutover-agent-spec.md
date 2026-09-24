# Agent spec: deferred cutover for every shard

Local working spec. It is untracked and stays out of the repo. Internal names below (Strata, gap) must never appear in block/schemabot PR text, code, comments, or branch names. In OSS, say "engines that run each target separately".

## Goal

`schemabot apply --defer-cutover` on a sharded apply should behave like Vitess online DDL `postpone_completion`:

1. **Wait for every shard.** Every shard copies and holds at its cutover. Nothing swaps until an operator asks.
2. **One cutover attempts every shard.** A single `schemabot cutover` cuts over each held shard. This is per-shard durable intent, not an atomic cross-shard swap: Vitess broadcasts `COMPLETE` and each tablet clears its own postpone flag.
3. **Follow-up: one shard or a shard group**, Vitess style (`ALTER VITESS_MIGRATION '<uuid>' COMPLETE VITESS_SHARDS '-40,40-80'`; an empty list means all).

The acceptance test is gap#12499 `TestStrataK8s_DeferCutoverHoldsEveryShard`. Do not weaken or remove it. It waits for a SchemaBot release that carries this work, then gets a pin bump and is marked ready.

## The bug this starts from

Each held drive kept its driver goroutine and kept counting against `max_drivers_per_apply` (default 2). Once the first batch of shards was held at its cutover, no capacity was left to start the rest. The remaining shards stayed queued and the apply deadlocked.

```
4 shards, 1 driver, cap 2, --defer-cutover

Before                                   After (PR1)
shard -40   copy ─► held, keeps driver   shard -40   copy ─► held, driver freed
shard 40-80 queued forever        ✗      shard 40-80 copy ─► held
shard 80-c0 queued forever        ✗      shard 80-c0 copy ─► held
shard c0-   queued forever        ✗      shard c0-   copy ─► held
```

## Design: keep the claim, free the driver

- A drive that is held at a manual deferred cutover with nothing left to copy reports a **park** through a context callback (`tern.ReportParkedAtCutover`).
- The operator runs each claimed operation's drive on its own `recoveryWg` goroutine. On a park, the driver returns `claimSettled` to the pool. The drive itself keeps its **lease, heartbeat, and engine**, so a cutover reaches it on its next poll unchanged.
- The per-apply copy cap ignores operations held at a cutover, judged from task rows: at least one task is `waiting_for_cutover` and every task is either `waiting_for_cutover` or `completed`.
- A drive with a later table still to copy does **not** park. It would copy again after its cutover, outside the pool bound.

Invariants: **OW-1** (every drive runs under a claim) and **OW-3** (a driver stops before a peer may reclaim) are both upheld, and neither entry's text changes. OW-3's "barrier park" exception is a different mechanism: that drive ends, whereas this drive keeps running.

## PR plan (block/schemabot)

| PR | Branch | Scope | State |
|---|---|---|---|
| 1 | `armand/park-deferred-cutover-off-pool` | The park signal, the operator driver handoff, the cap exclusion, and docs/configuration.md sizing and cap text | Code and tests done; final test runs in progress; next step is to commit, push, and open a draft |
| 2 | TBD | One cutover lands on every held shard. Needs data-plane fan-out and control-plane forwarding; `ApplyOperation` has no shard field, so shard detection is needed. Also enables the defer-cutover feature gate for the per-shard engine (`scratchpad/defer-gate-now.patch`) | Not started |
| 3 | TBD | Cut over one shard or a shard group: a shard **set** on the cutover request. The bound-cutover path today addresses exactly one operation and refuses a second pending cutover | Not started |

Worktree: `~/Development/schemabot-trees/defer-cutover-each-target`.

### PR1 files

- `pkg/tern/cutover_park.go`: `WithCutoverPark`, `withoutCutoverPark`, `ReportParkedAtCutover`.
- `pkg/tern/local_apply_sequential.go`:
  - reports the park after a successful poll while the task waits for its cutover;
  - `laterTaskHasWork` suppresses the park when a later table still has work.
- `pkg/tern/local_apply_grouped.go`: reports the park only when the progress write succeeded and the barrier is not being released.
- `pkg/tern/grpc_client.go`: reports the park for a remote apply that is in `waiting_for_cutover` with defer set.
- `pkg/api/operator.go`:
  - `driveUntilParked` runs the drive on a goroutine, contains panics, and returns `claimSettled` on a park;
  - `driveClaimedOperation` holds the old body.
- `pkg/storage/internal/sqlstore/apply_operations.go`: `heldAtCutoverSQL` is excluded from `driverCapClause` only; the cutover lane is unchanged.

### PR1 tests

| Test | Proves | Mutation check |
|---|---|---|
| storagetest `FindNextApplyOperation_HeldCutoversDoNotUseTheCap` (MySQL and Postgres) | Held ops free cap; a pending later table keeps the op counted | Fails when the exclusion is removed |
| `TestHandleAtomicProgressTickReportsParkAtDeferredCutover`, `TestLaterTaskHasWork`, `TestSignalParkedAtCutover` | Park only when held, persisted, and the last table | Write-failure guard checked |
| `TestDriveUntilParked` | Outcome passthrough, panic containment, driver freed while the drain still waits | — |
| Integration `TestOperatorStartsEveryShardWhileEarlierShardsHoldAtADeferredCutover` | 1 driver and cap 2: all 4 shards park, the pool goes idle, and the apply completes after cutover | Without the handoff, 1 of 4 parks; without the cap change, 2 of 4 |

### Load follow-ups (from the multi-target session)

A parked drive still polls at 500ms (`grpcProgressPollInterval`) and heartbeats every 10s. At 100+ held operations that is roughly 200 progress RPCs/s, all reading storage, for the whole wait. This is an estimate, not a measurement.

1. **Slow poll while parked, wake on the cutover request.** Once a drive has parked, slow its poll and wake it on the durable `apply_control_requests` row, so cutover latency is unchanged. This is a small PR.
2. **Batched watcher per deployment.** On park, the drive hands its polling and heartbeat to one watcher per deployment, and the drive goroutine ends. This changes "the drive keeps running", so OW-1 and OW-3 must be rechecked at that point.

PR1 keeps `ReportParkedAtCutover` as the single seam and assumes nothing about the drive goroutine living until cutover.

## Rules for any agent picking this up

- New PRs are drafts. Mark one ready when CI is green and no threads are unresolved. Never merge and never enable auto-merge without being asked.
- Commits:
  - run gofmt, `go build ./...`, and golangci-lint first;
  - never use `--no-verify`, `git add -A`, or bare `git stash`;
  - end the message with the `Co-Authored-By` line.
- PR bodies:
  - open with **Why**;
  - include an ASCII before/after diagram drawn from a concrete example;
  - put an **Invariants** section near the end;
  - end with the 🤖 footer;
  - keep each PR under about 1k lines.
- Writing:
  - no em dashes;
  - never use "migration";
  - never hyphenate "schema change".
- Do not touch the main checkout (`~/Development/schemabot`, which is another session's branch with staged changes).
- Never delete files or worktrees yourself. Hand Armand the `rm` commands.
- The gap worktree's go.mod has a local `replace` for e2e runs. Never commit it; restore it from `scratchpad/gap-go.mod.bak2` and `scratchpad/gap-go.sum.bak2`.

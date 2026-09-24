# Handoff: look up the App installation once per owner, not once per repo on every replica

**Goal:** a replica must not call `GET /repos/{owner}/{repo}/installation` for every configured repo. Today each replica makes one such call per repo, cached only per repo for the life of the process. On a rollout every new replica repeats all of them at the same moment. After this change, a replica makes one lookup per repo owner (in practice one per process), however many repos and replicas there are.

**Repo:** `block/schemabot` (OSS). A worktree is ready at `/Users/armand/Development/schemabot/.worktrees/installation-lookup-per-owner` on branch `armand/installation-lookup-per-owner`, cut from `origin/main` (`e452ba4e6`). `scripts/worktree-init.sh` has run. It has no changes yet.

## Background (read first)

- The 11-18 quota incident notes in `schema-change-notes`: `2026/11/schemabot-github-quota-burst-hardening-2026-11-19.md`, hardening idea 10 ("Spread the restart burst"). That idea is being corrected in [squareup/schema-change-notes#1022](https://github.com/squareup/schema-change-notes/pull/1022) with the findings below.
- Datadog metric: `schemabot_github_requests.count`, tags `github_app`, `operation`, `repository`, `installation_id`, `pod_name`, `status`. App-JWT requests carry **no** `installation_id` tag, so `!installation_id:*` isolates them.

## What we measured (production App, 2026-11-18)

| Rollout | Replicas | Repos in config | Untagged calls | Shape |
|---|---|---|---|---|
| 03:28Z deploy, burst at 03:58Z | 12 | 174 | 2,088 | every replica: exactly 174 calls, one per repo, all in one minute |
| ~06:16Z deploy, burst at 06:46Z | 12 | 174 | 2,088 | same |
| staging App, same releases | 8 | 193 | 1,544 | same |

- The calls are `GET /repos/{owner}/{repo}/installation` (operation `unknown`, status `success`, one per repository per pod).
- They land **30 minutes after the replicas start**, on the reconciler's first tick, not at startup. The reconciler deliberately waits one interval before its first scan.
- They are authenticated with the App JWT, so they are **not** billed to the installation's 15,000/h budget. At 03:58Z the installation's `remaining` fell by 206 while 2,088 lookups ran, which matches the installation-billed requests in those minutes. So this is waste and noise, not the cause of any exhaustion. The earlier claim that a restart "costs 2,000–2,900 of the hourly quota" came from summing all requests, these included.
- Before trusting the "all success" claim, re-check `status` on the untagged series for one burst. A `not_found` share would mean some configured repos are outside the App's installation, which matters for the behavior change below.

## What the code does today (`origin/main`)

| Where | What it does |
|---|---|
| `Client.InstallationIDForRepo`, `pkg/github/client.go` ~350 | Cache keyed by `owner/name` (`repoInstallations`). On a miss, builds a fresh App-JWT client and calls `Apps.FindRepositoryInstallation(owner, name)`. Errors are not cached. |
| `Handler.resolveRepoWebhookInstallation`, `pkg/webhook/handler.go` ~1342 | Wraps the lookup for repo-level webhook deliveries, which carry no installation id. Called from dispatch at ~1129. |
| `reconcileRepoWebhookInbox`, `pkg/webhook/durable_reconcile.go` ~457 | Runs per repo on **every** replica every 30 minutes. It resolves the installation (line ~459) **before** it tries the per-repo scan claim (~475). The claim is a compare-and-set in settings storage, so only one replica lists a repo's open PRs. Every replica still pays the lookup for every repo. |
| `startWebhookReconciler`, same file ~313 | 30-minute ticker; the missing-delivery scan waits for the first tick by design. |
| `resolveRepoInstallationClient`, `pkg/api/webhook_ops_handlers.go` ~511 | Operator endpoints (`checks backfill`, `checks inspect`). Builds a **new** `ghclient.Client` per request, so it pays `GET /app` and the installation lookup on every call. |
| `activeInstallationIDs`, `pkg/github/quota_probe.go` ~215 | The quota probe already lists every installation with `Apps.ListInstallations`. It does not keep the owner mapping. |

## The fix

1. **Key the cache by owner.** A GitHub App has at most one installation per account, so every repo under one owner shares the installation id. Replace (or front) `repoInstallations` with an owner-keyed cache. Normalize the key case-insensitively; GitHub logins are case-insensitive.
2. **Keep the resolving call.** On an owner miss, call `Apps.FindRepositoryInstallation(owner, name)` for the repo in hand, as today. This works for both organization and user accounts, which `FindOrganizationInstallation` does not (tests use user-owned repos). Cache the id under the owner. Optionally assert that `installation.Account.Login` matches the owner; log a warning and do not cache if it doesn't.
3. **Collapse concurrent misses** with `singleflight` keyed by owner. Repo-webhook dispatch is concurrent, so several deliveries can miss at once after a restart.
4. **Never cache an error.** A failed lookup for one repo must not poison the owner. The next repo, or the next pass, tries again.
5. **Reuse one App-JWT client.** `InstallationIDForRepo` and `fetchAppSlug` each build a new `ghinstallation.AppsTransport` per call. Build it once per `Client` and reuse it.
6. **Leave the claim order alone** unless it falls out naturally. With the owner cache, the lookup before the claim costs nothing after the first repo. Moving it after the claim would not help much, because each replica would still pay for every repo it ever wins.

### Behavior change to handle explicitly

Today, a repo that is configured but outside the App's installation (a "selected repositories" installation that doesn't include it) fails at the lookup with a 404. After the change, once the owner is cached, that repo gets the owner's installation id and fails on its first installation-scoped call instead (for example, listing open PRs returns 404). Both outcomes fail closed. Make sure that:

- The reconciler logs that repo's failure with the repo name and says the App may not be installed on it, and then continues with the other repos. `walkOpenPRPages` already returns `listFailed`; check what it logs.
- A repo-level webhook delivery for such a repo still fails the delivery. It must never post a passing Check Run.
- Datadog: the 404 now shows under the installation's tag rather than as an untagged lookup. Mention this in the PR summary.

## Tests

- **Unit, `pkg/github/client_installation_test.go`.** Use an `httptest.Server` that counts hits on `/repos/{owner}/{repo}/installation`:
  - two repos under one owner → one lookup;
  - two owners → one lookup each;
  - owner case differs (`Octo/a`, `octo/b`) → one lookup;
  - the first lookup fails, the second succeeds → the error is not cached and the owner resolves on the retry;
  - concurrent misses for one owner → one lookup;
  - the existing `TestInstallationIDForRepoCacheHit` and `TestInstallationIDForRepoInvalidForm` still pass (adapt the struct fields they seed).
- **Reconcile pass cost.** Add a case near `pkg/webhook/durable_reconcile_integration_test.go`, or in `pkg/webhook/github_request_cost_integration_test.go`. It runs a pass over many repos of one owner against a real `ghclient.Client` pointed at a test server, then asserts exactly one installation lookup. Assert the count with a specific number, not `> 0`.
- **Selected-repositories case.** A configured repo whose installation-scoped call 404s is logged and skipped by the reconciler, and the other repos are still scanned.
- Run `make test` before pushing.

## Invariants

- No entry is about this directly. **AV-15** bounds a PR's GitHub cost by its schema inputs; this change is about a replica's fixed cost and does not touch AV-15's mechanism. State "upholds" for anything touching check publishing: a wrong or stale installation id produces failed calls, never a passing check.
- Do not add a new invariant ("a replica's GitHub cost does not grow with replica count"). Other per-replica loops exist, such as the quota probe, so it is not true across the codebase today. See `AGENTS.md` → *Runtime Invariants* (no aspirational entries).

## PR summary

- Conventional title, e.g. `fix(github): resolve the App installation once per owner`.
- OSS repo: no internal org, repo or deployment names. Say "a 12-replica deployment serving 174 repositories in one organization", not the real names.
- Include the before/after diagram AGENTS.md asks for. A draft, from the measured rollout:

  A 12-replica deployment serves 174 repositories in one organization. Thirty minutes after a rollout, every replica runs its first reconcile pass.

  ```
  Before                                   After

  ┌──────────────────────────────┐         ┌──────────────────────────────┐
  │ each replica, first pass     │         │ each replica, first pass     │
  │ for each of 174 repos:       │         │ for each of 174 repos:       │
  │   lookup installation (JWT)  │ ✗ ×174  │   owner cached after repo 1  │ ✓ ×1
  │   claim scan                 │         │   claim scan                 │
  └──────────────┬───────────────┘         └──────────────┬───────────────┘
                 │ × 12 replicas                          │ × 12 replicas
                 ▼                                        ▼
  ┌──────────────────────────────┐         ┌──────────────────────────────┐
  │ 2,088 lookups in one minute  │         │ 12 lookups                   │
  └──────────────────────────────┘         └──────────────────────────────┘
  ```

  Re-check the column alignment in a second pass after editing it.
- Agent disclosure at the bottom. Create the PR as a draft, and only when asked.

## Out of scope (list in the PR as follow-ups, do not build here)

- `resolveRepoInstallationClient` builds a new `Client` per operator request (`GET /app` plus a lookup each time). It should reuse the server's long-lived client per App. A `checks backfill` over many repos pays this per repo.
- The quota probe already lists all installations each pass. It could seed the owner cache, but that couples two features; leave it.
- Invalidating a cached owner when the App is uninstalled and reinstalled. Today's per-repo cache has the same gap: token minting fails until restart. Keep parity.

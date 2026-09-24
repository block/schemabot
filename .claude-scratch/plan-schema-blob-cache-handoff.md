# Handoff: read schema file content once per blob, not once per environment, ref and push

**Goal:** a plan must not spend thousands of GitHub requests re-reading schema files whose content has not changed. Today one plan of a PR that renames 409 schema files across 28 databases used up the rest of both SchemaBot GitHub Apps' hourly quota (15,000/h each). After this fix, that same plan should read each distinct file content about once, and a second push or re-plan should read almost none.

**Repo:** `block/schemabot` (OSS). A worktree is ready at `/Users/armand/Development/schemabot/.worktrees/plan-schema-blob-cache` on branch `armand/plan-schema-blob-cache`, cut from `origin/main`. It has no changes yet.

## Background (read first)

- The incident write-up: [squareup/schema-change-notes#1015](https://github.com/squareup/schema-change-notes/pull/1015), merged. The note is `2026/11/schemabot-github-quota-java-520057-rename-plan-2026-11-18.md` in `schema-change-notes`. Read its "Why one plan cost so much" and "Follow-ups" sections.
- The same day's earlier exhaustion, from a cash-server PR stack: [squareup/schema-change-notes#1014](https://github.com/squareup/schema-change-notes/pull/1014), note `2026/11/schemabot-github-quota-cash-server-stack-2026-11-18.md`. It has the same root shape: plan cost grows with the number of schema files, and nothing caps it.
- The PR that triggered it: [squareup/java#520057](https://github.com/squareup/java/pull/520057). It renames the directories `<db>_$ENV` to `<db>_{env}` in 28 databases. No `CREATE TABLE` text changes. It is still open, and each push costs about 5,000 production App requests and 8,000 staging App requests.
- Measured cost of one plan of that PR, triggered by `sq schemabot checks backfill java -e production`:
  - production App: 4,712 `fetch_file_content` calls in one minute, about 11.5 per renamed file.
  - staging App: about 8,400, about 20 per renamed file.
- Datadog metric: `schemabot_github_requests.count`, with tags `github_app`, `repository` and `operation`.

## What the code does today

| Where | What it costs |
|---|---|
| `FetchSchemaFilesOptimized`, `pkg/github/client.go` (~line 3324) | Lists the schema root, then makes **one Contents API call per `.sql` file** (`FetchFileContent`, 10 at a time). It reads every file in the root, changed or not. The Contents API listing returns each file's blob `sha`, but `schemaFileLocator` (`fetchPath`, `displayPath`) drops it. |
| `fetchSchemaFilesFromTree` (same file, ~3398) | Fallback when the root listing 404s. It uses tree entries, which also carry SHAs, then reads content per file. |
| `FetchBlobContent` (~3201) | Reads a blob by SHA (`fetch_blob`). It does not cache anything. |
| `CreateSchemaRequestForConfig`, `pkg/github/schema.go` | Builds the schema request for one environment. It calls `FetchSchemaFilesOptimized` at the PR head. |
| `handleMultiEnvPlan`, `pkg/webhook/plan.go` (~728) | Loops over environments and calls `createManagedSchemaRequestFromPR` once for each. So the **same root, at the same SHA, is read in full once per environment**. Apply paths (`apply_handlers.go` ~100, ~851) read it again. |
| `SchemaPathsChangedSinceMergeBase` (`client.go` ~1557) and `PRFilesProposedAgainstDefaultBranch` (~2366) | Compare Git object IDs through cached tree levels. They are cheap and **not** the problem. Leave them alone. |

Not yet explained: why the per-file multiplier is about 11.5× and 20× rather than the 2–3 that the environment count suggests. Measure this first (step 1 below) instead of guessing. Repeated discovery, the freshness re-reads, or auto-plan fan-out per database are all candidates.

## The fix

1. **Keep the blob SHA.** Add a `blobSHA` to `schemaFileLocator`, filled from the Contents listing entry (`GetSHA()`). Do the same for files reached through symlinked namespaces and for the tree-fallback path, which has `TreeEntry.SHA`.
2. **Read content through a content-addressed cache** keyed by `(repo, blobSHA)`. On a miss, call `FetchBlobContent`.
   - A blob's content never changes for its SHA, so the cache can safely be shared across refs, environments, deliveries and Apps in the same process.
   - Bound it by total bytes, not entry count, with an LRU.
   - Use `singleflight` so concurrent misses for the same SHA make one request. The environment loop and parallel plans hit the same blobs at the same time.
   - Never cache an error or a partial result.
3. **Fail closed on integrity.** Verify the decoded content against its SHA (git blob hash: `sha1("blob <len>\0" + content)`) before caching or returning it. On a mismatch, return an error; never fall back to the stale or unverified content. This follows the "Database integrity comes first" rule in `AGENTS.md`.
4. **Owner:** put the cache on the long-lived object that creates `InstallationClient`s, so it outlives a single delivery. A per-delivery cache alone does not fix repeated pushes.
5. **Do not** skip renamed files or treat a rename as a no-op. Renaming `<db>_$ENV` to `<db>_{env}` changes how the namespace resolves, so the plan must still see the files under their new paths. Only the content read is deduplicated; paths and grouping stay as they are.
6. **Do not** key the cache by `(path, ref)`. That would miss every rename and every new commit.

## Tests

- **Step 1, measure.** Add a rename case to `pkg/webhook/github_request_cost_integration_test.go`, next to `TestE2EGitHubRequestsDoNotGrowWithNonSchemaFiles`. The PR renames every schema file in several databases without changing content. Record the `fetch_file_content` and `fetch_blob` counts per plan on `main` and report them in the PR summary. This answers the 11.5× question.
- **Assert after the fix:**
  - the first plan reads at most one blob per distinct content, across all environments;
  - a second auto-plan (a push that changes no schema content) makes **zero** content reads;
  - a push that edits one schema file reads exactly one new blob.
- **Unit tests for the cache:** hit, miss, concurrent misses collapse to one request, byte-bounded eviction, errors not cached, and a SHA mismatch returns an error.
- Run `make test` before pushing.

## Invariants

- **AV-15** (a PR's GitHub cost grows with its schema inputs, not with the rest of the PR): this change upholds it and lowers the constant. Update AV-15's `*Enforced:*` line if the new cache becomes part of how the bound is held. Decide whether "identical schema content is read at most once per process" holds on every path. If it does, it may deserve its own AV entry. Follow `AGENTS.md` → *Runtime Invariants* (no aspirational entries).
- Check Runs stay fail-closed. A cache or integrity error must fail the plan, never yield a passing check.

## Out of scope (list in the PR as follow-ups, do not build here)

- Backfill auto-plans should plan only the environment that was asked for. A production backfill spent the staging App's quota. See `pkg/api/webhook_ops_handlers.go` `executeChecksSynthesize` and `pkg/cmd/commands/checks_backfill.go`.
- The backfill rate-limit floor should be checked before each plan, not only between pages (`pauseForRateLimit`).
- `checks backfill --dry-run` should estimate plan cost and flag heavy PRs.
- The remaining-quota gauge misreported (it showed about 10,000 left while GitHub was rejecting) and needs fixing.
- Directory listings are still one per namespace directory, per environment, per ref. They could be replaced by one recursive tree per root, cached by tree SHA.

## PR rules (from `AGENTS.md` and the owner)

- Draft PR (`gh pr create --draft`), and only when the owner asks. Pushing the branch is fine.
- **OSS repo:** no internal names in code, comments, the PR title or the body. That means no `squareup`, java, cash-server, App names, Slack or Datadog links, and no link to the notes PRs. Use a neutral example, such as "a PR renames 400 schema files across 28 databases".
- The PR summary needs a before/after ASCII diagram drawn from that example, showing requests per plan and per push. Follow the diagram rules in `AGENTS.md`.
- Follow the commit checklist (gofmt, `go build ./...`, golangci-lint, never `--no-verify`). **Do not add a `Co-Authored-By: Claude` trailer.**
- Say "schema change", never "migration".

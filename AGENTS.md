# AGENTS.md

This file provides guidance to AI coding agents when working with code in this repository.

## Project Overview

SchemaBot is a declarative schema GitOps orchestrator for MySQL via Spirit and Vitess via PlanetScale. It makes running database schema changes safe and easy through GitHub PR comments and an Admin CLI.

## Build and Test Commands

```bash
make build                # Build binary → bin/schemabot
make test                 # Run ALL tests (unit + integration + e2e)
make test-unit            # Unit tests only (fast, no containers)
make test-consumer-module # Consumer-module startup tests (fast, no containers)
make test-integration     # Integration tests (testcontainers)
make test-e2e             # E2E tests (docker-compose: local + gRPC)
make test-e2e-local       # E2E local tests only
make test-e2e-grpc        # E2E gRPC tests only
make lint                 # golangci-lint via Docker
make check-docs-refs      # Docs cite repo paths and Go names that exist
```

**Always run `make test` (full suite)** to validate changes before a PR push when the scope of the change is unclear or crosses package boundaries. Only use `make test-unit` or `make test-integration` when you are confident the change is scoped to a single layer.

**Never assume test failures are unrelated to your changes.** Always investigate failures deeply — even if they appear in code you didn't touch — and fix them if possible.

**Detecting flakes:** Use `scripts/test-flaky.sh <TestName> [iterations] [package]` to run a specific test multiple times and confirm stability. Always use this after fixing a flaky test to verify the fix holds (e.g., `scripts/test-flaky.sh TestMultiKeyspaceDDLDeploy 5 ./pkg/localscale/...`).

**Never increase timeouts to fix flakes.** If a test is slow or flaky in CI, find and fix the root cause — don't mask it by increasing deadlines or poll timeouts. Common root causes: resource contention, missing cleanup between tests, container startup races, unbounded retries.

**Never skip tests in CI.** All tests must run in every CI job. If a test fails because of a missing dependency (Docker image, container, service), fix the CI workflow to provide it — don't skip the test. Prefer fixing underlying issues over shortcuts or workarounds.

## Git

- **Always verify the active branch before starting work.** The deployed code may be on a feature branch (e.g., a worktree), not `main`. Before implementing, check which branch has the code you're building on: `git log --oneline <branch> -- <relevant-file>`. Never branch from `main` for features that depend on unreleased work — branch from (or commit directly to) the active development branch.
- **Branch names must describe the work.** Use `<your-handle>/<short-topic>` — the topic being the change itself, in words a reviewer recognizes (`.../reaper-lease-gate`, `.../pull-api-rate-limit`). A branch name is a permanent label: it is what shows up in the PR list, in CI job names, in `git log --graph`, and in every link back to the work months later. Generated or placeholder names (`claude/intelligent-moser-4a453a`, `feature-1`, `patch-2`, a bare ticket id) say nothing, so every reader has to open the diff to find out what the branch is. When a tool creates the branch for you, rename it before the first push (`git branch -m <new-name>`); if it has already been pushed, push the new name and delete the old remote branch.
- **Writing or reviewing a PR follows the [pull-requests skill](.agents/skills/pull-requests/SKILL.md).** It covers the title form, the summary template, diagrams, rendered previews and the self-review bar. Read it before every `gh pr create` or summary edit. Its self-review bar is also a design checklist: read it before you design a change to check state, an apply's lifecycle, a GitHub App permission or a server config key, not only when the PR opens.
- **Never bypass pre-commit hooks.** Do not use `--no-verify` or `core.hooksPath=/dev/null`. If the hook fails, fix the issue.
- **Do not create PRs automatically.** Wait for the user to explicitly ask before running `gh pr create`. Pushing a branch is fine; creating the PR is a separate decision.
- **Create PRs in draft mode** (`gh pr create --draft`) by default. The author will mark it ready for review.
- **After pushing new commits**, check if the PR title and summary need updating to reflect the new changes. If a human has edited the summary, leave it alone.
- **Never squash after a human has reviewed** (comments or approval) — add new commits so reviewers can see incremental changes. Before human review, squash freely to keep the PR clean.
- **Upstreaming large branches:** Use the "leaf approach" — map the dependency graph of changes, peel off leaf nodes (changes with no downstream dependents) as small independent PRs first, ordered by topological dependencies. After leaves merge, the remaining bulk is smaller and more focused.
- **Never delete tests from other PRs when squashing.** Before squashing, diff against `origin/main` and verify you're not removing tests, functions, or code that was added by other merged PRs. If `origin/main` has moved ahead, rebase first to pick up the new code. A squash that removes existing tests is a regression.
- **Agent-generated issues:** When filing a GitHub issue, always include the agent name and model at the end of the body (e.g., "*This issue was generated by [agent name] ([model]).*"). **Only file issues when explicitly asked** — default to implementing the fix directly.
- **Copilot review comments:** GitHub Copilot auto-reviews every PR. When comments are available, review them before declaring the PR ready. Its suggestions are generally good — incorporate them when valid. But always verify they are contextually correct before implementing; don't blindly apply them. Copilot is an automated reviewer, not a human, so — unlike human review threads (see the next bullet) — you may reply to and resolve its comments without separate approval, provided that for each comment you:
  1. Reply describing the fix you made and linking the commit that made it (or, if you concluded the suggestion was wrong, reply explaining why instead of applying it).
  2. Prefix the reply with 🤖 and end it with the agent disclosure (agent name and model).
  3. Resolve the thread only after that reply is posted.
- **Never post PR comments without explicit approval.** Do not reply to review comments, post explanations, or resolve threads automatically. Show the user what you want to say and let them decide. PR comments are visible to all reviewers and represent the author's voice — agents should not speak on behalf of the author without permission. (Exception: automated Copilot review comments may be replied to and resolved without separate approval, per the Copilot rule above. This exception does not extend to human reviewers.)
- **Never post Amp thread comments as a work update.** Keep agent status, handoffs, and explanations in the current chat or in committed tracking/docs files when explicitly requested. Do not add comments to Amp threads or linked Amp conversations unless the user explicitly asks for that exact action.

### Commit Message Scopes

Use `fix(github)` or `feat(github)` for changes that affect the GitHub PR UX (comments, check runs, reactions) — even if the code lives in `pkg/webhook/`. The scope describes *what the user sees*, not the package name.

Use `fix(observability)` or `feat(observability)` for changes that affect telemetry, metrics, tracing, logging, dashboards, or operator-facing observability behavior — even if the code lives in another package. Use `feat(observability)` when adding or expanding observable signal, such as a new metric, label/dimension, trace attribute, or structured log field.

### Commit Checklist (MANDATORY — do these every time before `git commit`)

1. `gofmt -w` on all changed `.go` files
2. `go build ./...` passes
3. Ensure `~/go/bin/golangci-lint` is on PATH (built with the project's Go version)
4. `git commit` (NO `--no-verify` — EVER)
5. If hook fails: fix the issue, re-stage, commit again

### Pre-commit Hook (`scripts/lint-fix.sh`)

The pre-commit hook runs `golangci-lint` on staged Go files. It works in two passes:

1. **Auto-fix pass**: `golangci-lint run --fix` fixes formatting issues (gofmt, imports) in the working tree, then re-stages the fixed files.
2. **Verify pass**: `golangci-lint run` (no `--fix`) confirms no remaining issues. If issues remain, the commit is blocked.

When a commit fails due to lint:
- Read the error output to identify the issues (usually gofmt formatting or `usetesting` lint).
- Fix the issues in your code (e.g., run `gofmt -w <file>` for formatting, replace `context.Background()` with `t.Context()` in tests).
- Re-stage and commit again.

The hook uses `--new-from-rev` to only flag issues introduced by the current branch (not pre-existing issues in the codebase).

**Hook setup:** Run `make setup` to configure git hooks (sets `core.hooksPath` to `.githooks/`). This uses a relative path so it works in worktrees too. After creating a worktree with `git worktree add`, run `scripts/worktree-init.sh` to ensure hooks and tooling are configured.

## Guidelines

**Database integrity comes first, for every database.** SchemaBot runs in front of everything from a vibe-coded weekend experiment to a tier-0 production system, and it treats them all the same way: the integrity of the database behind it outranks convenience, speed, and feature scope. Do not frame anything, in code, docs, or review, in terms of "databases that matter" or shortcuts that are "fine for a small database". Every database matters, and a change that would be unsafe in front of production is unsafe everywhere. When a tradeoff pits integrity against anything else, integrity wins.

**Every release is safe to upgrade to from any earlier one.** Nobody has to follow our release cadence. An install can jump from a release months old straight to the latest tag, and in gRPC mode it can roll its control plane and its data planes in either order and stay mixed for a long time. The one exception is a boundary [docs/release.md](docs/release.md) names, such as the storage time zone pin, which builds on either side must cross with a stop-then-start rather than a roll. So a feature never depends on an earlier release having been deployed first: "ship the release that does X everywhere, then the one that does Y" describes our own rollout, not anyone else's. Each change has to be safe when it lands in the same upgrade as everything before it, beside a plane of any older version:

- **A removed config key still parses.** Retire it rather than delete it: the server accepts the key, ignores it, and logs a startup warning that names it and says to delete it. Startup fails on a retired key only when ignoring it would quietly replace a choice the operator made about how their databases are changed, and then the error names the key and the remedy, as the removed `spirit` run settings do.
- **An absent value means "not stated", never a choice.** An older plane cannot send a field it does not know, and on the wire a false bool or an empty string looks the same as a field never sent. When a value decides whether data is kept, make "not stated" distinguishable from both answers, and on "not stated" keep the older plane's behavior.
- **What a removed mechanism looked after stays safe without it.** When a release retires a background job or a code path, whatever it used to handle is at worst left for an operator to clean up, at the cost of disk or a manual step and never of data, and the release notes say how.

**Write simple, plain English with proper grammar.** This applies everywhere people read our words: PR comments, check summaries, CLI output, error messages, logs, docs, code comments, identifiers, commit messages, and PR titles and descriptions. Prefer a short, human-readable explanation over a clever or compressed one. Use real dictionary words, and write full sentences with a clear subject and verb. Don't coin words or force a verb into an adjective. For example, write "the tables it never started", not "the unbegun tables". If a phrase only works as a coinage or as jargon the reader has to decode, rewrite the sentence.

In a message, also name who acts ("SchemaBot refuses the apply", not "the apply is refused" when the reader needs to know who refuses it). Point each pronoun at one thing named just before it, in the same number: after "Freezes are scheduled", write "before the first freeze starts", not "before it starts". Don't leave out a verb the reader has to fill in, as in "and so is a start". Read the rendered preview aloud before you commit it. `TestRenderedPreviewsReadAsPlainEnglish` (UX-17) fails on a preview sentence with more than three clause breaks, and `TestRenderedPreviewsDoNotSpliceClausesWithADash` fails on one that joins two clauses with a dash. Review catches the rest.

| Write | Not |
|---|---|
| An apply that starts before the freeze keeps running through it. During the freeze, SchemaBot refuses the `apply`, `start` and `cutover` commands. | Apply before it starts, and let the change finish: while it holds, the apply is refused, and so is a `start` or `cutover` the change still needs. |

**Terminology:** NEVER use the word "migration" in code, comments, CLI output, or error messages. ALWAYS use "schema change" instead.

**"schema change" is never hyphenated.** In prose — PR comments, check summaries, CLI output, error messages, docs, code comments — write "schema change", never "schema-change".

This holds **including where it modifies a noun**: "the schema change engine", not "the schema-change engine". That is a deliberate departure from the usual compound-adjective rule, which would hyphenate it. "schema change" is a fixed term in this product and it does not split, so do not "correct" the unhyphenated attributive form back — in either direction, in review or in a docs pass.

Constructions that only read correctly when hyphenated are rewritten rather than hyphenated:

| Write | Not |
|---|---|
| a logger scoped to this schema change | a schema-change-scoped logger |
| a PR with no schema changes | a no-schema-changes PR |
| restarts part-way through a schema change | restarts mid-schema-change |

The rule is about prose only. Identifiers keep whatever form they need: file and script names (`scripts/generate-schema-change.sh`), CLI subcommands, external URLs, generated markdown anchors, and test fixture values are left alone. So is the literal inside a longer word: `VSchema-changed` is a different term and is not a hit.

`make check-terminology` (`scripts/check-terminology.sh`) enforces this in CI on every PR, docs-only ones included. It strips URLs and anchor targets, matches only at a word boundary, and allowlists the identifiers above by value, so a new legitimate hyphenated identifier means extending that allowlist, not weakening the rule.

**"cutover" is one word.** In docs, PR comments, check summaries, CLI output, and error messages, write "cutover", never "cut over", "cuts over", or "cut-over". The `schemabot cutover` command, the `cutover_policy` setting, and the `waiting_for_cutover` state all spell it as one word, so the prose around them does too. Code comments and test messages are not held to it, and neither is an engine's own flag or log text, such as Spirit's `--cut-over-threshold`.

"cutover" is a noun, so a sentence that needs a verb is reworded around it rather than split:

| Write | Not |
|---|---|
| each target's cutover runs as soon as its copy is ready | each target cuts over as soon as its copy is ready |
| SchemaBot will run the cutover for `eu` next | SchemaBot will cut over `eu` next |
| the apply can never reach its cutover | the apply can never be cut over |
| the cutover GTID position | the cut-over GTID position |

"cutting over" is the one exception: it is the name of the `cutting_over` state that the PR comment and CLI show, so it stays when it names that state.

`make check-terminology` enforces this on every markdown file in CI, the generated TEMPLATES.md included, and on AGENTS.md outside this Terminology section. It blanks URLs and inline code spans first, so a link or a quoted flag is not a hit. Text the docs do not preview, and whether "cutting over" names the state or is used as a verb, is left for review to catch.

**A message names the fix, never someone else to ask.** Every message SchemaBot shows a person, and every doc, states the next step as something the reader does: the setting to change, the privilege to grant, the command to run, or where the cause is logged. Never send the reader to another person to act for them. The reader may be the one who runs SchemaBot, and for them a pointer to someone else is a dead end. It also reads as enterprise software talking down to its users.

| Write | Not |
|---|---|
| Turn on `direct_execution` for it in the SchemaBot server config, then plan again. | Ask whoever runs SchemaBot to turn on `direct_execution`. |
| If it keeps failing, the cause is in the SchemaBot server log. | If it keeps failing, whoever runs SchemaBot can find the cause in the server log. |
| Add the database to the server config. | Ask an operator to configure the database. |

`make check-terminology` enforces this on every tracked file, TEMPLATES.md included, outside this Terminology section. It matches a sentence that hands the step to whoever runs SchemaBot, and one that asks or contacts "a", "an" or "your" admin or operator. "The operator" is not a hit: code comments use it for the reader.

**Driver terminology:** A *driver* is the operator worker that claims an apply via `FOR UPDATE SKIP LOCKED`, holds its lease (`LeaseOwner` / `LeaseToken`), and *drives* it to a terminal state. Use *driver* (noun) and *drive* (verb) — not *worker* — in new code, comments, logs, docs, and tests for the lease-holding goroutine and the work it performs. This is distinct from the **Go MySQL driver** (`github.com/go-sql-driver/mysql`, `database/sql/driver`): always refer to that as the "Go MySQL driver" or "SQL driver" and keep it import-qualified so the two senses never collide.

**OSS-ready code:** Never reference internal company names or proprietary details in code or comments.

**GitHub is one code host adapter.** SchemaBot is meant to run behind other code hosts and review tools too, and from the CLI against a PR. The decisions every surface needs (planning, apply admission, merge gate state, storage) must not depend on GitHub, so a second adapter reuses them rather than copying tier-0 logic. Only the adapter (`pkg/github`, `pkg/githubmanifest`, `pkg/webhook`) and its wiring (`pkg/serve`, `pkg/cmd`) may import GitHub code; the `code-host-neutral` depguard rule in `.golangci.yaml` enforces this. When a GitHub handler needs a new decision, write it as a function that returns a value in a host-neutral package, and keep only the rendering and posting in the adapter. The rule lists three existing exceptions in `pkg/api`; move them out, never add to them.

**Functions stay under the complexity limit.** `pkg/analyzers/complexity` fails when a function passes cyclomatic complexity 15, or when a function already over it gains a branch. The limit is the one NASA sets for safety-critical software ([NPR 7150.2D SWE-220](https://swehb.nasa.gov/spaces/SWEHBVD/pages/105709643/SWE-220+-+Cyclomatic+Complexity+for+Safety-Critical+Software)): 15 or lower, with every exceedance reviewed and justified. Its `baseline.txt` records today's functions over the limit, and a PR that adds to it is the review. Don't add branches to one: put the new work in a helper with its own name, or turn a chain of branches into a table. Regenerating the baseline (`go test ./pkg/analyzers/complexity -update`) to admit growth or a new function over the limit is a deliberate exception that the PR summary must justify. The test also fails when a function shrinks or leaves the list, so run it after any change that lowers complexity and commit the smaller baseline with it.

### Runtime Invariants

[docs/invariants.md](docs/invariants.md) is the canonical registry of the MUST-statements that make SchemaBot safe in front of tier-0 databases. It is organized into families — merge gating (MG), apply state machine (ST), ownership and leases (OW), control operations (CO), operator surfaces (UX), recovery (RC), review and validation (RV), authorization (AZ), and availability (AV) — and each entry states the rule, what breaks if it is violated, and where it is enforced. Every entry describes shipped behavior, not intent.

**Before changing safety-relevant code, read the invariants that govern it.** Anything touching check state, apply state transitions, lease claims, control requests, reconciliation, DDL classification, authorization, or the drive loop is governed by at least one entry. Find them first — the failure mode of these paths is not a wrong answer, it is a confidently wrong one that unblocks a merge or half-changes a database, and a change that reads correct in isolation can still dissolve an invariant that spans two files.

**Cite the invariant by ID** in the PR summary and in review findings, so a reviewer can check the change against the stated rule instead of re-deriving it. "This preserves MG-5" and "this violates CO-2 — the failed request is retried forever" are both reviewable claims; "this is safe" is not.

When a change interacts with an invariant, one of these is true, and the PR should say which:

- **It upholds it.** Nothing further is needed beyond a test that would fail if it stopped holding.
- **It extends the enforcement** to a new engine, dialect, or path. The invariant text usually needs no change — check whether its *Enforced:* line still names where enforcement lives.
- **It establishes a new invariant.** Add the entry in the same PR. Give it the next ID in its family, state the rule and an *Enforced:* line naming where enforcement actually lives, and prefer a completeness test over the relevant registry to a hand-maintained list, so the next regression fails CI instead of review. Add a *Breaks if violated:* line where the consequence is not obvious from the rule; most entries do not need one and do not have one.
- **It weakens or removes one.** This is a deliberate safety decision, never a side effect. Say so explicitly at the top of the PR summary with the reasoning, and update or delete the entry in the same PR — an invariant the code no longer honors is worse than no entry at all, because reviewers rely on the registry being true.
- **It moves the enforcement without changing it.** Renaming, moving, splitting, or merging a file or package named in an `*Enforced:*` line is not a behavior change, but it makes the registry wrong. Update the citation in the same PR. This is the likeliest way an entry rots, precisely because nothing about the change looks safety-relevant, so it is the case least likely to prompt anyone to open the registry.

**An enforcement pointer can be wrong in two ways, and only one of them is obvious.** It can dangle, naming a file that no longer exists. It can also resolve cleanly to the wrong file, when enforcement moved and the old file stayed behind, or when the pointer was mistaken to begin with. The first is mechanical. The second needs someone to ask whether the named file actually contains the mechanism the entry describes, which is the question worth asking whenever you touch a pointer: not "does this path exist" but "is this still where the rule is enforced".

**Reviewing:** check the diff against the invariants its blast radius touches, not only against the ticket. An invariant broken silently is the most expensive class of defect here, since the registry is what future reviewers will trust. If a PR summary claims an invariant holds, verify the claim in the code rather than accepting it.

## Area rules

Rules that apply to one part of the codebase live in `.agents/rules/`, as plain markdown any agent can read. Before changing code in an area, read its file. Read [aws.md](.agents/rules/aws.md) before any deploy or teardown, even one that changes no code. Never run `terraform destroy` directly, and get the user's approval before destroying any AWS infrastructure. Each file also lists the paths it covers in its frontmatter, so tools that load rules by path can load it only where it applies; for Claude Code, `.claude/rules/agents` and `.claude/skills/pull-requests` are symlinks to these files, never copies.

**Agent instructions never assume one coding agent.** SchemaBot is worked on with many agents, so everything an agent needs lives in AGENTS.md or `.agents/`, in plain markdown. A tool-specific folder such as `.claude/` holds only links into `.agents/`, never rules or skills of its own.

- [go.md](.agents/rules/go.md): errors, logging, comments, state comparisons, resource cleanup, concurrency and database connections, for every Go and proto file.
- [go-tests.md](.agents/rules/go-tests.md): the four test layers, how CI runs them, and how to write a test.
- [engines.md](.agents/rules/engines.md): SQL parsing, fixing the engine upstream, Spirit and the Vitess fork, and lint finding wording.
- [storage-schema.md](.agents/rules/storage-schema.md): SchemaBot's own storage schema and how it bootstraps.
- [control-operations.md](.agents/rules/control-operations.md): what every operator control operation must provide.
- [user-facing-text.md](.agents/rules/user-facing-text.md): docs, CLI GIFs, user-facing messages, and keeping the skill and guides in sync.
- [invariant-entries.md](.agents/rules/invariant-entries.md): how to write an entry in `docs/invariants.md`.
- [aws.md](.agents/rules/aws.md): deploying and destroying AWS infrastructure.

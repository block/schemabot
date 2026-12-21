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

## Test Architecture

Four test layers, each with its own make target:

- **Unit** (`make test-unit`, `./...` plus the Python tests under `scripts/`) — No containers, no network. Fast. Tests individual functions and packages with `-race`, and the shell scripts the test targets run.
- **Consumer module** (`make test-consumer-module`, `e2e/consumermodule/`) — No containers, no network, no build tags. A nested Go module that embeds schemabot the way a host binary does, pinning its own OpenTelemetry SDK, whose semconv schema is newer than the one schemabot compiles against, to prove the public startup surface tolerates version skew. Runs in the Unit Tests CI job. Module-boundary tests belong here.
- **Integration** (`make test-integration`, `-tags=integration ./...`) — A mix of Docker containers (MySQL via testcontainers) and in-process server/gRPC components. Tests cross-package interactions without requiring a full deployment. Lives in `pkg/` and `integration/`.
- **E2E** (`make test-e2e`, `-tags=e2e ./e2e/...`) — Full docker-compose stack. All components (SchemaBot server, MySQL instances) are real containers — nothing is in-process or mocked. Tests the CLI against a running system. Lives in `e2e/local/` and `e2e/grpc/`.

Integration tests are the workhorse — most test coverage lives here since they're cheaper to run than full e2e. E2E tests are more expensive (docker-compose setup/teardown) but essential for validating the CLI against a real running system. Robust automated tests across all layers are the only safe way to evolve SchemaBot.

CI mirrors local dev — every CI test job runs make targets, not bespoke commands. Each job runs its single corresponding target, and the three sharded jobs are the exception. The Unit Tests job splits the Go packages across parallel runners through `scripts/ci/unit-shard-packages.sh`, running `make test-unit-go` on each, and its `other-packages` shard also runs `make test-unit-scripts` and `make test-consumer-module`. The Integration job splits the packages across parallel runners and leaves out the LocalScale packages that have their own job; the LocalScale job splits its tests across shards and runs each through `scripts/ci/run-localscale-shard.sh`. Both give Go a timeout below the job's so a hung test panics with a goroutine dump naming the culprit. The LocalScale job additionally streams per-test output, so a shard killed before Go's timeout still shows which tests had started; keep anything that buffers to EOF, such as `tail`, out of that pipeline. `make test-integration` and `make test-localscale` each run everything in one pass on the make target's own timeout, so a CI-only timeout will not necessarily reproduce locally.

## Git

- **Always verify the active branch before starting work.** The deployed code may be on a feature branch (e.g., a worktree), not `main`. Before implementing, check which branch has the code you're building on: `git log --oneline <branch> -- <relevant-file>`. Never branch from `main` for features that depend on unreleased work — branch from (or commit directly to) the active development branch.
- **Branch names must describe the work.** Use `<your-handle>/<short-topic>` — the topic being the change itself, in words a reviewer recognizes (`.../reaper-lease-gate`, `.../pull-api-rate-limit`). A branch name is a permanent label: it is what shows up in the PR list, in CI job names, in `git log --graph`, and in every link back to the work months later. Generated or placeholder names (`claude/intelligent-moser-4a453a`, `feature-1`, `patch-2`, a bare ticket id) say nothing, so every reader has to open the diff to find out what the branch is. When a tool creates the branch for you, rename it before the first push (`git branch -m <new-name>`); if it has already been pushed, push the new name and delete the old remote branch.
- **Never bypass pre-commit hooks.** Do not use `--no-verify` or `core.hooksPath=/dev/null`. If the hook fails, fix the issue.
- **Every PR summary follows [.github/pull_request_template.md](.github/pull_request_template.md).** GitHub fills it in only for PRs opened in the browser; `gh pr create --body` and `--body-file` skip it. So start the body from that file, keep its section headings, and delete its comments and the sections that do not apply. Upgrade notes always stays, with "None" when there is nothing to do.
- **PR titles are conventional commits: `<type>(<scope>): <sentence>`.** The type is `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `ci`, `build`, `chore`, or `deps`, and the scope is required: the user-facing area from *Commit Message Scopes* below, else the package or config key the change is about (`postgres`, `drop_tables`), else, for a change with no product area, `agents`, `readme`, `ci`, or `deps`. The sentence says what the change does in words a reviewer understands without the diff, opens with a lowercase word or a code span (put a proper noun such as PostgreSQL later in the sentence), and has no trailing period: `fix(postgres): drop the invalid index left behind when a build fails on the table's data`. A plain sentence with no prefix is a malformed title, however well it reads. The merge queue squashes, so the title becomes the commit subject on `main`, where it can no longer be fixed. Pass `--title` explicitly to `gh pr create`, never `--fill` or a commit subject. After creating the PR and after every retitle, run this check: it prints the title so you can read it against the change, and exits nonzero when the form is wrong or `gh` fails:

  ```bash
  title=$(gh pr view <n> --json title --jq .title) &&
    printf '%s\n' "$title" &&
    { printf '%s\n' "$title" | grep -Eq '^(feat|fix|docs|refactor|perf|test|ci|build|chore|deps)\([a-z0-9_-]+\)!?: [a-z0-9`-].*[^.]$' ||
      { echo "PR title is not in the required form" >&2; false; }; }
  ```

- **PR summaries should be concise** — a short paragraph or bullet list highlighting key changes and why, not low-level implementation details. Do not include test plans, checklists, or verification details. Never reference internal company details (specific database names, staging environments, team names, internal URLs, deployment hostnames, org names, or test repo names) in PR titles or descriptions — this is a public OSS repo.
- **Keep each paragraph of a PR summary on one line.** GitHub renders every line break in a PR body, so a paragraph whose sentences sit on separate lines shows as a stack of lines with no paragraph spacing. Separate paragraphs with a blank line. Lists, tables, and fenced blocks keep their own lines, and so do rendered previews inside `<details>`.
- **Every PR summary carries an ASCII diagram when the change has a shape to show.** Any change to flow, architecture, state transitions, concurrency, lifecycle, or ownership gets one, so a reviewer sees the new behavior without reconstructing it from the diff. Skip it when the change has no such shape — a comment, a test, a copy edit, a dependency bump — or when the shape is small enough that one sentence states it in full, such as a one-line predicate change. Beyond that, "the prose covers it" is not a reason to skip: a flow that takes a paragraph to describe is one the reviewer needs to see.
- **Show before and after when the change rewrites behavior rather than adding it.** Complex state changes and reworked logic are where the contrast carries the point: an after-diagram alone leaves the reviewer to hold the old behavior in their head and spot the difference themselves, which is exactly the step where a reviewer misses that a transition moved or a branch went away. Label the two, and draw them to the same shape and node order so the difference between them is the only thing that stands out. Anchor the pair in one concrete example — a realistic input run through both versions — rather than in the mechanism: boxes labelled with roles (cause, remedy, state A, state B) show how the change works and leave what an operator would actually have seen for the reviewer to work out, which is the step the diagram exists to remove. Drawn from an instance, the difference is a fact the reviewer can check against the tests rather than a claim to take on trust. A state diagram is a fine form for this as long as it traces the one apply, not the whole transition graph:

  An apply is 40% through copying `orders` into its shadow table when the operator sends `cancel`.

  ```
  Before                                After

  ┌──────────────────────┐              ┌──────────────────────┐
  │ running              │              │ running              │
  │ copy 40%             │              │ copy 40%             │
  └──────────┬───────────┘              └──────────┬───────────┘
             │ cancel                              │ cancel
             ▼                                     ▼
  ┌──────────────────────┐              ┌──────────────────────┐
  │ cancelled            │              │ releasing            │
  │ _orders_new left on  │ ✗ orphan     │ _orders_new moved to │
  │ the target           │              │ pending drops        │
  └──────────────────────┘              └──────────┬───────────┘
                                                   │ quarantined
                                                   ▼
                                        ┌──────────────────────┐
                                        │ cancelled            │
                                        │ target clean         │
                                        └──────────────────────┘
  ```
- **A before/after pair is checkable when it does four things.** Pick whatever form makes the effect visible — a flow, a state diagram, a timeline, a ruler against a limit, rendered output side by side — and then:
  1. Draw both halves in that same form.
  2. Name the example's inputs in the sentence above the diagram.
  3. Mark on the diagram where the old behavior goes wrong and where the new one differs.
  4. When the change is to what users see, follow the diagram with each version's verbatim output; the UX rule below says how to include it.
- **Align the diagram in a second pass.** Put every diagram in a fenced code block (outside one, Markdown collapses the whitespace the alignment depends on), then re-read the finished block as a grid and fix the columns: box borders and corners line up column-for-column, a box is as wide as its widest content, and every connector meets the edge it points at. Ragged box lines are harder to read than no diagram, and they are invisible while writing one — checking is a separate pass over the rendered result, not something to trust to the first draft.
- **UX changes show the rendered result, collapsed.** When a PR changes what users see (PR comments, check summaries, CLI output), embed the new rendering in the PR summary inside collapsed `<details>` blocks — one per scenario, using the TEMPLATES.md preview output where one exists — so reviewers see the actual UX without checking out the branch. When the change rewrites output that already exists, include the prior rendering as well, in its own collapsed block beside the new one, so the before/after pair has both halves. Links to TEMPLATES.md anchors are not a substitute; the rendering belongs in the summary itself.
- **A rendered preview has to render.** A PR comment or check summary *is* markdown, so wrapping its preview in a fenced code block shows the reviewer the source, asterisks and all, instead of the output the change is about. Paste it as bare markdown inside the `<details>`, with a blank line after `</summary>`, and keep any fences the output itself carries. Terminal output is the exception and stays fenced, because the fence is what preserves its spacing. Balanced fences are not the check: read the pushed summary and confirm that bold, inline code, lists, and rules came out as formatting rather than as punctuation.
- **Agent PR disclosures belong at the bottom.** When an agent writes or updates a PR summary/body, put the agent disclosure line after the summary content, not at the top.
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

**Docs cite exported names and repo paths.** A doc names the exported entry point, such as `storage.MaxWebhookEventAttempts`, and a repo path such as `pkg/tern/grpc_client.go`, so a rename or a move shows up as a failure rather than a stale sentence. When the behavior sits behind an unexported name, describe the behavior, or cite the exported function that reaches it. `make check-docs-refs` (`cmd/docrefs-check`) runs in CI on every PR. In `docs/**/*.md`, the top-level README, and `pkg/**/README.md`, it checks that a backticked repo path or relative link exists, and that a qualified name such as `state.FullKeyRangeShard` is declared in a package of that name. A package name the module shares with a package it imports, such as `grpc`, is skipped. Fenced code blocks are skipped. A reference that is meant to point outside this checkout, such as a path in an operator's own repository, goes in `cmd/docrefs-check/allowlist.txt` with the reason.

**Keep CLI GIFs in sync.** When changing CLI output, formatting, prompts, keybindings, defaults, or workflows shown in a CLI GIF, update the affected fixtures and regenerate the affected GIFs in the same PR. Use production command handlers and templates with fictional fixture data, keep the accompanying documentation consistent, and visually check SQL formatting, headers, controls, timing, clipping, and completion. Regenerate only the GIFs affected by the change.

**Every CLI GIF draws the same terminal.** Render it through a page that loads `assets/src/terminal-theme.js`, the shared terminal colors, and style the page with that file's colors rather than hex values of its own, so a new GIF matches the rest. To change the look, change that file and render every CLI GIF again.

**User-facing messages do the work so the reader doesn't have to.** Every PR comment, check summary, and CLI message should cost the reader as little thought as possible and end in something they can do now. When the next step depends on state SchemaBot can read (whether an apply is running, who holds a lock, whether the PR merged), look it up and render only the case that applies. Don't list every case and leave the reader to work out which is theirs, and don't send them to go find something SchemaBot already knows. Name the action directly: the command to run, the PR to look at, or what to wait for and what to do once it happens. If the lookup fails, log it and render wording that is still true and still actionable without it. Then use as few words as possible: one short sentence per fact, no hedging, nothing the heading already says.

**One sentence per fact, never a semicolon chain.** A message that joins clauses with semicolons makes the reader parse it to find the part they can act on. Write the cause, then the next step, each as its own sentence: "The table is not rewritten. Raise the limit to run it", not "no table rewrite; raise the limit". A semicolon separates list items only. A wrapped cause goes in parentheses before the next step, "The sample could not start (%w). Run docker start to retry", never spliced in with a colon, "start sample: %w. Run docker start to retry". Text another program wrote, such as a MySQL error, stays as it was written. `TestRenderedPreviewsUseSentencesNotSemicolonChains` (UX-12) fails on a chained line in TEMPLATES.md, so a new message gets a preview. `TestMessagesUseSentencesNotSemicolonChains` (`pkg/sentencecheck`) does the same for every string literal outside a log call. Its `written` list holds text another program wrote.

**The CLI and the PR comment tell the same story.** An operator watches one apply from both, and a percent, a row count, or a state that reads one way in the terminal and another on the PR makes them doubt both. When the two surfaces show the same fact, derive it once (in `pkg/presentation`, or `pkg/ui` for formatting) and have each surface render that result. Only markup, layout, and what fits on the surface may differ. Never re-derive the fact on one side. When one surface has to read differently, say why in a comment where it diverges. Where the agreement can be checked, pin it with a test that renders the same input through both surfaces, and state it as an invariant (UX-5, UX-6, UX-7, UX-8).

**Every engine tells the same story.** Copying rows, building an index, verifying a copy, catching up, cutover, stop, and revert are phases every engine goes through, and an operator who runs schema changes on more than one engine should see each phase named the same way, with its figures in the same place, whichever engine runs it. Have the engine report its progress as engine-agnostic facts, and render those through the shared reading (`presentation.ReadInFlightTable` for a table in flight) rather than adding an engine branch to a surface. An engine with a phase no other engine has, such as a concurrent index build, adds it to the shared reading so both surfaces render it, and adds a case to `TestInFlightTableReadsTheSameOnEverySurface`.

**User text in CLI errors is never built from `fmt.Errorf("%s: %w")` chains.** An error the operator reads carries its own sentences, as a typed error with a `UserMessage()` (`usermsg.Messager`) that ends in the next action. The CLI's printer shows the outermost such message alone and drops every wrap prefix above it, so wrap with context for the logs freely. Register a new implementer in `userMessageRegistry` (`pkg/cmd/commands/user_message_test.go`), which holds its message to that shape.

**Database integrity comes first, for every database.** SchemaBot runs in front of everything from a vibe-coded weekend experiment to a tier-0 production system, and it treats them all the same way: the integrity of the database behind it outranks convenience, speed, and feature scope. Do not frame anything, in code, docs, or review, in terms of "databases that matter" or shortcuts that are "fine for a small database". Every database matters, and a change that would be unsafe in front of production is unsafe everywhere. When a tradeoff pits integrity against anything else, integrity wins.

**Every release is safe to upgrade to from any earlier one.** Nobody has to follow our release cadence. An install can jump from a release months old straight to the latest tag, and in gRPC mode it can roll its control plane and its data planes in either order and stay mixed for a long time. The one exception is a boundary [docs/release.md](docs/release.md) names, such as the storage time zone pin, which builds on either side must cross with a stop-then-start rather than a roll. So a feature never depends on an earlier release having been deployed first: "ship the release that does X everywhere, then the one that does Y" describes our own rollout, not anyone else's. Each change has to be safe when it lands in the same upgrade as everything before it, beside a plane of any older version:

- **A removed config key still parses.** Retire it rather than delete it: the server accepts the key, ignores it, and logs a startup warning that names it and says to delete it. Startup fails on a retired key only when ignoring it would quietly replace a choice the operator made about how their databases are changed, and then the error names the key and the remedy, as the removed `spirit` run settings do.
- **An absent value means "not stated", never a choice.** An older plane cannot send a field it does not know, and on the wire a false bool or an empty string looks the same as a field never sent. When a value decides whether data is kept, make "not stated" distinguishable from both answers, and on "not stated" keep the older plane's behavior.
- **What a removed mechanism looked after stays safe without it.** When a release retires a background job or a code path, whatever it used to handle is at worst left for an operator to clean up, at the cost of disk or a manual step and never of data, and the release notes say how.

**Keep the agent skill in sync with the commands it teaches.** [skills/schemabot](skills/schemabot/SKILL.md) is what agents read to drive SchemaBot. When adding, removing, or renaming a PR comment command, CLI command, or flag, or changing who should run one, update the skill in the same PR: its examples and [command policy](skills/schemabot/references/command-policy.md). `TestAgentSkillCommandsParse` and `TestAgentSkillCommandPolicy` in `pkg/cmd` fail when an example no longer parses or a PR comment command has no policy row. Keep the skill free of deployment-specific names, like the rest of the repo.

**Review the agent skill like a safety gate.** Agents follow the skill as written, on users' credentials, so a wrong instruction does harm even when every example parses. Examples: telling an agent to reapply a change that was rolled back on purpose, to bypass a stuck check, or that a command is safe when it is not. Its [command policy](skills/schemabot/references/command-policy.md) is what keeps an agent from running production commands or destructive flags itself. A change that loosens it is a deliberate safety decision, never a side effect. Loosening means moving a command from hand-over to post, dropping a never-post rule, or widening when an agent may go ahead. Say so at the top of the PR summary with the reasoning, as for weakening an invariant, and update `expectedPolicy` in `TestAgentSkillCommandPolicy` in the same PR so the change shows in the diff. Tightening the policy needs no such note. Check behavioral claims in the skill against the code and [docs/invariants.md](docs/invariants.md) rather than restating them from memory.

**Keep the schema intelligence guide in sync with the API.** When changing the request or response payloads, field semantics, filters, limits, or availability of `GET /api/databases`, `POST /api/pull`, `GET /api/status`, `GET /api/history/{database}`, `GET /api/plans`, `GET /api/plans/{plan_id}`, `GET /api/progress/apply/{apply_id}`, `GET /api/logs`, `GET /api/logs/{database}`, or `GET /api/locks`, update [docs/schema-intelligence.md](docs/schema-intelligence.md) in the same PR. Update the affected explanations and request/response examples, including catalog, lint, and deployment-specific payloads. Changes to the corresponding CLI commands or rendering must also update the guide's command/output examples. Every command example must have matching visible output; use fictional values and the actual response types or CLI formatters.

**Keep a doc in sync with the code it describes.** A Go comment of the form `// Documented in docs/<file>.md (<section>); update it in the same change.` marks code that a doc describes, such as a constant, an option or an exported entry point. Change that code and you update the doc in the same PR. Docs cite exported identifiers and file paths, never unexported names, and a value copied from a constant is written beside the constant's name, so a rename is found by search. [docs/embedding.md](docs/embedding.md) is an example.

**Write simple, plain English with proper grammar.** This applies everywhere people read our words: PR comments, check summaries, CLI output, error messages, logs, docs, code comments, identifiers, commit messages, and PR titles and descriptions. Prefer a short, human-readable explanation over a clever or compressed one. Use real dictionary words, and write full sentences with a clear subject and verb. Don't coin words or force a verb into an adjective. For example, write "the tables it never started", not "the unbegun tables". If a phrase only works as a coinage or as jargon the reader has to decode, rewrite the sentence.

In a message, also name who acts ("SchemaBot refuses the apply", not "the apply is refused" when the reader needs to know who refuses it). Point each pronoun at one thing named just before it, in the same number: after "Freezes are scheduled", write "before the first one starts", not "before it starts". Don't leave out a verb the reader has to fill in, as in "and so is a start". Read the rendered preview aloud before you commit it. `TestRenderedPreviewsReadAsPlainEnglish` (UX-17) fails on a preview sentence with more than three clause breaks, and review catches the rest.

| Write | Not |
|---|---|
| Apply early enough for the change to finish before the freeze starts. During the freeze, SchemaBot refuses the apply and any `start` or `cutover` the change still needs. | Apply before it starts, and let the change finish: while it holds, the apply is refused, and so is a `start` or `cutover` the change still needs. |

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

**An entry is a principle, not a case log.** Before adding text to an entry, ask whether the rule as written already covers your case. It usually does, which means the disposition is *upholds* and at most the `*Enforced:*` line changes. Keep instances of the rule, rationale, carve-outs, and coding conventions out of entry text: reasoning belongs in the PR summary, and rules about writing code belong in this file. Entries are a few sentences, so an addition that runs to a paragraph is a case rather than a principle.

**An invariant is a rule every engine holds to.** State it without naming a dialect, an engine, a SQL state, or a configuration key. Engines belong in the sentences that say *how each one upholds the rule*, and in the *Enforced:* line — never in the rule itself. AV-9 is the shape: the rule is that the startup bootstrap never destroys SchemaBot's own storage, and MySQL and PostgreSQL then appear only as the two different mechanisms that achieve it.

This interlocks with the paragraph below, and running the two together is the test worth applying before adding any entry: **state the rule engine-agnostically and ask whether it is true on every engine today.** If it is not — because only one dialect implements it — then the agnostic form is aspirational and the entry does not go in. Rewriting it truthfully is the other half of the trap, because the honest version is a page of one dialect's mechanism in a registry that carries none. An entry that fails both ways is not an invariant yet, however real the behavior is. Per-dialect behavior belongs where it can be stated precisely and checked: the option's documentation, a comment where the value is defined, and a test over the validation that enforces it.

Do not add aspirational entries. If the behavior is not enforced in shipped code, it belongs in a design doc or a TODO, not in the registry. Process-level engineering rules (how we write and review code) belong in this file, not there.

### PR Self-Review Bar

Before handing a PR to the user, review it the way an operator will experience it during an incident:

- **Invariants first.** Identify which entries in [docs/invariants.md](docs/invariants.md) the change touches and state, per *Runtime Invariants* above, whether it upholds, extends, establishes, or weakens each one.
- **Safety gates first.** GitHub Check Runs are a tier-0 SchemaBot safety feature. Any code that creates, stores, reconciles, or aggregates check state must fail closed. Storage uncertainty, GitHub API uncertainty, ownership ambiguity, or in-flight apply ambiguity must never be converted into a passing check.
- **Check Run vs stored check state.** Use precise terms. A GitHub Check Run is the visible object on the PR commit. Stored check state is SchemaBot's database record used to decide what Check Run to create or update. Comments, logs, tests, and docs should make clear which one is being changed.
- **TOCTOU review.** For async flows, webhooks, reconciliation, and background watchers, ask what happens if the latest commit on the PR branch changes, another pod writes first, an apply starts or finishes concurrently, or a rollback changes the target schema. Use conditional storage updates, ownership identifiers, and final state reloads where stale workers could otherwise overwrite newer state.
- **Started applies remain authoritative.** Once an apply has started, a later PR commit that removes the schema change must not make the aggregate check pass by cleanup alone. Example: commit A adds a column and starts an apply; commit B removes that column before the apply finishes. The stored state must continue to block merge until an operator reconciles the target environment.
- **Logs must answer the triage question.** Error and warning logs on critical paths should include the identifiers an operator needs: repo, PR, head SHA when relevant, environment, database type, database, apply ID or identifier, check ID or Check Run ID, and the operation being attempted. For apply/operation/task logs, build these with the `LogAttrs()` helpers (see *Go Style → Logging*) rather than hand-listing identifiers.
- **GitHub requests are a shared budget, so price them at the largest repository.** One App installation's rate limit covers every pull request in every repository it serves, and a delivery that spends too much stops required checks from posting everywhere. Before adding a GitHub read to a webhook, check, or plan path, estimate its cost per delivery in the largest repository SchemaBot serves: files read, times directory levels walked, times commits compared, times how often the path runs per push. A read per changed file, or per directory level of one, is an outage at monorepo scale even when every test and the development deployment look fine, because neither has a monorepo's file count or push rate. Answer questions about many files with one request that covers them all (the PR diff, a recursive tree) and keep per-file reads to schema inputs (AV-15). A new delivery path that reads GitHub per changed file gets a case in `TestE2EGitHubRequestsDoNotGrowWithNonSchemaFiles`. After a release reaches staging, compare `schemabot.github.requests_total` by operation and `schemabot.github.rate_limit.remaining` with the previous release before promoting it.
- **An upgrade never needs a new GitHub App permission.** Installs upgrade without changing their App, so a change that needs a permission they do not already grant ships behind a server config key that is off by default, and with the key on but the permission missing it serves PRs as it would with the key off and logs which permission is missing (AV-17). Mark the permission optional in [docs/github-app-setup.md](docs/github-app-setup.md) and name the key there; `TestGitHubAppPermissionsAreRequiredOrGatedByConfig` fails otherwise. Say in the PR summary that turning the key on needs the permission, so the release notes carry it ([pre-tag check 6](docs/release.md#6-new-github-app-permissions)).
- **A removed server config key is retired, never deleted.** Server config parsing rejects unknown keys, so deleting a key makes every server that still sets it fail to start, and an install can upgrade straight from a release that still documented it. Keep the key parsing, ignore it, and warn at startup, as *Every release is safe to upgrade to from any earlier one* under *Guidelines* says; see [Removed or renamed config keys](docs/release.md#1-removed-or-renamed-config-keys).
- **Metrics are for what can go haywire; logs are for what is rare.** Add a new instrument only when its subject has enough volume for a rate, a trend, or a threshold to mean something and you would alert on it — retry storms, claim contention, throttling, error rates on a hot path. Log a rare dangerous branch well instead; when it should be countable, the answer is usually a new status or reason value on an existing hot-path counter rather than a counter of its own. Several existing counters predate this bar, so don't extend the pattern by copying a neighbor. When a metric does earn its place, the operator action it implies should be obvious from its name, attributes, and nearby code comments or docs. The reasoning, and which existing counters are the exception, is in [Adding New Metrics](pkg/metrics/README.md#adding-new-metrics).
- **Readability is a review gate.** Extract named helpers for compound state predicates, separate error handling from state decisions, and keep comments focused on invariants and operator-facing behavior. Avoid clever SQL, dense boolean expressions, and control flow that requires reconstructing the state machine in your head.
- **Tests must prove documented behavior.** If a PR summary or docs mention an edge case, add focused tests for it or explicitly call out why it cannot be tested in this layer. Prefer integration-style webhook/storage tests for check-run lifecycle behavior.

### Control Operations

Every operator control operation (stop, start, cutover, cancel, revert, skip-revert — and any new ones) must provide, on every engine:

- **A durable request path.** Record the request in storage (`apply_control_requests`) before acknowledging it, and have the driver consume it from storage. A pod restart, lease handover, or webhook redelivery must never lose an acknowledged command. In-memory flags are per-drive optimizations layered over the durable record, never the source of truth.
- **Comment rotation when the effect lands.** When the operation takes effect on a still-active apply, the comment observer posts a fresh progress comment at the bottom of the PR timeline and freezes the superseded comment into a collapsed details block pointing at its successor — operators look at the bottom of the PR for the effect of the command they just issued, not at an older edited comment. The rotation signal must be durable and cross-pod safe (recorded on the tracked comment row, e.g. `posted_phase`), so a fresh observer on a later drive claim rotates at most once per recorded signal value. Rotation exists to surface an operator's command: when the same apply state is also reachable without one (e.g. skipping-revert via revert-window expiry), gate the rotation on the operator-origin signal — the durable control request — so routine applies transition in place. Operations that resolve directly to a terminal state (e.g. cancel) surface through the terminal summary comment instead, which already lands at the bottom of the PR — do not rotate on top of it.
- **Engine-agnostic rotation signals.** Key rotation on apply state (`pkg/state`) or other engine-agnostic stored fields, not engine-specific metadata, so every engine gets the same PR UX.

**Engine-agnostic interfaces:** The engine interface (`pkg/engine`), tern proto (`pkg/proto`), and API types (`pkg/apitypes`) must not contain engine-specific fields (e.g., PlanetScale branch names, Spirit checkpoint details). Use generic `Metadata map[string]string` fields for engine-specific data. Engine-specific types belong in the engine package (e.g., `pkg/engine/planetscale/`). The `engine-neutral` depguard rule in `.golangci.yaml` keeps engine imports out of these packages.

**Never silently fail:** Prefer returning errors over silently swallowing them. If a function encounters a condition it can't handle, return an error — don't log and continue. Callers should decide how to handle errors, not the callee. The `Canonicalize` / `FormatDDL` functions in `pkg/ddl/format.go` are an exception: they are best-effort display formatters where returning the original string on parse failure is acceptable.

**Error early, never swallow.** Functions must return errors, not log and swallow them. A function that logs an error and returns void forces every caller to silently proceed as if nothing went wrong — this leads to corrupted state and subtle bugs. Patterns to avoid:
- `func doThing() { if err != nil { log(err) } }` — should be `func doThing() error`
- `if err != nil { log(err); continue }` in loops — return error unless the iteration is truly independent (e.g., polling different databases where one failure should not block others)
- `_ = someFunc()` — never discard errors; check and propagate them
- Background goroutines that cannot return errors to callers should transition to an error state (e.g., `dr.Error`) and return, not silently continue with partial results

**Do not conflate causes in one branch.** Avoid guards like `if err != nil || value == nil` when the two cases have different meanings, severity, or log fields. Separate handling is always better for triage: operators should be able to tell whether storage failed, a row was missing, ownership changed, or an invariant was violated. This also avoids misleading logs such as `"error": nil`.

**Do not dedupe unrelated branches with `||`.** A shared implementation is only better when the reasons for taking the branch are the same. If different engines, states, or modes need the same action for different reasons, prefer separate branches that call a shared helper, or extract a named policy helper that explains why the cases belong together.

**Name compound predicates.** When a conditional combines several checks, especially state-machine checks or 3+ boolean terms, consider extracting a small helper with a behavior-focused name. Keep error handling separate from state predicates so the caller can log or return the right cause, and the helper can read like the invariant being checked.

**Wrap errors with context:** Always wrap errors with `fmt.Errorf("context: %w", err)` instead of returning bare `err`. The context should include *what was being done* and *key identifiers* — not just the method name. For example, `fmt.Errorf("proxy query %s: %w", query, err)` tells you which query failed, while `fmt.Errorf("exec query: %w", err)` just restates the function name. Include the data that will help someone debug the issue from the error message alone.

**Info logging on critical paths:** Add `slog.Info` logging at key decision points and state transitions in critical-path code (server startup, request handling, background processors). Logs should include relevant identifiers (org, database, keyspace, branch) so operators can trace the flow. Don't log in hot loops or purely internal helpers — focus on boundaries and state changes.

**No silent branch cases.** Every `continue`, `return`, or early-exit in a conditional branch must have a log statement explaining why. Use `slog.Debug` if the case is expected and frequent (e.g., polling loops), `slog.Warn` if it indicates a surprising or degraded condition. Never silently skip work — someone debugging a production issue needs to see why a code path was taken. This includes:
- `if !ok { return }` after helper calls — the helper must log, or the caller must
- `if err != nil { continue }` in loops — always log the error before continuing
- `_ = someFunc()` — never discard errors silently; log them even if the operation is best-effort
- Fallback branches (e.g., "assume changed on error") — log why the fallback was taken

**No ambiguous log messages.** Log messages must state what *will* happen, not what *might* happen. During a sev, operators need to know the impact immediately — "may be blocked" wastes time investigating whether it actually is. Use definitive language: "check gate will block PR applies" not "PR applies may be blocked".

**Never render untrusted error strings in PR-/operator-facing markdown.** Raw error text — dial failures, DSN fragments, hostnames, IPs, driver internals — leaks internal infrastructure detail into a public PR comment and can break table layout. In PR comments, check summaries, and previews, show a fixed sanitized line (e.g. `"diff failed (see the server logs)"`) and log the raw error server-side with the deployment/target identifiers so the root cause is still triageable. When a short summary must include caller-influenced text, sanitize it first — collapse newlines, neutralize the `|` cell separator, and clamp to the column width (see `sanitizeSummaryCell` in `pkg/webhook/plan_drift.go`). This is a corollary of *error early, never swallow*: the error is still surfaced (in logs), just never rendered raw to a public surface.

**No bug references in code:** When fixing a bug, write code and tests as if the correct behavior always existed. Don't add comments like `// this is where the bug was`, `// regression test for #123`, or `// without this fix, X breaks`. The git history has the context. Code and test comments should describe *what* and *why*, not the history of what was wrong.

**No "what changed" comments:** Don't add comments explaining what was removed, moved, or changed. Comments like `// Previously this was X, now it's Y` or `// The first progress poll transitions to the correct state` describe the change, not the code. If the code is clear without the comment, omit it. The git diff shows what changed.

**No PR/issue links in code comments.** Don't reference GitHub issues or PRs (e.g., `// fixes #147`) in code comments — they go stale and provide no value to future readers. The git history links commits to issues; code comments should describe *what* and *why*, not *when* or *which ticket*.

**Preserve useful comments.** When moving or refactoring code, move the relevant comments with the code or update them to match the new structure. Delete comments only when they are truly out of date, misleading, or redundant after the change. Comments that explain operational behavior, invariants, or rationale should not be dropped just because the code moved.

**No fragile comments.** Don't include specific counts, thresholds, external project names, or implementation details that will go stale when the code changes. For example, `// 100k rows` will be wrong when someone changes the count. `// uses the misk pattern` means nothing to someone who doesn't know misk. Comments should describe *intent* — the *what* and *why* — not restate the code or reference external context that may not persist.

**No `nolint` directives.** If a linter flags code, change the code. `pkg/analyzers/nolint` fails on any `//nolint` comment.

**A lint finding's message says what is wrong; its suggestion says what to change.** Keep the two apart on every engine. A finding SchemaBot will not fix for the operator is only actionable with the advice, and the advice is what the operator reads first, so burying it inside the message — or leaving it off on one dialect — gives the same schema defect a different UX depending on the database behind it. Carry the linter's own `Suggestion` through rather than composing one here, and where a rule has a MySQL and a PostgreSQL implementation, both either offer advice or neither does. `TestSuggestionParityAcrossEngines` (`pkg/lint/suggestion_parity_test.go`) enforces that over every rule the PostgreSQL audit's source can report, so a rule added without a cross-engine case fails rather than quietly diverging.

Wording follows the engine that already states the rule, with one exception: advice whose reasoning is false on the other engine is restated, not copied. Spirit explains a primary-key prefix by way of InnoDB's clustered index; PostgreSQL has no such thing, so that case gives the reason that holds there.

**Instant DDL terminology:** In MySQL, "instant DDL" has a specific meaning — `ALTER TABLE` operations that only modify metadata (e.g., adding a column with `ALGORITHM=INSTANT`). `CREATE TABLE` and `DROP TABLE` are **not** instant DDL even though they complete quickly. Don't describe them as instant in code or comments.

### SQL Parsing: Real-Parser Requirement

All SQL statements processed by SchemaBot **must be parseable by the dialect's real parser**. For the MySQL family (MySQL/Vitess/Strata) that is the TiDB parser (via Spirit's `statement.New()` and `statement.ParseCreateTable()`); for PostgreSQL it is libpg_query (via the `pkg/ddl` `StatementParser` obtained from `ParserForDialect`). This is a hard requirement, not a best-effort behavior, and the same discipline applies to both grammars.

- **Do not** add fallback logic (e.g., `strings.Split(content, ";")`) when the parser fails. If a statement cannot be parsed, that is an error that must be surfaced to the caller.
- **Do not** silently skip unparseable statements with patterns like `if err != nil { continue }` unless the error is an expected type-filtering condition (e.g., `ParseCreateTable` returning an error for an `ALTER TABLE` statement).
- Schema files are expected to contain DDL valid for their target dialect. If the dialect's parser cannot handle a valid construct, that is a bug to fix in the parser dependency (the TiDB parser / Spirit, or libpg_query), not something to work around with string splitting.

### Upstream First: Fix the Engine, Not the Consumer

The rule above is one instance of a general one. **When a change reaches into a dependency's territory, first ask whether the fix belongs in the dependency.** Parser semantics, DDL diffing and canonicalization, schema introspection, progress and checkpoint state, and anything that has to know how an engine works internally are the domain of [`block/spirit`](https://github.com/block/spirit) and [`block/pg-sprite`](https://github.com/block/pg-sprite), not of SchemaBot. Both are ours to change. A fix that lands upstream fixes every consumer, gets the engine's own test suite behind it, and stays correct when the engine evolves. A fix that lands here has to re-derive the engine's behavior from the outside and breaks the next time the engine changes it.

Prefer the upstream change whenever it makes consumption simpler: a new exported function or option, a typed error instead of an error string to match on, a field on a status or result struct instead of a value to infer, a hook where SchemaBot currently peeks. Shortcuts that reach around the dependency are brittle by construction and are the last resort, not the first draft:

- parsing the engine's log lines or error text to recover a fact the engine already knows
- re-implementing part of its parser, differ, or introspection on our side, or string-manipulating DDL it already parses
- copying a private helper out of it instead of asking for it to be exported
- inferring engine state from side effects (table names, sentinel rows, timing) instead of from an API

When the upstream fix is right but cannot wait for a release, land the smallest workaround here with a comment stating what upstream capability retires it, and open the upstream change in the same sitting so the workaround has an expiry. The Vitess fork (see *Vitess Dependency*) follows the same rule for the code we carry on top of upstream Vitess.

## AWS Infrastructure

- **Always deploy from the worktree you're working in.** The deploy script uses `git rev-parse --show-toplevel` to resolve paths, so it builds whatever code is in your current working tree. Verify with `pwd` and `git branch --show-current` before deploying.
- **Always commit before deploying.** The Docker image is tagged by commit SHA — uncommitted changes are easy to lose and make it unclear what was deployed.
- **Never run `terraform destroy` directly.** Use `deploy/aws/scripts/destroy.sh` which requires explicit confirmation.
- **Always get user approval** before destroying AWS infrastructure, even when asked to "clean up" or "start fresh".
- Use the canonical scripts for all AWS operations. Two deployment layouts exist: `deploy/aws/` (single-env) and `deploy/aws-multi-env/` (multi-env with separate staging/production instances). Each has the same scripts:
  - `scripts/bootstrap.sh [-y]` — create/update all infrastructure
  - `scripts/deploy.sh [--skip-build]` — build and deploy new image
  - `scripts/destroy.sh` — tear down all infrastructure (always interactive)
  - `scripts/bootstrap-planetscale.sh` — bootstrap PlanetScale database (multi-env only)

## Go Style

### Testing

- **Always use testify** (`require` and `assert` from `github.com/stretchr/testify`) in tests. Never use raw `if err != nil { t.Fatalf(...) }` patterns.
  - Use `require` for preconditions and setup where failure should stop the test.
  - Use `assert` for verification checks where you want all assertions to run (e.g., checking multiple fields).
  - Lint bans raw `Fatal` and `Fatalf` calls only in the packages already converted to testify; the `forbidigo` exclusion in `.golangci.yaml` names them. The rule applies to every package, whether lint enforces it there yet or not.
- **Use `t.Context()`** instead of `context.Background()` or `context.TODO()` in tests. This ties the context to the test lifecycle — the context is cancelled when the test ends. Test helper functions that need a context must accept `*testing.T` and use `t.Context()` — never `context.Background()`. **Exception: cleanup code** (`t.Cleanup` callbacks and deferred functions that run after the test finishes) must use `context.Background()` because `t.Context()` is already cancelled by the time cleanup runs.
- **Prefer integration tests** with MySQL testcontainers over unit tests when possible.
- **No `time.Sleep` for readiness waits.** Never use a fixed sleep to wait for a server or service to be ready. Instead, poll with a deadline (e.g., retry a health check endpoint in a loop with a short sleep between attempts). For testcontainers, use built-in wait strategies.
- **All timeouts must hard-fail.** Every operation in test code must have a bounded timeout (max 30s for any single operation). When a timeout fires, the test must fail immediately with a clear error — never silently continue or hang. No test should ever run longer than 30s for a single operation. Use `context.WithTimeout` and `require.NoError` on the result.
- **Use named polling deadlines.** When a test waits for async work and there is no case-specific reason for a custom duration, use the closest shared or package-level polling deadline constant instead of inline `30*time.Second` / `time.After(30 * time.Second)`. Use the constant for the correct test layer; `e2e/testutil.PollDeadline` is for real `e2e/` tests, not package-level integration tests such as `pkg/webhook/*_e2e_test.go`.
- **Explain scenario tests.** New E2E tests, webhook E2E tests, and integration tests for operator-facing flows should have a concise human-readable comment above the test that explains the scenario being exercised and the expected safety/UX outcome. Describe the behavior as if it always existed; do not reference PRs, bugs, or implementation history.
- **Do not add negative regression tests for removed behavior.** When deleting an API, flag, fallback, route, or compatibility path, remove its tests and references instead of adding tests that assert the old behavior is gone. Those tests preserve dead concepts in the codebase and add review/maintenance noise. Cover the supported replacement behavior and any safety invariant that remains.
- **Reduce duplication.** Look for opportunities to extract shared helpers when the same pattern appears 3+ times. In tests, prefer small composable helpers over copy-pasting setup boilerplate.
- **Assert on specific values, not just existence.** Don't check `assert.NotEmpty(result)` when you know what the value should be. Verify the specific table name, column name, DDL content, and state. For example, check both `strings.Contains(ddl, "ADD COLUMN")` and `strings.Contains(ddl, "email")` — not just one. Vague assertions pass when they shouldn't and make failures harder to diagnose.
- **Seed enough test data to avoid races.** When testing progress or in-flight behavior, seed enough rows that the operation takes measurably longer than a poll interval. If Spirit can finish before the first progress poll, the test is racy. Use `testutil.SeedRows` with 500k+ rows for operations that need to be observed mid-flight.

### State Comparisons

- **Always use `pkg/state` constants and helpers** for state comparisons. Never use raw string matching (`strings.Contains(strings.ToUpper(s), "STOPPED")`).
  - Use `state.Apply.Stopped`, `state.Apply.Running`, etc. for apply states.
  - Use `state.IsState(s, state.Apply.Stopped)` for case-insensitive, normalized comparison (handles proto prefixes like `STATE_STOPPED`).
  - Use `state.IsTerminalApplyState(s)` to check if a state is terminal.

### Logging

- **Use the `LogAttrs()` helpers for apply/operation/task logs.** When a `*storage.Apply`, `*storage.ApplyOperation`, or `*storage.Task` is in scope, build the triage attributes with its `LogAttrs()` method instead of hand-listing identifiers:
  ```go
  logger.Error("failed to drive apply", append(apply.LogAttrs(), "error", err)...)
  ```
  The helpers (`pkg/storage/logattrs.go`) return the canonical triage set — apply/operation/task identifier, database, database type, environment, deployment, state, and (when set) repo, pr, external id(s), caller. This keeps key names consistent and lets a failed or stalled apply be triaged from logs alone. Append call-specific attrs (`"error", err`, etc.) after the spread, and don't repeat identifiers the helper already provides (avoid duplicate keys).
- **Never log the internal numeric row ID** (`apply.ID`, `op.ApplyID`, `task.ApplyID`) — it is confusable with the user-facing string identifier and is not a useful triage handle. Log the string identifier (`apply_id` = `ApplyIdentifier`), which the helpers already do. When only an `apply_operation` is in scope (parent apply not loaded), `ApplyOperation.LogAttrs()` is sufficient on its own.
- **The operation's own deployment is the routing key.** When a log is scoped to an `apply_operation` but uses the parent `Apply.LogAttrs()` (whose `deployment` is the apply's), also add `"operation_deployment", op.Deployment` — the two can differ.

### Imports

- **No re-exports or wrapper functions.** Don't create functions that just delegate to another package (e.g., `func FormatNumber(n int64) string { return ui.FormatNumber(n) }`). Callers should import the source package directly. Re-exports add indirection without value. Exception: wrappers that add transformation or special-case handling beyond a plain delegation are fine.

### Resource Cleanup

- **Database resources and Spirit objects** (`*sql.DB`, `*sql.Rows`, `*sql.Conn`, Spirit runners, services): **always** use `defer utils.CloseAndLog(x)` (from `github.com/block/spirit/pkg/utils`). Never use `defer func() { _ = x.Close() }()` — it silently discards errors.
- **HTTP response bodies**: use `defer resp.Body.Close()`. The `bodyclose` linter requires an explicit close on the response — `utils.CloseAndLog` doesn't satisfy it.
- **One owner closes a handle; redundant closers must not assert.** A handle (`*sql.DB` etc.) passed to a constructor that closes it in its own `Close()` is owned by that component — e.g. a store built with `New(db)` closes `db` when the service holding the store is closed. Assert `Close()` only on that sole owner. If a second site also closes the same handle — commonly a test's open-time `t.Cleanup`, registered so an early failure can't leak the handle — the two closers double-close it and the later one returns `sql: database is already closed`. That redundant close must discard its error with plain `_ = x.Close()` — do **not** use `utils.CloseAndLog` or an assertion (`require.NoError`) on it, since both would surface the guaranteed `sql: database is already closed` as a spurious teardown failure or as log noise. Only the sole owner asserts/logs its close; every redundant closer discards. This is the one sanctioned exception to the "never `_ = x.Close()`" and "always `utils.CloseAndLog`" rules above: prefer a single owner per handle, and use a redundant discarded close only for early-exit leak safety.

### Concurrency

- Use `wg.Go(func() { ... })` instead of `wg.Add(1); go func() { defer wg.Done(); ... }()`.
- For background goroutines that must outlive the request context, use `context.WithCancel(context.WithoutCancel(ctx))` to preserve context values (tracing) without inheriting the request deadline.
- Protect shared state with mutex: snapshot all fields needed from a struct in a single lock acquisition rather than multiple lock/unlock cycles.

### Database Connections

- Open SchemaBot-managed connections with `mysqlconn.Open()` or `postgresconn.Open()`, which normalize the DSN and require TLS for RDS targets. Reserve `postgresconn.OpenReloadable()` for the single long-lived storage pool. The linter rejects a raw `sql.Open` outside the connection packages, local test infrastructure, and the PlanetScale engine, which manages its own mTLS config.
- After opening a database with `mysqlconn.Open()`, `postgresconn.Open()`, or raw `sql.Open(...)`, always call `db.PingContext(ctx)` to verify the connection works (Go's sql driver lazy-loads connections). An immediately error-checked `db.Conn(ctx)` right after open also satisfies this rule — for a freshly opened pool it is equivalent to a ping, since the empty pool forces a real dial and auth handshake. Outside that right-after-open window `db.Conn(ctx)` can hand back an already-pooled connection and verifies nothing, so it is not a general ping substitute.
- Always backtick-quote SQL identifiers: `` USE `db` ``, `` SHOW CREATE TABLE `tbl` ``.
- **Never manipulate DSN strings with `strings.Replace`.** Use `mysql.ParseDSN()` / `cfg.FormatDSN()` from `github.com/go-sql-driver/mysql` to parse, modify fields, and re-serialize. String manipulation is fragile and breaks on DSNs with passwords containing `/` or other special characters.

### Spirit Integration

- Use `status.State.String()` for Spirit state names instead of maintaining a separate mapping function.
- Use `utils.CloseAndLog(runner)` for Spirit runner cleanup instead of `_ = runner.Close()`.
- Use `table.LoadSchemaFromDB(ctx, db)` (from `github.com/block/spirit/pkg/table`) to load all table schemas from a database instead of manual `SHOW TABLES` + `SHOW CREATE TABLE` loops. Pass `table.WithoutUnderscoreTables` to leave out Spirit's working tables. When code has to name a working table, such as to drop one, build the name with Spirit's naming functions in `github.com/block/spirit/pkg/utils` (`NewTableName`, `OldTableName`, `CheckpointTableName`) rather than matching a prefix or suffix, which also matches tables Spirit did not create.
- **Use `statement.New()` for DDL parsing** (from `github.com/block/spirit/pkg/statement`). Never hand-parse ALTER TABLE statements with string splitting — use Spirit's `AbstractStatement` which gives you `Table`, `Alter`, `Type`, and `Schema` fields. Use `statement.Classify()` for lightweight type detection without full parsing.
- **Use `ddl.ClassifyStatement()` for DDL type detection on MySQL-family SQL only.** Returns `(ddl.StatementType, tableName, error)` — handles the `Classify()` boilerplate (nil check, empty results). It classifies with the package's default parser (the TiDB/Spirit implementation), so it must never be used where the target's dialect is not fixed to the MySQL family: resolve the target's parser with `ddl.ParserForDialect` (or `LocalClient.statementParser` in `pkg/tern`) and call its `Classify` for anything dialect-sensitive. Use the typed constants (`ddl.StatementCreateTable`, `ddl.StatementAlterTable`, `ddl.StatementDropTable`) for branching, and convert between types and strings at storage/API boundaries via `ddl.StatementTypeToOp()` / `ddl.OpToStatementType()`.

### Vitess Dependency

- This project uses a fork of Vitess at [`github.com/block/vitess`](https://github.com/block/vitess), branch `release-24.0`, with per-shard sidecar database support for vtcombo.
- The fork is referenced via a `replace` directive in `go.mod`. When updating, point it at the fork's newest release tag in Go's form: `github.com/block/vitess v0.<minor>.<patch>`, for example `v0.24.6`. The fork tags each release twice on one commit (`v24.0.6` and `v0.24.6`); Go accepts only the `v0` form, because the module path has no `/v24` suffix.
- `e2e/consumermodule/go.mod` carries its own copy of that replace — replaces do not propagate across module boundaries — so bump both together. `TestReplaceDirectivesMirrorParent` fails if they drift.
- Bump the `FROM ghcr.io/block/vitess/vttestserver:v<upstream version>-mysql84` tag in `deploy/local/Dockerfile.localscale` with the `replace`, for example `v24.0.6-mysql84`, so both come from the same release tag. The vtcombo binary LocalScale runs comes from that image, not from `go.mod`. The fork's GHCR workflow publishes the image when the release tag is pushed, so wait for that build to finish before you bump.
- The fork adds three features on top of upstream Vitess release-24.0, plus smaller fork-only fixes (in vtgate and `sqlparser`) that this list does not enumerate; compare the fork's `release-24.0` with upstream's for the full set. Only the first feature is one schemabot links (via `go/vt/vttest`); the rest ship in the fork regardless, so they are still part of what a bump brings in:
  - vtcombo VReplication/OnlineDDL support, including the `--per-shard-sidecar` flag for vtcombo/vttestserver, which gives each shard its own `_vt_{keyspace}_{shard}` sidecar database — required for online DDL and VReplication to work correctly in multi-shard test environments.
  - The `ALLOW_CROSS_SHARD` vtgate query directive, which changes vtgate planning behaviour.
  - GHCR image publishing and arm64 vttestserver builds — this is where the `ghcr.io/block/vitess/vttestserver` image `pkg/localscale` pulls comes from.

### Storage Schema (Self-Bootstrapping)

SchemaBot's storage schema is self-bootstrapping via `EnsureSchema` (`pkg/api/ensure_schema.go`), which runs on every server startup before accepting traffic and routes to a per-dialect bootstrapper. On MySQL it reads all embedded SQL files from `pkg/schema/mysql/`, diffs them against the live database using Spirit, and applies any DDL needed — adding a new table or column to `pkg/schema/mysql/` is all that's needed; the next deploy picks it up automatically. On PostgreSQL (`pkg/api/ensure_schema_postgres.go`) it plans the embedded files from `pkg/schema/postgres/` through the PostgreSQL engine (pg-sprite), the same engine that runs schema changes on managed databases, and applies the plan one table at a time under the bootstrap advisory lock, so a new index is built with `CREATE INDEX CONCURRENTLY` and an index left invalid by a failed build is rebuilt. PostgreSQL convergence is additive-only: only new tables, added columns, and indexes the files declare run; a change to or removal of an existing object is logged and left alone. A change the engine would not run online, such as a `NOT NULL` column with no `DEFAULT` on a table that has rows, fails startup with the engine's reason, as do a constraint added to an existing table and a live index that is non-unique where the schema requires uniqueness. A boot whose storage already matches its files skips the engine's plan, which needs `CREATE` on the storage database for its scratch schema. Keep the two dialect directories in lockstep; the schema parity tests in `pkg/schema` pin this.

**Document every column you retire.** A column the code stops writing gets an entry under [Retiring a column](docs/storage-schema.md#retiring-a-column) in the same PR. The entry says what replaced the column, why it is still read, how to check that nothing is left in it, and what is lost if something is. Retire a column in the three steps that section lays out, and never assume an operator ran every release in between: OSS deployments skip releases.

### SQL Schema

- **Every CREATE TABLE** must use the canonical `SHOW CREATE TABLE` format that Spirit expects (see `pkg/statement.ParseCreateTable`): `ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci`.
- Use `BIGINT UNSIGNED AUTO_INCREMENT` for primary keys.
- **No redundant indexes.** A single-column index is redundant if it's a left-prefix of a composite index (e.g., `INDEX (a)` is redundant when `INDEX (a, b)` exists).

---
paths:
  - "**/*_test.go"
  - "e2e/**"
  - "integration/**"
  - "pkg/testutil/**"
  - "Makefile"
  - ".github/workflows/**"
  - "scripts/ci/**"
---

# Tests

## Test Architecture

Four test layers, each with its own make target:

- **Unit** (`make test-unit`, `./...` plus the Python tests under `scripts/`) — No containers, no network. Fast. Tests individual functions and packages with `-race`, and the shell scripts the test targets run.
- **Consumer module** (`make test-consumer-module`, `e2e/consumermodule/`) — No containers, no network, no build tags. A nested Go module that embeds schemabot the way a host binary does, pinning its own OpenTelemetry SDK, whose semconv schema is newer than the one schemabot compiles against, to prove the public startup surface tolerates version skew. Runs in the Unit Tests CI job. Module-boundary tests belong here.
- **Integration** (`make test-integration`, `-tags=integration ./...`) — A mix of Docker containers (MySQL via testcontainers) and in-process server/gRPC components. Tests cross-package interactions without requiring a full deployment. Lives in `pkg/` and `integration/`.
- **E2E** (`make test-e2e`, `-tags=e2e ./e2e/...`) — Full docker-compose stack. All components (SchemaBot server, MySQL instances) are real containers — nothing is in-process or mocked. Tests the CLI against a running system. Lives in `e2e/local/` and `e2e/grpc/`.

Integration tests are the workhorse — most test coverage lives here since they're cheaper to run than full e2e. E2E tests are more expensive (docker-compose setup/teardown) but essential for validating the CLI against a real running system. Robust automated tests across all layers are the only safe way to evolve SchemaBot.

CI mirrors local dev — every CI test job runs make targets, not bespoke commands. Each job runs its single corresponding target, and the three sharded jobs are the exception. The Unit Tests job splits the Go packages across parallel runners through `scripts/ci/unit-shard-packages.sh`, running `make test-unit-go` on each, and its `other-packages` shard also runs `make test-unit-scripts` and `make test-consumer-module`. The Integration job splits the packages across parallel runners and leaves out the LocalScale packages that have their own job; the LocalScale job splits its tests across shards and runs each through `scripts/ci/run-localscale-shard.sh`. Both give Go a timeout below the job's so a hung test panics with a goroutine dump naming the culprit. The LocalScale job additionally streams per-test output, so a shard killed before Go's timeout still shows which tests had started; keep anything that buffers to EOF, such as `tail`, out of that pipeline. `make test-integration` and `make test-localscale` each run everything in one pass on the make target's own timeout, so a CI-only timeout will not necessarily reproduce locally.

## Testing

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

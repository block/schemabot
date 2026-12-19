# Contributing to SchemaBot

Thank you for your interest in contributing to SchemaBot! We welcome bug reports, feature requests, and pull requests.

## Filing Issues

- **Bug reports**: Include steps to reproduce, expected behavior, and actual behavior.
- **Feature requests**: Describe the use case and why the feature would be useful.

## Submitting Pull Requests

1. Fork the repository and create a feature branch from `main`.
2. Make your changes. Follow the existing code style and conventions.
3. Add or update tests for your changes. Run the full test suite:
   ```bash
   make test
   ```
4. Ensure your code builds and lints cleanly:
   ```bash
   make build
   make lint
   ```
5. Open a pull request against `main` with a clear description of your changes.

## Code Style

- Use `gofmt` for formatting.
- Use [testify](https://github.com/stretchr/testify) (`require` and `assert`) in tests.
- Wrap errors with context: `fmt.Errorf("what was being done: %w", err)`.
- Never use the word "migration" — use "schema change" instead.

## Development Setup

```bash
make setup         # Configure git hooks
make demo-full     # Start local services, apply schema, seed data
make demo-vitess   # Instead, start a local sharded Vitess cluster
make test          # Run all tests (unit + integration + e2e)
```

`make demo-vitess` runs against [LocalScale](./pkg/localscale/README.md), which
answers the PlanetScale API over an embedded Vitess cluster, so Vitess changes
can be developed and tested without a PlanetScale account. It is an alternative
to `make demo-full`, not a step after it: each target resets the Compose stack
before starting its own services, and `demo-vitess` starts the server against a
Vitess cluster without applying a schema or seeding data, so the commands it
prints at the end are the demonstration. It builds the LocalScale image first;
`make build-localscale-image` builds it on its own.

### Preview a plan comment from real plans

A change to how plans render can be checked against real databases before it merges. Save the plans with the CLI, then render them through your branch's code:

```bash
schemabot plan -s schema/ledger --json > plans.json
go test ./pkg/cmd/commands -run TestReplaySavedPlans -count=1 -args -replay.plans "$PWD/plans.json" -replay.out "$PWD/comment.md"
go test ./pkg/cmd/commands -run TestReplaySavedPlans -count=1 -args -replay.plans "$PWD/plans.json" -replay.surface cli -replay.out "$PWD/cli.txt"
```

Use a CLI at least as new as the server that made the plans, since an older one drops fields it does not know. Pass absolute paths, since `go test` runs in the package directory. The `-replay.*` flags in `pkg/cmd/commands/plan_replay_test.go` match a deployment's comment, such as `-replay.environments` and `-replay.operations-at-once`. Plan output does not carry what ignore_namespaces kept out, so pass those directories with `-replay.ignored-namespaces`. With one environment, the replay renders a `plan -e` comment, and `-replay.requested-database` sets the `-d` that command named.

See [docs/architecture.md](./docs/architecture.md) for an overview of how SchemaBot works.

[docs/design/](./docs/design/) holds the design notes behind specific features: what was decided, the alternatives, and what a change to that code must preserve. Read the one that covers the code you are changing:

- [gRPC control edge cases](./docs/design/grpc-control-edge-cases.md): how stop, start and cutover requests travel between the control and data planes, and the checklist for changing them
- [Partition-aware index builds](./docs/design/partitioned-parent-index-flow.md): how an index on a partitioned PostgreSQL table is built one partition at a time
- [Target credential self-heal](./docs/design/target-credential-self-heal.md): the startup probe of each target, and how a rotated credential is picked up without a restart

## Docs

The README and the guides in `docs/` are also published as a website at [block.github.io/schemabot](https://block.github.io/schemabot/), along with an [llms.txt](https://block.github.io/schemabot/llms.txt) index for AI tools. A new guide needs an entry in both `nav` and `extra.descriptions` in `mkdocs.yml`. Run `make docs-site` to build the site locally. The build fails on a broken link or a guide missing from `mkdocs.yml`.

## Releases

Maintainers cut releases by pushing a `vX.Y.Z` tag. See [docs/release.md](./docs/release.md) for the process and the compatibility checks that run before a tag is published.

## License

By contributing to SchemaBot, you agree that your contributions will be licensed under the [Apache License 2.0](./LICENSE).

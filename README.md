<p align="center">
  <img src="./assets/schemabot-avatar.svg" alt="SchemaBot" width="140" />
</p>

<h1 align="center">SchemaBot</h1>

<p align="center"><b>The agent-first schema platform</b><br>Database schema changes, safe for autonomous agents at any scale.</p>

<p align="center">
  <a href="https://github.com/block/schemabot/actions/workflows/vulncheck.yaml?query=branch%3Amain"><img alt="Vulnerability Scan" src="https://github.com/block/schemabot/actions/workflows/vulncheck.yaml/badge.svg?branch=main" /></a>
  <img alt="MySQL: GA" src="https://img.shields.io/badge/MySQL-GA-brightgreen" />
  <img alt="Vitess: GA" src="https://img.shields.io/badge/Vitess-GA-brightgreen" />
  <img alt="PostgreSQL: beta" src="https://img.shields.io/badge/PostgreSQL-beta-yellow" />
</p>

<p align="center">
  <a href="./docs/vision.md">Vision</a> ·
  <a href="#the-pr-workflow">PR workflow</a> ·
  <a href="#from-your-terminal">CLI</a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#docs">Docs</a>
</p>

---

SchemaBot is declarative and GitOps-driven. Describe the schema you want in your repository, and SchemaBot works out how to get there. From a weekend project to a production fleet, agents and engineers change the schema from a terminal or a pull request, and SchemaBot enforces your policies and runs it safely. Destructive changes need an explicit opt-in, and guardrails live on the server, not in the agent's prompt.

Block runs its production schema change traffic on SchemaBot, across more than 700 databases, from small internal tools to the systems that move money.

## The PR workflow

[![SchemaBot PR workflow: plan, apply, progress, completion, checks, and merge](./assets/pr-workflow-demo.gif)](./docs/pre-merge-workflow.md)

[Walk through the illustrated PR workflow](./docs/pre-merge-workflow.md#the-pr-workflow-step-by-step)

## From your terminal

**Plan and apply a change.** Review the SQL, apply the change, and follow it to completion.

<img src="./assets/cli-plan-apply.gif" width="800" alt="Plan and apply a schema change through the CLI">

**Know your database fleet.** Explore live schemas, spot lint issues, and follow changes through their logs.

<img src="./assets/cli-ops.gif" width="800" alt="Inspect fleet status, follow one change, and read its logs">

[Get started with the CLI](./docs/cli.md) · [Explore your database fleet](./docs/schema-intelligence.md)

## Your policies, enforced

Review the proposed SQL before it runs. Configure who can apply it and which environments it must pass through.

| Protection | How it works |
|---|---|
| **Require a review before apply** | Enable the [review gate](./docs/configuration.md#review-gate) to require approval from a configured reviewer before PR changes run. The author's own approval does not count |
| **Prove the change in earlier environments** | Set the [promotion order](./docs/pre-merge-workflow.md#promotion-order), such as staging → production. PR applies are blocked until the earlier environment's check passes |
| **Keep destructive changes explicit** | Lint findings flag unsafe changes. Applying them requires acknowledgment of the exact plan; a changed plan needs a new acknowledgment |
| **Merge what is already live** | Configure SchemaBot's checks as [required checks](./docs/check-runs.md#branch-protection-setup). They pass when the managed live schema matches the PR, so unfinished changes cannot merge |

These are PR workflow gates. Direct CLI and API calls use [server permissions](./docs/auth.md); they do not require PR review or enforce promotion order.

These boundaries matter just as much for a coding agent as for a person. Give agents [schema context and scoped access](./docs/ai-agents.md) while keeping policy on the server. The [SchemaBot agent skill](./skills/schemabot/SKILL.md) teaches an agent the whole workflow and ships the boundaries with it.

## Quick start

Install with [Homebrew](https://brew.sh/) on Apple Silicon macOS or Linux:

```bash
brew install block/tap/schemabot
```

Other installation options are available from [Releases](#releases). From your application’s project directory, run:

```bash
schemabot init
```

![Choose a PostgreSQL sample, edit its schema, review and apply the change, then verify the result](./assets/init-sample-demo.gif)

The wizard offers a disposable sample database — MySQL, PostgreSQL, or a sharded Vitess cluster — or connects to your own MySQL or PostgreSQL database. It imports the schema into declarative `.sql` files, and verifies a no-change plan before it finishes. It reads your application's schema and never changes it. SchemaBot keeps its own plans and progress in a separate database, which can live on the same server. Make your first edit and run `schemabot plan` to preview changes. Run `schemabot apply` when you’re ready to apply them. [docs/init.md](./docs/init.md) walks through each step, including the flag form for agents and scripts.

For more local examples, see the [examples guide](./examples/README.md).

To run the PR workflow for your team, deploy the server from [Releases](#releases) (binary, container image, or Helm chart), then follow [docs/github-app-setup.md](./docs/github-app-setup.md) to wire up GitHub and [docs/configuration.md](./docs/configuration.md) for the server config. [`schemabot onboard`](./docs/github-app-setup.md#6-add-schemabotyaml-config-to-your-repository) pulls a live database's schema into a new declarative schema directory against that server, so you start from your real tables rather than writing them out by hand.

## Supported databases

| Database | Status | How changes run | Try it locally |
|---|---|---|---|
| MySQL | Generally available | [Spirit](https://github.com/block/spirit), with instant DDL where supported and online copying when needed | `schemabot init --sample --type mysql` |
| Vitess on PlanetScale | Generally available | [Deploy requests](https://planetscale.com/docs/vitess/schema-changes/deploy-requests), with per-shard progress | `schemabot init --sample --type vitess` |
| PostgreSQL | Beta | [pg-sprite](https://github.com/block/pg-sprite); see [what is not GA yet](./docs/postgresql.md#beta-status) | `schemabot init --sample --type postgres` |

Each sample is a disposable local database that needs nothing but Docker. The Vitess one brings up a sharded cluster, so you can watch a change land shard by shard without a PlanetScale account.

Follow progress, choose cutover timing, and pause, resume, cancel, or [roll back](./docs/rollback.md) where the engine supports it. Execution methods, throttling, and recovery differ by engine; the [capability matrix](./docs/engines.md) explains the choices. Spirit and pg-sprite also work on their own: you can [preview and run a MySQL change with nothing but Spirit, or a PostgreSQL change with nothing but pg-sprite](./docs/building-blocks.md).

## Docs

Start here:

- [Quick start](#quick-start): Try it on your machine
- [Initialize a database](./docs/init.md): Start from a database you already have
- [Pre-merge workflow](./docs/pre-merge-workflow.md): Take a schema change from your first edit to a merged PR
- [GitHub App setup](./docs/github-app-setup.md): Connect SchemaBot to your repositories
- [CLI guide](./docs/cli.md): Inspect your databases and run changes
- [Troubleshooting](./docs/troubleshooting.md): Guidance for using and operating SchemaBot
- [AI agents](./docs/ai-agents.md): Give your agent the schema, the plan, and clear boundaries, or drop in the ready-made [agent skill](./skills/schemabot/SKILL.md)
- [Engines](./docs/engines.md): See how changes run on [MySQL](./docs/mysql.md), [PostgreSQL](./docs/postgresql.md), and [Vitess](./docs/vitess.md)
- [Deployments](./docs/deployments.md): Choose where SchemaBot runs, from one machine to separate planes per network
- [Building blocks](./docs/building-blocks.md): Use Spirit and pg-sprite on their own, without SchemaBot
- [Configuration](./docs/configuration.md): Define database connections, environments, and rollout order
- [Authentication and authorization](./docs/auth.md): Set access rules for GitHub, the CLI, and the API
- [Embedding](./docs/embedding.md): Run SchemaBot as a Go library inside your own service

Every other guide is in [docs/](./docs/). For the bigger picture, read the
[vision](./docs/vision.md), the [safety invariants](./docs/invariants.md)
behind each change, and the [architecture](./docs/architecture.md). To help
build SchemaBot, see [Contributing](./CONTRIBUTING.md).

## Releases

Releases are published as binaries on the [GitHub Releases page](https://github.com/block/schemabot/releases), as container images at `ghcr.io/block/schemabot`, and, if you run Kubernetes, as a Helm chart at `oci://ghcr.io/block/charts/schemabot`.

Every release tag is deployed to production at Block. SchemaBot is pre-1.0, so read the release notes before upgrading: they describe compatibility changes.

See [docs/release.md](./docs/release.md) for how releases are cut and what is checked before a tag is published.

## Contributing

Contributors are welcome. See [CONTRIBUTING.md](./CONTRIBUTING.md).

For feature requests and bugs, [open an issue](https://github.com/block/schemabot/issues).

# Deployments

SchemaBot is one binary. Where you run it depends on two questions: which networks your
databases sit on, and which processes may hold which credentials. This page walks through
the topologies, from one developer machine to a fleet, and says when each one stops fitting.

![Four SchemaBot topologies: local only, one server, separate staging and production deployments, and a control plane with data planes](../assets/deployment-topologies.gif)

## Table of Contents

- [Pick a topology](#pick-a-topology)
- [Local only](#local-only)
- [One server](#one-server)
- [Separate staging and production deployments](#separate-staging-and-production-deployments)
- [Control plane and data planes](#control-plane-and-data-planes)
- [Combining topologies](#combining-topologies)
- [Embedding SchemaBot](#embedding-schemabot)
- [Running the server](#running-the-server)

## Pick a topology

| Topology | What runs | GitHub Apps | Pick it when |
|---|---|---|---|
| [Local only](#local-only) | The CLI and a local runtime on a developer machine | None | You are trying SchemaBot out, or one person or agent changes a database the machine can reach |
| [One server](#one-server) | One `schemabot serve` that takes webhooks and runs changes | One | A team wants plans and applies on its pull requests, and one server can reach every database |
| [Separate staging and production](#separate-staging-and-production-deployments) | One SchemaBot per environment | One per environment | Staging must never hold anything that can reach production |
| [Control plane and data planes](#control-plane-and-data-planes) | A control plane, plus a data plane next to each group of databases | One, on the control plane | Databases sit on networks the server can't reach, or their credentials must stay in those networks |

The topologies combine. Each deployment in a staging and production split can itself be a
control plane with data planes, and one server can run some databases itself while data
planes run others. See [Combining topologies](#combining-topologies).

## Local only

`schemabot init` runs SchemaBot on a developer machine, with no server and no GitHub. The CLI
starts a local runtime, which is the same server a deployment runs, listening on loopback
only. The runtime keeps its own state, either in a database it creates on your database
server or in a separate one you name.

Point it at a sample database in Docker, or at any database the machine can reach:

```console
$ schemabot init --sample --type mysql --non-interactive --json
$ schemabot plan -s schema -e development
$ schemabot apply -s schema -e development
```

This is the fastest way to see what SchemaBot does, and it is how an agent with a shell uses
it. Plans and applies run from the terminal, so nothing reviews them on a pull request. Move
to a server when your team wants that. See [Initialize a database](init.md) and the
[CLI guide](cli.md).

## One server

One `schemabot serve` process receives GitHub webhooks, posts plan comments and check runs,
keeps its state in its storage database, and runs each schema change itself. This is where a
team should start.

```yaml
storage:
  dsn: "env:SCHEMABOT_STORAGE_DSN"

databases:
  shop:
    type: mysql
    environments:
      staging:
        dsn: "env:SHOP_STAGING_DSN"
      production:
        dsn: "env:SHOP_PRODUCTION_DSN"

github:
  app-id: "env:GITHUB_APP_ID"
  private-key: "file:/run/secrets/github-app-key.pem"
  webhook-secret: "env:GITHUB_WEBHOOK_SECRET"
```

The server holds the GitHub App's key and every database credential, and it has to reach
every database. Both stop being acceptable at some point, usually for one of two reasons:

- Staging and production are separate trust zones, and nothing that runs staging should be
  able to touch production. Split by environment.
- A database is on a network the server can't reach, such as another account, region or
  VPC. Add a data plane there.

[GitHub App setup](github-app-setup.md) connects the server to your repositories, and
[Configuration](configuration.md#local-mode) covers the rest of the server config.

## Separate staging and production deployments

Each environment runs its own SchemaBot with its own GitHub App, its own storage and only that
environment's database credentials. Both Apps are installed on the same repositories, so every
pull request gets two sets of plan comments and two aggregate checks:
`SchemaBot (staging)` and `SchemaBot (production)`.

![Staging applies first, and production applies only after it reads a passing staging check from the trusted staging App](../assets/deployment-isolated-environments.gif)

The two deployments never talk to each other. They share only the repository and its check
runs:

- **Each one handles only its own environment.** `allowed_environments` scopes it. The staging
  deployment ignores `apply -e production`, and the production deployment ignores
  `apply -e staging`.
- **Production waits for staging through GitHub.** Before production applies, it reads the
  `SchemaBot (staging)` check from GitHub's Checks API. It accepts that check only when an App
  in `trusted-check-app-slugs` created it, so a check from anything else can't open the gate.
- **The merge needs both.** Require both aggregate checks in branch protection, so a pull
  request merges only once both environments are done.
- **One of them answers `help`.** Set `respond_to_unscoped: false` on one deployment so
  commands that name no environment get one reply, not two.

The staging deployment's config names only staging:

```yaml
storage:
  dsn: "env:SCHEMABOT_STORAGE_DSN"

allowed_environments:
  - staging
respond_to_unscoped: false

databases:
  shop:
    type: mysql
    environments:
      staging:
        dsn: "env:SHOP_STAGING_DSN"

github:
  app-id: "env:GITHUB_APP_ID"
  private-key: "file:/run/secrets/github-app-key.pem"
  webhook-secret: "env:GITHUB_WEBHOOK_SECRET"
  trusted-check-app-slugs:
    - schemabot-staging
    - schemabot-production
```

The production deployment's config is the same shape, with `production` in place of
`staging`, its own App's credentials, and the same `trusted-check-app-slugs` list. It leaves
`respond_to_unscoped` at its default. The complete reference is in
[Multi-Environment Deployment](configuration.md#multi-environment-deployment).

## Control plane and data planes

A deployment can split into two parts. The **control plane** talks to GitHub: it takes
webhooks, keeps plans, applies, locks and check state in its storage, and posts comments and
check runs. A **data plane** talks to the databases: it computes plans against the live schema
and runs the schema change. The control plane sends it work over gRPC and polls it for
progress.

![A PR comment apply: the control plane stores the apply and sends it to the production data plane, which runs Spirit on the database and reports progress back](../assets/deployment-control-data-plane.gif)

| | Control plane | Data plane |
|---|---|---|
| Talks to | GitHub, CLI and API callers, its data planes | The databases it serves |
| Holds | The GitHub App's key and webhook secret | That network's database credentials |
| Storage | Plans, applies, locks, checks, comments | The applies it runs |
| Runs | Webhooks, checks, comments and the driver that sends work out | Plans, and the engine that runs each change |
| Reaches a database | Never | Only the ones in its own config |

Put a data plane wherever the databases are: one per account, region or network boundary the
control plane can't cross. One control plane serves them all.

Both planes run the same released image. What makes a process a data plane is its config and
a gRPC port. The control plane routes each environment to a data plane through
`tern_deployments`, and names its target instead of carrying a connection string:

```yaml
# Control plane
storage:
  dsn: "env:SCHEMABOT_STORAGE_DSN"

databases:
  shop:
    type: mysql
    environments:
      staging:
        target: shop
        deployment: shop
      production:
        target: shop
        deployment: shop

tern_deployments:
  shop:
    staging: "schemabot-data-plane.staging.internal:9090"
    production: "schemabot-data-plane.production.internal:9090"

github:
  app-id: "env:GITHUB_APP_ID"
  private-key: "file:/run/secrets/github-app-key.pem"
  webhook-secret: "env:GITHUB_WEBHOOK_SECRET"
```

The production data plane has no `github` block. It holds the production database's
credentials and its own storage, and it starts with `GRPC_PORT` set and
`TERN_ENVIRONMENT=production`:

```yaml
# Production data plane
storage:
  dsn: "env:SCHEMABOT_STORAGE_DSN"

databases:
  shop:
    type: mysql
    environments:
      production:
        dsn: "env:SHOP_PRODUCTION_DSN"
```

A data plane that serves several databases resolves its targets with `target_resolver`
instead. See [gRPC Mode](configuration.md#grpc-mode).

Three things to plan for:

- **Secure the link.** SchemaBot adds no authentication or encryption to the gRPC connection.
  Restrict it with network policy, and use a service mesh with mTLS where you need one. See
  [Protect the other server connections](auth.md#the-trust-surfaces).
- **Upgrade the control plane first, usually.** The gRPC contract only ever adds fields, so a
  newer control plane works with older data planes. A release whose point is an engine or
  diffing fix is the exception: the data plane computes plans, so upgrade it first. See
  [Two planes, and deploy ordering](release.md#two-planes-and-deploy-ordering).
- **Give each data plane its own storage.** It records the applies it runs there and drives
  them from that record, so restarting a data plane doesn't lose one.

## Combining topologies

- **Some databases on the server, others on data planes.** Each database environment picks
  one route: a `dsn` runs on the server, a `target` and `deployment` go to a data plane. See
  [Hybrid Mode](configuration.md#hybrid-mode).
- **Separate environments, each with data planes.** The staging and production deployments
  above can each be a control plane with its own data planes. The split by environment still
  holds: the production control plane talks only to production data planes.
- **One environment across several data planes.** An environment's `deployments` map sends
  one apply to several data planes in a set order, with a rollout and cutover policy. See
  [Multi-Deployment Environments](configuration.md#multi-deployment-environments).
- **Several GitHub Apps on one server.** One process can serve repositories that belong to
  different Apps, such as one App per GitHub organization. See
  [Multi-App Routing](configuration.md#multi-app-routing).
- **Several deployments on one repository.** `tenant` gives each deployment a name that work
  commands must target with `-t`, so two deployments never act on the same command. See
  [Tenant-scoped command routing](configuration.md#tenant-scoped-command-routing).

## Embedding SchemaBot

A service can embed SchemaBot as a Go module and serve the data plane itself instead of
running the released image. Its owners then ship SchemaBot upgrades on that service's
release schedule, so expect the two planes to run different versions for longer. See
[Two planes, and deploy ordering](release.md#two-planes-and-deploy-ordering).

## Running the server

Every topology runs the same release:

- **Container image:** `ghcr.io/block/schemabot`, for any container platform.
- **Helm chart:** `oci://ghcr.io/block/charts/schemabot`, for Kubernetes.
- **Binaries:** on the [Releases page](https://github.com/block/schemabot/releases), and
  `brew install block/tap/schemabot` for the CLI.

A server needs a storage database (MySQL or PostgreSQL), its config file, and a way for
GitHub's webhooks to reach it. [GitHub App setup](github-app-setup.md#webhook-ingress) covers
webhook ingress, including forwarding to a laptop.

The API is open by default. With `auth` unset, anyone who can reach the server can read and
change your databases, and the webhook secret protects only `/webhook`. Before a server is
reachable from anywhere but your own machine, set up
[authentication](auth.md#connect-the-cli-and-api), or make only `/webhook` public and keep the
API on a private network.

# Deployments

SchemaBot is one binary. Where you run it depends on two questions: which networks your
databases sit on, and which processes may hold which credentials. This page walks through
the topologies, from one developer machine to a fleet, and says when each one stops fitting.

![Four SchemaBot topologies: local only, one server, separate staging and production deployments, and a control plane per environment with regional data planes](../assets/deployment-topologies.gif)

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
| [Control plane and data planes](#control-plane-and-data-planes) | Per environment, a control plane plus a data plane in each region or network | One per environment, on its control plane | Databases sit in several regions or networks, or their credentials must stay where they are |

The last topology builds on the one before it: each environment's SchemaBot splits into a
control plane and data planes. They also mix, so one server can run some databases itself
while data planes run others. See [Combining topologies](#combining-topologies).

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
  VPC. Split into a control plane and data planes.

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

Each environment's SchemaBot can split into two parts. The **control plane** talks to GitHub:
it takes webhooks, keeps plans, applies, locks and check state in its storage, and posts
comments and check runs. A **data plane** talks to the databases: it computes plans against
the live schema and runs the schema change. The control plane sends it work over gRPC and
polls it for progress.

Each environment gets its own control plane, set up like
[separate staging and production deployments](#separate-staging-and-production-deployments):
its own GitHub App, storage and `allowed_environments`. A control plane sends work only to its
own environment's data planes, so staging still holds nothing that can reach production.

![A PR comment apply: the production control plane stores the apply and sends it to the production data plane, which runs Spirit on the database and reports progress back](../assets/deployment-control-data-plane.gif)

| | Control plane | Data plane |
|---|---|---|
| Talks to | GitHub, CLI and API callers, its environment's data planes | The databases it serves |
| Holds | Its GitHub App's key and webhook secret | That network's database credentials |
| Storage | Plans, applies, locks, checks, comments | The applies it runs |
| Runs | Webhooks, checks, comments and the driver that sends work out | Plans, and the engine that runs each change |
| Reaches a database | Never | Only the ones in its own config |

**A data plane keeps running when its control plane is down.** It records each apply in its
own storage and drives it from there, so a schema change it has already started runs to
completion on its own. What waits for the control plane is whatever goes through it: new
applies, PR comments and checks, and commands such as stop or cutover. When the control plane
comes back, it reads the result from the data plane and settles its own record. The
Kubernetes e2e suite holds this by scaling the control plane to zero partway through a copy.

Both planes run the same released image. What makes a process a data plane is its config and
a gRPC port. The control plane routes its environment to a data plane through
`tern_deployments`, and names its target instead of carrying a connection string:

```yaml
# Production control plane
storage:
  dsn: "env:SCHEMABOT_STORAGE_DSN"

allowed_environments:
  - production

databases:
  shop:
    type: mysql
    environments:
      production:
        target: shop
        deployment: shop

tern_deployments:
  shop:
    production: "schemabot-data-plane.production.internal:9090"

github:
  app-id: "env:GITHUB_APP_ID"
  private-key: "file:/run/secrets/github-app-key.pem"
  webhook-secret: "env:GITHUB_WEBHOOK_SECRET"
  trusted-check-app-slugs:
    - schemabot-staging
    - schemabot-production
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

### Regional data planes

An environment whose databases run in several regions gets a data plane in each one, and one
control plane drives them all. A schema change is thousands of round trips to the database
over hours. The data plane makes them next to the database, so none of them pays cross-region
latency. Only instructions and progress cross regions, between the control plane and each
data plane. Each region's credentials stay in that region, and an outage in one region stays
there. If the control plane goes down, a region that is already running keeps running. Work
that waits on the control plane, such as starting the next region, waits until it is back.

![One production apply reaches data planes in three regions, under each cutover policy](../assets/deployment-regional-rollout.gif)

One apply becomes one operation per region. The environment lists its regions in a
`deployments` map, each one routed to its data plane through `tern_deployments`:

```yaml
databases:
  shop:
    type: mysql
    environments:
      production:
        deployment_order: [us-east, eu-west, ap-southeast]
        cutover_policy: rolling
        on_failure: halt
        deployments:
          us-east:
            target: shop
          eu-west:
            target: shop
          ap-southeast:
            target: shop

tern_deployments:
  us-east:
    production: "schemabot-data-plane.us-east.internal:9090"
  eu-west:
    production: "schemabot-data-plane.eu-west.internal:9090"
  ap-southeast:
    production: "schemabot-data-plane.ap-southeast.internal:9090"
```

- **Every region is planned at review time.** The regions hold the same schema, so the first
  region's plan is the reference, and a region whose plan differs blocks the merge.
- **`deployment_order` sets the order, and `cutover_policy` sets how the regions overlap.**
  A copy takes hours and is low risk; a cutover takes seconds and is where risk sits. Under
  every policy, a region's cutover runs only after every region before it has finished.

  | `cutover_policy` | When a region's copy starts |
  |---|---|
  | `rolling` (default) | Once the region before it has finished |
  | `barrier` | Once the region before it has finished copying and is ready for cutover |
  | `parallel` | Straight away, alongside every other region |

- **`on_failure` sets what a failure does to the regions after it.** `halt` (the default)
  holds them, `continue` lets them finish, and `pause` holds them until someone releases or
  stops the rollout. Any failure keeps the merge blocked.

[Multi-Deployment Environments](configuration.md#multi-deployment-environments) has the full
rules.

## Combining topologies

- **Some databases on the server, others on data planes.** Each database environment picks
  one route: a `dsn` runs on the server, a `target` and `deployment` go to a data plane. See
  [Hybrid Mode](configuration.md#hybrid-mode).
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

# SchemaBot on AWS

One script puts SchemaBot on your AWS account, connected to a GitHub App and a sample database, so a pull request that changes a schema file gets a plan comment.

```
aws login                                         browser: AWS sign-in
deploy/aws/scripts/bootstrap.sh --type postgres   (or mysql)
  ├─ RDS: one server with the shop sample and SchemaBot's schemabot database
  ├─ ECS Express Mode: SchemaBot with an HTTPS URL
  ├─ schemabot github create-app                  browser: Create, then Install
  │    └─ optional test repository with the shop schema
  └─ API token saved to the CLI profile aws
open a pull request on the test repository ─────► plan comment
```

## What it creates

| Piece | Details |
|---|---|
| SchemaBot | The `ghcr.io/block/schemabot` image on ECS Express Mode (ARM, 0.25 vCPU, 512 MiB), behind an HTTPS load balancer it provisions |
| Database | One RDS `db.t4g.micro` server, MySQL 8.4 or PostgreSQL 17, in the default VPC with no public address |
| `shop` | The sample database SchemaBot manages: `customers` and `orders`, the same tables `schemabot init --sample` creates. It is registered under the `staging` environment |
| `schemabot` | SchemaBot's own state, on the same server |
| Secrets Manager | The server config (passed in as `SCHEMABOT_CONFIG`), the database password, and the API token |
| GitHub App | Created in your browser by `schemabot github create-app`, with its webhook pointed at the service |

The API answers only to the token the script generates. `/webhook` and the health checks need none: GitHub signs every webhook.

**One server holds both databases.** That keeps the box cheap, and it is fine while SchemaBot manages one database. Before you point it at more, move SchemaBot's state to its own server, so no single database's server holds the state of every other.

## Before you start

- An AWS account, and the [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) signed in to it (`aws login`, or `aws sso login` for an SSO profile).
- [Terraform](https://developer.hashicorp.com/terraform/install) 1.10 or later.
- The `schemabot` CLI on your `PATH`.
- Optional: the [GitHub CLI](https://cli.github.com) (`gh`), signed in, so the GitHub setup page can create a test repository.

## Create the box

From the repository root:

```bash
deploy/aws/scripts/bootstrap.sh --type postgres
```

Use `--type mysql` for MySQL. The script asks before each Terraform apply; pass `-y` to skip the questions. `--region` picks the region (default `us-west-2`), and `--org` creates the GitHub App under an organization.

It takes about 15 minutes, most of it waiting for RDS. Along the way a browser opens twice: create the App, then install it on the repositories SchemaBot should watch. On the first page you can ask for a test repository with the shop schema in it.

At the end the script prints SchemaBot's URL and saves a CLI profile named `aws` with the API token (or prints the profile to add, if `~/.schemabot/config.yaml` already exists).

## Try it

On the test repository, edit `schema/orders.sql` (`schema/public/orders.sql` for PostgreSQL) to add a column, and open a pull request. SchemaBot comments with the plan, and `schemabot apply -e staging` in a PR comment applies it.

From the CLI:

```bash
schemabot status --profile aws
```

## Day to day

| Task | Command |
|---|---|
| Show logs | `deploy/aws/scripts/logs.sh` (`-f` to follow, `--since 2h`, `seed` for the seed task) |
| Run another image | `deploy/aws/scripts/bootstrap.sh --image ghcr.io/block/schemabot:v0.1.92` |
| Delete everything | `deploy/aws/scripts/destroy.sh` |

The box runs `ghcr.io/block/schemabot:latest` until you pass `--image`; the choice is saved in `deploy/aws/schemabot.auto.tfvars`, as are the engine, the region and where the GitHub App's credentials are. Re-running `bootstrap.sh` with no arguments brings the box up to date with this directory.

`destroy.sh` deletes the service, the database server with its data, and the secrets. It keeps the Terraform state bucket (`schemabot-terraform-state-<account>-<region>`) and the GitHub App; delete the App in its settings on GitHub.

## Cost

About $50 a month in `us-west-2`, billed while the box exists:

| Piece | ~$/month |
|---|---|
| Load balancer | 17 |
| RDS `db.t4g.micro` with 20 GB | 14 |
| Fargate, ARM, 0.25 vCPU | 7 |
| Public IPv4 addresses | 11 |
| Secrets Manager, logs | 1 |

## Troubleshooting

| Symptom | Check |
|---|---|
| The seed step fails | `deploy/aws/scripts/logs.sh seed` shows the database client's output |
| The service apply waits and then times out | `deploy/aws/scripts/logs.sh`: a server that can't reach its database or reads a bad config exits at startup and says why |
| No plan comment on a pull request | The App's **Advanced** settings page on GitHub lists recent deliveries to `/webhook` and their responses |
| `401 missing API token` from the CLI | Pass `--profile aws`, or set the profile's token as `bootstrap.sh` printed it |

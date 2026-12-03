# Run SchemaBot on AWS

`schemabot aws create` runs SchemaBot on your own AWS account, with a sample database named `shop` to try it on. You need the `schemabot` CLI, [Terraform](https://developer.hashicorp.com/terraform/install) 1.10 or newer, and AWS credentials. Nothing to clone.

```bash
schemabot aws create
```

It asks which database to use, MySQL or PostgreSQL, and what it is about to create, then takes about fifteen minutes:

```
AWS account 123456789012 as arn:aws:iam::123456789012:user/alex, region us-west-2

schemabot creates, in us-west-2:
  - SchemaBot (ghcr.io/block/schemabot:v0.1.92) on ECS Express Mode, with an HTTPS URL
  - a PostgreSQL server on RDS (db.t4g.micro) for SchemaBot's state and the shop sample
  - secrets, IAM roles and logs, and the S3 bucket schemabot-tfstate-123456789012-us-west-2 for the Terraform state
It costs about $50 a month. `schemabot aws destroy` deletes it.

Create it? [y/N]: y
...
SchemaBot is running at https://sc-0a1b2c3d.ecs.us-west-2.on.aws
The CLI profile "aws" holds its URL and an API token, and is your default profile.

Try it:
  schemabot databases

Webhook URL for a GitHub App: https://sc-0a1b2c3d.ecs.us-west-2.on.aws/webhook
Terraform folder: /Users/alex/.schemabot/aws/schemabot
```

Pass `--type mysql` or `--type postgres` and `--yes` to run it without questions, and `--region` to pick a region other than your AWS config's.

## What it creates

`create` writes a small Terraform folder under `~/.schemabot/aws/<name>` and runs Terraform there. The folder calls the [SchemaBot Terraform module](../terraform/aws/README.md) at the CLI's own release, and keeps the state in an S3 bucket in your account, so the setup does not depend on the machine that made it. [`terraform/aws/examples`](../terraform/aws/examples) shows what the folder holds.

- **The server.** SchemaBot runs on ECS Express Mode, which gives it an HTTPS URL and a load balancer.
- **The database.** One RDS server holds SchemaBot's own state in its `schemabot` database, and the `shop` sample in another. It has no public address and deletion protection.
- **The `shop` sample.** After the first apply, a short task inside the VPC creates `shop` with two tables, `customers` and `orders`. It runs once: a later `create` leaves `shop` as it is.
- **Access.** The API needs a token. `create` generates one named `cli` and saves it in the CLI profile `aws`, which becomes your default profile when you have none. `--profile` names another.

Running `create` again updates the setup to the CLI's release. It never changes the database type, since that would replace the database.

## Check on it

```bash
schemabot aws status
```

```
schemabot in us-west-2: https://sc-0a1b2c3d.ecs.us-west-2.on.aws answers
Database: PostgreSQL, with the shop sample
Image: ghcr.io/block/schemabot:v0.1.92
CLI profile: aws
Terraform folder: /Users/alex/.schemabot/aws/schemabot (state in s3://schemabot-tfstate-123456789012-us-west-2)

To run it for real, `schemabot aws export` hands you the Terraform and a checklist for production.
```

## Run it for real

When you want to keep SchemaBot, take over its Terraform:

```bash
schemabot aws export
```

```
Exported schemabot to /Users/alex/schemabot-terraform
It keeps the same state in s3://schemabot-tfstate-123456789012-us-west-2, so a plan there shows no changes:

  cd /Users/alex/schemabot-terraform
  terraform init
  terraform plan

From now on, change it there; `schemabot aws create` and `destroy` leave it alone.
README.md in that folder lists the steps to take it to production.
```

The folder holds `main.tf`, which calls the module, and a README with the checklist for production: pin a release, use your own network, give each database its own server and a `production` environment, keep credentials in Secrets Manager, connect your organization's GitHub App, and remove the sample. Each step is a change to `main.tf` that `terraform plan` shows first. Commit the folder to a repository and run it like the rest of your infrastructure.

## Delete it

```bash
schemabot aws destroy
```

It asks you to type the setup's name, turns off the database's deletion protection, and deletes everything `create` made. RDS keeps a final snapshot of the server, named `<name>-final-<suffix>`; delete it in the RDS console when you no longer need it. The state bucket stays, with the history of every change. An exported setup is yours: delete it with `terraform destroy` in its folder, after turning off `deletion_protection`.

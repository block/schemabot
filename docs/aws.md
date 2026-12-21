# Run SchemaBot on AWS

`schemabot aws create` runs SchemaBot on your own AWS account, with a sample database named `shop` to try it on. You need the `schemabot` CLI, [Terraform](https://developer.hashicorp.com/terraform/install) 1.10 or newer, and AWS credentials. Nothing to clone.

```bash
schemabot aws create
```

It asks which database to use, MySQL or PostgreSQL, shows what it is about to create, and takes about fifteen minutes. Then it connects GitHub: your browser opens to create a GitHub App, and SchemaBot plans a demo pull request.

```
AWS account 123456789012 as arn:aws:iam::123456789012:user/alex, region us-west-2

schemabot creates, in us-west-2:
  - SchemaBot (ghcr.io/block/schemabot:v0.1.92) on ECS Express Mode, with an HTTPS URL
  - a PostgreSQL server on RDS (db.t4g.micro) for SchemaBot's state and the shop sample
  - secrets, IAM roles and logs, and the S3 bucket schemabot-tfstate-123456789012-us-west-2 for the Terraform state
Then it connects a GitHub App: your browser opens to create and install it, and it opens a demo pull request.
It costs about $50 a month. `schemabot aws destroy` deletes it.

Create it? [y/N]: y
...
SchemaBot is running at https://sc-0a1b2c3d.ecs.us-west-2.on.aws
The CLI profile "aws" holds its URL and an API token, and is your default profile.

Try it:
  schemabot databases

Connecting GitHub.
Creating GitHub App schemabot-alex. Finish in the browser: create the App on GitHub, then install it on the repositories SchemaBot should watch.
...
Created GitHub App schemabot-alex. Passing it to SchemaBot...

Opened https://github.com/alex/schemabot-test/pull/1, which adds a note column to orders. Waiting for SchemaBot's plan...
SchemaBot planned the change: https://github.com/alex/schemabot-test/pull/1
Comment `schemabot apply -e staging` on the pull request to apply it.
Terraform folder: /Users/alex/.schemabot/aws/schemabot
```

Pass `--type mysql` or `--type postgres` and `--yes` to run it without questions, and `--region` to pick a region other than your AWS config's. `--no-github` skips the GitHub step and prints the webhook URL instead; a later `create` connects GitHub then.

## What it creates

`create` writes a small Terraform folder under `~/.schemabot/aws/<name>` and runs Terraform there. The folder calls the [SchemaBot Terraform module](../terraform/aws/README.md) at the CLI's own release, and keeps the state in an S3 bucket in your account, so the setup does not depend on the machine that made it. [`terraform/aws/examples`](../terraform/aws/examples) shows what the folder holds.

- **The server.** SchemaBot runs on ECS Express Mode, which gives it an HTTPS URL and a load balancer.
- **The database.** One RDS server holds SchemaBot's own state in its `schemabot` database, and the `shop` sample in another. It has no public address and deletion protection.
- **The `shop` sample.** After the first apply, a short task inside the VPC creates `shop` with two tables, `customers` and `orders`. It runs once: a later `create` leaves `shop` as it is.
- **Access.** The API needs a token. `create` generates one named `cli` and saves it in the CLI profile `aws`, which becomes your default profile when you have none. `--profile` names another.

- **GitHub.** In the browser, create the App, tick **Also create a private test repository**, and install the App on it. The repository, `schemabot-test`, starts with the `shop` sample's schema files. `create` passes the App to SchemaBot, then opens a pull request there that adds a `note` column to `orders`, and waits for SchemaBot's plan. The App's credentials stay in `~/.schemabot/credentials`; Terraform reads them from there and keeps them in Secrets Manager. The GitHub step needs the [GitHub CLI](https://cli.github.com), signed in with `gh auth login`.

Running `create` again updates the setup to the CLI's release, and keeps the App it connected, pointed at the server's webhook URL. It never changes the database type, since that would replace the database.

## Check on it

```bash
schemabot aws status
```

```
schemabot in us-west-2: https://sc-0a1b2c3d.ecs.us-west-2.on.aws answers
Database: PostgreSQL, with the shop sample
Image: ghcr.io/block/schemabot:v0.1.92
CLI profile: aws
GitHub App: schemabot-alex (https://github.com/settings/apps/schemabot-alex)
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
  export TF_VAR_github_private_key="$(cat /Users/alex/.schemabot/credentials/schemabot-alex/private-key.pem)"
  export TF_VAR_github_webhook_secret="$(cat /Users/alex/.schemabot/credentials/schemabot-alex/webhook-secret)"
  terraform init
  terraform plan

From now on, change it there; `schemabot aws create` and `destroy` leave it alone.
README.md in that folder lists the steps to take it to production.
```

The folder holds `main.tf`, which calls the module, and a README with the checklist for production: pin a release, use your own network, give each database its own server and a `production` environment, keep credentials in Secrets Manager, connect your organization's GitHub App, and remove the sample. Each step is a change to `main.tf` that `terraform plan` shows first. `main.tf` takes the GitHub App's credentials as the variables `github_private_key` and `github_webhook_secret`, so the folder runs on any machine. Commit it to a repository and run it like the rest of your infrastructure.

## Delete it

```bash
schemabot aws destroy
```

It asks you to type the setup's name, turns off the database's deletion protection, and deletes everything `create` made. RDS keeps a final snapshot of the server, named `<name>-final-<suffix>`; delete it in the RDS console when you no longer need it. The state bucket stays, with the history of every change. So do the GitHub App and its test repository: a later `create` points the App at the new server. Delete them on GitHub when you no longer need them. An exported setup is yours: delete it with `terraform destroy` in its folder, after turning off `deletion_protection`.

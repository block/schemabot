# Run SchemaBot on AWS

`schemabot aws create` runs SchemaBot on your own AWS account, with a sample database named `shop` to try it on. You need the `schemabot` CLI, [Terraform](https://developer.hashicorp.com/terraform/install) 1.10 or newer, and AWS credentials or the [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) to sign in with. Nothing to clone.

```bash
schemabot aws create
```

With more than one AWS profile, it asks which one to use unless `--aws-profile` or `AWS_PROFILE` names one, and `status` and `destroy` use the same one later. Access keys exported in your shell come before `AWS_PROFILE`, as they do for the AWS CLI; `--aws-profile` uses the profile instead of them. It signs you in to AWS if you are not (with `aws sso login`, or `aws login` for a profile without SSO, which needs AWS CLI 2.32 or newer), asks which database to use, MySQL or PostgreSQL, and shows the account, the region and everything it is about to create with what it costs. Nothing happens until you say yes. First your browser opens to create the GitHub App that SchemaBot comments as. Then create builds SchemaBot with it, which takes about fifteen minutes, and SchemaBot plans a demo pull request.

![The plan with its cost, the yes, the GitHub App, then each step with its time until SchemaBot plans a demo pull request](../assets/aws-create-demo.gif)

The animation uses a fictional account, and its steps are shortened from minutes to seconds. The text below shows the same screens.

```
  SchemaBot  /  create on AWS

  ✓ Account   1234-5678-9012  acme-dev
              as assumed-role/Admin/alex
  ✓ Region    us-west-2  from AWS profile default · --region changes it

  ╭─ Creates ────────────────────────────────────────────────────────────╮
  │                                                                      │
  │  + SchemaBot server     ECS Express, 0.25 vCPU, 512 MiB       $7/mo  │
  │  + Load balancer        the server's public HTTPS URL        $27/mo  │
  │  + PostgreSQL database  RDS db.t4g.micro, 20 GB              $14/mo  │
  │  + Secrets, IAM roles   config, database password, API token  $1/mo  │
  │  + Logs and state       CloudWatch logs, an S3 state bucket     <$1  │
  │  → GitHub App           you create it in your browser first     free  │
  │                                                                      │
  │  Cost    ≈ $0.07 an hour · ≈ $50 a month                             │
  │          on-demand prices, billed to this account                    │
  │  Image   ghcr.io/block/schemabot:v0.1.92                             │
  │  Undo    schemabot aws destroy                                       │
  │                                                                      │
  ╰──────────────────────────────────────────────────────────────────────╯

  Create it in 1234-5678-9012 (acme-dev), us-west-2? [y/N]: y

  First: create the GitHub App
    Your browser opens to create the App SchemaBot comments as.
    Then create builds SchemaBot and opens a demo pull request on its own.

Creating GitHub App schemabot-alex.
Finish in the browser: create the App, then install it on the repositories it should watch.
...
  ✓ Created GitHub App schemabot-alex
    Give it SchemaBot's logo: upload this file under Display information in its settings.
      /Users/alex/.schemabot/credentials/github-app-schemabot-alex/logo.png
      https://github.com/settings/apps/schemabot-alex

  ✓ Prepare Terraform                       9s  created the state bucket
  ✓ Create SchemaBot and its database   11m42s
  ✓ Load the shop sample                   48s
  ✓ Connect this CLI                        1s  profile aws
  ✓ Wait for SchemaBot to answer           20s
  ✓ Point the GitHub App at SchemaBot       1s
  ✓ Require SchemaBot's check to merge      1s
  ✓ Open a demo pull request                3s  #1 adds a note column to orders
  ✓ Wait for SchemaBot's plan              31s

  ✓ SchemaBot planned your pull request
    https://github.com/alex/schemabot-test/pull/1

    To apply it, comment on the pull request:
      schemabot apply -e staging

  Keep it?         schemabot aws export   hands you its Terraform to run for real
  Done trying it?  schemabot aws destroy  removes what create made, so nothing keeps billing
  Guide            https://github.com/block/schemabot/blob/main/docs/aws.md#run-it-for-real
```

![The step list while the database is created: each step with its time, and how many of the resources Terraform has made](../assets/aws-create-steps.png)

While it runs, each step shows how long it has taken, and the Terraform step shows how many resources are done and which one it is waiting on. Terraform's own output goes to `create.log` in the Terraform folder. `ctrl+c` stops safely: Terraform finishes the calls it started and releases its state lock, and `create` picks up from there the next time.

The cost is an estimate at on-demand prices for the defaults; traffic adds a little, and AWS bills your account directly.

Pass `--type mysql` or `--type postgres` and `--yes` to run it without questions, and `--region` to pick a region other than your AWS config's. `--no-github` skips the GitHub step and prints the webhook URL instead; a later `create` connects GitHub then.

## What it creates

`create` writes a small Terraform folder under `~/.schemabot/aws/<name>` and runs Terraform there. The folder calls the [SchemaBot Terraform module](../terraform/aws/README.md) at the CLI's own release, and keeps the state in an S3 bucket in your account, so the setup does not depend on the machine that made it. [`terraform/aws/examples`](../terraform/aws/examples) shows what the folder holds.

- **The server.** SchemaBot runs on ECS Express Mode, which gives it an HTTPS URL and a load balancer.
- **The database.** One RDS server holds SchemaBot's own state in its `schemabot` database, and the `shop` sample in another. It has no public address and deletion protection.
- **The `shop` sample.** After the first apply, a short task inside the VPC creates `shop` with two tables, `customers` and `orders`. It runs once: a later `create` leaves `shop` as it is.
- **Access.** The API needs a token. `create` generates one named `cli` and saves it in the CLI profile `aws`, which becomes your default profile when you have none. `--profile` names another.

- **GitHub.** In the browser, create the App, tick **Also create a private test repository**, and install the App on it. The repository, `schemabot-test`, starts with the `shop` sample's schema files. `create` passes the App to SchemaBot, then opens a pull request there that adds a `note` column to `orders`, and waits for SchemaBot's plan. It also requires SchemaBot's check to merge in that repository. GitHub enforces that on a private repository only with GitHub Pro or Team, so on a free plan `create` says how to make the test repository public instead; it holds only sample files. The App's credentials stay in `~/.schemabot/credentials`; Terraform reads them from there and keeps them in Secrets Manager. The GitHub step needs the [GitHub CLI](https://cli.github.com), signed in with `gh auth login`.

  If a GitHub App is already saved in `~/.schemabot/credentials`, `create` asks whether to use it instead of making another. It checks the App on GitHub first and lists anything SchemaBot needs that it lacks (an event, a permission, an installation), with the page to fix it on. It then offers the newest test repository that still holds the `shop` sample, or makes a new one and adds it to the App's installation.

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
Guide: https://github.com/block/schemabot/blob/main/docs/deploy-aws.md
```

The folder holds `main.tf`, which calls the module, and a README with the checklist for production: pin a release, use your own network, give each database its own server and a `production` environment, keep credentials in Secrets Manager, connect your organization's GitHub App, and remove the sample. Each step is a change to `main.tf` that `terraform plan` shows first. `main.tf` takes the GitHub App's credentials as the variables `github_private_key` and `github_webhook_secret`, so the folder runs on any machine. Commit it to a repository and run it like the rest of your infrastructure. [Deploy SchemaBot on AWS ECS](deploy-aws.md) walks through each step, from running Terraform in CI to moving SchemaBot's storage to Aurora.

## Delete it

```bash
schemabot aws destroy
```

It shows what it deletes and what it leaves, then asks you to type the setup's name:

```
  SchemaBot  /  delete from AWS

  ✓ Account   1234-5678-9012  acme-dev
              as assumed-role/Admin/alex
  ✓ Region    us-west-2

  ╭─ Deletes schemabot ──────────────────────────────────────────────────╮
  │                                                                      │
  │  − SchemaBot server     ECS Express and its load balancer            │
  │  − PostgreSQL database  SchemaBot's state and the shop sample        │
  │  − Secrets, IAM roles   config, database password, API token         │
  │  − Logs                 CloudWatch logs                              │
  │  − CLI profile          aws                                          │
  │                                                                      │
  │  ✓ State bucket         the history of every change                  │
  │  ✓ GitHub App           schemabot-alex and its test repository       │
  │                                                                      │
  │  Saves   ≈ $50 a month                                               │
  │  Data    no snapshot is kept: it is gone for good                    │
  │                                                                      │
  ╰──────────────────────────────────────────────────────────────────────╯

  Type schemabot to delete it:
```

Then it turns off the database's deletion protection and deletes everything `create` made, showing each step as `create` does; Terraform's own output goes to `destroy.log` beside the setup's record. Run it again to finish a destroy that stopped part way. RDS deletes the server without a final snapshot, so nothing is left to bill, and the data in it is gone for good. The state bucket stays, with the history of every change. So do the GitHub App and its test repository: a later `create` points the App at the new server. Delete them on GitHub when you no longer need them. An exported setup is yours: delete it with `terraform destroy` in its folder, after turning off `deletion_protection`.

# Deploy SchemaBot on AWS ECS

`schemabot aws create` gives you a SchemaBot to try: one ECS service, one database server, a sample database and a demo pull request ([Run SchemaBot on AWS](aws.md)). This guide turns that into a SchemaBot you run for real, in your network, on your databases, gating merges in your repositories.

Every step is a change to the Terraform that `schemabot aws export` hands you, so `terraform plan` shows you what will change before anything does.

## Table of Contents

- [The path at a glance](#the-path-at-a-glance)
- [Take over the Terraform](#take-over-the-terraform)
- [Run Terraform from CI](#run-terraform-from-ci)
- [Put it in your network](#put-it-in-your-network)
- [Choose SchemaBot's storage](#choose-schemabots-storage)
- [Connect your databases](#connect-your-databases)
- [Connect GitHub](#connect-github)
- [Give each client a token](#give-each-client-a-token)
- [Scale and watch it](#scale-and-watch-it)
- [Run it day to day](#run-it-day-to-day)
- [Move storage or network later](#move-storage-or-network-later)

## The path at a glance

Do the first four steps while SchemaBot still holds nothing but the demo. They replace its database server, which costs nothing now and takes a planned stop later.

| Step | Change | Replaces the database server |
| --- | --- | --- |
| 1. Take over the Terraform | `schemabot aws export`, then commit the folder | No |
| 2. Run Terraform from CI | Two IAM roles and a workflow | No |
| 3. Put it in your network | `vpc_id`, `subnet_ids`, `security_group_ids` | Yes |
| 4. Choose SchemaBot's storage | `database`, or `storage` in `config` | Yes, if you leave the module's server |
| 5. Connect your databases | `config.databases`, `secret_arns` | No |
| 6. Connect GitHub | Your organization's App, a ruleset | No |
| 7. Give each client a token | `api_tokens` | No |
| 8. Scale and watch it | `task_count`, `otlp` | No |

## Take over the Terraform

```bash
schemabot aws export
```

This writes `schemabot-terraform` in the current folder: `main.tf`, which calls the [Terraform module](../terraform/aws/README.md), the provider lock file, and a README. It keeps the state bucket `create` made, so the first plan there shows no changes. From then on, `schemabot aws create` and `destroy` leave the setup alone.

1. **Commit the folder** to the repository where you keep infrastructure.
2. **Pin a release.** Set the module's `?ref=` and `image` to the same release, and move them together when you upgrade:

   ```hcl
   module "schemabot" {
     source = "github.com/block/schemabot//terraform/aws?ref=v0.1.92"
     image  = "ghcr.io/block/schemabot:v0.1.92"
   }
   ```

3. **Remove the shop sample** when you no longer need it: delete `shop` from `config.databases`, then the `seed` resources and output. The `shop` database stays on the server until you drop it.

## Run Terraform from CI

Run Terraform from a workflow, not a laptop: it plans on every pull request and applies on merge. GitHub's OIDC provider lets the workflow assume an AWS role, so no AWS key is stored anywhere.

Create the provider and two roles once, in the AWS account SchemaBot runs in. The plan role can read and lock the state; the apply role can change what the module manages, and only `main` can assume it:

```hcl
locals {
  repository = "acme/infrastructure" # the repository holding schemabot-terraform
}

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_policy_document" "github_trust" {
  for_each = {
    plan  = "repo:${local.repository}:pull_request"
    apply = "repo:${local.repository}:ref:refs/heads/main"
  }
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = [each.value]
    }
  }
}

resource "aws_iam_role" "schemabot_terraform" {
  for_each           = data.aws_iam_policy_document.github_trust
  name               = "schemabot-terraform-${each.key}"
  assume_role_policy = each.value.json
}

# Plan: read everything, read SchemaBot's secrets, and take the state lock.
resource "aws_iam_role_policy_attachment" "plan_read" {
  role       = aws_iam_role.schemabot_terraform["plan"].name
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}

resource "aws_iam_role_policy" "plan_state" {
  role = aws_iam_role.schemabot_terraform["plan"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = "arn:aws:secretsmanager:*:*:secret:schemabot*" },
      { Effect = "Allow", Action = ["s3:PutObject", "s3:DeleteObject"], Resource = "arn:aws:s3:::schemabot-tfstate-*/*.tflock" },
    ]
  })
}

# Apply: change everything but IAM, plus the module's own roles.
resource "aws_iam_role_policy_attachment" "apply_power_user" {
  role       = aws_iam_role.schemabot_terraform["apply"].name
  policy_arn = "arn:aws:iam::aws:policy/PowerUserAccess"
}

resource "aws_iam_role_policy" "apply_iam" {
  role = aws_iam_role.schemabot_terraform["apply"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["iam:*Role", "iam:*RolePolicy", "iam:*RolePolicies", "iam:ListAttachedRolePolicies", "iam:ListInstanceProfilesForRole", "iam:TagRole", "iam:UntagRole", "iam:PassRole"]
      Resource = "arn:aws:iam::*:role/schemabot-*"
    }]
  })
}
```

The names assume the module's default `name`, `schemabot`; use your `name` if you changed it.

Then save the App's credentials as the repository secrets `SCHEMABOT_GITHUB_PRIVATE_KEY` and `SCHEMABOT_GITHUB_WEBHOOK_SECRET`, and add the workflow:

```yaml
# .github/workflows/schemabot-terraform.yml
name: SchemaBot Terraform

on:
  pull_request:
    paths: ["schemabot-terraform/**"]
  push:
    branches: [main]
    paths: ["schemabot-terraform/**"]

permissions:
  id-token: write # to assume the AWS role
  contents: read

# Applies run one at a time and are never cancelled. A waiting apply gives
# way only to a newer one, which applies a later commit of main. Plans have
# a group per pull request, so a plan never displaces an apply.
concurrency:
  group: schemabot-terraform-${{ github.event_name == 'push' && 'apply' || github.event.pull_request.number }}
  cancel-in-progress: false

jobs:
  terraform:
    runs-on: ubuntu-latest
    defaults:
      run:
        working-directory: schemabot-terraform
    env:
      TF_VAR_github_private_key: ${{ secrets.SCHEMABOT_GITHUB_PRIVATE_KEY }}
      TF_VAR_github_webhook_secret: ${{ secrets.SCHEMABOT_GITHUB_WEBHOOK_SECRET }}
    steps:
      - uses: actions/checkout@v4
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/schemabot-terraform-${{ github.event_name == 'push' && 'apply' || 'plan' }}
          aws-region: us-west-2
      - uses: hashicorp/setup-terraform@v3
      - run: terraform init -input=false
      - run: terraform plan -input=false -lock-timeout=10m
        if: github.event_name == 'pull_request'
      - run: terraform apply -input=false -auto-approve -lock-timeout=10m
        if: github.event_name == 'push'
```

The plan is in the pull request's checks. Read it before you merge: merging applies it.

## Put it in your network

```hcl
module "schemabot" {
  vpc_id             = "vpc-0a1b2c3d"
  subnet_ids         = ["subnet-0aaa1111", "subnet-0bbb2222"]
  security_group_ids = ["sg-0ccc3333"]
}
```

- **Public subnets in at least two Availability Zones.** ECS Express puts its load balancer in the subnets you pass, and GitHub delivers webhooks to `/webhook` on it. In private subnets the load balancer is internal, GitHub cannot reach it, and the `webhook_url` output is empty. Pass `vpc_id` and `subnet_ids` together, or neither.
- **The tasks run in the same subnets** and need a route out: SchemaBot calls GitHub's API, reads Secrets Manager and pulls its image.
- **The load balancer is public.** GitHub signs every webhook, and the API turns away requests without a token once `api_tokens` is set.
- **The tasks' security group** is the one your databases let in.

Changing the network moves the module's database server to the new subnets, which replaces it. Do it now, while it holds only the demo; later it needs [a planned stop](#move-storage-or-network-later).

## Choose SchemaBot's storage

SchemaBot keeps its own state in a database: plans, applies, locks, and the check state behind each pull request. It creates and updates its own tables when it starts.

| Storage | Set | Good for |
| --- | --- | --- |
| The server the module creates | `database = { engine = "mysql" }` or `"postgres"` | Starting out. One RDS instance with deletion protection, seven days of backups and a final snapshot |
| Aurora, or a server you already run | `database = null`, and `storage` in `config` | Teams that standardize on Aurora or run their databases in their own Terraform |

Keep SchemaBot's storage on a server of its own, never on a database SchemaBot changes, so an apply that strains that server never slows SchemaBot's record of it.

To use your own server:

1. **Create a `schemabot` database and a user that owns it.**
2. **Store its DSN in Secrets Manager.** MySQL: `schemabot:PASSWORD@tcp(HOST:3306)/schemabot`. PostgreSQL: `postgres://schemabot:PASSWORD@HOST:5432/schemabot`.
3. **Let the tasks in:** the server's security group allows the tasks' security group on its port.
4. **Point SchemaBot at it,** and remove the shop sample in the same change, since its DSN points at the module's server:

   ```hcl
   module "schemabot" {
     database    = null
     secret_arns = ["arn:aws:secretsmanager:us-west-2:123456789012:secret:schemabot/storage-dsn-AbCdEf"]

     config = {
       storage = {
         dialect = "postgres" # or "mysql", the default
         dsn     = "secretsmanager:schemabot/storage-dsn"
       }
     }
   }
   ```

5. **Let the old server go.** `database = null` deletes the module's server, which its deletion protection refuses: apply `deletion_protection = false` in `database` first. The server leaves a final snapshot.

Which endpoint to use:

- **Aurora PostgreSQL:** the cluster's writer endpoint, or another that keeps one session per connection. A transaction-mode pooler breaks the locks SchemaBot coordinates with ([why](configuration.md#postgresql-storage-needs-a-session-per-connection-endpoint)).
- **Aurora MySQL:** the writer endpoint. Sessions run in UTC, the Aurora and RDS default ([why](configuration.md#mysql-storage-sessions-run-in-utc)).

What `create` stored is the demo's history, so starting fresh loses nothing. Once SchemaBot has real applies behind it, [move storage with a planned stop](#move-storage-or-network-later).

## Connect your databases

Add each database under `config.databases`, with `staging` and `production` on separate servers, so a change reaches production only after staging:

```hcl
config = {
  databases = {
    orders = {
      type = "mysql"
      environments = {
        staging    = { dsn = "secretsmanager:schemabot/orders-staging-dsn" }
        production = { dsn = "secretsmanager:schemabot/orders-production-dsn" }
      }
    }
  }
}
```

List each secret a `secretsmanager:` reference names in `secret_arns`. A reference keeps the DSN out of the Terraform state and lets you rotate it without a Terraform run; restart the service to pick up the new value.

For each database:

1. **Let SchemaBot in.** The database's security group allows the tasks' security group.
2. **Create SchemaBot's user.** MySQL: run [`deploy/create-spirit-user.sql`](../deploy/create-spirit-user.sql) as the admin user. PostgreSQL: [grant the roles SchemaBot needs](postgresql.md#grant-the-roles-schemabot-needs).
3. **MySQL: keep binary logging on** with `binlog_format = ROW` and `binlog_row_image = FULL`. A schema change copies rows while it follows the binary log. RDS turns binary logging on with any backup retention above zero; Aurora MySQL needs both settings in the cluster parameter group.

The [configuration reference](configuration.md) covers the rest: DSNs built from separate secrets, more than one server per environment, and inventory-backed targets.

### Databases in another VPC

The tasks reach a database in another VPC over [VPC peering](https://docs.aws.amazon.com/vpc/latest/peering/what-is-vpc-peering.html) or a [transit gateway](https://docs.aws.amazon.com/vpc/latest/tgw/what-is-transit-gateway.html):

1. Connect the two VPCs, and add a route to each side's route tables.
2. Let the tasks in on the database's security group: by the tasks' security group across a peering connection in the same region, or by the subnets' CIDR ranges otherwise.

### Databases in another account

Network the account's VPC as above, then share each DSN secret with SchemaBot's task role (the `task_role_arn` output):

1. **Encrypt the secret with a customer managed KMS key.** Secrets Manager's default key cannot be shared across accounts.
2. **Allow the task role** in the secret's resource policy (`secretsmanager:GetSecretValue`) and in the key's policy (`kms:Decrypt`).
3. **Refer to the secret by its full ARN,** in the reference and in `secret_arns`, and **list its key** in `kms_key_arns`, so the task role's own policy allows `kms:Decrypt` with it too:

   ```hcl
   dsn = "secretsmanager:arn:aws:secretsmanager:us-west-2:210987654321:secret:orders-production-dsn-XyZ123"
   ```

   ```hcl
   module "schemabot" {
     secret_arns  = ["arn:aws:secretsmanager:us-west-2:210987654321:secret:orders-production-dsn-XyZ123"]
     kms_key_arns = ["arn:aws:kms:us-west-2:210987654321:key/1234abcd-12ab-34cd-56ef-1234567890ab"]
   }
   ```

The secret must be in SchemaBot's region.

## Connect GitHub

1. **Create an App your organization owns**, not your personal account, so it outlives anyone's access:

   ```bash
   schemabot github create-app --org acme
   ```

   Save its credentials as the CI secrets above, set `github_app.app_id` in `main.tf` to its App ID (on the App's settings page), and point its webhook at the `webhook_url` output. The ID and the private key have to belong to the same App, or SchemaBot cannot sign in to GitHub.

2. **Install it** on the repositories that hold your schema files.

3. **Require its check to merge.** Add a branch ruleset that requires the `SchemaBot` check and pins it to the App, so no other app can satisfy it ([branch protection](check-runs.md#branch-protection-setup)).

   GitHub enforces required checks on public repositories on every plan, but on private repositories only with GitHub Pro or Team. On a private repository on a free plan, SchemaBot still posts its check and still refuses unsafe applies, but merging does not wait for it. To try the full flow without a paid plan, use a public test repository.

4. **Choose who can run commands** from pull request comments ([who can run GitHub commands](auth.md#choose-who-can-run-github-commands)).

## Give each client a token

```hcl
api_tokens = {
  cli    = "write"
  deploy = "write"
  status = "read"
}
```

Give each client its own named token, with `read` where it only reads, so you can revoke one without the rest. The tokens are in the secret the `api_tokens_secret_arn` output names. To sign in with your identity provider instead, see [Authentication](auth.md#connect-your-identity-provider).

## Scale and watch it

**Run more than one task** for a SchemaBot that keeps serving while a task restarts:

```hcl
task_count = 2
```

Tasks share the work through SchemaBot's storage: each apply runs on the one task that claims it, and another task picks it up if that one stops.

**Send metrics and traces** to anything that takes OpenTelemetry (OTLP), such as an OpenTelemetry Collector or a hosted observability service:

```hcl
otlp = {
  endpoint           = "https://otlp.example.com"
  headers_secret_arn = aws_secretsmanager_secret.otlp_headers.arn # optional, such as "Authorization=Bearer ..."
}
```

`protocol` is `http/protobuf` by default; set it to `grpc` for a collector that listens on gRPC. The [metrics reference](../pkg/metrics/README.md) lists what SchemaBot reports.

**Logs** go to the CloudWatch log group the `log_group` output names, kept for `log_retention_days` (30 by default).

## Run it day to day

- **Upgrade** by moving the module's `?ref=` and `image` together to the next release. The plan shows the new task definition, and ECS rolls the service to it.
- **Back up** the module's server: backups last seven days; raise `backup_retention_period` for more. Keep deletion protection and the final snapshot on.
- **Rotate a secret** in Secrets Manager, then restart the service so it reads the new value.

## Move storage or network later

Once SchemaBot has real applies behind it, moving its storage, or moving the network when the module runs the storage server, needs a short stop so nothing writes to the old server after you copy it. Plan for a few minutes without plans or applies.

1. **Wait for a quiet moment.** `schemabot status` shows no apply in progress, including stopped ones and ones waiting for cutover.
2. **Stop SchemaBot.** Apply `task_count = 0`, then wait until the service runs no tasks. With the module's default `name`, this prints `0` once the last task has stopped:

   ```bash
   aws ecs describe-services --cluster schemabot --services schemabot --query 'services[0].runningCount'
   ```

3. **Copy the `schemabot` database to a file**, from a host that reaches the old server:

   ```bash
   # MySQL
   mysqldump --single-transaction --set-gtid-purged=OFF --databases schemabot -h OLD -u admin -p > schemabot.sql

   # PostgreSQL
   pg_dump -Fc -h OLD -U admin -f schemabot.dump schemabot
   ```

4. **Restore it on the new server**, with SchemaBot still stopped:

   - **Your own server:** restore the file there, then apply `config.storage` pointing at it and `database = null`. That change removes the module's server, so apply `deletion_protection = false` first; its final snapshot is your way back.
   - **A new network for the module's server:** apply `deletion_protection = false`, then the new network. The module replaces its server with an empty one in the new subnets. Restore the file into it, at the host the `database` output names, with the password from its secret.

   ```bash
   # MySQL
   mysql -h NEW -u admin -p < schemabot.sql

   # PostgreSQL
   pg_restore --no-owner --role=schemabot -h NEW -U admin -d schemabot schemabot.dump
   ```

5. **Start SchemaBot.** Apply `task_count = 1`, or the count it ran before.
6. **Check it.** `schemabot status` lists the applies you had before.

While SchemaBot is stopped, it plans nothing, and a pull request whose latest commit has no passing check cannot merge. A pull request whose latest commit already passed SchemaBot's check can still merge. If nothing should merge during the stop, block merges to the default branch in your rulesets until SchemaBot is back. Push a commit or comment `schemabot plan` on a pull request afterwards to plan it.

# SchemaBot on AWS (Terraform module)

Runs SchemaBot on Amazon ECS Express Mode, which gives it an HTTPS URL, a load balancer and logs. Use it from your own Terraform; Terraform downloads it, so there is nothing to clone.

```hcl
module "schemabot" {
  source = "github.com/block/schemabot//terraform/aws?ref=v0.1.92"

  image      = "ghcr.io/block/schemabot:v0.1.92"
  database   = { engine = "postgres" }   # an RDS server for SchemaBot's state
  api_tokens = { ci = "write", dashboard = "read" }

  config = {
    databases = {
      orders = {
        type = "postgres"
        environments = {
          staging    = { dsn = "secretsmanager:orders/staging#dsn" }
          production = { dsn = "secretsmanager:orders/production#dsn" }
        }
      }
    }
  }
  secret_arns = [
    "arn:aws:secretsmanager:us-west-2:123456789012:secret:orders/staging-AbCdEf",
    "arn:aws:secretsmanager:us-west-2:123456789012:secret:orders/production-GhIjKl",
  ]
}

output "schemabot_url" {
  value = module.schemabot.url
}
```

Pin `ref` and `image` to the same release. Configure the `aws` provider and its region in your root module as usual.

To try SchemaBot first, [`schemabot aws create`](../../docs/aws.md) runs this module for you, with a sample database. [`examples/`](examples) holds the Terraform folders it writes, one for each engine.

## What it creates

| Piece | Details |
|---|---|
| Service | The SchemaBot image as an ECS Express service: one task (`task_count`), ARM, 0.25 vCPU and 512 MiB by default, with `/health` as its health check |
| Config | One Secrets Manager secret holding the whole server config, passed to the container as `SCHEMABOT_CONFIG`. Changing it rolls out a new revision |
| Database (optional) | With `database` set: an encrypted RDS server with no public address, MySQL 8.4 or PostgreSQL 17, whose `schemabot` database holds SchemaBot's state. MySQL gets the binary log settings Spirit needs |
| API tokens (optional) | With `api_tokens` set: a random token for each name, token auth in the config, and a secret holding the values as JSON |
| IAM | The execution role, the infrastructure role ECS Express needs, and a task role that can read `secret_arns` and decrypt with `kms_key_arns` |

## Inputs

| Name | Default | Description |
|---|---|---|
| `name` | `schemabot` | Service name and the prefix of every resource |
| `image` | `ghcr.io/block/schemabot:latest` | Container image. `latest` is the newest build of main; pin a release |
| `cpu`, `memory`, `cpu_architecture` | `256`, `512`, `ARM64` | Task size |
| `vpc_id`, `subnet_ids` | default VPC and its subnets | Where the service and the database run. Pass both, or neither |
| `security_group_ids` | the VPC's default group | Security groups for the tasks |
| `database` | `null` | `{ engine = "mysql" or "postgres" }`, plus optional `engine_version`, `instance_class` (`db.t4g.micro`), `allocated_storage` (20), `backup_retention_period` (7), `deletion_protection` (`true`), `final_snapshot` (`true`) |
| `config` | `{}` | The server config, written as it would be in YAML ([configuration reference](../../docs/configuration.md)). Set `storage`, `auth` or `github` here only when the matching input is unset |
| `api_tokens` | `{}` | Token names mapped to `read` or `write` ([named tokens](../../docs/auth.md#use-named-api-tokens)) |
| `github_app` | `null` | `{ app_id, private_key, webhook_secret }` for the App SchemaBot runs as |
| `secret_arns` | `[]` | Secrets the server reads at runtime through `secretsmanager:` references in `config` |
| `kms_key_arns` | `[]` | KMS keys the task role may decrypt with, for a secret in another account |
| `log_retention_days` | `30` | How long CloudWatch keeps the logs |
| `task_count` | `1` | How many tasks run, held by Application Auto Scaling. They share the work through SchemaBot's storage; `0` stops SchemaBot, such as while you move its storage |
| `otlp` | `null` | `{ endpoint }`, plus optional `protocol` (`http/protobuf` or `grpc`) and `headers_secret_arn`, to send metrics and traces over OpenTelemetry |

## Outputs

`url`, `webhook_url`, `service_name`, `cluster`, `log_group`, `execution_role_arn`, `task_role_arn`, `vpc_id`, `subnet_ids`, `config_secret_arn`, `api_tokens_secret_arn`, `database` (engine, host, port, username, password secret, security group) and `database_password` (sensitive).

## Notes

- **Credentials in `config`.** The config secret is readable only by the execution role, so a literal DSN or token in it is as private as a separate secret. A `secretsmanager:` reference keeps the value out of the Terraform state, and lets you rotate it without a Terraform run; restart the service to pick up the new value.
- **One server for state and your databases.** Pointing a database in `config` at the server `database` creates is fine while SchemaBot manages one database. Once it manages more, keep the state server to itself, so no one database's server holds the state of every other.
- **Who can reach it.** The load balancer is public. Set `api_tokens`, or `auth` in `config`: an API without auth accepts plans and applies from anyone who finds the URL. `/webhook` and the health checks need no token; GitHub signs every webhook.
- **Deleting a database.** A server `database` creates has deletion protection: apply with `deletion_protection = false` before a destroy. The destroy leaves a final snapshot named `<name>-final-<suffix>`, unless `final_snapshot = false`.

## Try a change before it is released

`schemabot aws create` never builds anything. A release of the CLI, such as the one Homebrew installs, uses the module and image of its own tag. Any other build runs the newest image of main, and run inside a checkout of this repository it uses the module beside it, which Terraform reads from disk:

```bash
make build
bin/schemabot aws create
```

The plan's image row says `ghcr.io/block/schemabot:latest (main, sha256:…)`: create pins the service to the digest `latest` has when it runs, so running `create` again rolls it to the newest build and picks up a change to the module. `--image` runs another image, such as one you pushed yourself, and `--module-source` another module.

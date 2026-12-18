# SchemaBot on AWS

This folder runs SchemaBot on AWS. `schemabot aws export` copied it from the setup `schemabot aws create` made, so it starts as that setup: SchemaBot on ECS Express Mode, one RDS server for SchemaBot's state, and the `shop` sample on that server. The state stays in the same S3 bucket, so the first plan here shows no changes:

```bash
terraform init
terraform plan
```

From now on, change the setup here. `schemabot aws create` and `destroy` refuse to touch it. Commit this folder to a repository and run `terraform plan` on every change, as you would for any other infrastructure.

`main.tf` calls the [SchemaBot Terraform module](https://github.com/block/schemabot/tree/main/terraform/aws). Its README lists every input.

## Taking it to production

Each step is a change to `main.tf` that `terraform plan` shows before you apply it. The [AWS ECS deployment guide](https://github.com/block/schemabot/blob/main/docs/deploy-aws.md) explains each one.

1. **Pin a release.** Set the module's `?ref=` and its `image` to the same release tag, and move both together when you upgrade.
2. **Keep the database safe.** The state server has deletion protection and keeps a final snapshot when deleted. Leave both on. Raise `backup_retention_period` if you need more than seven days of backups.
3. **Use your own network.** Set `vpc_id`, `subnet_ids` (public subnets in at least two Availability Zones, so GitHub reaches the webhook on the load balancer there) and `security_group_ids`. With no network set, the module uses the default VPC.
4. **Give each database its own server.** The state server is for SchemaBot. Add your databases under `config.databases`, each on its own server, so no one database's server holds the state of every other.
5. **Keep credentials out of the config.** Write each database's DSN as a `secretsmanager:` reference and list those secrets in `secret_arns`. A reference keeps the value out of the Terraform state and lets you rotate it without a Terraform run.
6. **Connect a GitHub App your organization owns.** Create it with `schemabot github create-app --org <org>` and pass its credentials in `github_app`. Point its webhook at the `webhook_url` output.
7. **Add production.** Give each database a `production` environment next to `staging`, with its own server, so a change reaches production only after staging.
8. **Give each consumer its own token.** Add a named token for each client in `api_tokens`, with `read` where it only reads, so you can revoke one without the rest.
9. **Remove the sample.** Delete `shop` from `config.databases`, then delete the `seed` security group and task definition and the `seed` output. The `shop` database stays on the server until you drop it yourself.

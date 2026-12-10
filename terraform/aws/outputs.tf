output "url" {
  description = "SchemaBot's HTTPS URL"
  value       = local.url
}

output "webhook_url" {
  description = "The URL to set as the GitHub App's webhook"
  value       = "${local.url}/webhook"
}

output "service_name" {
  value = aws_ecs_express_gateway_service.main.service_name
}

output "cluster" {
  value = aws_ecs_cluster.main.name
}

output "log_group" {
  value = aws_cloudwatch_log_group.main.name
}

output "execution_role_arn" {
  description = "Role ECS uses to start tasks. It can read the config and database password secrets"
  value       = aws_iam_role.execution.arn
}

output "task_role_arn" {
  description = "Role the running server uses to read the secrets in var.secret_arns; null when there are none and no var.kms_key_arns. Grant it a secret in another account to reach that account's databases"
  value       = try(aws_iam_role.task[0].arn, null)
}

output "vpc_id" {
  value = data.aws_vpc.selected.id
}

output "subnet_ids" {
  value = local.subnet_ids
}

output "config_secret_arn" {
  description = "Secret that holds the server config"
  value       = aws_secretsmanager_secret.config.arn
}

output "api_tokens_secret_arn" {
  description = "Secret that holds the generated API tokens as JSON, keyed by name. Null when var.api_tokens is empty"
  value       = try(aws_secretsmanager_secret.api_tokens[0].arn, null)
}

output "database" {
  description = "The RDS server the module created, or null"
  value = local.db == null ? null : {
    engine              = local.db.engine
    host                = local.db_host
    port                = local.db_port
    username            = local.db_user
    password_secret_arn = aws_secretsmanager_secret.database_password[0].arn
    security_group_id   = aws_security_group.database[0].id
  }
}

output "database_password" {
  description = "Password of the schemabot user on the created RDS server, or null"
  value       = try(random_password.database[0].result, null)
  sensitive   = true
}

locals {
  endpoint = one([for path in aws_ecs_express_gateway_service.main.ingress_paths : path.endpoint if path.access_type == "PUBLIC"])
  url      = startswith(local.endpoint, "https://") ? local.endpoint : "https://${local.endpoint}"
}

# SchemaBot on Amazon ECS Express Mode.
#
# Runs the SchemaBot image as an ECS Express service, which provisions the
# HTTPS load balancer, URL and scaling. The whole server config lives in one
# Secrets Manager secret and reaches the container as SCHEMABOT_CONFIG.
# Optionally creates an RDS server for SchemaBot's state. See README.md.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.23"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.0"
    }
  }
}

# -----------------------------------------------------------------------------
# Network
# -----------------------------------------------------------------------------

data "aws_vpc" "selected" {
  id      = var.vpc_id
  default = var.vpc_id == null ? true : null
}

data "aws_subnets" "default" {
  count = var.subnet_ids == null ? 1 : 0
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.selected.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

locals {
  subnet_ids = var.subnet_ids != null ? var.subnet_ids : data.aws_subnets.default[0].ids
}

# -----------------------------------------------------------------------------
# Database for SchemaBot's state (optional)
# -----------------------------------------------------------------------------

locals {
  db       = var.database
  db_mysql = try(var.database.engine, "") == "mysql"
  db_port  = local.db_mysql ? 3306 : 5432
  db_user  = "schemabot"
}

# The server takes connections only from inside the VPC. It has no public address.
resource "aws_security_group" "database" {
  count       = local.db == null ? 0 : 1
  name        = "${var.name}-database"
  description = "SchemaBot database connections from inside the VPC"
  vpc_id      = data.aws_vpc.selected.id

  ingress {
    from_port   = local.db_port
    to_port     = local.db_port
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.selected.cidr_block]
  }
}

resource "random_password" "database" {
  count   = local.db == null ? 0 : 1
  length  = 32
  special = false
}

# Names the final snapshot. Each server gets its own, so deleting a second
# server with the same name never collides with the first one's snapshot.
resource "random_id" "final_snapshot" {
  count       = local.db == null ? 0 : 1
  byte_length = 4
}

resource "aws_db_subnet_group" "database" {
  count      = local.db == null ? 0 : 1
  name       = var.name
  subnet_ids = local.subnet_ids
}

# Spirit reads row-based binary logs with full row images, and needs
# performance_schema to copy a table. The RDS admin user holds its privileges
# through rds_superuser_role, which has to be active for Spirit to see them.
resource "aws_db_parameter_group" "mysql" {
  count  = local.db_mysql ? 1 : 0
  name   = "${var.name}-mysql84"
  family = "mysql8.4"

  parameter {
    name  = "binlog_format"
    value = "ROW"
  }

  parameter {
    name  = "binlog_row_image"
    value = "FULL"
  }

  parameter {
    name         = "performance_schema"
    value        = "1"
    apply_method = "pending-reboot"
  }

  parameter {
    name  = "activate_all_roles_on_login"
    value = "1"
  }
}

resource "aws_db_instance" "database" {
  count          = local.db == null ? 0 : 1
  identifier     = var.name
  engine         = local.db.engine
  engine_version = coalesce(local.db.engine_version, local.db_mysql ? "8.4" : "17")
  instance_class = local.db.instance_class

  allocated_storage = local.db.allocated_storage
  storage_type      = "gp3"
  storage_encrypted = true

  db_name  = "schemabot"
  username = local.db_user
  password = random_password.database[0].result

  parameter_group_name   = local.db_mysql ? aws_db_parameter_group.mysql[0].name : null
  db_subnet_group_name   = aws_db_subnet_group.database[0].name
  vpc_security_group_ids = [aws_security_group.database[0].id]
  publicly_accessible    = false

  backup_retention_period   = local.db.backup_retention_period
  deletion_protection       = local.db.deletion_protection
  copy_tags_to_snapshot     = true
  skip_final_snapshot       = !local.db.final_snapshot
  final_snapshot_identifier = local.db.final_snapshot ? "${var.name}-final-${random_id.final_snapshot[0].hex}" : null
  apply_immediately         = true
}

resource "aws_secretsmanager_secret" "database_password" {
  count                   = local.db == null ? 0 : 1
  name                    = "${var.name}/database-password"
  description             = "Password of the schemabot user on the SchemaBot RDS server"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "database_password" {
  count         = local.db == null ? 0 : 1
  secret_id     = aws_secretsmanager_secret.database_password[0].id
  secret_string = random_password.database[0].result
}

# -----------------------------------------------------------------------------
# Server config
# -----------------------------------------------------------------------------

resource "random_password" "api_token" {
  for_each = var.api_tokens
  length   = 48
  special  = false
}

locals {
  db_host = try(aws_db_instance.database[0].address, "")
  # The SQL drivers' connection helpers add the TLS settings RDS needs.
  storage_dsn = local.db == null ? "" : (local.db_mysql ? (
    "${local.db_user}:${random_password.database[0].result}@tcp(${local.db_host}:${local.db_port})/schemabot"
    ) : (
    "postgres://${local.db_user}:${random_password.database[0].result}@${local.db_host}:${local.db_port}/schemabot"
  ))

  generated_storage = local.db == null ? {} : {
    storage = {
      dialect = local.db_mysql ? "mysql" : "postgres"
      dsn     = local.storage_dsn
    }
  }
  generated_auth = length(var.api_tokens) == 0 ? {} : {
    auth = {
      type = "token"
      tokens = [for name in sort(keys(var.api_tokens)) : {
        name   = name
        token  = random_password.api_token[name].result
        access = var.api_tokens[name]
      }]
    }
  }
  generated_github = var.github_app == null ? {} : {
    github = {
      "app-id"         = var.github_app.app_id
      "private-key"    = var.github_app.private_key
      "webhook-secret" = var.github_app.webhook_secret
    }
  }

  # The config can hold credentials, so it lives in Secrets Manager.
  server_config = yamlencode(merge(var.config, local.generated_storage, local.generated_auth, local.generated_github))
}

resource "aws_secretsmanager_secret" "config" {
  name                    = "${var.name}/config"
  description             = "SchemaBot server config, passed to the container as SCHEMABOT_CONFIG"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "config" {
  secret_id     = aws_secretsmanager_secret.config.id
  secret_string = local.server_config

  lifecycle {
    precondition {
      condition     = !(var.github_app != null && can(var.config.github))
      error_message = "Set github in config or pass var.github_app, not both."
    }
  }
}

resource "aws_secretsmanager_secret" "api_tokens" {
  count                   = length(var.api_tokens) == 0 ? 0 : 1
  name                    = "${var.name}/api-tokens"
  description             = "SchemaBot API tokens by name"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "api_tokens" {
  count         = length(var.api_tokens) == 0 ? 0 : 1
  secret_id     = aws_secretsmanager_secret.api_tokens[0].id
  secret_string = jsonencode({ for name in keys(var.api_tokens) : name => random_password.api_token[name].result })
}

# -----------------------------------------------------------------------------
# IAM
# -----------------------------------------------------------------------------

locals {
  execution_secret_arns = concat(
    [aws_secretsmanager_secret.config.arn],
    aws_secretsmanager_secret.database_password[*].arn,
    compact([try(var.otlp.headers_secret_arn, null)]),
  )
}

resource "aws_iam_role" "execution" {
  name = "${var.name}-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "execution_secrets" {
  name = "read-secrets"
  role = aws_iam_role.execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "secretsmanager:GetSecretValue"
      Resource = local.execution_secret_arns
    }]
  })
}

# The task role lets the running server resolve secretsmanager: references.
resource "aws_iam_role" "task" {
  count = length(var.secret_arns) == 0 && length(var.kms_key_arns) == 0 ? 0 : 1
  name  = "${var.name}-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "task_secrets" {
  count = length(var.secret_arns) == 0 ? 0 : 1
  name  = "read-secrets"
  role  = aws_iam_role.task[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "secretsmanager:GetSecretValue"
      Resource = var.secret_arns
    }]
  })
}

# A key in another account decrypts only for a role that both the key's
# policy and the role's own policy allow.
resource "aws_iam_role_policy" "task_kms" {
  count = length(var.kms_key_arns) == 0 ? 0 : 1
  name  = "decrypt-secrets"
  role  = aws_iam_role.task[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "kms:Decrypt"
      Resource = var.kms_key_arns
    }]
  })
}

resource "aws_iam_role" "infrastructure" {
  name = "${var.name}-infrastructure"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "infrastructure" {
  role       = aws_iam_role.infrastructure.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSInfrastructureRoleforExpressGatewayServices"
}

# -----------------------------------------------------------------------------
# Service
# -----------------------------------------------------------------------------

resource "aws_ecs_cluster" "main" {
  name = var.name
}

resource "aws_cloudwatch_log_group" "main" {
  name              = "/ecs/${var.name}"
  retention_in_days = var.log_retention_days
}

resource "aws_ecs_express_gateway_service" "main" {
  service_name            = var.name
  cluster                 = aws_ecs_cluster.main.name
  execution_role_arn      = aws_iam_role.execution.arn
  infrastructure_role_arn = aws_iam_role.infrastructure.arn
  task_role_arn           = try(aws_iam_role.task[0].arn, null)
  cpu                     = var.cpu
  memory                  = var.memory
  cpu_architecture        = var.cpu_architecture
  health_check_path       = "/health"
  wait_for_steady_state   = true

  # A fixed number of tasks: an apply runs on whichever task claims it, and
  # another task takes it over if that one stops. These bounds apply when
  # the service is created; aws_appautoscaling_target.tasks moves them when
  # task_count changes.
  scaling_target {
    min_task_count            = var.task_count
    max_task_count            = var.task_count
    auto_scaling_metric       = "AVERAGE_CPU"
    auto_scaling_target_value = 70
  }

  dynamic "network_configuration" {
    for_each = var.subnet_ids == null && var.security_group_ids == null ? [] : [1]
    content {
      subnets         = local.subnet_ids
      security_groups = var.security_group_ids
    }
  }

  primary_container {
    image          = var.image
    container_port = 8080

    aws_logs_configuration {
      log_group         = aws_cloudwatch_log_group.main.name
      log_stream_prefix = "schemabot"
    }

    secret {
      name       = "SCHEMABOT_CONFIG"
      value_from = aws_secretsmanager_secret.config.arn
    }

    # A task reads its secrets when it starts. Changing this value with the
    # config rolls out a new revision, so the tasks pick the change up.
    environment {
      name  = "SCHEMABOT_CONFIG_SHA256"
      value = sha256(local.server_config)
    }

    dynamic "environment" {
      for_each = var.otlp == null ? {} : {
        OTEL_EXPORTER_OTLP_ENDPOINT = var.otlp.endpoint
        OTEL_EXPORTER_OTLP_PROTOCOL = var.otlp.protocol
      }
      content {
        name  = environment.key
        value = environment.value
      }
    }

    dynamic "secret" {
      for_each = compact([try(var.otlp.headers_secret_arn, null)])
      content {
        name       = "OTEL_EXPORTER_OTLP_HEADERS"
        value_from = secret.value
      }
    }
  }

  # Keep the roles' permissions until the service has drained on destroy.
  depends_on = [
    aws_iam_role_policy_attachment.execution,
    aws_iam_role_policy.execution_secrets,
    aws_iam_role_policy.task_secrets,
    aws_iam_role_policy.task_kms,
    aws_iam_role_policy_attachment.infrastructure,
    aws_secretsmanager_secret_version.config,
  ]
}

# Express Mode registers the service with Application Auto Scaling, which
# keeps its task count within these bounds. The AWS provider sends the
# service's scaling_target to ECS only alongside another change to the
# service, so a change to task_count alone moves the running service
# through this target instead. Zero drains every task.
resource "aws_appautoscaling_target" "tasks" {
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_express_gateway_service.main.service_name}"
  min_capacity       = var.task_count
  max_capacity       = var.task_count
}

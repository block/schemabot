# SchemaBot on AWS, written by `schemabot aws create`. It calls the SchemaBot
# Terraform module with the shop sample database, and keeps its state in S3.
# Run Terraform in this folder to change it.

terraform {
  required_version = ">= 1.10"
  backend "s3" {
    bucket       = "schemabot-tfstate-123456789012-us-west-2"
    key          = "schemabot/terraform.tfstate"
    region       = "us-west-2"
    use_lockfile = true
  }
}

provider "aws" {
  region = "us-west-2"
}

module "schemabot" {
  source = "../.."

  name  = "schemabot"
  image = "ghcr.io/block/schemabot:latest"
  database = {
    engine = "postgres"
  }
  api_tokens = { cli = "write" }

  # The shop sample lives on the server that holds SchemaBot's state.
  config = {
    databases = {
      shop = {
        type = "postgres"
        environments = {
          staging = { dsn = local.shop_dsn }
        }
      }
    }
  }
}

locals {
  database   = module.schemabot.database
  password   = module.schemabot.database_password
  shop_dsn   = "postgres://${local.database.username}:${local.password}@${local.database.host}:${local.database.port}/shop"
  seed_image = "public.ecr.aws/docker/library/postgres:17-alpine"
}

# A one-off task that creates the shop database and its sample tables. The
# server has no public address, so this runs inside the VPC.
# `schemabot aws create` runs it once, after the first apply.
resource "aws_security_group" "seed" {
  name        = "schemabot-seed"
  description = "Task that creates the shop sample database"
  vpc_id      = module.schemabot.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_ecs_task_definition" "seed" {
  family                   = "schemabot-seed"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = module.schemabot.execution_role_arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name      = "seed"
    image     = local.seed_image
    essential = true
    command   = ["sh", "-c", file("${path.module}/seed.sh")]
    environment = [
      { name = "DB_HOST", value = local.database.host },
      { name = "DB_USER", value = local.database.username },
    ]
    secrets = [{ name = "DB_PASSWORD", valueFrom = local.database.password_secret_arn }]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = module.schemabot.log_group
        awslogs-region        = "us-west-2"
        awslogs-stream-prefix = "seed"
      }
    }
  }])
}

output "url" {
  value = module.schemabot.url
}

output "webhook_url" {
  value = module.schemabot.webhook_url
}

output "api_tokens_secret_arn" {
  value = module.schemabot.api_tokens_secret_arn
}

output "log_group" {
  value = module.schemabot.log_group
}

output "seed" {
  value = {
    cluster         = module.schemabot.cluster
    task_definition = aws_ecs_task_definition.seed.arn
    subnet_ids      = module.schemabot.subnet_ids
    security_group  = aws_security_group.seed.id
  }
}

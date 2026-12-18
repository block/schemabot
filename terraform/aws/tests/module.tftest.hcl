# Plans the module against mocked AWS, so these run without an account.

mock_provider "aws" {
  mock_data "aws_vpc" {
    defaults = {
      id         = "vpc-0123456789abcdef0"
      cidr_block = "172.31.0.0/16"
    }
  }
  mock_data "aws_subnets" {
    defaults = {
      ids = ["subnet-a", "subnet-b"]
    }
  }
  mock_resource "aws_db_instance" {
    defaults = {
      address = "schemabot.abc123.us-west-2.rds.amazonaws.com"
    }
  }
  mock_resource "aws_ecs_express_gateway_service" {
    defaults = {
      ingress_paths = [{ access_type = "PUBLIC", endpoint = "schemabot.ecs.us-west-2.on.aws" }]
    }
  }
  mock_resource "aws_iam_role" {
    defaults = {
      arn = "arn:aws:iam::123456789012:role/schemabot"
    }
  }
  mock_resource "aws_secretsmanager_secret" {
    defaults = {
      arn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:schemabot/config"
    }
  }
}

mock_provider "random" {}

# The try-it shape: a PostgreSQL server for state, one write token, and an App.
run "creates_state_database_tokens_and_github" {
  command = apply

  variables {
    database   = { engine = "postgres", deletion_protection = false, final_snapshot = false }
    api_tokens = { cli = "write", dashboard = "read" }
    github_app = { app_id = "123", private_key = "-----BEGIN RSA PRIVATE KEY-----\nkey\n-----END RSA PRIVATE KEY-----\n", webhook_secret = "hook" }
    config = {
      databases = { shop = { type = "postgres", environments = { staging = { dsn = "env:SHOP_DSN" } } } }
    }
  }

  assert {
    condition     = yamldecode(aws_secretsmanager_secret_version.config.secret_string).storage.dialect == "postgres"
    error_message = "storage uses the created server's engine"
  }
  assert {
    condition     = startswith(yamldecode(aws_secretsmanager_secret_version.config.secret_string).storage.dsn, "postgres://schemabot:")
    error_message = "storage connects as the schemabot user"
  }
  assert {
    condition     = endswith(yamldecode(aws_secretsmanager_secret_version.config.secret_string).storage.dsn, "@schemabot.abc123.us-west-2.rds.amazonaws.com:5432/schemabot")
    error_message = "storage points at the schemabot database on the created server"
  }
  assert {
    condition     = yamldecode(aws_secretsmanager_secret_version.config.secret_string).auth.type == "token"
    error_message = "generated tokens turn on token auth"
  }
  assert {
    condition     = [for token in yamldecode(aws_secretsmanager_secret_version.config.secret_string).auth.tokens : "${token.name}=${token.access}"] == ["cli=write", "dashboard=read"]
    error_message = "each token keeps its name and access"
  }
  assert {
    condition     = yamldecode(aws_secretsmanager_secret_version.config.secret_string).github["app-id"] == "123"
    error_message = "the App's ID reaches the config"
  }
  assert {
    condition     = yamldecode(aws_secretsmanager_secret_version.config.secret_string).databases.shop.type == "postgres"
    error_message = "the caller's config is kept"
  }
  assert {
    condition     = output.url == "https://schemabot.ecs.us-west-2.on.aws" && output.webhook_url == "https://schemabot.ecs.us-west-2.on.aws/webhook"
    error_message = "the URL gets a scheme and the webhook path"
  }
  assert {
    condition     = aws_db_instance.database[0].publicly_accessible == false && aws_db_instance.database[0].db_name == "schemabot"
    error_message = "the state database is private and named schemabot"
  }
}

# A MySQL server turns on the binary log settings Spirit reads.
run "mysql_server_gets_binlog_parameters" {
  command = plan

  variables {
    database = { engine = "mysql" }
  }

  assert {
    condition = length(setsubtract(
      ["binlog_format=ROW", "binlog_row_image=FULL", "performance_schema=1", "activate_all_roles_on_login=1"],
      [for parameter in aws_db_parameter_group.mysql[0].parameter : "${parameter.name}=${parameter.value}"],
    )) == 0
    error_message = "MySQL gets the parameters Spirit needs"
  }
  assert {
    condition     = aws_db_instance.database[0].deletion_protection && !aws_db_instance.database[0].skip_final_snapshot
    error_message = "a created server is protected from deletion and keeps a final snapshot by default"
  }
}

# Bringing your own storage creates no database and passes the config through.
run "uses_storage_from_config" {
  command = plan

  variables {
    config      = { storage = { dsn = "secretsmanager:prod/schemabot#dsn" } }
    secret_arns = ["arn:aws:secretsmanager:us-west-2:123456789012:secret:prod/schemabot"]
  }

  assert {
    condition     = length(aws_db_instance.database) == 0
    error_message = "no database is created"
  }
  assert {
    condition     = length(aws_iam_role.task) == 1
    error_message = "a task role reads the referenced secrets"
  }
}

run "refuses_no_storage" {
  command         = plan
  expect_failures = [var.config]
}

run "refuses_two_storages" {
  command = plan
  variables {
    database = { engine = "postgres" }
    config   = { storage = { dsn = "env:DSN" } }
  }
  expect_failures = [var.config]
}

run "refuses_unknown_token_access" {
  command = plan
  variables {
    database   = { engine = "postgres" }
    api_tokens = { cli = "admin" }
  }
  expect_failures = [var.api_tokens]
}

run "refuses_a_vpc_without_subnets" {
  command = plan
  variables {
    database = { engine = "postgres" }
    vpc_id   = "vpc-0123456789abcdef0"
  }
  expect_failures = [var.subnet_ids]
}

# One task runs by default.
run "runs_one_task" {
  command = plan
  variables {
    database = { engine = "postgres" }
  }

  assert {
    condition     = aws_ecs_express_gateway_service.main.scaling_target[0].min_task_count == 1 && aws_ecs_express_gateway_service.main.scaling_target[0].max_task_count == 1
    error_message = "the service runs exactly one task"
  }
  assert {
    condition     = aws_appautoscaling_target.tasks.resource_id == "service/schemabot/schemabot" && aws_appautoscaling_target.tasks.min_capacity == 1 && aws_appautoscaling_target.tasks.max_capacity == 1
    error_message = "Application Auto Scaling holds the service at one task"
  }
  assert {
    condition     = length([for env in aws_ecs_express_gateway_service.main.primary_container[0].environment : env if startswith(env.name, "OTEL_")]) == 0
    error_message = "no OpenTelemetry export without otlp"
  }
}

# task_count fixes how many tasks run; zero stops SchemaBot. A change to it
# alone reaches the running service through Application Auto Scaling.
run "stops_with_zero_tasks" {
  command = plan
  variables {
    database   = { engine = "postgres" }
    task_count = 0
  }

  assert {
    condition     = aws_ecs_express_gateway_service.main.scaling_target[0].min_task_count == 0 && aws_ecs_express_gateway_service.main.scaling_target[0].max_task_count == 0
    error_message = "zero tasks run"
  }
  assert {
    condition     = aws_appautoscaling_target.tasks.min_capacity == 0 && aws_appautoscaling_target.tasks.max_capacity == 0
    error_message = "Application Auto Scaling drains every task"
  }
}

# A secret in another account is decrypted with its account's key, which the
# task role's own policy has to allow.
run "decrypts_with_another_accounts_key" {
  command = plan
  variables {
    database     = { engine = "postgres" }
    secret_arns  = ["arn:aws:secretsmanager:us-west-2:210987654321:secret:orders-production-dsn-XyZ123"]
    kms_key_arns = ["arn:aws:kms:us-west-2:210987654321:key/1234abcd-12ab-34cd-56ef-1234567890ab"]
  }

  assert {
    condition     = jsondecode(aws_iam_role_policy.task_kms[0].policy).Statement[0].Action == "kms:Decrypt" && jsondecode(aws_iam_role_policy.task_kms[0].policy).Statement[0].Resource == ["arn:aws:kms:us-west-2:210987654321:key/1234abcd-12ab-34cd-56ef-1234567890ab"]
    error_message = "the task role decrypts with the other account's key"
  }
}

run "refuses_a_negative_task_count" {
  command = plan
  variables {
    database   = { engine = "postgres" }
    task_count = -1
  }
  expect_failures = [var.task_count]
}

# otlp sets the OpenTelemetry endpoint and protocol, and reads the headers
# from their secret.
run "exports_to_otlp" {
  command = plan
  variables {
    database = { engine = "postgres" }
    otlp = {
      endpoint           = "https://otlp.example.com"
      protocol           = "grpc"
      headers_secret_arn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:otlp-headers-AbCdEf"
    }
  }

  assert {
    condition = length(setsubtract(
      ["OTEL_EXPORTER_OTLP_ENDPOINT=https://otlp.example.com", "OTEL_EXPORTER_OTLP_PROTOCOL=grpc"],
      [for env in aws_ecs_express_gateway_service.main.primary_container[0].environment : "${env.name}=${env.value}"],
    )) == 0
    error_message = "the endpoint and protocol reach the container"
  }
  assert {
    condition     = contains([for secret in aws_ecs_express_gateway_service.main.primary_container[0].secret : "${secret.name}=${secret.value_from}"], "OTEL_EXPORTER_OTLP_HEADERS=arn:aws:secretsmanager:us-west-2:123456789012:secret:otlp-headers-AbCdEf")
    error_message = "the headers come from their secret"
  }
  assert {
    condition     = contains(jsondecode(aws_iam_role_policy.execution_secrets.policy).Statement[0].Resource, "arn:aws:secretsmanager:us-west-2:123456789012:secret:otlp-headers-AbCdEf")
    error_message = "the execution role can read the headers secret"
  }
}

run "refuses_an_unknown_otlp_protocol" {
  command = plan
  variables {
    database = { engine = "postgres" }
    otlp     = { endpoint = "https://otlp.example.com", protocol = "http/json" }
  }
  expect_failures = [var.otlp]
}

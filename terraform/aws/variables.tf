variable "name" {
  description = "Name of the service, and the prefix of every resource the module creates"
  type        = string
  default     = "schemabot"
}

variable "image" {
  description = "SchemaBot container image. Pin a release, such as ghcr.io/block/schemabot:v0.1.92"
  type        = string
  default     = "ghcr.io/block/schemabot:latest"
}

variable "cpu" {
  description = "Task CPU units: a power of two from 256 to 4096"
  type        = string
  default     = "256"
}

variable "memory" {
  description = "Task memory in MiB, from 512 to 8192"
  type        = string
  default     = "512"
}

variable "cpu_architecture" {
  description = "ARM64 or X86_64. The released image supports both"
  type        = string
  default     = "ARM64"
}

variable "vpc_id" {
  description = "VPC to run in. Null uses the account's default VPC"
  type        = string
  default     = null
}

variable "subnet_ids" {
  description = "Subnets for the service and the database, in at least two Availability Zones. Null uses the VPC's default subnets"
  type        = list(string)
  default     = null

  validation {
    condition     = var.subnet_ids != null || var.vpc_id == null
    error_message = "Pass subnet_ids with vpc_id: only the default VPC has default subnets."
  }
}

variable "security_group_ids" {
  description = "Security groups for the service's tasks. Null lets ECS use the VPC's default security group"
  type        = list(string)
  default     = null
}

variable "database" {
  description = <<-EOT
    Creates an RDS server whose schemabot database holds SchemaBot's state, and
    sets storage in the server config. Null leaves storage to var.config.
  EOT
  type = object({
    engine                  = string
    engine_version          = optional(string)
    instance_class          = optional(string, "db.t4g.micro")
    allocated_storage       = optional(number, 20)
    backup_retention_period = optional(number, 7)
    deletion_protection     = optional(bool, true)
    final_snapshot          = optional(bool, true)
  })
  default = null

  validation {
    condition     = var.database == null || contains(["mysql", "postgres"], try(var.database.engine, ""))
    error_message = "database.engine must be mysql or postgres."
  }
  validation {
    # The MySQL binary log Spirit reads needs automated backups.
    condition     = var.database == null || try(var.database.backup_retention_period, 0) >= 1
    error_message = "database.backup_retention_period must be at least 1."
  }
}

variable "config" {
  description = <<-EOT
    SchemaBot server config, as you would write it in YAML (see docs/configuration.md).
    The module adds storage, auth and github when it creates them, so set those here
    only when the matching input is unset.
  EOT
  type        = any
  default     = {}

  validation {
    condition     = !(var.database != null && can(var.config.storage))
    error_message = "Set storage in config or create a database with var.database, not both."
  }
  validation {
    condition     = var.database != null || can(var.config.storage)
    error_message = "SchemaBot needs storage: create a database with var.database, or set storage in config."
  }
  validation {
    condition     = !(length(var.api_tokens) > 0 && can(var.config.auth))
    error_message = "Set auth in config or generate tokens with var.api_tokens, not both."
  }
}

variable "api_tokens" {
  description = "Named API tokens to generate, mapped to their access: read or write. Their values are in the api_tokens_secret_arn secret"
  type        = map(string)
  default     = {}

  validation {
    condition     = alltrue([for access in values(var.api_tokens) : contains(["read", "write"], access)])
    error_message = "Each api_tokens access must be read or write."
  }
}

variable "github_app" {
  description = "The GitHub App SchemaBot runs as, such as the files schemabot github create-app saves. Null leaves github to var.config"
  type = object({
    app_id         = string
    private_key    = string
    webhook_secret = string
  })
  default   = null
  sensitive = true
}

variable "secret_arns" {
  description = "Secrets Manager secrets the server reads at runtime, through secretsmanager: references in var.config"
  type        = list(string)
  default     = []
}

variable "kms_key_arns" {
  description = "KMS keys that encrypt secrets in var.secret_arns, for a secret in another account whose key the task role must be allowed to decrypt with"
  type        = list(string)
  default     = []
}

variable "log_retention_days" {
  description = "How long CloudWatch keeps the service's logs"
  type        = number
  default     = 30
}

variable "task_count" {
  description = "How many SchemaBot tasks run. They share the work through SchemaBot's storage; 0 stops SchemaBot, such as while you move its storage"
  type        = number
  default     = 1

  validation {
    condition     = var.task_count >= 0 && floor(var.task_count) == var.task_count
    error_message = "task_count must be a whole number, 0 or more."
  }
}

variable "otlp" {
  description = "Where SchemaBot sends its metrics and traces over OpenTelemetry (OTLP). headers_secret_arn names a secret holding the OTLP headers, such as Authorization=Bearer <token>. Null sends none"
  type = object({
    endpoint           = string
    protocol           = optional(string, "http/protobuf")
    headers_secret_arn = optional(string)
  })
  default = null

  validation {
    condition     = var.otlp == null || contains(["grpc", "http/protobuf"], try(var.otlp.protocol, ""))
    error_message = "otlp.protocol must be grpc or http/protobuf."
  }
}

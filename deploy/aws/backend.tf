terraform {
  backend "s3" {
    # bootstrap.sh creates the bucket and passes its name and region at init:
    #   terraform init -backend-config="bucket=schemabot-terraform-state-<account>" -backend-config="region=<region>"
    key          = "deploy/aws/terraform.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}

#!/usr/bin/env bash
# Create (or update) the SchemaBot try-it box on AWS.
#
#   deploy/aws/scripts/bootstrap.sh --type postgres     # or mysql
#
# Safe to run again: each step skips what is already done. Needs aws (signed
# in), terraform >= 1.10 and schemabot on PATH; gh is optional and lets the
# GitHub setup page create a test repository.
set -euo pipefail

usage() {
    cat <<EOF
Usage: $0 --type mysql|postgres [--region REGION] [--image IMAGE] [--org GITHUB_ORG] [--app-name NAME] [-y]

  --type      Database engine for the RDS server (required the first time)
  --region    AWS region (default: us-west-2, or \$AWS_REGION)
  --image     SchemaBot image to run (default: ghcr.io/block/schemabot:latest)
  --org       Create the GitHub App under this organization instead of your account
  --app-name  GitHub App name (default: schemabot-<org or user>)
  -y          Apply Terraform changes without asking
EOF
}

ENGINE=""
REGION="${AWS_REGION:-us-west-2}"
ORG=""
APP_NAME=""
IMAGE=""
APPROVE=()
while [ $# -gt 0 ]; do
    case "$1" in
        --type) ENGINE="${2:-}"; shift 2 ;;
        --region) REGION="${2:-}"; shift 2 ;;
        --image) IMAGE="${2:-}"; shift 2 ;;
        --org) ORG="${2:-}"; shift 2 ;;
        --app-name) APP_NAME="${2:-}"; shift 2 ;;
        -y) APPROVE=(-auto-approve); shift ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
done

TF_DIR="$(cd "$(dirname "$0")/.." && pwd)"
VARS="$TF_DIR/schemabot.auto.tfvars"
cd "$TF_DIR"

for tool in aws terraform schemabot; do
    if ! command -v "$tool" >/dev/null; then
        echo "Install $tool first; see deploy/aws/README.md." >&2
        exit 1
    fi
done
ACCOUNT=$(aws sts get-caller-identity --query Account --output text) || {
    echo "Sign in to AWS first: aws login (or aws sso login)." >&2
    exit 1
}

# The engine is fixed once chosen: switching it would replace the database.
saved_var() { sed -n "s/^$1 *= *\"\(.*\)\"$/\1/p" "$VARS" 2>/dev/null; }
SAVED_ENGINE=$(saved_var engine)
if [ -n "$SAVED_ENGINE" ] && [ -n "$ENGINE" ] && [ "$ENGINE" != "$SAVED_ENGINE" ]; then
    echo "This box already runs $SAVED_ENGINE. Run destroy.sh before switching to $ENGINE." >&2
    exit 1
fi
ENGINE="${ENGINE:-$SAVED_ENGINE}"
if [ "$ENGINE" != "mysql" ] && [ "$ENGINE" != "postgres" ]; then
    usage >&2
    exit 2
fi
SAVED_REGION=$(saved_var aws_region)
if [ -n "$SAVED_REGION" ] && [ "$REGION" != "$SAVED_REGION" ]; then
    echo "This box runs in $SAVED_REGION; pass --region $SAVED_REGION or run destroy.sh first." >&2
    exit 1
fi
GITHUB_APP_DIR=$(saved_var github_app_dir)
IMAGE="${IMAGE:-$(saved_var image)}"

write_vars() {
    cat >"$VARS" <<EOF
# Written by scripts/bootstrap.sh; terraform reads it on every run.
engine         = "$ENGINE"
aws_region     = "$REGION"
github_app_dir = "$GITHUB_APP_DIR"
EOF
    if [ -n "$IMAGE" ]; then
        echo "image          = \"$IMAGE\"" >>"$VARS"
    fi
}
write_vars

echo "==> Terraform state bucket"
BUCKET="schemabot-terraform-state-$ACCOUNT-$REGION"
if ! aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
    if [ "$REGION" = "us-east-1" ]; then
        aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" >/dev/null
    else
        aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" \
            --create-bucket-configuration "LocationConstraint=$REGION" >/dev/null
    fi
    aws s3api put-bucket-versioning --bucket "$BUCKET" --versioning-configuration Status=Enabled
    aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
        BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
    echo "    created $BUCKET"
fi
terraform init -input=false -upgrade \
    -backend-config="bucket=$BUCKET" -backend-config="region=$REGION" >/dev/null

# SchemaBot creates its tables at startup, but not the database that holds
# them, so the database comes first and the seed task runs before the service.
echo "==> Database ($ENGINE)"
terraform apply -input=false ${APPROVE[@]+"${APPROVE[@]}"} \
    -target=aws_db_instance.main -target=aws_ecs_task_definition.seed \
    -target=aws_security_group.seed -target=aws_ecs_cluster.main

echo "==> Seeding the shop sample and the schemabot database"
TASK=$(aws ecs run-task --region "$REGION" \
    --cluster "$(terraform output -raw cluster)" \
    --task-definition "$(terraform output -raw seed_task_definition)" \
    --launch-type FARGATE \
    --network-configuration "$(terraform output -raw seed_network_configuration)" \
    --query 'tasks[0].taskArn' --output text)
aws ecs wait tasks-stopped --region "$REGION" --cluster "$(terraform output -raw cluster)" --tasks "$TASK"
EXIT=$(aws ecs describe-tasks --region "$REGION" --cluster "$(terraform output -raw cluster)" --tasks "$TASK" \
    --query 'tasks[0].containers[0].exitCode' --output text)
if [ "$EXIT" != "0" ]; then
    echo "The seed task failed (exit $EXIT). Its output: deploy/aws/scripts/logs.sh seed" >&2
    exit 1
fi

echo "==> SchemaBot service"
terraform apply -input=false ${APPROVE[@]+"${APPROVE[@]}"}
URL=$(terraform output -raw url)

if [ -z "$GITHUB_APP_DIR" ]; then
    echo "==> GitHub App"
    CREDENTIALS="$HOME/.schemabot/credentials"
    MARKER=$(mktemp)
    trap 'rm -f "$MARKER"' EXIT
    ARGS=(github create-app --webhook-url "$URL/webhook" --schema-dir "$TF_DIR/schema/$ENGINE")
    [ -n "$ORG" ] && ARGS+=(--org "$ORG")
    [ -n "$APP_NAME" ] && ARGS+=(--name "$APP_NAME")
    schemabot "${ARGS[@]}"
    APP_JSON=$(find "$CREDENTIALS" -name app.json -newer "$MARKER" 2>/dev/null | head -n 1)
    if [ -z "$APP_JSON" ]; then
        echo "No new GitHub App was saved under $CREDENTIALS. Run this script again to retry." >&2
        exit 1
    fi
    GITHUB_APP_DIR=$(dirname "$APP_JSON")
    write_vars
    echo "==> Giving SchemaBot the App's credentials"
    terraform apply -input=false ${APPROVE[@]+"${APPROVE[@]}"}
fi

echo "==> CLI profile"
TOKEN=$(aws secretsmanager get-secret-value --region "$REGION" \
    --secret-id "$(terraform output -raw api_token_secret)" --query SecretString --output text)
CLI_CONFIG="$HOME/.schemabot/config.yaml"
if [ ! -e "$CLI_CONFIG" ]; then
    mkdir -p "$(dirname "$CLI_CONFIG")"
    (
        umask 077
        cat >"$CLI_CONFIG" <<EOF
default_profile: aws
profiles:
  aws:
    endpoint: "$URL"
    token: "$TOKEN"
EOF
    )
    echo "    wrote profile aws to $CLI_CONFIG"
elif grep -q "^  aws:" "$CLI_CONFIG"; then
    echo "    $CLI_CONFIG already has a profile named aws; left it as is."
else
    echo "    Add this profile under profiles: in $CLI_CONFIG:"
    echo "      aws:"
    echo "        endpoint: \"$URL\""
    echo "        token: <run: aws secretsmanager get-secret-value --secret-id $(terraform output -raw api_token_secret) --query SecretString --output text>"
fi

cat <<EOF

SchemaBot is running at $URL

Open a pull request on the test repository that changes a file under the
schema directory, and SchemaBot comments with the plan. From the CLI:

  schemabot status --profile aws
EOF

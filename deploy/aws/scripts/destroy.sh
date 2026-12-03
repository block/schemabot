#!/usr/bin/env bash
# Delete the SchemaBot try-it box: the service, the database and its data,
# and the secrets. Always asks first.
set -euo pipefail

cd "$(dirname "$0")/.."
if [ ! -e schemabot.auto.tfvars ]; then
    echo "No box to destroy: run bootstrap.sh first." >&2
    exit 1
fi

cat <<'EOT'
This deletes the SchemaBot service, the RDS server with the shop and
schemabot databases (no final snapshot), and the box's secrets.
It keeps the Terraform state bucket and the GitHub App; delete the App
in its settings on GitHub if you no longer want it.
EOT
read -rp "Type destroy to continue: " CONFIRM
if [ "$CONFIRM" != "destroy" ]; then
    echo "Nothing deleted."
    exit 1
fi

terraform destroy -input=false
rm -f schemabot.auto.tfvars
echo "Destroyed. Run bootstrap.sh to start again."

#!/usr/bin/env bash
# Read-only check of the schemabot-bb-square-staging GitHub App and its
# installations. Prints App and installation events/permissions only; the
# private key and JWT stay in shell variables and are never printed or written.
set -euo pipefail

export AWS_PROFILE=bb-square-staging-dx-admin-operator AWS_REGION=us-west-2

secret=$(aws secretsmanager get-secret-value \
  --secret-id /services/schemabot/service-secrets/github-app \
  --query SecretString --output text)
app_id=$(jq -r '."app-id"' <<<"$secret")
key=$(jq -r '."private-key"' <<<"$secret")
unset secret

b64url() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
now=$(date +%s)
header=$(printf '{"alg":"RS256","typ":"JWT"}' | b64url)
payload=$(printf '{"iat":%d,"exp":%d,"iss":"%s"}' $((now - 60)) $((now + 540)) "$app_id" | b64url)
sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha256 -sign <(printf '%s\n' "$key") | b64url)
unset key
jwt="$header.$payload.$sig"

gh_get() {
  curl -fsS -H "Authorization: Bearer $jwt" \
    -H "Accept: application/vnd.github+json" \
    -H "X-GitHub-Api-Version: 2022-11-28" \
    "https://api.github.com$1"
}

echo "== App (what the App asks for)"
gh_get /app | jq '{slug, id, updated_at, events: (.events | sort), permissions}'

echo
echo "== Installations (what each installation has actually accepted)"
gh_get '/app/installations?per_page=100' | jq '.[] | {
  id, account: .account.login, created_at, updated_at, suspended_at,
  repository_selection, events: (.events | sort), permissions
}'
unset jwt

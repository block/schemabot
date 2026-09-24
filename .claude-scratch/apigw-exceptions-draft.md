# Draft: 7 exceptions for "API Gateway not private to VPC" (SchemaBot webhook ingress)

Filing path: Cloud Security Exception form (Wiz misconfig findings still use CSE),
`https://console.sqprod.co/app/<app>/security/exceptions`, one form per app.
Questions about CSE go to #cloudsec-misconfig-exception-management.

## Shared fields

- **Policy / finding:** API Gateway not private to VPC (Wiz misconfig)
- **Type:** Icebox, expiry 2027-05-06 (180 days). This is a deferral with a planned fix, not a permanent Won't Fix.
- **Reason:** Alternative controls

## Justification (same text for every gateway)

This REST API Gateway receives GitHub App webhooks for SchemaBot, the schema change service. GitHub delivers webhooks from the public internet, so a private, VPC-only gateway would stop all deliveries and break schema change checks on pull requests. The endpoint has to stay internet-reachable until the replacement below is in place.

Compensating controls on this gateway:

1. The resource policy denies every request whose source IP is not in GitHub's published webhook ranges (`api.github.com/meta` `hooks`), so only GitHub can reach it.
2. The API exposes a single route, `POST /webhook`. There are no other methods or paths.
3. That route goes through a VPC link to an internal NLB whose only targets are the SchemaBot pod IPs. No EC2 instance is reachable through the gateway (fixed 2026-11-06 in builderbot-platform-core-infrastructure #4793, #4800, #4806 and #4822).
4. SchemaBot verifies the HMAC signature (`X-Hub-Signature-256`) of every delivery against the GitHub App's webhook secret, and rejects unsigned or mismatched requests before doing any work.

Planned fix: move SchemaBot's webhook ingress onto the cell's BuilderBot `public-ingress` gateway (Cloudflare-fronted, Cloudflare source ranges only, authenticated origin pulls). This is the pattern bbpci #1651 already uses for a third-party webhook. Once a cell is moved, its API Gateway, VPC link and SchemaBot NLB are deleted, which removes this finding. Design notes: schema-change-notes `2026/11/schemabot-webhook-ingress-bb-vs-bpci-2026-11-06.md`.

## Per gateway

| Deadline | App (CSE form) | Env | Account | API ID | Name | Managed in |
|---|---|---|---|---|---|---|
| 2026-11-29 | bb-square | staging | 643927890258 | g585g45g32 | bb-square-schemabot-webhook | bb-utility (terragrunt) |
| 2026-11-29 | bb-tenant-alpha | production | 890679491746 | 9tlt6yikl7 | bb-tenant-alpha-schemabot-webhook | bb-tenant-alpha (atlantis) |
| 2026-11-29 | bb-public | production | 433851229429 | ff45a51gvk | bb-public-schemabot-webhook | bb-public (atlantis) |
| 2026-11-30 | bb-public | staging | 184618321031 | 412x6cotje | bb-public-schemabot-webhook | bb-utility (terragrunt) |
| 2026-11-30 | bb-block | production | 379604374176 | dpjha1mdh3 | bb-block-schemabot-webhook | bb-block (atlantis) |
| 2026-11-30 | bb-block | staging | 106062678088 | 6tgwvge9p9 | bb-block-schemabot-webhook | bb-block (atlantis) |
| 2026-12-03 | bb-square | production | 817760957212 | cc75d1ibbk | bb-square-schemabot-webhook | bb-utility (terragrunt) |

All seven: EDGE endpoint, one `POST /webhook` route through a VPC link, and a resource policy that denies source IPs outside the allowlist (checked 2026-11-06).

**bb-block staging (6tgwvge9p9) does not match control 1 yet.** Its allowlist has 6 ranges and is missing GitHub's three current `9.234.x` hook ranges (`9.234.106.48/28`, `9.234.98.160/28`, `9.234.98.176/28`). The other six gateways match GitHub's list exactly. Fix the allowlist in bb-block first, or reword control 1 for this one gateway.

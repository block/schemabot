# Exception draft: SchemaBot webhook API Gateways, "not private to the VPC"

## Fields

- **Application:** schemabot
- **Type:** WONT_FIX
- **Reason:** ACCEPTED_RISK
- **Control:** `aws_api_gateway_is_not_private_to_the_vpc` (CLOUDSEC - AWS API Gateway is not private to the VPC)
- **External link:** https://square-console.sqprod.co/app/cash-utility/security/exceptions?id=4dfdfb39-f792-4f74-b7c9-7283d60a6375
- **Stakeholders:** armand (OWNER, SERVICE_OWNER), rileypruitt (REVIEWER, RISK_OWNER)

## Justification

> The API Gateways configured for all SchemaBot instances route webhooks from GitHub to the SchemaBot service(s) running in our EKS clusters. We have a SchemaBot instance per BuilderBot cell that BuilderBot Platform manages with Terraform. Only authenticated requests from GitHub are properly processed by SchemaBot.
>
> This is the same accepted risk as the Atlantis API Gateway exception: https://square-console.sqprod.co/app/cash-utility/security/exceptions?id=4dfdfb39-f792-4f74-b7c9-7283d60a6375

## Scope: 7 gateways, one per cell

| Account | Cell | Env | Gateway | Bundle deadline |
|---|---|---|---|---|
| 106062678088 | bb-block | staging | bb-block-schemabot-webhook | 11-30 |
| 379604374176 | bb-block | production | bb-block-schemabot-webhook | 11-30 |
| 184618321031 | bb-public | staging | bb-public-schemabot-webhook | 11-30 |
| 433851229429 | bb-public | production | bb-public-schemabot-webhook | 11-29 |
| 643927890258 | bb-square | staging | bb-square-schemabot-webhook | 11-29 |
| 817760957212 | bb-square | production | bb-square-schemabot-webhook | 12-03 |
| 890679491746 | bb-tenant-alpha | production | bb-tenant-alpha-schemabot-webhook | 11-29 |

Open bundles this closes:

- 6d123d0000bf9a78174e961320d9ba9400053bb1af83c67beecaad7318553137
- 8f6a3f643ca0b8b18540151ecd7950fbbe41c60884717e2542651f747b415a16
- 4fcb962704c4385b12ed2022095a2d95a0eb9268aa20098ef322c7f7983783f4
- db6a3455aee57229363a990194ad978d9e65e58ec62688f10423581142918476
- bc3e7d138719ab9d38cd89b309dcd4d67373dc770ca74122f8d563ab5507be2a
- eb7433451461dab7afe1fbbfc6719c6fe922c1939656cab4f4e4a7ef5d102a93
- 283b556e1ee0288795be8da72c882fa376131283613f5866ca85d0d1ab6157fe

## Scoping, matching Atlantis

The Atlantis exception is `squareup/cloud-exceptions` `exceptions/cash-utility/4dfdfb39-f792-4f74-b7c9-7283d60a6375.json`. It lives under the app that owns the accounts, exempts the whole accounts, is valid for 1 year, and is re-filed each year. This one copies that shape:

```json
{
  "name": "schemabot-webhook-api-gateway-public",
  "application": "schemabot",
  "control_id": "aws_api_gateway_is_not_private_to_the_vpc",
  "variables": {
    "exempted_subscriptions": [
      "106062678088", "379604374176",
      "184618321031", "433851229429",
      "643927890258", "817760957212",
      "890679491746"
    ]
  },
  "expression": "subscriptionId in exempted_subscriptions",
  "reason": "accepted_risk",
  "not_valid_after": "<filing date + 1 year>"
}
```

## EC2 bundles (separate control)

Atlantis files `ec2_instance_is_publicly_exposed_via_api_gateway` as one exception per issue, with the same justification (`28c92e1c-...`, `d7ea6ec0-...`: `exempted_issues: [<issue uid>]`, `expression: "false"`). Our flagged nodes change whenever SchemaBot pods move, so per-issue exceptions would need re-filing for each new node.

## FILED 2026-11-20 (resource-scoped, gateways only)

- Exception: `e4008621-29cf-46bd-bd5f-366593ff2ad2` (PENDING), https://console.sqprod.co/appsecreporter/admin/search/exceptions?exception_id=e4008621-29cf-46bd-bd5f-366593ff2ad2
- Filed via the appsecreporter API instead of the account-scoped console route. 7 policies, each = advisory `e8868b29-f285-4ad6-a136-b90d7c0ca833` AND one gateway ARN resource. One `add_policy_constraints` call makes one AND-policy, so it was called once per gateway.
- Linked issues: exactly the 7 gateway issues above.
- Stakeholders: armand OWNER/SERVICE_OWNER, rileypruitt OWNER/RISK_OWNER. The API rejects RISK_OWNER on a REVIEWER, despite its docs.
- A gateway recreated by Terraform gets a new resource uid and would fall out of the exception.

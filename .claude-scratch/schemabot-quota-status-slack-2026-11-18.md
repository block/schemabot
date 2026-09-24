*SchemaBot GitHub quota: status as of 4:05pm ET*

*Where we are*
• SchemaBot is working again. Neither GitHub App has been rate limited since 3:29pm ET (production since 3:11pm).
• We have no headroom yet. Production is using about 15,000 requests an hour, which is its whole hourly limit.
• The required SchemaBot checks are still *off*. PRs can merge without them.

*What happened today*
• The production App ran out of quota three times: around 12:30–1:11pm, 1:50–2:11pm and 2:50–3:11pm ET. The staging App ran out twice: around 1:20pm and 3:04–3:29pm ET. While a quota was out, SchemaBot checks stopped updating for every team.
• The first two (before 2:11pm): a stack of 45 draft PRs in cash-server. Each push re-plans the PR's schema files, and cash-server made about 60% of all requests. We asked the author to pause pushes.
• The last one (2:50pm): our own checks backfill, run to restore missing checks. It planned java#520057, which renames 409 schema files across 28 databases, and that one plan read about 13,000 files across the two Apps. We've stopped running backfills.

*Required checks*
• We turned the checks to evaluate-only at 2:21pm ET (security-github-scripts#507), so PRs weren't blocked by checks that couldn't post.
• We audited every PR merged in SchemaBot repos since then (190 PRs, through 3:50pm ET). None merged without its schema change applied. Two of them had schema changes, and both finished applying before they merged.
• We'll turn the checks back on (security-github-scripts#508) once the quota has room, and re-run the audit first.

*Next*
• Raise the production App's limit from 15,000 to 50,000 requests an hour.
• Fix the plan so it reads each schema file once instead of once per environment and push. This is spec'd and going to an implementer.
• Cut the duplicate pull-request lookups. They are half of all production calls.
• Until then: no backfills, and please avoid pushes to java#520057 and to the sessionhub evals stack in cash-server.

Write-ups: schema-change-notes#1014 (cash-server stack), schema-change-notes#1015 (java#520057).

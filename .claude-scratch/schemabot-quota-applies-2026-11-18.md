*Schema changes SchemaBot ran during today's GitHub quota exhaustion*
Window: 12:20pm–4:10pm ET (17:20–21:10 UTC). Source: `sq schemabot status` for staging, production and sandbox, plus each PR's checks and merge time.

*Summary*
• 16 PRs had a schema change applied in the window. Every apply finished. No apply failed, stalled or was cancelled because of the quota.
• The one failure was unrelated: sl8 on staging lacked a grant (error 1142). It was fixed and the retry succeeded 30 minutes later.
• 12 PRs merged. Each merged only after its production apply had completed and its SchemaBot checks were green.
• The applies themselves don't use GitHub, so the quota didn't slow them. What it slowed was checks and comments: three production checks posted 5–8 minutes after their apply finished. All the others posted within about 10 seconds.

*Merged: production apply finished, then the PR merged*
```
PR                    database        prod apply (ET)     merged (ET)
genie#4809            genie-runtime   12:27–12:28pm       2:18pm   (Strata)
corporate-card#6751   corporate-card  12:39pm             12:54pm
java#519876           hikari          1:11pm              1:21pm
cash-server#152239    risk_core       1:17pm              1:58pm
cash-server#152581    cash_idv        1:41pm              2:15pm
cash-loanstar#12917   loanstar        1:51–2:23pm         2:45pm   (PlanetScale)
genie#4855            genie           2:11pm              2:18pm
go-square#106429      mbcomputer      2:17pm              2:22pm
corporate-card#6740   corporate-card  2:42–2:47pm         2:47pm
billpay#1893          billpay         3:44pm              3:56pm
genie#4865            genie           3:47pm              3:53pm
java#519515           metanexus       3:56pm              4:02pm
```

*Merged: staging only*
• sl8#9 (onboarding, staging check only). The staging apply failed at 12:56pm on a missing grant. It completed at 1:28pm, and the PR merged at 1:39pm.

*Applied, PR still open*
• prospie#734 (onboarding): the staging apply ran 12:23–2:34pm, a 2h11m copy. It ran straight through two exhaustions and completed.
• cash-server#152609 (intersect): staging was applied at 3:05pm. Production hasn't been applied yet, so its production check is `action_required`. That is expected.
• appointments#19388 (onboarding): sandbox was applied at 12:56pm.

*Still running from before the window*
• java#518768 (privacyvault): the production apply has been running since yesterday at 1:46pm ET. Its staging and sandbox checks are green, and the production check is in progress.

*Checks that posted late*
• genie#4809: the production apply finished at 12:28pm, and its check posted at 12:34pm.
• corporate-card#6751: the production apply finished at 12:39pm, and its check posted at 12:47pm.
• cash-server#152239: the production apply finished at 1:17pm, and its check posted at 1:24pm.
• Every other check posted within about 10 seconds of its apply finishing.

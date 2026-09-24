# Cycle 5 pulse check — 2026-11-21

Source: live fleet API, re-pulled after writing 49 safety analyses; risk computed with the site's own `riskOf`; PR checks from GitHub at the same time.

## Headline
- 527 / 649 onboarded (81%). **122 open.**
- Calendar: BFCM freeze Nov 25–30 leaves ~11 working days (Nov 23–24, Dec 1–11). Clearing 122 needs ~55/week; the last 4 weeks averaged ~34/week, and what is left is the hard tail.
- Risk: 20 high, 87 medium, 15 low.

## Pipeline: owner stamp → we apply → merge
The gate is the owning team's stamp. After it, we run the applies ourselves (drift is already analyzed) and merge.

| Stage | Open PR records | Notes |
|---|---|---|
| Awaiting owner stamp | 85 | 52 also have an apply pending for us after the stamp. 9 have CI failing. |
| Changes requested | 2 | |
| Draft (ours to flip) | 12 | 4 have an apply pending |
| **Stamped** | 10 | 4 have an apply pending (our queue now). 5 have CI failing. |
| No PR | 11 | Kiran 8, Armand 3 |
| PR merged/closed but record open | 2 | loyalizer (quarantined), armeria_exemplar_service (PR closed) |

Awaiting stamp or changes requested (87), by DRI and outreach age:

| DRI | Never | Stale >7d | Fresh |
|---|---|---|---|
| Jash | 17 | 18 | 15 |
| Kiran | 1 | 21 | 4 |
| Armand | 1 | 0 | 10 |

By repo: java 37, cash-server 13, go-square 4, others 1 each.

## Derisk, highest leverage first
1. **Stamped PRs (10): finish them now.**
   - Merge bb-qualifier java#505056: stamped, all green.
   - Apply then merge: audience-gen mae-audience-gen#517 (staging) and billing#2687 (production + sandbox, 223-change plan, so review the drift first). merbro cash-server#145168 needs its buildkite failure fixed first.
   - Fix CI: filing-broker cash-server#129144 and soulbound cash-server#126412 (SchemaBot staging FAILURE), and attribution go-square#101217 (stale branch + Kochiku).
   - pos-modes java#513880 and api-catalog go-square#101216 need an Owner Owl owner.
2. **Get stamps: 87 waiting (85 for a stamp, 2 with changes requested), and this is the schedule risk.** 18 have never had outreach and 39 haven't had any in over 7 days (21 of those are Kiran's). Every stamp we get before Nov 25 lets us apply before the freeze.
3. **Java (37 waiting) is the biggest single block.** The global approver is the fallback for the safe ones once owners have had notice. That's your call.
4. **Flip the 12 drafts to ready** and tick the task lists on the 17 PRs where "Task List Completed" fails, so nothing is stuck on us.
5. **Scope decisions for Monday:** the 11 no-PR records (8 Kiran), plus banking_balances (decommissioning), capital_consumer (decommissioned), ecom_ds (base image + Etre ambiguity), hw_trim (waits on owner #431), loyalizer (reverted), repo_quest (region gap).

## High risk (20)
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| ap-replat-dashboard | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| auditron | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| backfila | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| bankcompleteness | Armand | high | unknown | — | never |  | No onboarding PR yet. |
| billing | Kiran | high | dangerous | [billing/pull/2687](https://github.com/squareup/billing/pull/2687) | 22d | production, sandbox | Large plan: 223 changes to reconcile (sandbox 60 charset changes, sandbox 160 column changes, sandbox 2 column drops, sandbox 1 index change).; billing needs the owning team to approve.; Last outreach 22d ago: follow-up due. |
| finnie-ui | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| hub-ski | Jash | high | dangerous | [go/pull/7844](https://github.com/squareup/go/pull/7844) | never | staging | Large plan: 216 changes to reconcile (staging 28 charset changes, staging 172 column changes, staging 8 column drops, staging 3 index changes, staging 2 key changes, staging 3 table drops).; go needs the owning team to approve.; PR has no outreach yet. |
| hw-trim | Jash | high | dangerous | [hw-trim/pull/425](https://github.com/squareup/hw-trim/pull/425) | 43d | production | Drops data in production: production 7 column drops.; hw-trim needs the owning team to approve.; Last outreach 43d ago: follow-up due. |
| hyperloop | Jash | high | dangerous | [hyperloop/pull/883](https://github.com/squareup/hyperloop/pull/883) | never | staging | Large plan: 67 changes to reconcile (staging 3 new tables or columns, staging 46 column changes, staging 17 index changes, staging 1 table drop).; hyperloop needs the owning team to approve.; PR has no outreach yet. |
| it-oae-webapp | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| mr-b | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| netcm | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| nexabeam | Armand | high | unknown | — | 1d |  | No onboarding PR yet. |
| pay-orch | Jash | high | dangerous | [java/pull/505072](https://github.com/squareup/java/pull/505072) | never |  | Drops data in production: production 1 column drop.; PR has no outreach yet. |
| repo-quest | Armand | high | unknown | — | never |  | No onboarding PR yet. |
| risk-alert | Jash | high | dangerous | [risk-alert/pull/157](https://github.com/squareup/risk-alert/pull/157) | 17d | production, staging | Drops data in production: production 5 column drops, production 1 table drop.; risk-alert needs the owning team to approve.; Last outreach 17d ago: follow-up due. |
| secengops-lab | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| sfs-core | Kiran | high | dangerous | [sfs-core/pull/2228](https://github.com/squareup/sfs-core/pull/2228) | 38d | production, staging | Drops data in production: production 1 table drop.; sfs-core needs the owning team to approve.; Last outreach 38d ago: follow-up due. |
| solidshop | Jash | high | dangerous | [solidshop/pull/9929](https://github.com/squareup/solidshop/pull/9929) | 44d | staging | Large plan: 276 changes to reconcile (staging 3 new tables or columns, staging 106 charset changes, staging 162 column changes, staging 2 column drops, staging 1 index change, staging 3 leftover tables, staging 2 table drops).; solidshop needs the owning team to approve.; Last outreach 44d ago: follow-up due. |
| treasury-recon | Jash | high | dangerous | [bank-recon/pull/570](https://github.com/squareup/bank-recon/pull/570) | 1d | staging | Large plan: 86 changes to reconcile (staging 3 new tables or columns, staging 77 column changes, staging 6 index changes).; bank-recon needs the owning team to approve. |

## Apply pending after stamp (57)
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| buyer | Armand | low | dangerous | [java/pull/520332](https://github.com/squareup/java/pull/520332) | 1d | production, sandbox |  |
| ods-backups | Armand | low | dangerous | [ods-backups/pull/133](https://github.com/squareup/ods-backups/pull/133) | never | production, staging |  |
| badactors | Armand | medium | dangerous | [badactors/pull/3868](https://github.com/squareup/badactors/pull/3868) | 3d | staging | Drops data outside production: staging 2 column drops, staging 7 table drops.; badactors needs the owning team to approve. |
| capital-reports | Armand | medium | dangerous | [capital-reports/pull/1471](https://github.com/squareup/capital-reports/pull/1471) | 1d | staging | capital-reports needs the owning team to approve. |
| cookiebuilder | Armand | medium | risky | [cookie-builder/pull/35](https://github.com/squareup/cookie-builder/pull/35) | 3d | staging | cookie-builder needs the owning team to approve. |
| customermappings | Armand | medium | dangerous | [go-square/pull/106525](https://github.com/squareup/go-square/pull/106525) | 1d | production, sandbox | go-square needs the owning team to approve. |
| giftcard | Armand | medium | dangerous | [java/pull/520017](https://github.com/squareup/java/pull/520017) | 1d | production, sandbox, staging | Drops data outside production: staging 1 table drop. |
| giftcard | Armand | medium | dangerous | [java/pull/520017](https://github.com/squareup/java/pull/520017) | 1d | production, sandbox, staging | Drops data outside production: staging 1 table drop. |
| nacho-chip-factory | Armand | medium | dangerous | [cash-nacho-chip-factory/pull/2359](https://github.com/squareup/cash-nacho-chip-factory/pull/2359) | 3d | staging | Drops data outside production: staging 1 key change.; cash-nacho-chip-factory needs the owning team to approve. |
| prismo | Armand | medium | dangerous | [java/pull/520808](https://github.com/squareup/java/pull/520808) | 0d | production, sandbox, staging | Drops data outside production: sandbox 1 table drop, staging 3 table drops. |
| snowfort | Armand | medium | risky | [datainfra-snowfort/pull/2389](https://github.com/squareup/datainfra-snowfort/pull/2389) | 3d | staging | datainfra-snowfort needs the owning team to approve. |
| hub-ski | Jash | high | dangerous | [go/pull/7844](https://github.com/squareup/go/pull/7844) | never | staging | Large plan: 216 changes to reconcile (staging 28 charset changes, staging 172 column changes, staging 8 column drops, staging 3 index changes, staging 2 key changes, staging 3 table drops).; go needs the owning team to approve.; PR has no outreach yet. |
| hw-trim | Jash | high | dangerous | [hw-trim/pull/425](https://github.com/squareup/hw-trim/pull/425) | 43d | production | Drops data in production: production 7 column drops.; hw-trim needs the owning team to approve.; Last outreach 43d ago: follow-up due. |
| hyperloop | Jash | high | dangerous | [hyperloop/pull/883](https://github.com/squareup/hyperloop/pull/883) | never | staging | Large plan: 67 changes to reconcile (staging 3 new tables or columns, staging 46 column changes, staging 17 index changes, staging 1 table drop).; hyperloop needs the owning team to approve.; PR has no outreach yet. |
| risk-alert | Jash | high | dangerous | [risk-alert/pull/157](https://github.com/squareup/risk-alert/pull/157) | 17d | production, staging | Drops data in production: production 5 column drops, production 1 table drop.; risk-alert needs the owning team to approve.; Last outreach 17d ago: follow-up due. |
| solidshop | Jash | high | dangerous | [solidshop/pull/9929](https://github.com/squareup/solidshop/pull/9929) | 44d | staging | Large plan: 276 changes to reconcile (staging 3 new tables or columns, staging 106 charset changes, staging 162 column changes, staging 2 column drops, staging 1 index change, staging 3 leftover tables, staging 2 table drops).; solidshop needs the owning team to approve.; Last outreach 44d ago: follow-up due. |
| treasury-recon | Jash | high | dangerous | [bank-recon/pull/570](https://github.com/squareup/bank-recon/pull/570) | 1d | staging | Large plan: 86 changes to reconcile (staging 3 new tables or columns, staging 77 column changes, staging 6 index changes).; bank-recon needs the owning team to approve. |
| successover | Jash | low | dangerous | [ods-successover/pull/374](https://github.com/squareup/ods-successover/pull/374) | never | staging |  |
| am-hub | Jash | medium | dangerous | [am-hub/pull/1029](https://github.com/squareup/am-hub/pull/1029) | never | staging | Drops data outside production: staging 1 table drop.; am-hub needs the owning team to approve.; PR has no outreach yet. |
| audience-gen | Jash | medium | dangerous | [mae-audience-gen/pull/517](https://github.com/squareup/mae-audience-gen/pull/517) | 42d | staging | Drops data outside production: staging 1 table drop.; mae-audience-gen needs the owning team to approve.; Last outreach 42d ago: follow-up due. |
| dashboard-data | Jash | medium | dangerous | [java/pull/513216](https://github.com/squareup/java/pull/513216) | 22d | production, sandbox | Drops data outside production: sandbox 2 table drops.; Last outreach 22d ago: follow-up due. |
| dgft | Jash | medium | dangerous | [java/pull/506692](https://github.com/squareup/java/pull/506692) | never | staging | Drops data outside production: staging 1 key change.; PR has no outreach yet. |
| dialogue | Jash | medium | dangerous | [java/pull/513075](https://github.com/squareup/java/pull/513075) | 22d | production, sandbox, staging | Plan is dangerous, but its drift is not classified yet.; Last outreach 22d ago: follow-up due. |
| ecom-ds | Jash | medium | safe | [ecom-ds-service/pull/70](https://github.com/squareup/ecom-ds-service/pull/70) | never | production | ecom-ds-service needs the owning team to approve.; PR has no outreach yet. |
| fbs-journal-hub | Jash | medium | risky | [fbs-journal-hub/pull/70](https://github.com/squareup/fbs-journal-hub/pull/70) | never | staging | fbs-journal-hub needs the owning team to approve.; PR has no outreach yet. |
| fiscal-reporter | Jash | medium | dangerous | [java/pull/500649](https://github.com/squareup/java/pull/500649) | 50d | staging | Drops data outside production: staging 1 table drop.; Last outreach 50d ago: follow-up due. |
| gondola-ski | Jash | medium | dangerous | [gondola/pull/1634](https://github.com/squareup/gondola/pull/1634) | never | staging | Drops data outside production: staging 1 table drop.; gondola needs the owning team to approve.; PR has no outreach yet. |
| gtm-entity | Jash | medium | safe | [java/pull/497719](https://github.com/squareup/java/pull/497719) | never | production, staging | PR has no outreach yet. |
| instruments | Jash | medium | dangerous | [java/pull/513090](https://github.com/squareup/java/pull/513090) | 21d | staging | Drops data outside production: staging 1 table drop.; Last outreach 21d ago: follow-up due. |
| kds | Jash | medium | dangerous | [java/pull/508675](https://github.com/squareup/java/pull/508675) | never | staging | Drops data outside production: staging 3 table drops.; PR has no outreach yet. |
| keywhiz | Jash | medium | dangerous | [keywhiz/pull/567](https://github.com/squareup/keywhiz/pull/567) | 0d | staging | keywhiz needs the owning team to approve. |
| multipass | Jash | medium | risky | [java/pull/519635](https://github.com/squareup/java/pull/519635) | never | production, sandbox | PR has no outreach yet. |
| oauth | Jash | medium | dangerous | [go-square/pull/104819](https://github.com/squareup/go-square/pull/104819) | 17d | staging | go-square needs the owning team to approve.; Last outreach 17d ago: follow-up due. |
| ospo | Jash | medium | safe | [ospo/pull/1141](https://github.com/squareup/ospo/pull/1141) | never | production, staging | ospo needs the owning team to approve.; PR has no outreach yet. |
| payapi | Jash | medium | dangerous | [go-square/pull/104641](https://github.com/squareup/go-square/pull/104641) | 21d | production, sandbox, staging | Plan is dangerous, but its drift is not classified yet.; go-square needs the owning team to approve.; Last outreach 21d ago: follow-up due. |
| plato-app | Jash | medium | safe | [plato/pull/683](https://github.com/squareup/plato/pull/683) | never | staging | plato needs the owning team to approve.; PR has no outreach yet. |
| rackdash | Jash | medium | dangerous | [hw-rackdash/pull/998](https://github.com/squareup/hw-rackdash/pull/998) | 2d | production | hw-rackdash needs the owning team to approve. |
| registry | Jash | medium | risky | [registry/pull/7023](https://github.com/squareup/registry/pull/7023) | 17d | staging | registry needs the owning team to approve.; Last outreach 17d ago: follow-up due. |
| reseller-portal | Jash | medium | dangerous | [java/pull/502704](https://github.com/squareup/java/pull/502704) | 2d | staging | Drops data outside production: staging 10 table drops. |
| rewards | Jash | medium | dangerous | [sq-rewards/pull/2119](https://github.com/squareup/sq-rewards/pull/2119) | 50d | staging | Drops data outside production: staging 2 column drops.; sq-rewards needs the owning team to approve.; Last outreach 50d ago: follow-up due. |
| risk-ato | Jash | medium | dangerous | [risk-ato/pull/112](https://github.com/squareup/risk-ato/pull/112) | 2d | staging | Drops data outside production: staging 8 column drops, staging 1 table drop.; risk-ato needs the owning team to approve. |
| rolodexdiscovery | Jash | medium | dangerous | [java/pull/519664](https://github.com/squareup/java/pull/519664) | never | staging | PR has no outreach yet. |
| sqr-3p-tst-prtnr | Jash | medium | dangerous | [sqr-3p-tst-prtnr/pull/114](https://github.com/squareup/sqr-3p-tst-prtnr/pull/114) | 2d | staging | Drops data outside production: staging 1 table drop.; sqr-3p-tst-prtnr needs the owning team to approve. |
| team-members | Jash | medium | dangerous | [java/pull/513068](https://github.com/squareup/java/pull/513068) | 22d | staging | Drops data outside production: staging 2 table drops.; Last outreach 22d ago: follow-up due. |
| terminal | Jash | medium | dangerous | [java/pull/513076](https://github.com/squareup/java/pull/513076) | 22d | staging | Drops data outside production: staging 1 column drop.; Last outreach 22d ago: follow-up due. |
| timecards | Jash | medium | dangerous | [java/pull/519940](https://github.com/squareup/java/pull/519940) | never | production, sandbox, staging | Plan is dangerous, but its drift is not classified yet.; PR has no outreach yet. |
| vndr-order-guide | Jash | medium | dangerous | [java/pull/500671](https://github.com/squareup/java/pull/500671) | never | staging | Drops data outside production: staging 3 table drops.; PR has no outreach yet. |
| billing | Kiran | high | dangerous | [billing/pull/2687](https://github.com/squareup/billing/pull/2687) | 22d | production, sandbox | Large plan: 223 changes to reconcile (sandbox 60 charset changes, sandbox 160 column changes, sandbox 2 column drops, sandbox 1 index change).; billing needs the owning team to approve.; Last outreach 22d ago: follow-up due. |
| sfs-core | Kiran | high | dangerous | [sfs-core/pull/2228](https://github.com/squareup/sfs-core/pull/2228) | 38d | production, staging | Drops data in production: production 1 table drop.; sfs-core needs the owning team to approve.; Last outreach 38d ago: follow-up due. |
| arrowhead | Kiran | medium | risky | [cash-server/pull/125782](https://github.com/squareup/cash-server/pull/125782) | 55d | production, staging | Rewrites production tables: production 1 index change.; cash-server needs the owning team to approve.; Last outreach 55d ago: follow-up due. |
| em-subscriptions | Kiran | medium | risky | [em-subscriptions/pull/540](https://github.com/squareup/em-subscriptions/pull/540) | 22d | staging | em-subscriptions needs the owning team to approve.; Last outreach 22d ago: follow-up due. |
| identitystore | Kiran | medium | risky | [java/pull/489652](https://github.com/squareup/java/pull/489652) | 119d | production, sandbox, staging | Last outreach 119d ago: follow-up due. |
| nostr-care | Kiran | medium | risky | [cash-server/pull/125791](https://github.com/squareup/cash-server/pull/125791) | 3d | production, staging | Rewrites production tables: production 2 index changes.; cash-server needs the owning team to approve. |
| oebot | Kiran | medium | dangerous | [cash-server/pull/125792](https://github.com/squareup/cash-server/pull/125792) | 57d | staging | cash-server needs the owning team to approve.; Last outreach 57d ago: follow-up due. |
| originator | Kiran | medium | risky | [cash-server/pull/132960](https://github.com/squareup/cash-server/pull/132960) | 10d | staging | cash-server needs the owning team to approve.; Last outreach 10d ago: follow-up due. |
| spot | Kiran | medium | dangerous | [java/pull/513867](https://github.com/squareup/java/pull/513867) | 16d | staging | Drops data outside production: staging 1 table drop.; Last outreach 16d ago: follow-up due. |
| tycoon | Kiran | medium | risky | [cash-server/pull/129912](https://github.com/squareup/cash-server/pull/129912) | 0d | staging | cash-server needs the owning team to approve. |

## approved
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| bb-qualifier | Jash | low | safe | [java/pull/505056](https://github.com/squareup/java/pull/505056) | 2d |  |  |
| pos-modes | Jash | low | safe | [java/pull/513880](https://github.com/squareup/java/pull/513880) | 2d |  |  |
| api-catalog | Kiran | medium | safe | [go-square/pull/101216](https://github.com/squareup/go-square/pull/101216) | 3d |  | go-square needs the owning team to approve. |

## draft
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| auth-routes | Jash | medium | safe | [go-square/pull/101220](https://github.com/squareup/go-square/pull/101220) | never |  | go-square needs the owning team to approve.; PR has no outreach yet. |
| bb-incentives | Jash | medium | safe | [java/pull/500596](https://github.com/squareup/java/pull/500596) | never |  | PR has no outreach yet. |
| external-subs | Jash | medium | safe | [java/pull/500647](https://github.com/squareup/java/pull/500647) | never |  | PR has no outreach yet. |
| menu-sync | Jash | medium | safe | [go-square/pull/103495](https://github.com/squareup/go-square/pull/103495) | never |  | go-square needs the owning team to approve.; PR has no outreach yet. |
| orders-printing | Jash | medium | safe | [java/pull/508648](https://github.com/squareup/java/pull/508648) | never |  | PR has no outreach yet. |
| relationships | Jash | medium | safe | [go-square/pull/102523](https://github.com/squareup/go-square/pull/102523) | never |  | go-square needs the owning team to approve.; PR has no outreach yet. |
| rst-checks | Jash | medium | safe | [java/pull/508645](https://github.com/squareup/java/pull/508645) | never |  | PR has no outreach yet. |
| signalsmith | Kiran | medium | safe | [java/pull/505793](https://github.com/squareup/java/pull/505793) | never |  | PR has no outreach yet. |

## needs-review
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| balance-reporter | Jash | low | safe | [java/pull/505052](https://github.com/squareup/java/pull/505052) | 2d |  |  |
| banknotes | Jash | low | safe | [java/pull/505054](https://github.com/squareup/java/pull/505054) | 2d |  |  |
| customer-notif | Jash | medium | safe | [java/pull/500638](https://github.com/squareup/java/pull/500638) | never |  | PR has no outreach yet. |
| customerx | Jash | medium | safe | [java/pull/513208](https://github.com/squareup/java/pull/513208) | 22d |  | Last outreach 22d ago: follow-up due. |
| delta-publisher | Jash | medium | safe | [java/pull/500641](https://github.com/squareup/java/pull/500641) | never |  | PR has no outreach yet. |
| feed2kafka | Jash | low | safe | [java/pull/506693](https://github.com/squareup/java/pull/506693) | 0d |  |  |
| feedback-surveys | Jash | low | safe | [java/pull/500646](https://github.com/squareup/java/pull/500646) | 3d |  |  |
| feemo | Jash | medium | safe | [java/pull/513081](https://github.com/squareup/java/pull/513081) | never |  | PR has no outreach yet. |
| florin | Jash | low | safe | [java/pull/505063](https://github.com/squareup/java/pull/505063) | 0d |  |  |
| i18n-scanner | Jash | medium | safe | [i18n-quality-scanner/pull/107](https://github.com/squareup/i18n-quality-scanner/pull/107) | 52d |  | i18n-quality-scanner needs the owning team to approve.; Last outreach 52d ago: follow-up due. |
| inflows | Jash | low | safe | [java/pull/505065](https://github.com/squareup/java/pull/505065) | 2d |  |  |
| intl-tax-office | Jash | medium | safe | [intl-tax-office/pull/640](https://github.com/squareup/intl-tax-office/pull/640) | never |  | intl-tax-office needs the owning team to approve.; PR has no outreach yet. |
| order-ready-brd | Jash | low | safe | [java/pull/500655](https://github.com/squareup/java/pull/500655) | 2d |  |  |
| pay-orch | Jash | high | dangerous | [java/pull/505072](https://github.com/squareup/java/pull/505072) | never |  | Drops data in production: production 1 column drop.; PR has no outreach yet. |
| payapi-wallets | Jash | medium | safe | [go-square/pull/104588](https://github.com/squareup/go-square/pull/104588) | 21d |  | go-square needs the owning team to approve.; Last outreach 21d ago: follow-up due. |
| proact-notifier | Jash | medium | safe | [proact-notifier/pull/331](https://github.com/squareup/proact-notifier/pull/331) | 50d |  | proact-notifier needs the owning team to approve.; Last outreach 50d ago: follow-up due. |
| square-lookout | Jash | medium | safe | [square-toolbox/pull/888](https://github.com/squareup/square-toolbox/pull/888) | 2d |  | square-toolbox needs the owning team to approve. |
| cash-checkout-sandbox | Kiran | medium | unknown | [cash-server/pull/129913](https://github.com/squareup/cash-server/pull/129913) | 42d |  | No plan safety recorded, so drift is unknown.; Last outreach 42d ago: follow-up due. |
| cash-commerce-checkout | Kiran | medium | unknown | [cash-server/pull/129913](https://github.com/squareup/cash-server/pull/129913) | 42d |  | No plan safety recorded, so drift is unknown.; Last outreach 42d ago: follow-up due. |
| cft-authproxy | Kiran | medium | safe | [cft/pull/5000](https://github.com/squareup/cft/pull/5000) | 51d |  | cft needs the owning team to approve.; Last outreach 51d ago: follow-up due. |
| checklist | Kiran | low | safe | [java/pull/514530](https://github.com/squareup/java/pull/514530) | 3d |  |  |
| configly-sandbox | Kiran | medium | safe | [cash-server/pull/134608](https://github.com/squareup/cash-server/pull/134608) | 10d |  | cash-server needs the owning team to approve.; Last outreach 10d ago: follow-up due. |
| crypto-sparky | Kiran | medium | safe | [cash-server/pull/128053](https://github.com/squareup/cash-server/pull/128053) | 59d |  | cash-server needs the owning team to approve.; Last outreach 59d ago: follow-up due. |
| librarian | Kiran | medium | safe | [cash-server/pull/132958](https://github.com/squareup/cash-server/pull/132958) | 10d |  | cash-server needs the owning team to approve.; Last outreach 10d ago: follow-up due. |
| orders-activity | Kiran | low | safe | [java/pull/518314](https://github.com/squareup/java/pull/518314) | 3d |  |  |
| squaremason | Kiran | medium | safe | [cash-squaremason/pull/7432](https://github.com/squareup/cash-squaremason/pull/7432) | 1d (Buzz) |  | cash-squaremason needs the owning team to approve. |
| tm-search-mcp | Kiran | medium | safe | [tm-search-mcp/pull/45](https://github.com/squareup/tm-search-mcp/pull/45) | 14d |  | tm-search-mcp needs the owning team to approve.; Last outreach 14d ago: follow-up due. |

## ci-fail
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| attribution | Jash | medium | safe | [go-square/pull/101217](https://github.com/squareup/go-square/pull/101217) | never |  | go-square needs the owning team to approve.; PR has no outreach yet. |
| cardr | Jash | medium | dangerous | [java/pull/500626](https://github.com/squareup/java/pull/500626) | 43d |  | Last outreach 43d ago: follow-up due. |
| sfs-file-infra | Jash | low | safe | [java/pull/505073](https://github.com/squareup/java/pull/505073) | 0d |  |  |
| card-issuer | Kiran | medium | dangerous | [java/pull/504342](https://github.com/squareup/java/pull/504342) | 49d | staging | Last outreach 49d ago: follow-up due. |
| ci-results | Kiran | medium | safe | [java/pull/505263](https://github.com/squareup/java/pull/505263) | 10d |  | Last outreach 10d ago: follow-up due. |
| crypto-wallet | Kiran | medium | safe | [cash-server/pull/128054](https://github.com/squareup/cash-server/pull/128054) | 55d |  | cash-server needs the owning team to approve.; Last outreach 55d ago: follow-up due. |
| cryptonauts | Kiran | medium | safe | [cash-server/pull/134101](https://github.com/squareup/cash-server/pull/134101) | 44d |  | cash-server needs the owning team to approve.; Last outreach 44d ago: follow-up due. |
| deposits | Kiran | medium | dangerous | [java/pull/513498](https://github.com/squareup/java/pull/513498) | 22d | production, staging | Last outreach 22d ago: follow-up due. |
| filing-broker | Kiran | medium | dangerous | [cash-server/pull/129144](https://github.com/squareup/cash-server/pull/129144) | 10d |  | Drops data outside production: staging 3 column drops.; cash-server needs the owning team to approve.; Last outreach 10d ago: follow-up due. |
| merbro | Kiran | medium | unknown | [cash-server/pull/145168](https://github.com/squareup/cash-server/pull/145168) | 15d | staging | No plan safety recorded, so drift is unknown.; Last outreach 15d ago: follow-up due. |
| merbro-sandbox | Kiran | medium | unknown | [cash-server/pull/145168](https://github.com/squareup/cash-server/pull/145168) | 15d | staging | No plan safety recorded, so drift is unknown.; Last outreach 15d ago: follow-up due. |
| soulbound | Kiran | medium | risky | [cash-server/pull/126412](https://github.com/squareup/cash-server/pull/126412) | 23d |  | Drops data outside production: staging 1 key change.; cash-server needs the owning team to approve.; Last outreach 23d ago: follow-up due. |
| support-ml | Kiran | medium | safe | [cash-server/pull/129915](https://github.com/squareup/cash-server/pull/129915) | 54d |  | cash-server needs the owning team to approve.; Last outreach 54d ago: follow-up due. |
| xms | Kiran | medium | dangerous | [xms/pull/4803](https://github.com/squareup/xms/pull/4803) | 10d | staging | xms needs the owning team to approve.; Last outreach 10d ago: follow-up due. |

## no-pr
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| bankcompleteness | Armand | high | unknown | — | never |  | No onboarding PR yet. |
| nexabeam | Armand | high | unknown | — | 1d |  | No onboarding PR yet. |
| repo-quest | Armand | high | unknown | — | never |  | No onboarding PR yet. |
| ap-replat-dashboard | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| auditron | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| backfila | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| finnie-ui | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| it-oae-webapp | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| mr-b | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| netcm | Kiran | high | unknown | — | never |  | No onboarding PR yet. |
| secengops-lab | Kiran | high | unknown | — | never |  | No onboarding PR yet. |

## not-open
| App | DRI | Risk | Safety | PR | Outreach | Apply envs | Reasons |
|---|---|---|---|---|---|---|---|
| loyalizer | Jash | medium | unknown | [cash-server/pull/124751](https://github.com/squareup/cash-server/pull/124751) | 2d |  | No plan safety recorded, so drift is unknown. |
| armeria-exemplar-service | Kiran | medium | unknown | [cash-server/pull/126895](https://github.com/squareup/cash-server/pull/126895) | never |  | No plan safety recorded, so drift is unknown.; PR has no outreach yet. |

## Kiran's PRs waiting for a stamp with stale or no outreach (22 records, 21 PRs)

squaremason (cash-squaremason#7432) is not on this list: it was reached out to in Buzz on 11-20, and the fleet record now shows that.

**A. A stamp lands it: safe, CI green, nothing to apply (6)**
- signalsmith java#505793: draft, never contacted. Flip it to ready first.
- crypto-sparky cash-server#128053: 59 days.
- cft-authproxy cft#5000: 51 days.
- tm-search-mcp tm-search-mcp#45: 14 days.
- configly-sandbox cash-server#134608: 10 days.
- librarian cash-server#132958: 10 days.

**B. A stamp, then our apply (8 records, 7 PRs). identitystore is out: greenfield, so it is marked onboarded.
- oebot cash-server#125792: 57 days. Dangerous; staging apply.
- arrowhead cash-server#125782: 55 days. Risky; one production index change.
- cash-checkout-sandbox and cash-commerce-checkout cash-server#129913: 42 days. One PR covers two records, so its safety is not recorded yet.
- sfs-core sfs-core#2228: 38 days. **Drops a production table**, so it needs the owner's confirmation.
- em-subscriptions em-subscriptions#540: 22 days. Risky; staging apply.
- spot java#513867: 16 days. Drops a staging table.
- originator cash-server#132960: 10 days. Risky; staging apply.

**C. CI is failing, so fix it before following up (7)**
- crypto-wallet cash-server#128054: 55 days. Buildkite.
- support-ml cash-server#129915: 54 days. Buildkite and task list.
- cryptonauts cash-server#134101: 44 days. Buildkite.
- card-issuer java#504342: 49 days. Kochiku.
- deposits java#513498: 22 days. Kochiku.
- ci-results java#505263: 10 days. Kochiku.
- xms xms#4803: 10 days. Codecov.

**Follow-ups that cover several PRs in one channel**
- bitcoin-product-eng-discuss: crypto-sparky, crypto-wallet, cryptonauts.
- cash-lending-eng-discuss: arrowhead, librarian, originator.
- sq-money-cashflow-help: sfs-core, deposits.
- cash-dap: configly-sandbox and the cash-checkout pair.

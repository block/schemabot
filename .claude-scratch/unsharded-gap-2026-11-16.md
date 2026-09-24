# Square + Cash unsharded gap, 2026-11-16

Scope: fleet records with `sharded=false`, brand `square` or `cash`, status not `onboarded`, `excluded` or `ignored`.
Coverage after marking 10 merged-but-unmarked records onboarded today: **461 of 654 (70.5%)**. Gap: **193**.

Note: some records in scope carry `audit: sharded` in their notes although `sharded=false` (bletchley, cuscal, queuebert, regis, sms, ultra, florin, sfs_file_infra). They are multi-target in practice and should be re-flagged, which shrinks the denominator.

| Bucket | Count | By DRI |
|---|---|---|
| Quarantined or blocked: needs an owner or platform decision | 11 | Armand 5, Jash 5, Kiran 1 |
| No PR yet | 34 | Armand 1, Jash 21, Kiran 9, none 3 |
| PR closed unmerged (mostly the stale bot) | 7 | Jash 2, Kiran 5 |
| Approved, not merged | 23 | Jash 14, Kiran 9 |
| Changes requested | 2 | Armand 1, Jash 1 |
| Conflicting with base | 11 | Armand 3, Jash 6, Kiran 2 |
| Draft | 26 | Armand 5, Jash 14, Kiran 7 |
| Ready, a human has engaged | 11 | Armand 1, Jash 9, Kiran 1 |
| Ready, outreach sent, no human response | 59 | Armand 9, Jash 33, Kiran 17 |
| Ready, no outreach, no human | 9 | Armand 1, Jash 7, Kiran 1 |

## Quarantined or blocked: needs an owner or platform decision (11)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| catworks | square | Armand | 3 | squareup/catworks-studio-api | SQLAlchemy (declarative ORM) | - | no |
| cdn_proxy | square | Armand | 3 | squareup/cdn-proxy | Ent | - | no |
| cookiebuilder | square | Armand | 3 | squareup/cookie-builder | SQLAlchemy | - | no |
| platform_dataeng | square | Armand | 2 | squareup/tf-platform-dataeng | Various (consuming apps) | - | no |
| snowchange | square | Armand | 3 | squareup/snowchange-api | SQLAlchemy | - | no |
| bankcompleteness | square | Jash | 3 | squareup/Bank_Data_Completeness_Check | raw SQL (PyMySQL) | - | no |
| hbs_scm_platform | square | Jash | 3 | squareup/hbs-supply-chain-portal | Spring JdbcTemplate | - | no |
| i18n_scanner | square | Jash | 3 | squareup/i18n-quality-scanner | SQLAlchemy Core (hand-written SQL) | [i18n-quality-scanner#107](https://github.com/squareup/i18n-quality-scanner/pull/107) | yes |
| prismo | square | Jash | 2 | squareup/java | jOOQ | - | no |
| repo_quest | square | Jash | 3 | squareup/repo-quest | raw SQL (mysql2) | - | no |
| tidal_backoffice | square | Kiran | 3 | tidal-engineering/dope-aws-backoffice | Vendor-internal | - | no |

## No PR yet (34)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| new_hire_hub | square | Armand | 3 | squareup/new-hire-portal | Rails ActiveRecord | - | yes |
| biz_sys_intg | square | Jash | 3 | unknown | - | - | no |
| bletchley | square | Jash | 0 | squareup/java | Hibernate (JPA) | - | no |
| crowcaw | square | Jash | 3 | squareup/crow | raw SQL (pg) | - | no |
| cuscal | square | Jash | 0 | squareup/java | jOOQ | - | no |
| depot | square | Jash | 3 | squareup/personal-ham | Prisma | - | no |
| ecom_aws_backend | square | Jash | 2 | squareup/tf-ecom-aws-backend | - | - | no |
| fbs_journal_hub | square | Jash | 3 | squareup/fbs-journal-hub | Spring Data JPA (Hibernate) | - | no |
| keywhiz | square | Jash | 0 | squareup/keywhiz | jOOQ | - | no |
| multipass | square | Jash | 0 | squareup/java | jOOQ | - | no |
| nexabeam | square | Jash | 3 | squareup/nexabeam | SQLAlchemy | - | yes |
| ods_backups | square | Jash | 3 | squareup/ods-backups | database/sql (hand-written DAOs) | - | no |
| ods_rds_backup | square | Jash | 3 | squareup/ods-rds-backup | database/sql (hand-written DAOs) | - | no |
| queuebert | square | Jash | 0 | squareup/java | Hibernate | - | no |
| regis | square | Jash | 0 | squareup/java | jOOQ | - | no |
| rolodexdiscovery | square | Jash | 0 | squareup/java | jOOQ | - | no |
| sms | square | Jash | 0 | squareup/java | jOOQ | - | no |
| square_brain | square | Jash | 3 | squareup/square-intelligence | raw SQL (psycopg) | - | no |
| square_prism | square | Jash | 3 | squareup/square-intelligence | raw SQL (psycopg) | - | no |
| successover | square | Jash | 2 | squareup/ods-successover | None (no owned schema) | - | no |
| timecards | square | Jash | 1 | squareup/java | jOOQ | - | no |
| ultra | square | Jash | 0 | squareup/java | jOOQ | - | no |
| ap_replat_dashboard | cash | Kiran | 3 | squareup/ap-convergence-brain | raw SQL (mysql2) | - | no |
| auditron | square | Kiran | 3 | squareup/auditron | raw SQL (PyMySQL) | - | no |
| backfila | cash | Kiran | 3 | squareup/cash-server | Misk Hibernate | - | no |
| finnie_ui | cash | Kiran | 3 | squareup/finnie-ui | Prisma | - | no |
| it_oae_webapp | square | Kiran | 4 | squareup/cae-oae-webapp | raw SQL (PHP mysqli) | - | no |
| mr_b | square | Kiran | 3 | - | SQLAlchemy (declarative ORM) | - | no |
| netcm | square | Kiran | 3 | squareup/netcm | Django ORM | - | no |
| secengops_lab | square | Kiran | 3 | squareup/secengops-lab | SQLAlchemy | - | no |
| squaremason | cash | Kiran | 3 | squareup/cash-squaremason | Squalor | - | no |
| cash-points | cash | none | 3 | squareup/cash-server | - | - | no |
| event_markets_v3 | square | none | 3 | squareup/gsd | - | - | no |
| unknown | cash | none | -1 | - | - | - | no |

## PR closed unmerged (mostly the stale bot) (7)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| florin | square | Jash | 1 | squareup/java | jOOQ | [java#505063](https://github.com/squareup/java/pull/505063) | yes |
| sfs_file_infra | square | Jash | 1 | squareup/java | jOOQ | [java#505073](https://github.com/squareup/java/pull/505073) | yes |
| armeria_exemplar_service | cash | Kiran | 3 | squareup/cash-server | Misk SQLDelight | [cash-server#126895](https://github.com/squareup/cash-server/pull/126895) | no |
| deploymon | cash | Kiran | 3 | squareup/cash-server | Misk jOOQ | [cash-server#126414](https://github.com/squareup/cash-server/pull/126414) | no |
| foresight | cash | Kiran | 3 | squareup/cash-server | Misk Hibernate | [cash-server#125785](https://github.com/squareup/cash-server/pull/125785) | yes |
| nostr_care | cash | Kiran | 3 | squareup/cash-server | Misk jOOQ | [cash-server#125791](https://github.com/squareup/cash-server/pull/125791) | no |
| topic_registry | cash | Kiran | 3 | squareup/cash-server | Misk jOOQ | [cash-server#126754](https://github.com/squareup/cash-server/pull/126754) | no |

## Approved, not merged (23)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| app_submissions | square | Jash | 2 | squareup/xp-app-submissions | Rails ActiveRecord | [xp-app-submissions#962](https://github.com/squareup/xp-app-submissions/pull/962) | yes |
| attribution | square | Jash | 2 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#101217](https://github.com/squareup/go-square/pull/101217) | no |
| bb_notifier | square | Jash | 2 | squareup/java | jOOQ | [java#500601](https://github.com/squareup/java/pull/500601) | yes |
| bombsquad | square | Jash | 3 | squareup/java | jOOQ | [java#500619](https://github.com/squareup/java/pull/500619) | yes |
| cdp_event_logger | square | Jash | 2 | squareup/cdp-event-logger | Rails ActiveRecord | [cdp-event-logger#253](https://github.com/squareup/cdp-event-logger/pull/253) | yes |
| checkoutfe | square | Jash | 0 | squareup/java | jOOQ | [java#513876](https://github.com/squareup/java/pull/513876) | no |
| civil_processor | square | Jash | 2 | squareup/civil-processor | Rails ActiveRecord | [civil-processor#881](https://github.com/squareup/civil-processor/pull/881) | yes |
| language_center | square | Jash | 3 | squareup/java | jOOQ | [java#500650](https://github.com/squareup/java/pull/500650) | yes |
| loyalizer | cash | Jash | 2 | squareup/cash-server | Misk Hibernate + SQLDelight | [cash-server#124751](https://github.com/squareup/cash-server/pull/124751) | yes |
| payno | square | Jash | 2 | squareup/java | Hibernate (framework-owned tables only) | [java#500657](https://github.com/squareup/java/pull/500657) | yes |
| sdao_manager | square | Jash | 1 | squareup/java | jOOQ | [java#513991](https://github.com/squareup/java/pull/513991) | yes |
| searle | square | Jash | 3 | squareup/java | jOOQ + Hibernate | [java#514031](https://github.com/squareup/java/pull/514031) | yes |
| seller_data_sync | square | Jash | 3 | squareup/java | jOOQ | [java#500669](https://github.com/squareup/java/pull/500669) | yes |
| webhooks | square | Jash | 1 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#104861](https://github.com/squareup/go-square/pull/104861) | yes |
| api_catalog | square | Kiran | 3 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#101216](https://github.com/squareup/go-square/pull/101216) | no |
| billing | square | Kiran | 1 | squareup/billing | Rails ActiveRecord | [billing#2687](https://github.com/squareup/billing/pull/2687) | yes |
| deposits | square | Kiran | 1 | squareup/java | jOOQ | [java#513498](https://github.com/squareup/java/pull/513498) | yes |
| filing_broker | cash | Kiran | 2 | squareup/cash-server | Misk jOOQ | [cash-server#129144](https://github.com/squareup/cash-server/pull/129144) | yes |
| inventorycounter | square | Kiran | 1 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#104709](https://github.com/squareup/go-square/pull/104709) | yes |
| merbro | cash | Kiran | 0 | squareup/cash-server | Misk Hibernate + SQLDelight | [cash-server#145168](https://github.com/squareup/cash-server/pull/145168) | yes |
| merbro_sandbox | cash | Kiran | 2 | squareup/cash-server | Misk Hibernate + SQLDelight | [cash-server#145168](https://github.com/squareup/cash-server/pull/145168) | yes |
| ppe_fleetops_ui | square | Kiran | 3 | squareup/ppe-fleetops-ui | database/sql (hand-written DAOs) | [ppe-fleetops-ui#63](https://github.com/squareup/ppe-fleetops-ui/pull/63) | no |
| soulbound | cash | Kiran | 3 | squareup/cash-server | Misk SQLDelight | [cash-server#126412](https://github.com/squareup/cash-server/pull/126412) | yes |

## Changes requested (2)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| nacho_chip_factory | cash | Armand | 0 | squareup/cash-nacho-chip-factory | jOOQ | [cash-nacho-chip-factory#2359](https://github.com/squareup/cash-nacho-chip-factory/pull/2359) | yes |
| risk_alert | square | Jash | 3 | squareup/risk-alert | SQLAlchemy | [risk-alert#157](https://github.com/squareup/risk-alert/pull/157) | yes |

## Conflicting with base (11)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| waiter | square | Armand | 0 | squareup/java | jOOQ | [java#515458](https://github.com/squareup/java/pull/515458) | no |
| waiter_logs | square | Armand | 0 | squareup/java | jOOQ | [java#515458](https://github.com/squareup/java/pull/515458) | no |
| waiter_shared | square | Armand | 0 | squareup/java | jOOQ | [java#515458](https://github.com/squareup/java/pull/515458) | no |
| commsplatstorage | square | Jash | 2 | squareup/java | jOOQ | [java#500630](https://github.com/squareup/java/pull/500630) | yes |
| paypricer | square | Jash | 2 | squareup/java | jOOQ | [java#500659](https://github.com/squareup/java/pull/500659) | yes |
| plato_app | square | Jash | 3 | squareup/plato | Rails ActiveRecord | [plato#683](https://github.com/squareup/plato/pull/683) | no |
| prospie | square | Jash | 3 | squareup/prospie | Rails ActiveRecord | [prospie#734](https://github.com/squareup/prospie/pull/734) | yes |
| registry | square | Jash | 0 | squareup/registry | Rails ActiveRecord | [registry#7023](https://github.com/squareup/registry/pull/7023) | yes |
| reseller_portal | square | Jash | 3 | squareup/java | raw SQL over JDBC | [java#502704](https://github.com/squareup/java/pull/502704) | yes |
| cft_authproxy | square | Kiran | 2 | squareup/cft | GORM | [cft#5000](https://github.com/squareup/cft/pull/5000) | yes |
| sfs_core | square | Kiran | 1 | squareup/sfs-core | Rails ActiveRecord | [sfs-core#2228](https://github.com/squareup/sfs-core/pull/2228) | yes |

## Draft (26)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| ai-session-vault | square | Armand | 3 | squareup/ai-session-vault | SQLAlchemy | [ai-session-vault#91](https://github.com/squareup/ai-session-vault/pull/91) | no |
| buzz-connect | square | Armand | 3 | squareup/byob | raw SQL (mysql2) | [byob#80](https://github.com/squareup/byob/pull/80) | no |
| filescanner | square | Armand | 1 | squareup/java | jOOQ | [java#504713](https://github.com/squareup/java/pull/504713) | no |
| flora-ai | square | Armand | 3 | squareup/flora-v2 | SQLAlchemy | [flora-v2#53](https://github.com/squareup/flora-v2/pull/53) | no |
| teller | square | Armand | 1 | squareup/java | jOOQ | [java#514273](https://github.com/squareup/java/pull/514273) | no |
| auth_routes | square | Jash | 2 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#101220](https://github.com/squareup/go-square/pull/101220) | no |
| bb_incentives | square | Jash | 2 | squareup/java | jOOQ | [java#500596](https://github.com/squareup/java/pull/500596) | no |
| canon | square | Jash | 3 | squareup/canon | Drizzle ORM | [canon#524](https://github.com/squareup/canon/pull/524) | yes |
| dgft | square | Jash | 0 | squareup/java | Hibernate | [java#506692](https://github.com/squareup/java/pull/506692) | no |
| ecom_ds | square | Jash | 4 | squareup/ecom-ds-service | SQLAlchemy (declarative ORM) | [ecom-ds-service#70](https://github.com/squareup/ecom-ds-service/pull/70) | no |
| external_subs | square | Jash | 2 | squareup/java | jOOQ | [java#500647](https://github.com/squareup/java/pull/500647) | no |
| feed2kafka | square | Jash | 0 | squareup/java | Hibernate (framework-owned tables only) | [java#506693](https://github.com/squareup/java/pull/506693) | no |
| gondola_ski | square | Jash | 0 | squareup/gondola | sqlc | [gondola#1634](https://github.com/squareup/gondola/pull/1634) | no |
| kds | square | Jash | 0 | squareup/java | jOOQ | [java#508675](https://github.com/squareup/java/pull/508675) | no |
| menu_sync | square | Jash | 0 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#103495](https://github.com/squareup/go-square/pull/103495) | no |
| orders_printing | square | Jash | 0 | squareup/java | jOOQ | [java#508648](https://github.com/squareup/java/pull/508648) | no |
| relationships | square | Jash | 1 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#102523](https://github.com/squareup/go-square/pull/102523) | no |
| rst_checks | square | Jash | 0 | squareup/java | jOOQ | [java#508645](https://github.com/squareup/java/pull/508645) | no |
| secure_drives | square | Jash | 3 | squareup/secure-drives | SQLAlchemy | [secure-drives#48](https://github.com/squareup/secure-drives/pull/48) | no |
| app_cft | square | Kiran | 2 | squareup/cft | GORM | [cft#5104](https://github.com/squareup/cft/pull/5104) | no |
| bankc | square | Kiran | 1 | squareup/java | jOOQ | [java#505406](https://github.com/squareup/java/pull/505406) | no |
| crypto_sparky | cash | Kiran | 2 | squareup/cash-server | Misk jOOQ | [cash-server#128053](https://github.com/squareup/cash-server/pull/128053) | yes |
| customerbalances | square | Kiran | 1 | squareup/java | jOOQ | [java#506306](https://github.com/squareup/java/pull/506306) | yes |
| nessustracker | square | Kiran | 3 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#106069](https://github.com/squareup/go-square/pull/106069) | no |
| orders_activity | square | Kiran | 1 | squareup/java | jOOQ | [java#518314](https://github.com/squareup/java/pull/518314) | no |
| signalsmith | square | Kiran | 1 | squareup/java | jOOQ | [java#505793](https://github.com/squareup/java/pull/505793) | no |

## Ready, a human has engaged (11)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| cloud_persister | square | Armand | 2 | squareup/java | Hibernate (JPA) | [java#502274](https://github.com/squareup/java/pull/502274) | yes |
| audience_gen | square | Jash | 3 | squareup/mae-audience-gen | Rails ActiveRecord | [mae-audience-gen#517](https://github.com/squareup/mae-audience-gen/pull/517) | yes |
| campaign_manager | square | Jash | 2 | squareup/java | jOOQ | [java#500621](https://github.com/squareup/java/pull/500621) | yes |
| contentful_agent | square | Jash | 2 | squareup/contentful-agent | Rails ActiveRecord | [contentful-agent#1041](https://github.com/squareup/contentful-agent/pull/1041) | yes |
| gtm-entity | square | Jash | 3 | squareup/java | jOOQ | [java#497719](https://github.com/squareup/java/pull/497719) | no |
| oauth | square | Jash | 0 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#104819](https://github.com/squareup/go-square/pull/104819) | yes |
| pay_orch | square | Jash | 1 | squareup/java | jOOQ | [java#505072](https://github.com/squareup/java/pull/505072) | no |
| proact_notifier | square | Jash | 2 | squareup/proact-notifier | Rails ActiveRecord | [proact-notifier#331](https://github.com/squareup/proact-notifier/pull/331) | yes |
| treasury_recon | square | Jash | 3 | squareup/bank-recon | Rails ActiveRecord | [bank-recon#570](https://github.com/squareup/bank-recon/pull/570) | yes |
| vndr_order_guide | square | Jash | 3 | squareup/java | jOOQ | [java#500671](https://github.com/squareup/java/pull/500671) | no |
| support_ml | cash | Kiran | 2 | squareup/cash-server | Misk SQLDelight | [cash-server#129915](https://github.com/squareup/cash-server/pull/129915) | yes |

## Ready, outreach sent, no human response (59)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| addons | square | Armand | 1 | squareup/java | jOOQ | [java#504704](https://github.com/squareup/java/pull/504704) | yes |
| badactors | square | Armand | 1 | squareup/badactors | Rails ActiveRecord | [badactors#3868](https://github.com/squareup/badactors/pull/3868) | yes |
| bizzy | cash | Armand | 1 | squareup/cash-server | Misk SQLDelight | [cash-server#132381](https://github.com/squareup/cash-server/pull/132381) | yes |
| exposium_v2 | square | Armand | 3 | squareup/exposium-v2 | SQLAlchemy | [exposium-v2#269](https://github.com/squareup/exposium-v2/pull/269) | yes |
| incident_service | square | Armand | 1 | squareup/incident-service | Rails ActiveRecord | [incident-service#465](https://github.com/squareup/incident-service/pull/465) | yes |
| it_portal | square | Armand | 3 | squareup/it-portal | Rails ActiveRecord | [it-portal#444](https://github.com/squareup/it-portal/pull/444) | yes |
| merchantein | cash | Armand | 1 | squareup/cash-merchantein | Hibernate | [cash-merchantein#3631](https://github.com/squareup/cash-merchantein/pull/3631) | yes |
| secure_profile | square | Armand | 2 | squareup/secure-profile | Rails ActiveRecord | [secure-profile#2983](https://github.com/squareup/secure-profile/pull/2983) | yes |
| snowfort | square | Armand | 2 | squareup/datainfra-snowfort | Rails ActiveRecord | [datainfra-snowfort#2389](https://github.com/squareup/datainfra-snowfort/pull/2389) | yes |
| balance_reporter | square | Jash | 1 | squareup/java | jOOQ | [java#505052](https://github.com/squareup/java/pull/505052) | yes |
| banking_balances | square | Jash | 3 | squareup/java | jOOQ | [java#500594](https://github.com/squareup/java/pull/500594) | yes |
| banknotes | square | Jash | 1 | squareup/java | jOOQ | [java#505054](https://github.com/squareup/java/pull/505054) | yes |
| bb_qualifier | square | Jash | 1 | squareup/java | jOOQ | [java#505056](https://github.com/squareup/java/pull/505056) | yes |
| bb_statements | square | Jash | 2 | squareup/java | jOOQ | [java#500612](https://github.com/squareup/java/pull/500612) | yes |
| cardr | square | Jash | 2 | squareup/java | jOOQ | [java#500626](https://github.com/squareup/java/pull/500626) | yes |
| commsplatformfe | square | Jash | 2 | squareup/comms-platform-fe | Rails ActiveRecord | [comms-platform-fe#1906](https://github.com/squareup/comms-platform-fe/pull/1906) | yes |
| connectcustomers | square | Jash | 1 | squareup/java | jOOQ | [java#513207](https://github.com/squareup/java/pull/513207) | yes |
| deep_catalog | square | Jash | 1 | squareup/java | jOOQ | [java#505827](https://github.com/squareup/java/pull/505827) | yes |
| dev_first_aid | square | Jash | 2 | squareup/java | jOOQ | [java#500642](https://github.com/squareup/java/pull/500642) | yes |
| dsgn_playground | square | Jash | 3 | squareup/dsgn-playground | Drizzle ORM | [dsgn-playground#206](https://github.com/squareup/dsgn-playground/pull/206) | yes |
| feedback_surveys | square | Jash | 3 | squareup/java | jOOQ | [java#500646](https://github.com/squareup/java/pull/500646) | yes |
| fiscal_reporter | square | Jash | 2 | squareup/java | jOOQ | [java#500649](https://github.com/squareup/java/pull/500649) | yes |
| hw_trim | square | Jash | 3 | squareup/hw-trim | SQLAlchemy | [hw-trim#425](https://github.com/squareup/hw-trim/pull/425) | yes |
| inflows | square | Jash | 1 | squareup/java | jOOQ | [java#505065](https://github.com/squareup/java/pull/505065) | yes |
| messageservice | square | Jash | 1 | squareup/java | jOOQ | [java#505067](https://github.com/squareup/java/pull/505067) | yes |
| msgstatedirector | square | Jash | 2 | squareup/java | jOOQ | [java#500652](https://github.com/squareup/java/pull/500652) | yes |
| order_ready_brd | square | Jash | 3 | squareup/java | jOOQ | [java#500655](https://github.com/squareup/java/pull/500655) | yes |
| payroll | square | Jash | 1 | squareup/payroll | Rails ActiveRecord | [payroll#37143](https://github.com/squareup/payroll/pull/37143) | yes |
| pos_modes | square | Jash | 0 | squareup/java | jOOQ | [java#513880](https://github.com/squareup/java/pull/513880) | yes |
| postoffice | square | Jash | 1 | squareup/postoffice | Rails ActiveRecord | [postoffice#7773](https://github.com/squareup/postoffice/pull/7773) | yes |
| pricingdecider | square | Jash | 2 | squareup/pricingdecider | Rails ActiveRecord | [pricingdecider#684](https://github.com/squareup/pricingdecider/pull/684) | yes |
| rackdash | square | Jash | 3 | squareup/hw-rackdash | Rails ActiveRecord | [hw-rackdash#998](https://github.com/squareup/hw-rackdash/pull/998) | yes |
| regulator | square | Jash | 0 | squareup/regulator | Rails ActiveRecord | [regulator#24344](https://github.com/squareup/regulator/pull/24344) | yes |
| rewards | square | Jash | 2 | squareup/sq-rewards | Rails ActiveRecord | [sq-rewards#2119](https://github.com/squareup/sq-rewards/pull/2119) | yes |
| risk_ato | square | Jash | 3 | squareup/risk-ato | raw SQL (mysql2) | [risk-ato#112](https://github.com/squareup/risk-ato/pull/112) | yes |
| risk_int_api | square | Jash | 3 | squareup/risk-int-metrics | SQLAlchemy Core (hand-written SQL) | [risk-int-metrics#229](https://github.com/squareup/risk-int-metrics/pull/229) | yes |
| sandcastle | square | Jash | 2 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#103081](https://github.com/squareup/go-square/pull/103081) | yes |
| sandcastle_sandbox | square | Jash | 2 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#103081](https://github.com/squareup/go-square/pull/103081) | yes |
| security_vitals | cash | Jash | 3 | squareup/cash-server | Misk jOOQ | [cash-server#132299](https://github.com/squareup/cash-server/pull/132299) | yes |
| solidshop | square | Jash | 2 | squareup/solidshop | Rails ActiveRecord | [solidshop#9929](https://github.com/squareup/solidshop/pull/9929) | yes |
| sqr_3p_tst_prtnr | square | Jash | 3 | squareup/sqr-3p-tst-prtnr | raw SQL (mysql2) | [sqr-3p-tst-prtnr#114](https://github.com/squareup/sqr-3p-tst-prtnr/pull/114) | yes |
| square_lookout | square | Jash | 3 | squareup/square-toolbox | Misk Hibernate | [square-toolbox#888](https://github.com/squareup/square-toolbox/pull/888) | yes |
| arrowhead | cash | Kiran | 3 | squareup/cash-server | Misk Hibernate | [cash-server#125782](https://github.com/squareup/cash-server/pull/125782) | yes |
| card_issuer | square | Kiran | 2 | squareup/java | jOOQ | [java#504342](https://github.com/squareup/java/pull/504342) | yes |
| cash_checkout_sandbox | cash | Kiran | 2 | squareup/cash-server | Misk Hibernate | [cash-server#129913](https://github.com/squareup/cash-server/pull/129913) | yes |
| cash_commerce_checkout | cash | Kiran | 2 | squareup/cash-server | Misk Hibernate | [cash-server#129913](https://github.com/squareup/cash-server/pull/129913) | yes |
| ci_results | square | Kiran | 3 | squareup/java | jOOQ | [java#505263](https://github.com/squareup/java/pull/505263) | yes |
| configly_sandbox | cash | Kiran | 3 | squareup/cash-server | Misk jOOQ | [cash-server#134608](https://github.com/squareup/cash-server/pull/134608) | yes |
| crypto_wallet | cash | Kiran | 2 | squareup/cash-server | Misk jOOQ | [cash-server#128054](https://github.com/squareup/cash-server/pull/128054) | yes |
| cryptonauts | cash | Kiran | 1 | squareup/cash-server | Misk jOOQ | [cash-server#134101](https://github.com/squareup/cash-server/pull/134101) | yes |
| em-subscriptions | square | Kiran | 1 | squareup/em-subscriptions | Rails ActiveRecord | [em-subscriptions#540](https://github.com/squareup/em-subscriptions/pull/540) | yes |
| librarian | cash | Kiran | 1 | squareup/cash-server | Misk Hibernate | [cash-server#132958](https://github.com/squareup/cash-server/pull/132958) | yes |
| odin | square | Kiran | 2 | squareup/go-square | database/sql (hand-written DAOs) | [go-square#102415](https://github.com/squareup/go-square/pull/102415) | yes |
| oebot | cash | Kiran | 3 | squareup/cash-server | Misk jOOQ | [cash-server#125792](https://github.com/squareup/cash-server/pull/125792) | yes |
| originator | cash | Kiran | 1 | squareup/cash-server | Misk Hibernate | [cash-server#132960](https://github.com/squareup/cash-server/pull/132960) | yes |
| spot | square | Kiran | 1 | squareup/java | Hibernate (framework-owned tables only) | [java#513867](https://github.com/squareup/java/pull/513867) | yes |
| tm_search_mcp | square | Kiran | 3 | squareup/tm-search-mcp | Drizzle ORM | [tm-search-mcp#45](https://github.com/squareup/tm-search-mcp/pull/45) | yes |
| tycoon | cash | Kiran | 2 | squareup/cash-server | Misk Hibernate | [cash-server#129912](https://github.com/squareup/cash-server/pull/129912) | yes |
| xms | square | Kiran | 1 | squareup/xms | Rails ActiveRecord | [xms#4803](https://github.com/squareup/xms/pull/4803) | yes |

## Ready, no outreach, no human (9)

| Database | Brand | DRI | Tier | Repo | Framework | PR | Outreach |
|---|---|---|---|---|---|---|---|
| interchange_plus | square | Armand | 2 | squareup/java | jOOQ | [java#504710](https://github.com/squareup/java/pull/504710) | no |
| am_hub | square | Jash | 1 | squareup/am-hub | Rails ActiveRecord | [am-hub#1029](https://github.com/squareup/am-hub/pull/1029) | no |
| capital_consumer | square | Jash | 3 | squareup/capital-consumer | Rails ActiveRecord | [capital-consumer#4009](https://github.com/squareup/capital-consumer/pull/4009) | no |
| customer_notif | square | Jash | 2 | squareup/java | Hibernate (framework-owned tables only) | [java#500638](https://github.com/squareup/java/pull/500638) | no |
| delta_publisher | square | Jash | 3 | squareup/java | jOOQ | [java#500641](https://github.com/squareup/java/pull/500641) | no |
| hub_ski | square | Jash | 3 | squareup/go | Rails ActiveRecord | [go#7844](https://github.com/squareup/go/pull/7844) | no |
| hyperloop | square | Jash | 3 | squareup/hyperloop | Rails ActiveRecord | [hyperloop#883](https://github.com/squareup/hyperloop/pull/883) | no |
| ospo | square | Jash | 3 | squareup/ospo | sqlc | [ospo#1141](https://github.com/squareup/ospo/pull/1141) | no |
| checklist | square | Kiran | 1 | squareup/java | Hibernate | [java#514530](https://github.com/squareup/java/pull/514530) | no |

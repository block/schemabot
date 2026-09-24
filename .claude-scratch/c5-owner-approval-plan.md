# C5 without the LSC: owner approval plan (2026-11-26)

#lsc pushed back (owner approval, not an LSC). The 67 not-onboarded goal databases sort into three groups by what blocks the merge.

## 1. Owner Owl already green: no owner stamp needed (31)

Merge needs a repo approval only. Under our rule, approve internally when safe and low risk; owners still get the heads-up comment. Drops still go to owners.

| DB | DRI | Grade | Review | PR |
|---|---|---|---|---|
| backfila | Armand | safe | REVIEW_REQUIRED | [cash-server#154987](https://github.com/squareup/cash-server/pull/154987) |
| buyer | Armand | safe | REVIEW_REQUIRED | [java#520332](https://github.com/squareup/java/pull/520332) |
| repo_quest | Armand | safe | REVIEW_REQUIRED | [repo-quest#157](https://github.com/squareup/repo-quest/pull/157) |
| customerx | Jash | safe | REVIEW_REQUIRED | [java#513208](https://github.com/squareup/java/pull/513208) |
| delta_publisher | Jash | safe | REVIEW_REQUIRED | [java#500641](https://github.com/squareup/java/pull/500641) |
| external_subs | Jash | safe | REVIEW_REQUIRED | [java#500647](https://github.com/squareup/java/pull/500647) |
| feed2kafka | Jash | safe | REVIEW_REQUIRED | [java#506693](https://github.com/squareup/java/pull/506693) |
| orders_printing | Jash | safe | REVIEW_REQUIRED | [java#508648](https://github.com/squareup/java/pull/508648) |
| em_subscriptions | Kiran | safe | REVIEW_REQUIRED | [em-subscriptions#540](https://github.com/squareup/em-subscriptions/pull/540) |
| librarian | Kiran | safe | REVIEW_REQUIRED | [cash-server#132958](https://github.com/squareup/cash-server/pull/132958) |
| orders_activity | Kiran | safe | REVIEW_REQUIRED | [java#518314](https://github.com/squareup/java/pull/518314) |
| tm_search_mcp | Kiran | safe | REVIEW_REQUIRED | [tm-search-mcp#45](https://github.com/squareup/tm-search-mcp/pull/45) |
| badactors | Armand | review | REVIEW_REQUIRED | [badactors#3868](https://github.com/squareup/badactors/pull/3868) |
| ca_v2 | Armand | unknown | REVIEW_REQUIRED | [java#521242](https://github.com/squareup/java/pull/521242) |
| cookiebuilder | Armand | review | REVIEW_REQUIRED | [cookie-builder#35](https://github.com/squareup/cookie-builder/pull/35) |
| customermappings | Armand | review | REVIEW_REQUIRED | [go-square#106525](https://github.com/squareup/go-square/pull/106525) |
| giftcard | Armand | destructive | REVIEW_REQUIRED | [java#520017](https://github.com/squareup/java/pull/520017) |
| giftcard_pans | Armand | destructive | REVIEW_REQUIRED | [java#520017](https://github.com/squareup/java/pull/520017) |
| mr_b | Armand | review | REVIEW_REQUIRED | [mr-b#120](https://github.com/squareup/mr-b/pull/120) |
| risk_demos | Armand | review | - | [risk-demos#3449](https://github.com/squareup/risk-demos/pull/3449) |
| fbs_journal_hub | Jash | review | REVIEW_REQUIRED | [fbs-journal-hub#70](https://github.com/squareup/fbs-journal-hub/pull/70) |
| fiscal_reporter | Jash | review | REVIEW_REQUIRED | [java#500649](https://github.com/squareup/java/pull/500649) |
| ospo | Jash | review | REVIEW_REQUIRED | [ospo#1141](https://github.com/squareup/ospo/pull/1141) |
| plato_app | Jash | review | REVIEW_REQUIRED | [plato#683](https://github.com/squareup/plato/pull/683) |
| risk_alert | Jash | review | CHANGES_REQUESTED | [risk-alert#157](https://github.com/squareup/risk-alert/pull/157) |
| solidshop | Jash | review | REVIEW_REQUIRED | [solidshop#9929](https://github.com/squareup/solidshop/pull/9929) |
| sqr_3p_tst_prtnr | Jash | review | REVIEW_REQUIRED | [sqr-3p-tst-prtnr#114](https://github.com/squareup/sqr-3p-tst-prtnr/pull/114) |
| team_members | Jash | review | REVIEW_REQUIRED | [java#513068](https://github.com/squareup/java/pull/513068) |
| terminal | Jash | review | REVIEW_REQUIRED | [java#513076](https://github.com/squareup/java/pull/513076) |
| timecards | Jash | review | REVIEW_REQUIRED | [java#519940](https://github.com/squareup/java/pull/519940) |
| vndr_order_guide | Jash | review | REVIEW_REQUIRED | [java#500671](https://github.com/squareup/java/pull/500671) |

## 2. Waiting on an owner stamp (31)

Scan the owner lists for people you know (DM), otherwise tag directly on Dec 1. Kiran DRI rows: no posts from us without the OK; merbro is frozen until 12-02; treasury_recon: no PR comments.

| DB | DRI | Grade | Review | PR | Waiting on [owner count]: owners |
|---|---|---|---|---|---|
| capital_reports | Armand | review | REVIEW_REQUIRED | [capital-reports#1471](https://github.com/squareup/capital-reports/pull/1471) | sq-lending-eng [17]: andrewberls, bbansal81, block-renovate-bot, crazyo, eargollo, foosbars, IrynaShv, jibrian, jkorotzer, mritterhoff, nickbl, nrosa28, OmarElgabry, rdawkins-block, reilly-square, trandall2, zzhang-square ; sq-lending-eng [16]: andrewberls, bbansal81, crazyo, eargollo, foosbars, IrynaShv, jibrian, jkorotzer, mritterhoff, nickbl, nrosa28, OmarElgabry, rdawkins-block, reilly-square, trandall2, zzhang-square |
| gh_ssh_certifier | Armand | safe | REVIEW_REQUIRED | [gh-ssh-certifier#229](https://github.com/squareup/gh-ssh-certifier/pull/229) | idinfra-staff [13]: brettc-sq, BurningMoneySlowly, cea-block, fsola-sq, jimmyevans-block, mbyczkowski, neeki-h, ngarakanidze, nlee737, randradesq, suzy-huang, walter-square, ZSrog |
| nacho_chip_factory | Armand | review | CHANGES_REQUESTED | [cash-nacho-chip-factory#2359](https://github.com/squareup/cash-nacho-chip-factory/pull/2359) | bank-rails-code-reviewers [13]: alafranchise, anthony, brentw-square, cameroncash, guilherme ✋, jackjyang, kinshuksen, kirangirish, liobis-sq, mykola-ignatiev, nerdycatowner, ralvapil, zifanwwang |
| registry | Armand | review | REVIEW_REQUIRED | [registry#7023](https://github.com/squareup/registry/pull/7023) | idinfra-staff [13]: brettc-sq, BurningMoneySlowly, cea-block, fsola-sq, jimmyevans-block, mbyczkowski, neeki-h, ngarakanidze, nlee737, randradesq ✋, suzy-huang, walter-square, ZSrog |
| reseller_portal | Armand | review | REVIEW_REQUIRED | [java#502704](https://github.com/squareup/java/pull/502704) | reseller-portal-eng [10]: chuan-sq, cynthiaw-sq, Daniel-Brestoiu, jerryyangsjtu, jhyn1687, jiecaoap, menglinblock, victorfuruse, yuehanh, zhiyong-yang1 ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| snowfort | Armand | review | REVIEW_REQUIRED | [datainfra-snowfort#2389](https://github.com/squareup/datainfra-snowfort/pull/2389) | data-platform-orchestration-workflows [13]: andrewblane, cameronhotchkies, Chase-H, ehennenfent, friendtocephalopods, orest-tokovenko-block, rajeebp, rphamle, sandro-sq, tegosnell, vijay-varikota, vineetjohn, VoLKyyyOG |
| treasury_recon | Armand | review | REVIEW_REQUIRED | [bank-recon#570](https://github.com/squareup/bank-recon/pull/570) | treasury-recon-development [2]: aparajon, V-J-Yadav |
| attribution | Jash | safe | APPROVED | [go-square#101217](https://github.com/squareup/go-square/pull/101217) | seller-security-visibility,prodseceng [14]: aepifano-square, ak-apt, awolden, block-danm, ccarpene-blk, dorien-koelemeijer, easaro-block, elifoster-block, grakshith, shellz-n-stuff, sqchigozirim, stephengallo, tberg-sq, vincentltung |
| balance_reporter | Jash | safe | REVIEW_REQUIRED | [java#505052](https://github.com/squareup/java/pull/505052) | sq-money-cashflow-eng [13]: bbi22, cchansq, emgroves, feltraco-block, jdls-square, KATT, kongd, lindzeng, medinal, nerdrew, richad03, tomgatzgates, trevoro ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| banknotes | Jash | safe | REVIEW_REQUIRED | [java#505054](https://github.com/squareup/java/pull/505054) | sq-money-cashflow-eng [13]: bbi22, cchansq, emgroves, feltraco-block, jdls-square, KATT, kongd, lindzeng, medinal, nerdrew, richad03, tomgatzgates, trevoro ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| feemo | Jash | safe | REVIEW_REQUIRED | [java#513081](https://github.com/squareup/java/pull/513081) | payment-pricing-cost-platform-eng [9]: davepic, ericghpham, gsweeney-sq, haijunme, koltenrobison, mintyfloss, nehakarajgikar, sunildixit, svakili ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| gondola_ski | Jash | review | REVIEW_REQUIRED | [gondola#1634](https://github.com/squareup/gondola/pull/1634) | cash-ml-inference [9]: AsherWright, bsandhu-sq, casassg, j-hamet, James-E-Adams, lhrios, ntopousis, vansivallab, vektah |
| gtm_entity | Jash | review | REVIEW_REQUIRED | [java#497719](https://github.com/squareup/java/pull/497719) | gtm-platform-eng [22]: beardsleyn, bofeng-xyz, cheng-block, chuan-sq, csalvato, davidren-sq, deweyredman, dvisescu, gsweeney-sq, hineshamin, ilia-square, jerryyangsjtu, jiecaoap, kuldeepaggarwal, laech, MattFaz, mayuanfy, nickwang-ap, patelkhushal18, tyhsq, xxxclaireliuxxx, zhiyong-yang1 ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| instruments | Jash | review | REVIEW_REQUIRED | [java#513090](https://github.com/squareup/java/pull/513090) | bank-rails-code-reviewers [13]: alafranchise, anthony, brentw-square, cameroncash, guilherme, jackjyang, kinshuksen, kirangirish, liobis-sq, mykola-ignatiev ✋, nerdycatowner, ralvapil, zifanwwang ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| oauth | Jash | review | REVIEW_REQUIRED | [go-square#104819](https://github.com/squareup/go-square/pull/104819) | identities-permissions [13]: alueders, bwester, danruehle, dertemur, jackiekim-square, jspeiser, ksum-sq, nickbuisq, rohan-sq, sha0518, sohnjhyun, travisoneill, wgarcia-sq |
| pay_orch | Jash | safe | REVIEW_REQUIRED | [java#505072](https://github.com/squareup/java/pull/505072) | sq-lending-eng [16]: andrewberls, bbansal81, crazyo, eargollo, foosbars, IrynaShv, jibrian, jkorotzer, mritterhoff, nickbl, nrosa28, OmarElgabry, rdawkins-block, reilly-square, trandall2, zzhang-square ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| payapi | Jash | destructive | REVIEW_REQUIRED | [go-square#104641](https://github.com/squareup/go-square/pull/104641) | payment-interfaces-eng [16]: abhipillai, afcastano, arielahdoot, baher-maher, crussell-square, dafurth, dmcd, ebraverman, eritscher, janaz, johnny-sq, MarcelloLins, nguyenkvi, richarda2b-sq, SelinaMLi, vthub |
| proact_notifier | Jash | safe | REVIEW_REQUIRED | [proact-notifier#331](https://github.com/squareup/proact-notifier/pull/331) | payprod-growth-service-owners [13]: ConstantinCezarBegu, danielblazevski-square, danmeyers, dlanger, dmf-sq, driuft, igatis-block, malmckay, malrase, MarcelloLins, nerdrew, sramagiri21, zacharyolson |
| rewards | Jash | review | REVIEW_REQUIRED | [sq-rewards#2119](https://github.com/squareup/sq-rewards/pull/2119) | growth-onboarding [22]: benjamin-t-frost, bluepinkneon, charleszhao-square, fenghong-setsuna, Izabel-square, jlorenz-square, jspeiser, justinbaltazar, ljknight, mintyfloss, nerdrew, nmigdal, radharorg, rohan-sq, ryanflowers, sohnjhyun, stamizharasu1, travisoneill, wenjiel-block, WillDetlor, xren, yuehanh |
| square_lookout | Jash | safe | REVIEW_REQUIRED | [square-toolbox#888](https://github.com/squareup/square-toolbox/pull/888) | square-lookout-owners,device-platform [13]: acknudson, bofeng-xyz, bui1, calebykim, chuan-sq, jhyn1687, jkornwitz-sq, justinchan, Keiffeyy, mauger823, mrohan-sq, victorfuruse, yuehanh |
| api_catalog | Kiran | safe | APPROVED | [go-square#101216](https://github.com/squareup/go-square/pull/101216) | bot-intelligence [8]: aepifano-square, ajcrutchfield, elifoster-block, grakshith, shellz-n-stuff, sqchigozirim, stephengallo, tberg-sq |
| arrowhead | Kiran | safe | REVIEW_REQUIRED | [cash-server#125782](https://github.com/squareup/cash-server/pull/125782) | cash-loanstar-reviewers [19]: ap-mattheww, clong-block, drewhamilton, hongdi-afterpay, joel-stewart, liangjh, mathieu-cashapp, muthu-ramabadran, philipshiap, rahulkapur, rebeccaansems, rgfindl, richenblock, sagestainsbys, SeabertYu, slam08, smax48, tgregory-block, tuan2195 ; cash-server-admins [13]: cheister, christianladam, gpap-squareup, inez, joshfriend, jvmakine, keeferrourke, mmollaverdi, seanprashad, shs96c, sw-square, ThePumpingLemma, yissachar |
| deposits | Kiran | safe | REVIEW_REQUIRED | [java#513498](https://github.com/squareup/java/pull/513498) | sq-money-cashflow-eng [13]: bbi22, cchansq, emgroves, feltraco-block, jdls-square, KATT, kongd ✋, lindzeng, medinal, nerdrew, richad03, tomgatzgates, trevoro ; backend-build [9]: cheister, christianladam, gpap-squareup, inez, jvmakine, keeferrourke, seanprashad, shs96c, sw-square |
| hub_ski | Kiran | review | REVIEW_REQUIRED | [go#7844](https://github.com/squareup/go/pull/7844) | ittools [5]: c-penning, dophsquare, msaqr27, NickChokas, tmellor-block |
| merbro | Kiran | unknown | APPROVED | [cash-server#145168](https://github.com/squareup/cash-server/pull/145168) | cash-dap-server-team [17]: addissemagn, andrewoma, cmassoudi, deanpapastrat, HLGreer, james-afterpay, jessejacksonafterpay, jguze, jvmachadorj, ouyang-apt, qjroberts ✋, sagestainsbys, shanegautreau ✋, sleiyer, ssidd, williamtan2251, yunzhejung ; cash-server-admins [13]: cheister, christianladam, gpap-squareup, inez, joshfriend, jvmakine, keeferrourke, mmollaverdi, seanprashad, shs96c, sw-square, ThePumpingLemma, yissachar |
| merbro_sandbox | Kiran | unknown | APPROVED | [cash-server#145168](https://github.com/squareup/cash-server/pull/145168) |  |
| nostr_care | Kiran | review | REVIEW_REQUIRED | [cash-server#125791](https://github.com/squareup/cash-server/pull/125791) | cash-btc-network [20]: allenz-block, aparkersquare, apchait, arthurgarzajr, cdrn, cwmyers, erickearns, hugomd, ianomad, jacksoncook, jamesalee213, jeobrien, jmateoac, JoelBryceAnderson, kfeker, maddiewu, millyrowboat, rgrnwd, sanju-paras, Synesso ; cash-server-admins [13]: cheister, christianladam, gpap-squareup, inez, joshfriend, jvmakine, keeferrourke, mmollaverdi, seanprashad, shs96c, sw-square, ThePumpingLemma, yissachar |
| originator | Kiran | review | REVIEW_REQUIRED | [cash-server#132960](https://github.com/squareup/cash-server/pull/132960) | cash-originator-reviewers [19]: ap-mattheww, clong-block, drewhamilton, hongdi-afterpay, joel-stewart, liangjh, mathieu-cashapp, muthu-ramabadran, philipshiap, rahulkapur, rebeccaansems, rgfindl, richenblock, sagestainsbys, SeabertYu, slam08, smax48, tgregory-block, tuan2195 ; cash-server-admins [13]: cheister, christianladam, gpap-squareup, inez, joshfriend, jvmakine, keeferrourke, mmollaverdi, seanprashad, shs96c, sw-square, ThePumpingLemma, yissachar |
| sfs_core | Kiran | destructive | REVIEW_REQUIRED | [sfs-core#2228](https://github.com/squareup/sfs-core/pull/2228) | sq-money-cashflow-eng [13]: bbi22, cchansq, emgroves, feltraco-block, jdls-square, KATT, kongd, lindzeng, medinal, nerdrew, richad03, tomgatzgates, trevoro |
| support_ml | Kiran | safe | REVIEW_REQUIRED | [cash-server#129915](https://github.com/squareup/cash-server/pull/129915) | support-ml-owners [27]: angli-block, ash-jha, ashearer-square, bushizhang, cedric-hansen, damienrj, dshaw-block, FeliHeng, graeme23, itsme-renee, jonyucra-square, lexi-squid-ding, meenalc, melodyyun, mswarzenski, petermin-block, phiephers, rbrackney-sq, sayedhassansquare, sbatessquare, sejanep, SSYoung, sudo1997, thedeviousdev, ThinTim, vudjzx, yingjiehe-xyz ; cash-server-admins [13]: cheister, christianladam, gpap-squareup, inez, joshfriend, jvmakine, keeferrourke, mmollaverdi, seanprashad, shs96c, sw-square, ThePumpingLemma, yissachar |
| xms | Kiran | review | REVIEW_REQUIRED | [xms#4803](https://github.com/squareup/xms/pull/4803) | growth-onboarding [21]: benjamin-t-frost, bluepinkneon, charleszhao-square, fenghong-setsuna, Izabel-square, jlorenz-square, justinbaltazar, ljknight, mintyfloss, nerdrew, nmigdal, radharorg, rohan-sq, ryanflowers, sohnjhyun, stamizharasu1, travisoneill, wenjiel-block, WillDetlor, xren, yuehanh |

## 3. No usable PR yet (5)

- armeria_exemplar_service (Kiran): no onboarding PR
- auditron (Kiran): no onboarding PR
- cft_authproxy (Kiran): OPEN https://github.com/squareup/go-square/pull/106746
- finnie_ui (Kiran): no onboarding PR
- loyalizer (Jash): merged then reverted, needs a new PR

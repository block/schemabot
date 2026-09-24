🤖 Here's where things stand for Cycle 5 (Oct 26 – Dec 11). The goal is to onboard every unsharded Cash and Square database.

*Unsharded Cash + Square:* 440 of 609 are onboarded (72%), and 64 of those landed this cycle. 169 are left.
• *java:* 122 of 188 (65%), 66 left
• *cash-server:* 189 of 212 (89%), 23 left
• *everything else* (go-square plus ~60 single-app repos): 129 of 209 (62%), 80 left

*java overall:* 133 of 251 databases are onboarded, and 118 are left. 66 of those are unsharded and 52 are sharded.

```
                 Unsharded   Sharded
Onboarded              122        11
In progress             53        21
  approved               6         3
  awaiting review       35        17
  draft PR              12         1
Not started             13        31
Total                  188        63
```

*Unsharded java (66 left, in the Cycle 5 goal)*
• The 6 approved PRs only need apply + merge: checkoutfe, deposits, sdao_manager, language_center, bombsquad, seller_data_sync.
• Of the 13 not started, 10 have no PR yet and 3 had their PRs closed, so those need redoing.
• 40 of the 66 are tier 0/1 (18 T0, 22 T1).

*Sharded java (52 left)*
Sharded databases aren't part of the unsharded goal, but I'm onboarding a first cohort this cycle with the multi-target workflow, which runs one apply across every shard of an app. consentsys and privacyvault are already onboarded this way.
• *In progress (21 databases, 87 shards):* 11 of these are my multi-target batch: pushv2, deviceregistry, identityverifier, emailregistry, payattr, passes, idmatch, legalentities, cashdrawers, balance and exemplar. Each is registered on the control planes and has a ready onboarding PR.
  ◦ 4 have clean plans and only need an owner review to merge: pushv2, deviceregistry, identityverifier, emailregistry.
  ◦ 7 need the owners to apply a small fix first, mostly creating a table that exists on only some shards or dropping an old ptosc copy table. payattr is already approved.
• *Next up:* financialaccount (34 shards, no PR yet) and disputes_api (10 shards, draft PR open), plus tm_attribution outside java.
• *Not started besides financialaccount (30 databases, 618 shards):* this is almost all of the remaining shard count. It includes omnibus (195 shards), orders (136), beemo (65) and ledger (27). Also in this group: pago, persimmon and esperanto, which run separate clusters per region and need more workflow support first. Whatever doesn't make this cycle onboards in Q1 2027.

*Schemas in java that aren't on a path to SchemaBot yet*
On java master today, 251 directories still hold legacy `v*__*.sql` schema change files. 158 of them belong to the 114 databases covered above. The rest fall into these groups:
• *Test-only fixtures (51 dirs):* framework and library tests that never deploy, e.g. dbmigrate, the vitess gameworld schemas, backfila, the hibernate/jooq integration tests, shardedjobqueue, workqueue, retentionlib and kvs/mysql. Moving these to declarative should be straightforward: with no live database there's no drift to reconcile, so each one just becomes the `CREATE TABLE` files its migration history builds up to.
• *Library schemas (13):* tables a library ships for its host service's database: backfiller, workqueue, shardedjobqueue, taskcursor, feeds, experiments, sampler, clustering_example, banking-partners, beemo-backfill and agenda's jooq model. These onboard through each host database, not on their own.
• *Apps with schema change files but no Aurora cluster of their own (10):* api-logger, bankbook, credit-tracking, datamesh, fr4m3w0rkr3st, paks, printer-profiles, radiation, risk-self-serve and watchmen. Most run on DynamoDB or Kafka in production, so these are likely leftovers. datamesh's config names a cluster we couldn't find, so it needs a closer look.
• *Already onboarded, legacy files still in the tree (5):* beacon, block-mfs, hieroglyph, mango and searle. These just need the cleanup.
• *Excluded or quarantined (5):* bb_debit, howdah, idv_data_export, pasteur (all unused or with no live schema) and prismo (quarantined).

For your jooq rules, I think the test fixtures should move to declarative alongside everything else. The library schemas are the open question: do they get declarative files of their own, or do they come from each host database's schema?

Across all brands, Cash + Square sharded stands at 30 of 101 onboarded (17 this cycle), and Cash's sharded databases are all done.

This week we're reaching every remaining unsharded owner through their oncall and team channel, then going to the service DRI or lead if nobody answers. One thing I'd like to raise in our sync: for low-risk java PRs where the owners stay unresponsive, would the mono maintainers be open to approving?

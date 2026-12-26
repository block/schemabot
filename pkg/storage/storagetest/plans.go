package storagetest

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
)

// TestPlans runs the behavioral parity suite for storage.PlanStore.
//
// GetByLock is not exercised: it is unimplemented and returns
// storage.ErrNotImplemented. When an implementation lands, it joins this
// family.
func TestPlans(t *testing.T, h Harness) {
	t.Run("CanonicalizesIdentityKeys", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		plan := &storage.Plan{
			PlanIdentifier: "plan_mixed_case",
			Database:       "OrdersDB",
			DatabaseType:   "MySQL",
			Repository:     "MixedCase/Sample-Repo",
			PullRequest:    42,
			Environment:    "Staging",
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		}
		_, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)

		// Stored-value equality is the cross-dialect check that identity keys are canonicalized before persistence.
		assert.Equal(t, "ordersdb", plan.Database)
		assert.Equal(t, "mysql", plan.DatabaseType)
		assert.Equal(t, "mixedcase/sample-repo", plan.Repository)
		assert.Equal(t, "staging", plan.Environment)

		byPR, err := store.Plans().GetByPR(ctx, "MIXEDCASE/SAMPLE-REPO", 42)
		require.NoError(t, err)
		require.Len(t, byPR, 1)
		assert.Equal(t, "plan_mixed_case", byPR[0].PlanIdentifier)

		listed, err := store.Plans().List(ctx, storage.ListPlansOptions{
			Database: "ORDERSDB", Environment: "STAGING",
			Repository: "MIXEDCASE/SAMPLE-REPO", PullRequest: 42, Limit: 10,
		})
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, "plan_mixed_case", listed[0].PlanIdentifier)

		require.NoError(t, store.Plans().DeleteByPR(ctx, "MIXEDCASE/SAMPLE-REPO", 42))
		deleted, err := store.Plans().Get(ctx, "plan_mixed_case")
		require.NoError(t, err)
		assert.Nil(t, deleted)
	})

	t.Run("Create_And_Get", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// Missing plans are nil, not errors, for both lookup keys.
		got, err := store.Plans().Get(ctx, "plan_missing")
		require.NoError(t, err)
		require.Nil(t, got)
		got, err = store.Plans().GetByID(ctx, 99999)
		require.NoError(t, err)
		require.Nil(t, got)

		// Backdated so the round-trip tolerance below cannot be satisfied by
		// a store that discards the caller's time and stamps its own clock.
		created := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		planID, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_round_trip",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Deployment:     "primary",
			Target:         "commerce-target",
			Repository:     "org/repo",
			PullRequest:    123,
			SchemaPath:     "schema/commerce",
			Environment:    "staging",
			HeadSHA:        "sha_head",
			// A member planned against its own live schema is bound to the
			// reviewed plan of its round; every store must carry that link.
			PrimaryPlanIdentifier: "plan_reviewed",
			// A plan narrowed to one rollout member is held to it at apply
			// creation; every store must carry the narrowing.
			NarrowedTo: "primary/commerce-target",
			SchemaFiles: schema.SchemaFiles{
				"commerce": {Files: map[string]string{"users.sql": "CREATE TABLE `users` (`id` bigint unsigned NOT NULL)"}},
			},
			CreatedAt: created,
		})
		require.NoError(t, err)
		require.Positive(t, planID)

		assertStored := func(got *storage.Plan) {
			t.Helper()
			require.NotNil(t, got)
			assert.Equal(t, planID, got.ID)
			assert.Equal(t, "plan_round_trip", got.PlanIdentifier)
			assert.Equal(t, "commerce", got.Database)
			assert.Equal(t, storage.DatabaseTypeMySQL, got.DatabaseType)
			assert.Equal(t, "primary", got.Deployment)
			assert.Equal(t, "commerce-target", got.Target)
			assert.Equal(t, "org/repo", got.Repository)
			assert.Equal(t, 123, got.PullRequest)
			assert.Equal(t, "schema/commerce", got.SchemaPath)
			assert.Equal(t, "staging", got.Environment)
			assert.Equal(t, "sha_head", got.HeadSHA)
			assert.Equal(t, "plan_reviewed", got.PrimaryPlanIdentifier)
			assert.Equal(t, "primary/commerce-target", got.NarrowedTo)
			require.Contains(t, got.SchemaFiles, "commerce")
			assert.Equal(t, "CREATE TABLE `users` (`id` bigint unsigned NOT NULL)",
				got.SchemaFiles["commerce"].Files["users.sql"])
			assert.WithinDuration(t, created, got.CreatedAt, time.Second,
				"the caller-provided creation time must round-trip, not be replaced by a store-side clock")
		}

		byIdentifier, err := store.Plans().Get(ctx, "plan_round_trip")
		require.NoError(t, err)
		assertStored(byIdentifier)

		byID, err := store.Plans().GetByID(ctx, planID)
		require.NoError(t, err)
		assertStored(byID)
	})

	t.Run("Create_DuplicateIdentifier", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		plan := storage.Plan{
			PlanIdentifier: "plan_dup",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		}
		_, err := store.Plans().Create(ctx, &plan)
		require.NoError(t, err)

		second := plan
		_, err = store.Plans().Create(ctx, &second)
		require.ErrorIs(t, err, storage.ErrPlanIDExists)
	})

	// A planner sharing the service's storage stores a plan's row first, with
	// the route it knows and no narrowing; the service restamps it with the
	// member it planned. The restamp records a narrowing on a row without one,
	// but never widens a narrowed row or moves it to another member.
	t.Run("UpdateRoute_RecordsNarrowingButNeverReplacesOne", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		_, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_restamp",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Deployment:     "commerce",
			Target:         "commerce-001",
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			HeadSHA:        "sha_head",
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		})
		require.NoError(t, err)

		requireRoute := func(deployment, target, narrowedTo string) {
			t.Helper()
			got, err := store.Plans().Get(ctx, "plan_restamp")
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, deployment, got.Deployment)
			assert.Equal(t, target, got.Target)
			assert.Equal(t, narrowedTo, got.NarrowedTo)
			assert.Equal(t, "commerce", got.Database)
			assert.Equal(t, "sha_head", got.HeadSHA)
		}

		require.NoError(t, store.Plans().UpdateRoute(ctx, "plan_restamp", "eu", "commerce-002", "eu/commerce-002"))
		requireRoute("eu", "commerce-002", "eu/commerce-002")

		// Restamping with the narrowing the row records is the same plan.
		require.NoError(t, store.Plans().UpdateRoute(ctx, "plan_restamp", "eu", "commerce-002", "eu/commerce-002"))
		requireRoute("eu", "commerce-002", "eu/commerce-002")

		err = store.Plans().UpdateRoute(ctx, "plan_restamp", "us", "commerce-003", "us/commerce-003")
		require.Error(t, err)
		assert.Contains(t, err.Error(), `records narrowing "eu/commerce-002", not "us/commerce-003"`)
		requireRoute("eu", "commerce-002", "eu/commerce-002")

		err = store.Plans().UpdateRoute(ctx, "plan_restamp", "us", "commerce-003", "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), `records narrowing "eu/commerce-002", not ""`)
		requireRoute("eu", "commerce-002", "eu/commerce-002")

		err = store.Plans().UpdateRoute(ctx, "plan_missing", "eu", "commerce-002", "eu/commerce-002")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no plan carries the identifier")
	})

	t.Run("MarkPosting_RecordsAPostUntilItIsShown", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		_, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_posting", Database: "orders", DatabaseType: "mysql",
			Repository: "octocat/hello-world", PullRequest: 7, Environment: "staging",
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		})
		require.NoError(t, err)
		get := func() *storage.Plan {
			t.Helper()
			plan, err := store.Plans().Get(ctx, "plan_posting")
			require.NoError(t, err)
			require.NotNil(t, plan)
			return plan
		}
		assert.Nil(t, get().PostingAt, "a stored plan is not posting until its comment is about to post")

		require.NoError(t, store.Plans().MarkPosting(ctx, []string{"plan_posting", "plan_no_such_plan"}))
		posting := get()
		require.NotNil(t, posting.PostingAt)
		assert.Nil(t, posting.ShownAt, "a posting plan is not shown until its comment posts")

		require.NoError(t, store.Plans().ClearPosting(ctx, []string{"plan_posting"}))
		assert.Nil(t, get().PostingAt, "a comment that failed to post leaves no posting record")

		require.NoError(t, store.Plans().MarkPosting(ctx, []string{"plan_posting"}))
		require.NoError(t, store.Plans().MarkShown(ctx, []string{"plan_posting"}))
		shown := get()
		require.NotNil(t, shown.PostingAt)
		require.NotNil(t, shown.ShownAt)
		first := *shown.PostingAt

		require.NoError(t, store.Plans().MarkPosting(ctx, []string{"plan_posting"}))
		require.NoError(t, store.Plans().ClearPosting(ctx, []string{"plan_posting"}))
		again := get()
		require.NotNil(t, again.PostingAt, "a later failed post leaves a shown plan's record alone")
		assert.False(t, again.PostingAt.After(first), "a shown plan keeps when it first began posting")

		require.NoError(t, store.Plans().MarkPosting(ctx, nil))
		require.NoError(t, store.Plans().ClearPosting(ctx, nil))
		require.NoError(t, store.Plans().MarkPosting(ctx, []string{"plan_no_such_plan"}), "identifiers no plan carries record nothing")
	})

	t.Run("MarkPosting_RecordsPlansAcrossScopes", func(t *testing.T) { testMarkPostingRecordsPlansAcrossScopes(t, h) })

	// A comment about an older plan is claimed as posting only while no newer
	// primary plan of the same PR, database, database type and environment has
	// begun posting. A refused claim stamps nothing.
	t.Run("MarkPostingUnlessNewerPosting_ClaimsOnlyWhileNoNewerPlanPosts", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		create := func(identifier string, edit func(*storage.Plan)) *storage.Plan {
			t.Helper()
			plan := &storage.Plan{
				PlanIdentifier: identifier, Database: "orders", DatabaseType: "mysql",
				Repository: "octocat/hello-world", PullRequest: 7, Environment: "staging",
				CreatedAt: time.Now().UTC().Truncate(time.Second),
			}
			if edit != nil {
				edit(plan)
			}
			id, err := store.Plans().Create(ctx, plan)
			require.NoError(t, err)
			plan.ID = id
			return plan
		}
		posting := func(identifier string) *time.Time {
			t.Helper()
			plan, err := store.Plans().Get(ctx, identifier)
			require.NoError(t, err)
			require.NotNil(t, plan)
			return plan.PostingAt
		}

		older := create("plan_claim_older", nil)
		claimant := create("plan_claim", nil)

		// None of the plans stored after the claimant is posting, whatever else
		// is stored: another environment, database, database type or PR, a
		// rollout member's plan, and a plan stored before it that is posting.
		create("plan_claim_other_env", func(p *storage.Plan) { p.Environment = "production" })
		create("plan_claim_other_db", func(p *storage.Plan) { p.Database = "payments" })
		create("plan_claim_other_type", func(p *storage.Plan) { p.DatabaseType = "vitess" })
		create("plan_claim_other_pr", func(p *storage.Plan) { p.PullRequest = 8 })
		create("plan_claim_other_repo", func(p *storage.Plan) { p.Repository = "octocat/other" })
		create("plan_claim_member", func(p *storage.Plan) { p.PrimaryPlanIdentifier = "plan_claim" })
		for _, id := range []string{"plan_claim_other_env", "plan_claim_other_db", "plan_claim_other_type", "plan_claim_other_pr", "plan_claim_other_repo", "plan_claim_member", "plan_claim_older"} {
			require.NoError(t, store.Plans().MarkPosting(ctx, []string{id}))
		}
		newer, err := store.Plans().MarkPostingUnlessNewerPosting(ctx, []string{"plan_claim"}, claimant)
		require.NoError(t, err)
		assert.Empty(t, newer, "no newer plan of the scope posts")
		assert.NotNil(t, posting("plan_claim"), "the claim stamps the plan")
		assert.NotNil(t, posting("plan_claim_older"), "an older plan that is posting is left alone")

		// A posting_at left on the claimant's own row by an earlier attempt is
		// no newer plan, so the claim still succeeds.
		newer, err = store.Plans().MarkPostingUnlessNewerPosting(ctx, []string{"plan_claim"}, claimant)
		require.NoError(t, err)
		assert.Empty(t, newer, "the claimant's own posting record does not refuse its claim")

		// A plan of the same scope stored after the claimant that has not begun
		// posting does not refuse a claim either.
		require.NoError(t, store.Plans().ClearPosting(ctx, []string{"plan_claim"}))
		create("plan_claim_newer", nil)
		newer, err = store.Plans().MarkPostingUnlessNewerPosting(ctx, []string{"plan_claim"}, claimant)
		require.NoError(t, err)
		assert.Empty(t, newer, "a newer plan that has not begun posting does not refuse")
		assert.NotNil(t, posting("plan_claim"))

		// Once the newer plan begins posting, claims by the plans stored before
		// it are refused, name it, and stamp nothing, the claim of a plan
		// stored before the claimant included. Its own claim still succeeds.
		require.NoError(t, store.Plans().ClearPosting(ctx, []string{"plan_claim", "plan_claim_older"}))
		require.NoError(t, store.Plans().MarkPosting(ctx, []string{"plan_claim_newer"}))
		for _, plan := range []*storage.Plan{claimant, older} {
			newer, err = store.Plans().MarkPostingUnlessNewerPosting(ctx, []string{plan.PlanIdentifier}, plan)
			require.NoError(t, err)
			assert.Equal(t, "plan_claim_newer", newer, "the newer plan that began posting refuses the claim")
			assert.Nil(t, posting(plan.PlanIdentifier), "a refused claim stamps nothing")
		}
		newest, err := store.Plans().Get(ctx, "plan_claim_newer")
		require.NoError(t, err)
		require.NotNil(t, newest)
		newer, err = store.Plans().MarkPostingUnlessNewerPosting(ctx, []string{"plan_claim_newer"}, newest)
		require.NoError(t, err)
		assert.Empty(t, newer, "the newest plan of the scope claims")

		// The identity is folded the way stored plans are, and a claim for no
		// plans refuses nothing.
		folded := *claimant
		folded.Repository, folded.Database, folded.DatabaseType, folded.Environment = "Octocat/Hello-World", "Orders", "MySQL", "Staging"
		newer, err = store.Plans().MarkPostingUnlessNewerPosting(ctx, []string{"plan_claim"}, &folded)
		require.NoError(t, err)
		assert.Equal(t, "plan_claim_newer", newer, "the scope matches however the plan's identity is spelled")
		newer, err = store.Plans().MarkPostingUnlessNewerPosting(ctx, nil, claimant)
		require.NoError(t, err)
		assert.Empty(t, newer)
	})

	t.Run("MarkShown_StampsOnlyTheFirstPost", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		for _, id := range []string{"plan_shown", "plan_never_shown"} {
			_, err := store.Plans().Create(ctx, &storage.Plan{
				PlanIdentifier: id, Database: "orders", DatabaseType: "mysql",
				Repository: "octocat/hello-world", PullRequest: 7, Environment: "staging",
				CreatedAt: time.Now().UTC().Truncate(time.Second),
			})
			require.NoError(t, err)
		}

		unshown, err := store.Plans().Get(ctx, "plan_shown")
		require.NoError(t, err)
		require.NotNil(t, unshown)
		assert.Nil(t, unshown.ShownAt, "a stored plan has not been shown until its comment posts")

		require.NoError(t, store.Plans().MarkShown(ctx, []string{"plan_shown", "plan_no_such_plan"}))
		shown, err := store.Plans().Get(ctx, "plan_shown")
		require.NoError(t, err)
		require.NotNil(t, shown.ShownAt)
		first := *shown.ShownAt

		require.NoError(t, store.Plans().MarkShown(ctx, []string{"plan_shown"}))
		again, err := store.Plans().Get(ctx, "plan_shown")
		require.NoError(t, err)
		require.NotNil(t, again.ShownAt)
		assert.False(t, again.ShownAt.After(first), "a plan keeps the time it was first shown")

		never, err := store.Plans().Get(ctx, "plan_never_shown")
		require.NoError(t, err)
		assert.Nil(t, never.ShownAt, "marking one plan leaves the others unshown")

		byPR, err := store.Plans().GetByPR(ctx, "octocat/hello-world", 7)
		require.NoError(t, err)
		require.Len(t, byPR, 2)
		for _, plan := range byPR {
			assert.Equal(t, plan.PlanIdentifier == "plan_shown", plan.ShownAt != nil, plan.PlanIdentifier)
		}

		require.NoError(t, store.Plans().MarkShown(ctx, nil))
	})

	// A rollback plan that creates dropped tables again without their rows
	// records each with why, so the plan read back from storage still says
	// the rows are lost.
	t.Run("RoundTripsRollbackEmptyTables", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		plan := &storage.Plan{
			PlanIdentifier: "plan_rollback_empty",
			Database:       "shop",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Deployment:     "primary",
			Environment:    "staging",
			Namespaces: map[string]*storage.NamespacePlanData{
				"shop": {Tables: []storage.TableChange{{Namespace: "shop", Table: "audit_log", Operation: "create", DDL: "CREATE TABLE `audit_log` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"}}},
			},
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		empty := map[string][]storage.PlanEmptyTable{"shop": {{Table: "audit_log", Reason: "copy_dropped"}}}
		plan.RecordEmptyTables(empty)
		planID, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)

		got, err := store.Plans().GetByID(ctx, planID)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, empty, got.EmptyTables(), "the tables a rollback creates empty must round-trip through plan data")
	})

	t.Run("RoundTripsShardPlans", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		change := storage.TableChange{
			Namespace:    "commerce",
			Table:        "users",
			DDL:          "ALTER TABLE `users` DROP COLUMN `email`",
			Operation:    "alter",
			IsUnsafe:     true,
			UnsafeReason: "DROP COLUMN removes data",
			// The engine's plan-time record must survive storage, since the
			// apply reads it back from the stored plan.
			Metadata: map[string]string{"reviewed_drop": `{"kind":"column","name":"email"}`},
		}
		planID, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_shards",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeVitess,
			Deployment:     "primary",
			Target:         "commerce-target",
			Repository:     "org/repo",
			PullRequest:    123,
			SchemaPath:     "schema/commerce",
			Environment:    "staging",
			Namespaces: map[string]*storage.NamespacePlanData{
				"commerce": {Tables: []storage.TableChange{change}},
			},
			Shards: []storage.ShardPlan{
				{Namespace: "commerce", Shard: "80-"},
				// -80 carries its own per-shard DDL; the round-trip must preserve it.
				{Namespace: "commerce", Shard: "-80", Changes: []storage.TableChange{change}},
			},
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		})
		require.NoError(t, err)

		got, err := store.Plans().GetByID(ctx, planID)
		require.NoError(t, err)
		require.NotNil(t, got)

		assert.Equal(t, []storage.ShardPlan{
			{Namespace: "commerce", Shard: "-80", Changes: []storage.TableChange{change}},
			{Namespace: "commerce", Shard: "80-"},
		}, got.Shards, "per-shard Changes must round-trip through plan data")
		require.Contains(t, got.Namespaces, "commerce")
		assert.Equal(t, got.Shards, got.Namespaces["commerce"].Shards)
		assert.Equal(t, []storage.TableChange{change}, got.Namespaces["commerce"].Tables)
	})

	t.Run("LoadsPlansWithoutShardPlans", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// A plan with namespace data but no shard plans reloads with the
		// shard lists absent rather than fabricated.
		_, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_no_shards",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			Namespaces: map[string]*storage.NamespacePlanData{
				"commerce": {
					Tables: []storage.TableChange{{Namespace: "commerce", Table: "users", Operation: "alter"}},
				},
			},
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		})
		require.NoError(t, err)

		got, err := store.Plans().Get(ctx, "plan_no_shards")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Nil(t, got.Shards)
		require.Contains(t, got.Namespaces, "commerce")
		assert.Nil(t, got.Namespaces["commerce"].Shards)
	})

	t.Run("RoundTripsVSchemaMetadata", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// A namespace's gate-facing VSchema change-metadata must survive the
		// round-trip alongside its artifact: the apply-time unsafe gate reads
		// the recorded deletions and mutations from the reloaded plan, so a
		// stored VSchema removal keeps requiring opt-in instead of failing
		// closed as an ambiguous record.
		metadata := map[string]string{
			storage.PlanMetadataVSchemaChanged:   "true",
			storage.PlanMetadataVSchemaDeletions: `[{"kind":"vindex","name":"email_idx","reason":"removing vindex email_idx changes query routing"}]`,
			storage.PlanMetadataVSchemaMutations: `[{"kind":"vindex_type","name":"user_idx","reason":"changing vindex user_idx type re-computes keyspace ids"}]`,
		}
		_, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_vschema_meta",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeVitess,
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			Namespaces: map[string]*storage.NamespacePlanData{
				"commerce": {
					Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded":true}`},
					Metadata:  metadata,
				},
			},
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		})
		require.NoError(t, err)

		got, err := store.Plans().Get(ctx, "plan_vschema_meta")
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Contains(t, got.Namespaces, "commerce")
		assert.Equal(t, metadata, got.Namespaces["commerce"].Metadata)

		changes := got.UnsafeVSchemaChanges()
		require.Len(t, changes, 2)
		assert.Equal(t, "removing vindex email_idx changes query routing", changes[0].Reason)
		assert.Equal(t, "changing vindex user_idx type re-computes keyspace ids", changes[1].Reason)
	})

	t.Run("RoundTripsIgnoreTables", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// The tables the plan's ignore_tables config withheld are absent from
		// the namespace's captured files, so a re-plan that did not know about
		// them would propose dropping them. The record must survive the
		// round-trip for a rollback, a resume, or a member's drift check to be
		// asked to withhold the same entries.
		plan := &storage.Plan{
			PlanIdentifier: "plan_ignore_tables",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			Namespaces: map[string]*storage.NamespacePlanData{
				"commerce": {
					Tables: []storage.TableChange{{Namespace: "commerce", Table: "users", Operation: "alter"}},
				},
				"billing": {
					Tables: []storage.TableChange{{Namespace: "billing", Table: "invoices", Operation: "alter"}},
				},
			},
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		plan.RecordIgnoreTables([]string{"legacy_audit_log", "flyway_schema_history"})
		_, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)

		got, err := store.Plans().Get(ctx, "plan_ignore_tables")
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Contains(t, got.Namespaces, "commerce")
		assert.Equal(t, []string{"flyway_schema_history", "legacy_audit_log"}, got.Namespaces["commerce"].IgnoreTables)
		assert.Equal(t, []string{"flyway_schema_history", "legacy_audit_log"}, got.IgnoreTables(),
			"the re-plan reads the union across namespaces")
	})

	t.Run("RoundTripsDropTables", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// A table the plan's drop_tables config named is dropped although no
		// schema file declares it, so a re-plan that did not know about the
		// list would not propose the reviewed DROP TABLE. The record must
		// survive the round-trip for a rollback, a resume, or a member's drift
		// check to be asked to drop the same tables.
		plan := &storage.Plan{
			PlanIdentifier: "plan_drop_tables",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			Namespaces: map[string]*storage.NamespacePlanData{
				"commerce": {
					Tables: []storage.TableChange{{Namespace: "commerce", Table: "_users_old", Operation: "drop"}},
				},
				"billing": {
					Tables: []storage.TableChange{{Namespace: "billing", Table: "invoices", Operation: "alter"}},
				},
			},
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		plan.RecordDropTables([]string{"_users_old", "_invoices_old"})
		_, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)

		got, err := store.Plans().Get(ctx, "plan_drop_tables")
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Contains(t, got.Namespaces, "billing")
		assert.Equal(t, []string{"_invoices_old", "_users_old"}, got.Namespaces["billing"].DropTables)
		assert.Equal(t, []string{"_invoices_old", "_users_old"}, got.DropTables(),
			"the re-plan reads the union across namespaces")
	})

	t.Run("RoundTripsDirectExecutionPolicy", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// The apply created from a plan runs under the policy the plan's
		// execution verdicts were judged against, so the policy has to come
		// back off the row rather than be resolved again from a configuration
		// that has moved on since the review.
		plan := &storage.Plan{
			PlanIdentifier: "plan_direct_execution",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			DirectExecution: &storage.DirectExecutionPolicy{
				Enabled:                       true,
				MaxTableRows:                  10000,
				MaxTableBytes:                 100 << 20,
				LockAcquisitionTimeoutSeconds: 5,
			},
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		}
		_, err := store.Plans().Create(ctx, plan)
		require.NoError(t, err)

		got, err := store.Plans().Get(ctx, "plan_direct_execution")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, plan.DirectExecution, got.DirectExecution)
	})

	t.Run("RoundTripsShardNarrowing", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// An apply of a plan narrowed to some of its shards reads the shards
		// it runs on off the row, so a plan of every shard has to read back
		// as no narrowing rather than as a narrowing to none.
		for identifier, shards := range map[string][]string{
			"plan_canary":     {"-80", "c0-"},
			"plan_all_shards": nil,
		} {
			_, err := store.Plans().Create(ctx, &storage.Plan{
				PlanIdentifier:   identifier,
				Database:         "commerce",
				DatabaseType:     storage.DatabaseTypeMySQL,
				Repository:       "org/repo",
				PullRequest:      123,
				Environment:      "staging",
				NarrowedToShards: shards,
				CreatedAt:        time.Now().UTC().Truncate(time.Second),
			})
			require.NoError(t, err)

			got, err := store.Plans().Get(ctx, identifier)
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, shards, got.NarrowedToShards, identifier)
		}
	})

	t.Run("DirectExecutionOptOutRoundTripsDistinctFromAbsent", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// A plan judged under no grant recorded that answer. Only a plan
		// stored before the column existed comes back with nothing, and that
		// is the one case admission may resolve from configuration — so the
		// two must not collapse into each other across the round-trip.
		optedOut := &storage.Plan{
			PlanIdentifier:  "plan_direct_execution_off",
			Database:        "commerce",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
			DirectExecution: &storage.DirectExecutionPolicy{Enabled: false},
			CreatedAt:       time.Now().UTC().Truncate(time.Second),
		}
		_, err := store.Plans().Create(ctx, optedOut)
		require.NoError(t, err)

		unstated := &storage.Plan{
			PlanIdentifier: "plan_direct_execution_unstated",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Environment:    "staging",
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		}
		_, err = store.Plans().Create(ctx, unstated)
		require.NoError(t, err)

		got, err := store.Plans().Get(ctx, "plan_direct_execution_off")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, &storage.DirectExecutionPolicy{Enabled: false}, got.DirectExecution)

		got, err = store.Plans().Get(ctx, "plan_direct_execution_unstated")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Nil(t, got.DirectExecution)
	})

	t.Run("EmptyPlanDataRoundTripsAsAbsent", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// A plan without namespace data or shard plans reloads with both
		// absent, not as empty containers that later consumers could misread
		// as a recorded no-change verdict.
		_, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_no_data",
			Database:       "commerce",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Repository:     "org/repo",
			PullRequest:    123,
			Environment:    "staging",
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		})
		require.NoError(t, err)

		got, err := store.Plans().Get(ctx, "plan_no_data")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Nil(t, got.Namespaces)
		assert.Nil(t, got.Shards)
	})

	t.Run("GetByPR_NewestFirstWithIDTiebreak", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		createPlanAt(t, store, "plan_pr_old", "orders", "org/repo", 7, base)
		createPlanAt(t, store, "plan_pr_tie_a", "orders", "org/repo", 7, base.Add(time.Second))
		createPlanAt(t, store, "plan_pr_tie_b", "orders", "org/repo", 7, base.Add(time.Second))
		createPlanAt(t, store, "plan_other_pr", "orders", "org/repo", 8, base.Add(2*time.Second))
		createPlanAt(t, store, "plan_other_repo", "orders", "org/other", 7, base.Add(2*time.Second))

		plans, err := store.Plans().GetByPR(ctx, "org/repo", 7)
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_pr_tie_b", "plan_pr_tie_a", "plan_pr_old"}, planIdentifiers(plans),
			"same-second plans must order by id descending")

		empty, err := store.Plans().GetByPR(ctx, "org/repo", 999)
		require.NoError(t, err)
		assert.Empty(t, empty)
	})

	t.Run("List_FiltersAndOrdersNewestFirst", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// Plans across databases, environments, and sources (PR-generated and
		// ad-hoc): List must apply each filter independently and return plans
		// newest first with a deterministic id tiebreak on created_at ties.
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		create := func(identifier, database, environment, repo string, pr int, createdAt time.Time) {
			t.Helper()
			_, err := store.Plans().Create(ctx, &storage.Plan{
				PlanIdentifier: identifier,
				Database:       database,
				DatabaseType:   storage.DatabaseTypeMySQL,
				Environment:    environment,
				Repository:     repo,
				PullRequest:    pr,
				SchemaFiles: schema.SchemaFiles{
					database: {Files: map[string]string{"users.sql": "CREATE TABLE `users` (`id` bigint unsigned NOT NULL)"}},
				},
				CreatedAt: createdAt,
			})
			require.NoError(t, err)
		}

		create("plan_orders_pr_old", "orders", "staging", "org/repo", 7, base)
		create("plan_orders_adhoc", "orders", "production", "", 0, base.Add(time.Second))
		create("plan_billing_pr", "billing", "staging", "org/repo", 7, base.Add(2*time.Second))
		create("plan_orders_same_second", "orders", "staging", "", 0, base.Add(2*time.Second))
		// Near-miss plans for the PR filter: the same PR number in another
		// repository, and another PR in the same repository. Only the
		// unfiltered listing may include them.
		create("plan_other_repo_same_pr", "billing", "production", "org/other", 7, base)
		create("plan_same_repo_other_pr", "billing", "production", "org/repo", 8, base)

		all, err := store.Plans().List(ctx, storage.ListPlansOptions{Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_orders_same_second", "plan_billing_pr", "plan_orders_adhoc", "plan_same_repo_other_pr", "plan_other_repo_same_pr", "plan_orders_pr_old"}, planIdentifiers(all),
			"same-second plans must order by id descending")
		for _, plan := range all {
			assert.Nil(t, plan.SchemaFiles, "List must not hydrate SchemaFiles for %s", plan.PlanIdentifier)
		}

		byDatabase, err := store.Plans().List(ctx, storage.ListPlansOptions{Database: "orders", Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_orders_same_second", "plan_orders_adhoc", "plan_orders_pr_old"}, planIdentifiers(byDatabase))

		byEnvironment, err := store.Plans().List(ctx, storage.ListPlansOptions{Environment: "staging", Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_orders_same_second", "plan_billing_pr", "plan_orders_pr_old"}, planIdentifiers(byEnvironment))

		byPR, err := store.Plans().List(ctx, storage.ListPlansOptions{Repository: "org/repo", PullRequest: 7, Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_billing_pr", "plan_orders_pr_old"}, planIdentifiers(byPR))

		since, err := store.Plans().List(ctx, storage.ListPlansOptions{Since: base.Add(2 * time.Second), Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_orders_same_second", "plan_billing_pr"}, planIdentifiers(since))

		limited, err := store.Plans().List(ctx, storage.ListPlansOptions{Limit: 2})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_orders_same_second", "plan_billing_pr"}, planIdentifiers(limited))

		unmatched, err := store.Plans().List(ctx, storage.ListPlansOptions{Database: "payments", Limit: 10})
		require.NoError(t, err)
		assert.Empty(t, unmatched, "a filter matching nothing lists as empty, not an error")
	})

	// Walking the plan listing page by page from each page's last plan, placed
	// by its list anchor, lists every plan exactly once, in the same order as
	// one unpaged listing, including plans that share a creation second.
	t.Run("List_StartAfterWalksEveryPlanOnce", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		for i := range 7 {
			// Pairs of plans share a second, so the walk has to break ties
			// by id at page boundaries.
			createPlanAt(t, store, fmt.Sprintf("plan_walk_%d", i), "orders", "org/repo", 7, base.Add(time.Duration(i/2)*time.Second))
		}
		createPlanAt(t, store, "plan_walk_other_db", "billing", "org/repo", 7, base)

		unpaged, err := store.Plans().List(ctx, storage.ListPlansOptions{Database: "orders", Limit: 20})
		require.NoError(t, err)
		require.Len(t, unpaged, 7)

		var walked []*storage.Plan
		opts := storage.ListPlansOptions{Database: "orders", Limit: 2}
		for page := 0; ; page++ {
			require.Less(t, page, 10, "the walk must end")
			plans, err := store.Plans().List(ctx, opts)
			require.NoError(t, err)
			walked = append(walked, plans...)
			if len(plans) < opts.Limit {
				break
			}
			anchor, err := store.Plans().GetListAnchor(ctx, plans[len(plans)-1].PlanIdentifier)
			require.NoError(t, err)
			require.NotNil(t, anchor)
			opts.StartAfter = &anchor.Position
		}
		assert.Equal(t, planIdentifiers(unpaged), planIdentifiers(walked))
	})

	// A plan's list anchor carries its listing position and the fields a
	// listing filters on, matching the stored plan, and an unknown plan has
	// none.
	t.Run("GetListAnchor", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		createdAt := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
		createPlanAt(t, store, "plan_anchor", "orders", "org/repo", 7, createdAt)

		stored, err := store.Plans().Get(ctx, "plan_anchor")
		require.NoError(t, err)
		require.NotNil(t, stored)
		anchor, err := store.Plans().GetListAnchor(ctx, "plan_anchor")
		require.NoError(t, err)
		require.NotNil(t, anchor)
		assert.Equal(t, stored.ID, anchor.Position.ID)
		assert.WithinDuration(t, stored.CreatedAt, anchor.Position.CreatedAt, time.Second)
		assert.Equal(t, "orders", anchor.Database)
		assert.Equal(t, "staging", anchor.Environment)
		assert.Equal(t, "org/repo", anchor.Repository)
		assert.Equal(t, 7, anchor.PullRequest)

		missing, err := store.Plans().GetListAnchor(ctx, "plan_missing")
		require.NoError(t, err)
		assert.Nil(t, missing)
	})

	t.Run("List_FiltersByReviewRound", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// Two review rounds of the same commit: same database, environment,
		// repository, pull request, and head SHA, differing only in which
		// reviewed plan each member plan was produced alongside. The round is
		// the only thing that tells them apart, so the filter is what keeps an
		// apply from pairing a member with a round the operator never saw.
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		create := func(identifier, target, primary string, createdAt time.Time) {
			t.Helper()
			_, err := store.Plans().Create(ctx, &storage.Plan{
				PlanIdentifier:        identifier,
				Database:              "commerce",
				DatabaseType:          storage.DatabaseTypeMySQL,
				Environment:           "production",
				Deployment:            "eu",
				Target:                target,
				Repository:            "org/repo",
				PullRequest:           7,
				HeadSHA:               "sha_head",
				PrimaryPlanIdentifier: primary,
				CreatedAt:             createdAt,
			})
			require.NoError(t, err)
		}

		create("plan_reviewed_first", "commerce-001", "", base)
		create("plan_member_first", "commerce-002", "plan_reviewed_first", base.Add(time.Second))
		create("plan_reviewed_second", "commerce-001", "", base.Add(2*time.Second))
		create("plan_member_second", "commerce-002", "plan_reviewed_second", base.Add(3*time.Second))

		firstRound, err := store.Plans().List(ctx, storage.ListPlansOptions{
			Repository:            "org/repo",
			PullRequest:           7,
			PrimaryPlanIdentifier: "plan_reviewed_first",
			Limit:                 10,
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_member_first"}, planIdentifiers(firstRound),
			"the later round's member plan must not answer a lookup for the earlier round")

		secondRound, err := store.Plans().List(ctx, storage.ListPlansOptions{
			Repository:            "org/repo",
			PullRequest:           7,
			PrimaryPlanIdentifier: "plan_reviewed_second",
			Limit:                 10,
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_member_second"}, planIdentifiers(secondRound))

		unfiltered, err := store.Plans().List(ctx, storage.ListPlansOptions{Repository: "org/repo", PullRequest: 7, Limit: 10})
		require.NoError(t, err)
		assert.Len(t, unfiltered, 4, "an unfiltered listing still sees every round")
	})

	t.Run("List_RejectsNonPositiveLimitWithoutARound", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// An open-ended listing with no row cap is refused rather than silently
		// returning nothing or everything.
		_, err := store.Plans().List(ctx, storage.ListPlansOptions{})
		require.ErrorContains(t, err, "limit must be positive")
	})

	t.Run("List_ByRoundNeedsNoLimit", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// A round names the rows it wants, so it bounds the listing on its own
		// and every member of the round comes back. Capping the rows could only
		// drop members the caller must see.
		base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
		const memberCount = 25
		for i := range memberCount {
			_, err := store.Plans().Create(ctx, &storage.Plan{
				PlanIdentifier:        fmt.Sprintf("plan_member_%02d", i),
				Database:              "commerce",
				DatabaseType:          storage.DatabaseTypeMySQL,
				Environment:           "production",
				Deployment:            "eu",
				Target:                fmt.Sprintf("commerce-%03d", i),
				Repository:            "org/repo",
				PullRequest:           7,
				HeadSHA:               "sha_head",
				PrimaryPlanIdentifier: "plan_reviewed",
				CreatedAt:             base.Add(time.Duration(i) * time.Second),
			})
			require.NoError(t, err)
		}

		members, err := store.Plans().List(ctx, storage.ListPlansOptions{PrimaryPlanIdentifier: "plan_reviewed"})
		require.NoError(t, err)
		assert.Len(t, members, memberCount, "a round-filtered listing returns every member plan of the round")
	})

	t.Run("List_RejectsPullRequestWithoutRepository", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// A PR filter without a repository is refused rather than silently
		// matching plans with the same PR number across every repository.
		_, err := store.Plans().List(ctx, storage.ListPlansOptions{PullRequest: 42, Limit: 10})
		require.ErrorContains(t, err, "repository filter is required")
	})

	t.Run("Delete", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		planID := createPlanAt(t, store, "plan_delete", "orders", "org/repo", 7,
			time.Now().UTC().Truncate(time.Second))

		require.NoError(t, store.Plans().Delete(ctx, planID))

		got, err := store.Plans().Get(ctx, "plan_delete")
		require.NoError(t, err)
		assert.Nil(t, got)

		require.ErrorIs(t, store.Plans().Delete(ctx, planID), storage.ErrPlanNotFound)
	})

	t.Run("DeleteByPR", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		base := time.Now().UTC().Truncate(time.Second)
		createPlanAt(t, store, "plan_pr42_a", "orders", "org/repo", 42, base)
		createPlanAt(t, store, "plan_pr42_b", "billing", "org/repo", 42, base)
		createPlanAt(t, store, "plan_pr7", "orders", "org/repo", 7, base)
		createPlanAt(t, store, "plan_other_repo_pr42", "orders", "org/other", 42, base)

		require.NoError(t, store.Plans().DeleteByPR(ctx, "org/repo", 42))

		// Only the named repository's PR is deleted; the same PR number in
		// another repository and other PRs in the same repository survive.
		remaining, err := store.Plans().List(ctx, storage.ListPlansOptions{Limit: 10})
		require.NoError(t, err)
		assert.Equal(t, []string{"plan_other_repo_pr42", "plan_pr7"}, planIdentifiers(remaining))

		// Deleting a PR with no plans is a no-op, not an error.
		require.NoError(t, store.Plans().DeleteByPR(ctx, "org/repo", 999))
	})

	t.Run("Create_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Plans().Create(t.Context(), &storage.Plan{
			PlanIdentifier: "plan_err",
			Database:       "orders",
			DatabaseType:   storage.DatabaseTypeMySQL,
			Environment:    "staging",
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		})
		require.Error(t, err)
		require.NotErrorIs(t, err, storage.ErrPlanIDExists,
			"an unreachable database must surface as a driver error, not a duplicate-identifier verdict")
	})

	t.Run("Get_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Plans().Get(t.Context(), "plan_err")
		require.Error(t, err)
	})

	t.Run("GetByID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Plans().GetByID(t.Context(), 1)
		require.Error(t, err)
	})

	t.Run("GetByPR_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Plans().GetByPR(t.Context(), "org/repo", 1)
		require.Error(t, err)
	})

	t.Run("List_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Plans().List(t.Context(), storage.ListPlansOptions{Limit: 10})
		require.Error(t, err)
	})

	t.Run("Delete_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Plans().Delete(t.Context(), 1)
		require.Error(t, err)
		require.NotErrorIs(t, err, storage.ErrPlanNotFound,
			"an unreachable database must surface as a driver error, not a missing-plan verdict")
	})

	t.Run("DeleteByPR_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		require.Error(t, store.Plans().DeleteByPR(t.Context(), "org/repo", 1))
	})
}

// createPlanAt stores a minimal plan with an explicit creation time and
// returns its ID. Times are whole-second so ordering assertions hold on every
// dialect's timestamp precision.
func createPlanAt(t *testing.T, store storage.Storage, identifier, database, repo string, pr int, createdAt time.Time) int64 {
	t.Helper()
	id, err := store.Plans().Create(t.Context(), &storage.Plan{
		PlanIdentifier: identifier,
		Database:       database,
		DatabaseType:   storage.DatabaseTypeMySQL,
		Repository:     repo,
		PullRequest:    pr,
		Environment:    "staging",
		CreatedAt:      createdAt,
	})
	require.NoError(t, err)
	return id
}

// planIdentifiers projects plans onto their external identifiers for
// order-sensitive assertions.
func planIdentifiers(plans []*storage.Plan) []string {
	out := make([]string, 0, len(plans))
	for _, plan := range plans {
		out = append(out, plan.PlanIdentifier)
	}
	return out
}

// testMarkPostingRecordsPlansAcrossScopes pins that a comment can render the
// plans of several environments, each its own posting scope. Two such
// comments recorded at once, naming the scopes in opposite orders, both
// record every plan rather than wait on each other.
func testMarkPostingRecordsPlansAcrossScopes(t *testing.T, h Harness) {
	ctx := t.Context()
	store := h.NewStorage(t)
	for _, environment := range []string{"staging", "production"} {
		_, err := store.Plans().Create(ctx, &storage.Plan{
			PlanIdentifier: "plan_scopes_" + environment, Database: "orders", DatabaseType: "mysql",
			Repository: "octocat/hello-world", PullRequest: 7, Environment: environment,
			CreatedAt: time.Now().UTC().Truncate(time.Second),
		})
		require.NoError(t, err)
	}
	forward := []string{"plan_scopes_staging", "plan_scopes_production"}
	backward := []string{"plan_scopes_production", "plan_scopes_staging"}
	for round := range 20 {
		require.NoError(t, store.Plans().ClearPosting(ctx, forward))
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, ids := range [][]string{forward, backward} {
			wg.Go(func() { errs[i] = store.Plans().MarkPosting(ctx, ids) })
		}
		wg.Wait()
		require.NoError(t, errors.Join(errs...), "round %d", round)
		for _, id := range forward {
			plan, err := store.Plans().Get(ctx, id)
			require.NoError(t, err)
			require.NotNil(t, plan)
			require.NotNil(t, plan.PostingAt, "round %d: plan %s is recorded as posting", round, id)
		}
	}
}

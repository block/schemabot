package webhook

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// An earlier plan shows the same change as the one an automatic apply just
// made only when its comment began posting and it was made for the same head of the
// PR, against the same database, environment and rollout member, and narrowed
// the same way. A plan whose comment never posted is one nobody saw, and a
// rollout member's plan is not one the PR's comment shows on its own, so
// neither counts.
func TestShowsTheSameChangeAtHead(t *testing.T) {
	current := &storage.Plan{
		ID: 20, PlanIdentifier: "plan_apply", HeadSHA: "abc123",
		Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
		Deployment: "default", Target: "orders-primary",
	}
	earlier := func(edit func(*storage.Plan)) *storage.Plan {
		plan := *current
		plan.ID = 10
		plan.PlanIdentifier = "plan_pr"
		postingAt := time.Date(2026, 11, 30, 1, 40, 59, 0, time.UTC)
		shownAt := time.Date(2026, 11, 30, 1, 41, 0, 0, time.UTC)
		plan.PostingAt = &postingAt
		plan.ShownAt = &shownAt
		if edit != nil {
			edit(&plan)
		}
		return &plan
	}

	assert.True(t, showsTheSameChangeAtHead(earlier(nil), current, current.HeadSHA))
	for name, edit := range map[string]func(*storage.Plan){
		"the same plan":          func(p *storage.Plan) { p.PlanIdentifier = current.PlanIdentifier },
		"never posted":           func(p *storage.Plan) { p.PostingAt, p.ShownAt = nil, nil },
		"a later plan":           func(p *storage.Plan) { p.ID = 30 },
		"another head":           func(p *storage.Plan) { p.HeadSHA = "def456" },
		"no head":                func(p *storage.Plan) { p.HeadSHA = "" },
		"a rollout member's":     func(p *storage.Plan) { p.PrimaryPlanIdentifier = "plan_primary" },
		"another database":       func(p *storage.Plan) { p.Database = "payments" },
		"another database type":  func(p *storage.Plan) { p.DatabaseType = storage.DatabaseTypeVitess },
		"another environment":    func(p *storage.Plan) { p.Environment = "production" },
		"another deployment":     func(p *storage.Plan) { p.Deployment = "eu" },
		"another target":         func(p *storage.Plan) { p.Target = "orders-replica" },
		"narrowed to one member": func(p *storage.Plan) { p.NarrowedTo = "default/orders-primary" },
	} {
		assert.False(t, showsTheSameChangeAtHead(earlier(edit), current, current.HeadSHA), name)
	}

	noHead := *current
	noHead.HeadSHA = ""
	assert.False(t, showsTheSameChangeAtHead(earlier(func(p *storage.Plan) { p.HeadSHA = "" }), &noHead, noHead.HeadSHA),
		"two plans with no head are not known to show the same change")

	unrecorded := earlier(func(p *storage.Plan) { p.ShownAt = nil })
	assert.True(t, showsTheSameChangeAtHead(unrecorded, current, current.HeadSHA),
		"a plan whose comment began posting counts even when its post was never recorded")
	assert.True(t, publicationUnrecorded(unrecorded))
	assert.False(t, publicationUnrecorded(earlier(nil)))
}

// An apply narrowed to some shards is compared with the plan the PR showed
// for those shards. The PR's plan of every shard shows them, so it counts, and
// so does a plan narrowed to the same shards or to more of them. A plan
// narrowed to other shards does not show the apply's work, and a plan narrowed
// to some shards does not show the work of an apply of every shard.
func TestShowsTheSameChangeAtHeadComparesTheShardsTheApplyRuns(t *testing.T) {
	plan := func(id int64, shards ...string) *storage.Plan {
		postingAt := time.Date(2026, 11, 30, 1, 40, 59, 0, time.UTC)
		return &storage.Plan{
			ID: id, PlanIdentifier: fmt.Sprintf("plan_%d", id), HeadSHA: "abc123",
			Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
			Deployment: "default", Target: "orders-primary",
			NarrowedToShards: shards, PostingAt: &postingAt,
		}
	}
	narrowed := plan(20, "-80")

	assert.True(t, showsTheSameChangeAtHead(plan(10), narrowed, narrowed.HeadSHA), "the plan of every shard shows shard -80")
	assert.True(t, showsTheSameChangeAtHead(plan(10, "-80"), narrowed, narrowed.HeadSHA), "a plan narrowed the same way")
	assert.True(t, showsTheSameChangeAtHead(plan(10, "-80", "80-"), narrowed, narrowed.HeadSHA), "a plan narrowed to more shards shows -80 too")
	assert.False(t, showsTheSameChangeAtHead(plan(10, "80-"), narrowed, narrowed.HeadSHA), "a plan of shard 80- does not show -80")
	assert.False(t, showsTheSameChangeAtHead(plan(10, "-80"), plan(20), "abc123"), "a plan of shard -80 does not show every shard")
}

// Two plans of one head can post their comments in the other order from the
// one they were made in. The PR shows the plan whose comment posted last, so
// that is the one an automatic apply compares with, whichever was made last.
// Plans that began posting at the same instant fall back to the later-made one.
func TestLastPostedPlanOfChangeFollowsPublicationOrder(t *testing.T) {
	current := &storage.Plan{
		ID: 30, PlanIdentifier: "plan_apply", HeadSHA: "abc123",
		Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
	}
	posted := func(id int64, identifier string, postingAt time.Time) *storage.Plan {
		plan := *current
		plan.ID, plan.PlanIdentifier = id, identifier
		shownAt := postingAt.Add(time.Second)
		plan.PostingAt, plan.ShownAt = &postingAt, &shownAt
		return &plan
	}
	at := time.Date(2026, 11, 30, 1, 41, 0, 0, time.UTC)
	madeFirstPostedLast := posted(10, "plan_made_first", at.Add(2*time.Millisecond))
	madeLastPostedFirst := posted(20, "plan_made_last", at.Add(time.Millisecond))

	shown := lastPostedPlanOfChange([]*storage.Plan{madeFirstPostedLast, madeLastPostedFirst}, current)
	require.NotNil(t, shown)
	assert.Equal(t, "plan_made_first", shown.PlanIdentifier, "the plan whose comment posted last is the one the PR shows")

	sameInstant := posted(20, "plan_made_last", at.Add(2*time.Millisecond))
	shown = lastPostedPlanOfChange([]*storage.Plan{sameInstant, madeFirstPostedLast}, current)
	require.NotNil(t, shown)
	assert.Equal(t, "plan_made_last", shown.PlanIdentifier, "a tie goes to the later-made plan")

	neverPosted := *madeFirstPostedLast
	neverPosted.PostingAt, neverPosted.ShownAt = nil, nil
	assert.Nil(t, lastPostedPlanOfChange([]*storage.Plan{&neverPosted}, current), "a plan whose comment never began posting is not one the PR shows")
}

// The pause names, per table, how the plan the apply would run differs from
// the one the PR showed, and when the PR's plan was made, so the reader can
// find it on the PR.
func TestPlanChangedSincePRPlanCause(t *testing.T) {
	users := storage.TableChange{Namespace: "orders", Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}
	events := storage.TableChange{Namespace: "orders", Table: "events", Operation: "alter", DDL: "ALTER TABLE `events` DROP COLUMN `note`"}
	shown := shownPlan(users)
	current := shownPlan(users, events)

	require.True(t, prPlanChanged(shown, current))
	cause := planChangedSincePRPlanCause(shown, current)

	assert.Equal(t, "The database changed since this PR's plan at 2026-11-30 01:41 UTC, so the apply plans different changes", cause.Heading)
	assert.Equal(t, []string{"`events` (alter) is new"}, cause.Entries,
		"the users change both plans carry is not listed")

	// The plan of an earlier commit can differ because the push changed the
	// files, so the heading does not say the database changed.
	earlier := *shown
	earlier.HeadSHA = "earlier-head"
	assert.Equal(t, "This apply plans different changes from the PR's plan at 2026-11-30 01:41 UTC, made for an earlier commit",
		planChangedSincePRPlanCause(&earlier, current).Heading)
}

// A plan comment covers an environment when its scope names it, whether the
// comment covers every environment of the database or only some of them, and
// never by a prefix of another environment's name.
func TestPlanCommentScopeCovers(t *testing.T) {
	assert.True(t, planCommentScopeCovers("production,staging", "staging"), "a comment of every environment covers each")
	assert.True(t, planCommentScopeCovers("staging", "staging"), "a comment of one environment covers it")
	assert.False(t, planCommentScopeCovers("production", "staging"), "a comment of another environment does not")
	assert.False(t, planCommentScopeCovers("staging-eu", "staging"), "an environment whose name starts the same does not")
	assert.False(t, planCommentScopeCovers("", "staging"), "a comment with no scope covers nothing")
}

// A plan comment keeps the casing its environments are configured with, while a
// plan or apply stores its environment folded to lower case, so the comparison
// ignores the casing of either side.
func TestPlanCommentScopeCoversIgnoresCase(t *testing.T) {
	assert.True(t, planCommentScopeCovers("Staging", "staging"), "a mixed-case scope covers the stored environment")
	assert.True(t, planCommentScopeCovers("Production,Staging", "staging"), "each environment of a mixed-case scope is covered")
	assert.True(t, planCommentScopeCovers("Production,Staging", "production"), "the first environment of a mixed-case scope is covered")
	assert.True(t, planCommentScopeCovers("staging", "Staging"), "a mixed-case environment is covered by a lower-case scope")
	assert.True(t, planCommentScopeCovers("PRODUCTION,STAGING", "Staging"), "casing differs on both sides")
	assert.False(t, planCommentScopeCovers("Production", "staging"), "another environment is not covered whatever the casing")
	assert.False(t, planCommentScopeCovers("Staging-EU", "staging"), "an environment whose name starts the same is not covered whatever the casing")
}

// planStore serves a fixed set of stored plans for every PR.
type planStore struct {
	storage.PlanStore
	plans []*storage.Plan
}

func (s *planStore) GetByPR(context.Context, string, int) ([]*storage.Plan, error) {
	return s.plans, nil
}

// planAndCommentStorage is a storage whose only populated stores are the plans
// and the plan comments.
type planAndCommentStorage struct {
	emptyStorage
	plans        storage.PlanStore
	planComments storage.PlanCommentStore
}

func (s *planAndCommentStorage) Plans() storage.PlanStore { return s.plans }

func (s *planAndCommentStorage) PlanComments() storage.PlanCommentStore { return s.planComments }

// The PR showed a plan of its earlier head, and a push that changed no schema
// file left the apply's head with no plan of its own. The apply compares with
// the plan behind the plan comment the PR still shows for its environment,
// whatever casing the comment's environments are configured with. A comment
// that does not cover the environment leaves the plan the PR showed
// unaccounted for.
func TestPlanThisPRShowedBeforeFindsCommentWhateverItsCasing(t *testing.T) {
	postedAt := time.Date(2026, 11, 30, 1, 40, 59, 0, time.UTC)
	shownAt := postedAt.Add(time.Second)
	earlier := &storage.Plan{
		ID: 10, PlanIdentifier: "plan_pr", HeadSHA: "abc123",
		Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
		PostingAt: &postedAt, ShownAt: &shownAt,
	}
	current := &storage.Plan{
		ID: 20, PlanIdentifier: "plan_apply", HeadSHA: "def789", Repository: "octocat/hello-world", PullRequest: 1,
		Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
	}

	for _, tt := range []struct {
		scope string
		found bool
	}{
		{scope: "staging", found: true},
		{scope: "Staging", found: true},
		{scope: "Production,Staging", found: true},
		{scope: "Production", found: false},
	} {
		t.Run(tt.scope, func(t *testing.T) {
			comments := []*storage.PlanComment{{ID: 1, HeadSHA: "abc123", EnvironmentScope: tt.scope}}
			h := &Handler{
				service: api.New(&planAndCommentStorage{
					plans:        &planStore{plans: []*storage.Plan{earlier, current}},
					planComments: &slotPlanCommentStore{comments: comments},
				}, &api.ServerConfig{}, nil, testLogger()),
				logger: testLogger(),
			}

			shown, err := h.planThisPRShowedBefore(t.Context(), current)

			if !tt.found {
				require.ErrorIs(t, err, errShownPlanCommentUntracked)
				assert.Nil(t, shown)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, shown, "the plan behind the visible comment is the one compared")
			assert.Equal(t, "plan_pr", shown.PlanIdentifier)
		})
	}
}

// Several unretired plan comments can cover the apply's environment, such as
// one posted before a config re-cased the environment and one after. The
// apply compares with the newest of them, and never with a comment whose
// environment only starts with the apply's.
func TestVisiblePlanCommentCoveringPicksTheNewestCoveringComment(t *testing.T) {
	current := &storage.Plan{
		Repository: "octocat/hello-world", PullRequest: 1, Database: "orders",
		DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
	}
	for _, tt := range []struct {
		name     string
		comments []*storage.PlanComment
		wantID   int64
	}{
		{"the newest of two covering comments", []*storage.PlanComment{
			{ID: 1, HeadSHA: "aaa", EnvironmentScope: "staging"},
			{ID: 2, HeadSHA: "bbb", EnvironmentScope: "Production,Staging"},
		}, 2},
		{"a newer comment for a longer-named environment is skipped", []*storage.PlanComment{
			{ID: 1, HeadSHA: "aaa", EnvironmentScope: "Staging"},
			{ID: 2, HeadSHA: "bbb", EnvironmentScope: "Staging-EU"},
		}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := &Handler{
				service: api.New(&planCommentStorage{
					planComments: &slotPlanCommentStore{comments: tt.comments},
				}, &api.ServerConfig{}, nil, testLogger()),
				logger: testLogger(),
			}

			got, err := h.visiblePlanCommentCovering(t.Context(), current)

			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, tt.wantID, got.ID)
		})
	}
}

// A plan whose tables read the same still differs from the PR's when a shard
// runs other statements of its own, or when a statement now acts on an object
// the PR's plan did not record, such as a column dropped and added again
// under the same name. Either pauses the apply, and the pause names the shard
// or the table.
func TestPlanChangedSincePRPlanCauseNamesShardsAndObjects(t *testing.T) {
	users := storage.TableChange{Namespace: "orders", Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` DROP COLUMN `email`"}

	t.Run("a shard's own statements", func(t *testing.T) {
		shown, current := shownPlan(users), shownPlan(users)
		shown.Shards = []storage.ShardPlan{{Namespace: "orders", Shard: "-80", Changes: []storage.TableChange{users}}}
		addIndex := users
		addIndex.DDL = "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)"
		current.Shards = []storage.ShardPlan{{Namespace: "orders", Shard: "-80", Changes: []storage.TableChange{addIndex}}}

		require.True(t, prPlanChanged(shown, current))
		assert.Equal(t, []string{"Shard `orders/-80`: its statements changed"}, planChangedSincePRPlanCause(shown, current).Entries)
	})

	t.Run("the object a statement acts on", func(t *testing.T) {
		before, after := users, users
		before.Metadata = map[string]string{"column_attnum": "4"}
		after.Metadata = map[string]string{"column_attnum": "7"}
		shown, current := shownPlan(before), shownPlan(after)

		require.True(t, prPlanChanged(shown, current))
		assert.Equal(t, []string{"`users`: a statement now acts on an object that changed after the plan was posted"},
			planChangedSincePRPlanCause(shown, current).Entries)
	})

	t.Run("the same plan", func(t *testing.T) {
		assert.False(t, prPlanChanged(shownPlan(users), shownPlan(users)))
	})
}

// shownPlan is a plan of the orders namespace, made at a fixed time, that runs
// changes.
func shownPlan(changes ...storage.TableChange) *storage.Plan {
	return &storage.Plan{
		CreatedAt: time.Date(2026, 11, 30, 9, 41, 12, 0, time.FixedZone("PHT", 8*60*60)),
		Namespaces: map[string]*storage.NamespacePlanData{
			"orders": {Tables: changes},
		},
	}
}

// A disclosure keeps its first entries and counts the rest, so a plan that
// differs in dozens of tables does not bury the comment.
func TestCapPlanDriftEntries(t *testing.T) {
	entries := make([]string, planDriftEntryCap+2)
	for i := range entries {
		entries[i] = fmt.Sprintf("`t%02d` (alter) is new", i)
	}

	capped := capPlanDriftEntries(entries)

	assert.Len(t, capped, planDriftEntryCap+1)
	assert.Equal(t, entries[:planDriftEntryCap], capped[:planDriftEntryCap])
	assert.Equal(t, "and 2 more changes", capped[planDriftEntryCap])
	assert.Equal(t, entries[:3], capPlanDriftEntries(entries[:3]), "a short list is kept whole")
}

// An unsafe change counts as shown only when the plan the PR showed ran the
// same statement on the same table and shard and called it unsafe for the
// same findings. Anything else is an unsafe change the apply's --allow-unsafe
// was never given for.
func TestUnsafeChangesNotShown(t *testing.T) {
	dropTable := storage.TableChange{Table: "legacy_audit", Operation: "drop", DDL: "DROP TABLE `legacy_audit`"}
	dropColumns := storage.TableChange{
		Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` DROP COLUMN `created_by`, DROP COLUMN `published_by`",
		IsUnsafe: true, UnsafeReason: "DROP COLUMN created_by; DROP COLUMN published_by",
	}
	addIndex := storage.TableChange{Table: "orders", Operation: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user` (`user_id`)"}
	plan := func(tables ...storage.TableChange) *storage.Plan {
		return &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"app": {Tables: tables}}}
	}
	sharded := func(shard string, tables ...storage.TableChange) *storage.Plan {
		return &storage.Plan{Shards: []storage.ShardPlan{{Namespace: "app", Shard: shard, Changes: tables}}}
	}
	vschema := func(reason string) *storage.Plan {
		return &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"app": {
			Artifacts: map[string]string{storage.VSchemaArtifactName: "{}"},
			Metadata: map[string]string{
				storage.PlanMetadataVSchemaChanged:   "true",
				storage.PlanMetadataVSchemaDeletions: fmt.Sprintf(`[{"kind":"vindex","name":"hash","reason":%q}]`, reason),
			},
		}}}
	}

	assert.Empty(t, unsafeChangesNotShown(plan(dropTable), plan(dropTable, addIndex)), "a safe change the PR did not show asks for no consent")
	reordered := dropColumns
	reordered.UnsafeReason = "DROP COLUMN published_by; DROP COLUMN created_by"
	assert.Empty(t, unsafeChangesNotShown(plan(dropColumns), plan(reordered)), "the order a reason lists its findings in means nothing")

	notShown := unsafeChangesNotShown(plan(dropTable), plan(dropTable, dropColumns))
	require.Len(t, notShown, 1)
	assert.Equal(t, "users", notShown[0].Table)
	assert.Equal(t, dropColumns.DDL, notShown[0].DDL)
	assert.Equal(t, dropColumns.UnsafeReason, notShown[0].Reason)
	assert.Empty(t, notShown[0].Shards)

	dropped := unsafeChangesNotShown(plan(), plan(dropTable))
	require.Len(t, dropped, 1)
	assert.Equal(t, "DROP TABLE removes all data", dropped[0].Reason, "a drop the engine gave no reason for reads as the plan comment reads it")

	oneColumn := dropColumns
	oneColumn.DDL = "ALTER TABLE `users` DROP COLUMN `created_by`"
	oneColumn.UnsafeReason = "DROP COLUMN created_by"
	assert.Len(t, unsafeChangesNotShown(plan(oneColumn), plan(dropColumns)), 1, "a statement that now drops more than the PR showed is new")
	sameStatementMoreFindings := oneColumn
	sameStatementMoreFindings.UnsafeReason = "DROP COLUMN created_by; DROP COLUMN created_by"
	assert.Len(t, unsafeChangesNotShown(plan(oneColumn), plan(sameStatementMoreFindings)), 1, "the same statement unsafe for another finding is new")

	onOtherShard := unsafeChangesNotShown(sharded("-80", dropColumns), sharded("80-", dropColumns))
	require.Len(t, onOtherShard, 1, "the same statement on a shard the PR did not show it on is new")
	assert.Equal(t, []string{"80-"}, onOtherShard[0].Shards)
	assert.Empty(t, unsafeChangesNotShown(sharded("-80", dropColumns), sharded("-80", dropColumns)))

	assert.Empty(t, unsafeChangesNotShown(vschema("removes vindex hash"), vschema("removes vindex hash")))
	vschemaNotShown := unsafeChangesNotShown(plan(), vschema("removes vindex hash"))
	require.Len(t, vschemaNotShown, 1)
	assert.Equal(t, "app", vschemaNotShown[0].VSchemaNamespace)
	assert.Equal(t, "removes vindex hash", vschemaNotShown[0].Reason)
}

// The rows below pin each part of what makes an unsafe change count as shown,
// so dropping any one from the comparison carries an opt-in over a change the
// operator never consented to.
func TestUnsafeChangesNotShownMatchesEveryPartOfTheChange(t *testing.T) {
	dropColumn := storage.TableChange{
		Table: "users", Operation: "alter", DDL: "ALTER TABLE `users` DROP COLUMN `legacy`",
		IsUnsafe: true, UnsafeReason: "DROP COLUMN legacy",
		Metadata: map[string]string{"column_id": "7"},
	}
	plan := func(tables ...storage.TableChange) *storage.Plan {
		return &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{"app": {Tables: tables}}}
	}
	shardsOf := func(namespace string, tc storage.TableChange, shards ...string) []storage.ShardPlan {
		var plans []storage.ShardPlan
		for _, shard := range shards {
			plans = append(plans, storage.ShardPlan{Namespace: namespace, Shard: shard, Changes: []storage.TableChange{tc}})
		}
		return plans
	}
	vschema := func(namespace string, reasons ...string) *storage.Plan {
		var deletions []string
		for i, reason := range reasons {
			deletions = append(deletions, fmt.Sprintf(`{"kind":"vindex","name":"v%d","reason":%q}`, i, reason))
		}
		return &storage.Plan{Namespaces: map[string]*storage.NamespacePlanData{namespace: {
			Artifacts: map[string]string{storage.VSchemaArtifactName: "{}"},
			Metadata: map[string]string{
				storage.PlanMetadataVSchemaChanged:   "true",
				storage.PlanMetadataVSchemaDeletions: "[" + strings.Join(deletions, ",") + "]",
			},
		}}}
	}

	t.Run("object metadata", func(t *testing.T) {
		replaced := dropColumn
		replaced.Metadata = map[string]string{"column_id": "9"}
		assert.Len(t, unsafeChangesNotShown(plan(dropColumn), plan(replaced)), 1,
			"the same statement dropping another object than the one shown is new")
		assert.Empty(t, unsafeChangesNotShown(plan(dropColumn), plan(dropColumn)))
	})

	t.Run("statement text", func(t *testing.T) {
		rewritten := dropColumn
		rewritten.DDL = "ALTER TABLE `users` DROP COLUMN `legacy`, ADD COLUMN `note` text"
		assert.Len(t, unsafeChangesNotShown(plan(dropColumn), plan(rewritten)), 1,
			"another statement with the same findings is new")
	})

	t.Run("sharded namespace counts a statement once", func(t *testing.T) {
		// A sharded plan stores a namespace-level representative of the
		// statement beside the per-shard changes it stands for.
		sharded := plan(dropColumn)
		sharded.Shards = shardsOf("app", dropColumn, "-80", "80-")
		notShown := unsafeChangesNotShown(plan(), sharded)
		require.Len(t, notShown, 1, "a single new column drop is one unsafe change")
		assert.Equal(t, []string{"-80", "80-"}, notShown[0].Shards)
		assert.Empty(t, unsafeChangesNotShown(sharded, sharded))
	})

	t.Run("shard namespace", func(t *testing.T) {
		unnamed := dropColumn
		unnamed.Namespace = ""
		shown := &storage.Plan{Shards: shardsOf("app", unnamed, "-80")}
		current := &storage.Plan{Shards: shardsOf("other", unnamed, "-80")}
		assert.Len(t, unsafeChangesNotShown(shown, current), 1,
			"a shard change without its own namespace is keyed by its shard's namespace")
	})

	t.Run("VSchema finding repeats", func(t *testing.T) {
		notShown := unsafeChangesNotShown(vschema("app", "removes a vindex"), vschema("app", "removes a vindex", "removes a vindex"))
		assert.Len(t, notShown, 1, "a finding raised once more than shown is new")
	})

	t.Run("VSchema namespace", func(t *testing.T) {
		notShown := unsafeChangesNotShown(vschema("app", "removes a vindex"), vschema("other", "removes a vindex"))
		require.Len(t, notShown, 1, "the same finding in another namespace is new")
		assert.Equal(t, "other", notShown[0].VSchemaNamespace)
	})
}

// An automatic apply narrowed to shard -80 is compared with the PR's plan by
// the work it runs on -80 alone. A change that appeared on shard 80-, which
// the apply leaves for later, neither pauses it nor asks again for
// --allow-unsafe, while a change on -80 still does.
func TestNarrowedApplyIsComparedByItsNamedShards(t *testing.T) {
	addIndex := storage.TableChange{Table: "orders", Namespace: "shop", Operation: "alter", DDL: "ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)"}
	dropLegacy := storage.TableChange{Table: "legacy", Namespace: "shop", Operation: "drop", DDL: "DROP TABLE `legacy`", IsUnsafe: true, UnsafeReason: "DROP TABLE legacy"}
	plan := func(narrowedTo []string, low, high []storage.TableChange) *storage.Plan {
		return &storage.Plan{
			NarrowedToShards: narrowedTo,
			Namespaces:       map[string]*storage.NamespacePlanData{"shop": {Tables: high, Finalize: true}},
			Shards: []storage.ShardPlan{
				{Namespace: "shop", Shard: "-80", Changes: low},
				{Namespace: "shop", Shard: "80-", Changes: high},
			},
		}
	}
	shown := plan(nil, []storage.TableChange{addIndex}, []storage.TableChange{addIndex})

	laterShardChanged := plan([]string{"-80"}, []storage.TableChange{addIndex}, []storage.TableChange{addIndex, dropLegacy})
	assert.False(t, prPlanChanged(shown, laterShardChanged), "a change on a shard the apply leaves for later does not pause it")
	assert.Empty(t, unsafeChangesNotShown(shown, laterShardChanged), "an unsafe change on a shard the apply leaves for later asks for no consent")

	namedShardChanged := plan([]string{"-80"}, []storage.TableChange{addIndex, dropLegacy}, []storage.TableChange{addIndex})
	assert.True(t, prPlanChanged(shown, namedShardChanged), "a change on the named shard pauses the apply")
	notShown := unsafeChangesNotShown(shown, namedShardChanged)
	require.Len(t, notShown, 1)
	assert.Equal(t, "legacy", notShown[0].Table)

	assert.True(t, prPlanChanged(shown, plan(nil, []storage.TableChange{addIndex}, []storage.TableChange{addIndex, dropLegacy})),
		"an apply of every shard is still compared on every shard")
}

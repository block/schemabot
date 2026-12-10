package webhook

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// An earlier plan shows the same change as the one an automatic apply just
// made only when its comment began posting and it was made for the same head of the
// PR, against the same database, environment and rollout member, and narrowed
// the same way. A plan whose comment never posted is one nobody saw, and a
// rollout member's plan is not one the PR's comment shows on its own, so
// neither counts.
func TestShowsTheSameChangeAs(t *testing.T) {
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

	assert.True(t, showsTheSameChangeAs(earlier(nil), current))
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
		assert.False(t, showsTheSameChangeAs(earlier(edit), current), name)
	}

	noHead := *current
	noHead.HeadSHA = ""
	assert.False(t, showsTheSameChangeAs(earlier(func(p *storage.Plan) { p.HeadSHA = "" }), &noHead),
		"two plans with no head are not known to show the same change")

	unrecorded := earlier(func(p *storage.Plan) { p.ShownAt = nil })
	assert.True(t, showsTheSameChangeAs(unrecorded, current),
		"a plan whose comment began posting counts even when its post was never recorded")
	assert.True(t, publicationUnrecorded(unrecorded))
	assert.False(t, publicationUnrecorded(earlier(nil)))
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

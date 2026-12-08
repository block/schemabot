package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// The plan a merge gate re-plan is compared with is the one behind the PR's
// latest comment for the same database, environment and rollout member. A
// push that leaves the schema inputs unchanged keeps the earlier head's
// comment as the PR's plan, so a plan of another head counts. A plan whose
// comment never posted, a rollout member's plan, a narrowed plan, and a plan
// of another target do not.
func TestLastShownPlanOfTarget(t *testing.T) {
	current := &storage.Plan{
		ID: 30, PlanIdentifier: "plan_merge_gate", HeadSHA: "abc123",
		Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
		Deployment: "default", Target: "orders-primary",
	}
	at := time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	posted := func(id int64, identifier string, postingAt time.Time, edit func(*storage.Plan)) *storage.Plan {
		plan := *current
		plan.ID, plan.PlanIdentifier = id, identifier
		shownAt := postingAt.Add(time.Second)
		plan.PostingAt, plan.ShownAt = &postingAt, &shownAt
		if edit != nil {
			edit(&plan)
		}
		return &plan
	}

	earlierHead := posted(10, "plan_earlier_head", at, func(p *storage.Plan) { p.HeadSHA = "def456" })
	shown := lastShownPlanOfTarget([]*storage.Plan{earlierHead}, current)
	require.NotNil(t, shown)
	assert.Equal(t, "plan_earlier_head", shown.PlanIdentifier, "the comment of an earlier head is the plan the PR shows")

	later := at.Add(time.Minute)
	for name, edit := range map[string]func(*storage.Plan){
		"never posted":           func(p *storage.Plan) { p.PostingAt, p.ShownAt = nil, nil },
		"made after the re-plan": func(p *storage.Plan) { p.ID = 40 },
		"a rollout member's":     func(p *storage.Plan) { p.PrimaryPlanIdentifier = "plan_primary" },
		"another database":       func(p *storage.Plan) { p.Database = "payments" },
		"another database type":  func(p *storage.Plan) { p.DatabaseType = storage.DatabaseTypeVitess },
		"another environment":    func(p *storage.Plan) { p.Environment = "production" },
		"another deployment":     func(p *storage.Plan) { p.Deployment = "eu" },
		"another target":         func(p *storage.Plan) { p.Target = "orders-replica" },
		"narrowed to one member": func(p *storage.Plan) { p.NarrowedTo = "default/orders-primary" },
	} {
		other := posted(20, "plan_other", later, edit)
		shown := lastShownPlanOfTarget([]*storage.Plan{earlierHead, other}, current)
		require.NotNil(t, shown, name)
		assert.Equal(t, "plan_earlier_head", shown.PlanIdentifier, "%s: not the plan the PR shows for the re-plan's target", name)
	}

	newer := posted(20, "plan_newer", later, nil)
	shown = lastShownPlanOfTarget([]*storage.Plan{newer, earlierHead}, current)
	require.NotNil(t, shown)
	assert.Equal(t, "plan_newer", shown.PlanIdentifier, "the plan whose comment posted last is the one the PR shows")

	assert.Nil(t, lastShownPlanOfTarget([]*storage.Plan{current}, current), "the re-plan itself is not the plan the PR shows")
}

package webhook

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// The plan a merge gate re-plan is compared with is the one behind the PR's
// latest comment for the same database and environment. A push that leaves
// the schema inputs unchanged keeps the earlier head's comment as the PR's
// plan, so a plan of another head counts, and a plan narrowed to one target
// counts because its comment replaces the environment's comment too. A plan
// whose comment never posted, a rollout member's plan, and a plan of another
// target do not.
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

	narrowed := posted(20, "plan_narrowed", later, func(p *storage.Plan) {
		p.Deployment, p.Target, p.NarrowedTo = "eu", "orders-eu", "eu/orders-eu"
	})
	shown = lastShownPlanOfTarget([]*storage.Plan{earlierHead, narrowed}, current)
	require.NotNil(t, shown)
	assert.Equal(t, "plan_narrowed", shown.PlanIdentifier, "a plan narrowed to another target took the environment's comment last")

	assert.Nil(t, lastShownPlanOfTarget([]*storage.Plan{current}, current), "the re-plan itself is not the plan the PR shows")
}

// replanComparisonPlans serves stored plans for replanChangedShownPlan: Get by
// identifier, GetByPR for every plan, and List for a review round's members.
// Each read can be made to fail.
type replanComparisonPlans struct {
	storage.PlanStore
	plans                []*storage.Plan
	getErr, byPRErr      error
	listErrFor           string // the primary plan whose member listing fails
	listErr              error
	getReturnsNoPlan     bool
	memberListingsServed []string

	// What publishPlans records: the identifiers of each unconditional record
	// of posting, each conditional claim and the plan it was made for, each
	// shown record, and each cleared record. A claim returns newerPosting, the
	// plan that refuses it, or claimErr.
	marked, claimed, shown, cleared [][]string
	claimedFor                      *storage.Plan
	newerPosting                    string
	claimErr                        error
}

func (s *replanComparisonPlans) MarkPosting(_ context.Context, ids []string) error {
	s.marked = append(s.marked, ids)
	return nil
}

func (s *replanComparisonPlans) MarkPostingUnlessNewerPosting(_ context.Context, ids []string, plan *storage.Plan) (string, error) {
	s.claimed = append(s.claimed, ids)
	s.claimedFor = plan
	return s.newerPosting, s.claimErr
}

func (s *replanComparisonPlans) MarkShown(_ context.Context, ids []string) error {
	s.shown = append(s.shown, ids)
	return nil
}

func (s *replanComparisonPlans) ClearPosting(_ context.Context, ids []string) error {
	s.cleared = append(s.cleared, ids)
	return nil
}

func (s *replanComparisonPlans) Get(_ context.Context, id string) (*storage.Plan, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	if s.getReturnsNoPlan {
		return nil, nil
	}
	for _, plan := range s.plans {
		if plan.PlanIdentifier == id {
			return plan, nil
		}
	}
	return nil, nil
}

func (s *replanComparisonPlans) GetByPR(context.Context, string, int) ([]*storage.Plan, error) {
	return s.plans, s.byPRErr
}

func (s *replanComparisonPlans) List(_ context.Context, opts storage.ListPlansOptions) ([]*storage.Plan, error) {
	s.memberListingsServed = append(s.memberListingsServed, opts.PrimaryPlanIdentifier)
	if opts.PrimaryPlanIdentifier == s.listErrFor {
		return nil, s.listErr
	}
	var members []*storage.Plan
	for _, plan := range s.plans {
		if plan.PrimaryPlanIdentifier == opts.PrimaryPlanIdentifier {
			members = append(members, plan)
		}
	}
	return members, nil
}

type replanComparisonStorage struct {
	emptyStorage
	plans *replanComparisonPlans
}

func (s *replanComparisonStorage) Plans() storage.PlanStore { return s.plans }

func replanComparisonHandler(plans *replanComparisonPlans) *Handler {
	return &Handler{
		service: api.New(&replanComparisonStorage{plans: plans}, actorAuthTestConfig(false), nil, testLogger()),
		logger:  testLogger(),
	}
}

// replanTestPlan is a primary plan of orders in staging for PR 1 carrying ddl
// on `users`.
func replanTestPlan(id int64, identifier string, ddl ...string) *storage.Plan {
	plan := storedPlan(id, identifier, ddl...)
	plan.Repository, plan.PullRequest = "octocat/hello-world", 1
	plan.Database, plan.Environment, plan.HeadSHA = "orders", "staging", "abc123"
	plan.CreatedAt = time.Date(2026, 12, 8, 9, 0, 0, 0, time.UTC)
	return plan
}

// shownAt marks plan as shown on the PR at the given minute past nine.
func shownAt(plan *storage.Plan, minute int) *storage.Plan {
	at := time.Date(2026, 12, 8, 9, minute, 0, 0, time.UTC)
	plan.PostingAt, plan.ShownAt = &at, &at
	return plan
}

// memberOf makes plan a rollout member's plan of primary's round.
func memberOf(plan, primary *storage.Plan, deployment string) *storage.Plan {
	plan.PrimaryPlanIdentifier = primary.PlanIdentifier
	plan.Deployment, plan.Target = deployment, "orders-"+deployment
	return plan
}

// A merge gate re-plan posts as the PR's plan comment when it would apply
// something different from the plan behind the PR's comment for the
// environment, on any target, and when it cannot tell: every comparison read
// that fails posts, since an extra comment is the safe failure. A re-plan that
// cannot itself be read posts nothing, since its comment could not be checked
// against a newer plan. It posts nothing when every target's plan is the one
// the PR shows, or when the PR shows no plan and nothing has work.
func TestReplanChangedShownPlan(t *testing.T) {
	const (
		dropColumn = "ALTER TABLE `customers` DROP COLUMN `created_by`"
		dropTable  = "DROP TABLE `legacy_sessions`"
	)
	storageDown := errors.New("storage unavailable")

	for _, tc := range []struct {
		name       string
		plans      func() *replanComparisonPlans
		wantPost   bool
		wantCause  string // heading prefix; empty means no cause
		wantEntry  string
		noCurrentS bool
	}{
		{
			name:       "the re-plan cannot be read",
			plans:      func() *replanComparisonPlans { return &replanComparisonPlans{getErr: storageDown} },
			noCurrentS: true,
		},
		{
			name:       "the re-plan is not stored",
			plans:      func() *replanComparisonPlans { return &replanComparisonPlans{getReturnsNoPlan: true} },
			noCurrentS: true,
		},
		{
			name: "the PR's plans cannot be read",
			plans: func() *replanComparisonPlans {
				return &replanComparisonPlans{plans: []*storage.Plan{replanTestPlan(30, "plan_replan", dropTable)}, byPRErr: storageDown}
			},
			wantPost: true,
		},
		{
			name: "the re-plan's other targets' plans cannot be read",
			plans: func() *replanComparisonPlans {
				return &replanComparisonPlans{plans: []*storage.Plan{replanTestPlan(30, "plan_replan", dropTable)}, listErrFor: "plan_replan", listErr: storageDown}
			},
			wantPost: true,
		},
		{
			name: "the shown plan's other targets' plans cannot be read",
			plans: func() *replanComparisonPlans {
				return &replanComparisonPlans{plans: []*storage.Plan{
					shownAt(replanTestPlan(10, "plan_shown", dropTable), 0),
					replanTestPlan(30, "plan_replan", dropTable),
				}, listErrFor: "plan_shown", listErr: storageDown}
			},
			wantPost: true,
		},
		{
			name: "no plan shown and nothing to apply",
			plans: func() *replanComparisonPlans {
				return &replanComparisonPlans{plans: []*storage.Plan{replanTestPlan(30, "plan_replan")}}
			},
		},
		{
			name: "no plan shown and the re-plan has work",
			plans: func() *replanComparisonPlans {
				return &replanComparisonPlans{plans: []*storage.Plan{replanTestPlan(30, "plan_replan", dropTable)}}
			},
			wantPost: true,
		},
		{
			name: "no plan shown and only another target has work",
			plans: func() *replanComparisonPlans {
				replan := replanTestPlan(30, "plan_replan")
				return &replanComparisonPlans{plans: []*storage.Plan{replan, memberOf(replanTestPlan(31, "plan_replan_eu", dropColumn), replan, "eu")}}
			},
			wantPost: true,
		},
		{
			name: "the shown plan's comment was never recorded as posted",
			plans: func() *replanComparisonPlans {
				shown := shownAt(replanTestPlan(10, "plan_shown", dropTable), 0)
				shown.ShownAt = nil
				return &replanComparisonPlans{plans: []*storage.Plan{shown, replanTestPlan(30, "plan_replan", dropTable)}}
			},
			wantPost: true,
		},
		{
			name: "the shown plan is narrowed to one target",
			plans: func() *replanComparisonPlans {
				narrowed := shownAt(replanTestPlan(10, "plan_narrowed", dropTable), 0)
				narrowed.NarrowedTo = "eu/orders-eu"
				return &replanComparisonPlans{plans: []*storage.Plan{narrowed, replanTestPlan(30, "plan_replan", dropTable)}}
			},
			wantPost:  true,
			wantCause: "This PR's plan at 2026-12-08 09:00 UTC covered only target `eu/orders-eu`; this plan covers every target",
		},
		{
			name: "the shown plan is narrowed to some shards",
			plans: func() *replanComparisonPlans {
				narrowed := shownAt(replanTestPlan(10, "plan_narrowed", dropTable), 0)
				narrowed.NarrowedToShards = []string{"-80"}
				return &replanComparisonPlans{plans: []*storage.Plan{narrowed, replanTestPlan(30, "plan_replan", dropTable)}}
			},
			wantPost:  true,
			wantCause: "This PR's plan at 2026-12-08 09:00 UTC covered only shard `-80`; this plan covers every shard",
		},
		{
			name: "every target's plan is the one shown",
			plans: func() *replanComparisonPlans {
				shown := shownAt(replanTestPlan(10, "plan_shown", dropTable), 0)
				replan := replanTestPlan(30, "plan_replan", dropTable)
				return &replanComparisonPlans{plans: []*storage.Plan{
					shown, memberOf(replanTestPlan(11, "plan_shown_eu", dropColumn), shown, "eu"),
					replan, memberOf(replanTestPlan(31, "plan_replan_eu", dropColumn), replan, "eu"),
				}}
			},
		},
		{
			name: "the primary plan gained a statement",
			plans: func() *replanComparisonPlans {
				return &replanComparisonPlans{plans: []*storage.Plan{
					shownAt(replanTestPlan(10, "plan_shown", dropTable), 0),
					replanTestPlan(30, "plan_replan", dropTable, dropColumn),
				}}
			},
			wantPost:  true,
			wantCause: "The database changed since this PR's plan at 2026-12-08 09:00 UTC, so this plan differs from it",
			wantEntry: "`customers` (alter) now runs a different statement",
		},
		{
			name: "the shown plan was made for an earlier commit",
			plans: func() *replanComparisonPlans {
				shown := shownAt(replanTestPlan(10, "plan_shown", dropTable), 0)
				shown.HeadSHA = "def456"
				return &replanComparisonPlans{plans: []*storage.Plan{shown, replanTestPlan(30, "plan_replan", dropTable, dropColumn)}}
			},
			wantPost:  true,
			wantCause: "This plan differs from this PR's plan at 2026-12-08 09:00 UTC, made for an earlier commit",
		},
		{
			name: "only another target's plan gained a statement",
			plans: func() *replanComparisonPlans {
				shown := shownAt(replanTestPlan(10, "plan_shown", dropTable), 0)
				replan := replanTestPlan(30, "plan_replan", dropTable)
				return &replanComparisonPlans{plans: []*storage.Plan{
					shown, memberOf(replanTestPlan(11, "plan_shown_eu"), shown, "eu"),
					replan, memberOf(replanTestPlan(31, "plan_replan_eu", dropColumn), replan, "eu"),
				}}
			},
			wantPost:  true,
			wantCause: "The database changed since",
			wantEntry: "Target `eu`: `customers` (alter) is new",
		},
		{
			name: "a target with work joined the rollout",
			plans: func() *replanComparisonPlans {
				replan := replanTestPlan(30, "plan_replan", dropTable)
				return &replanComparisonPlans{plans: []*storage.Plan{
					shownAt(replanTestPlan(10, "plan_shown", dropTable), 0),
					replan, memberOf(replanTestPlan(31, "plan_replan_eu", dropColumn), replan, "eu"),
				}}
			},
			wantPost:  true,
			wantEntry: "Target `eu`: `customers` (alter) is new",
		},
		{
			name: "a target with nothing to apply joined the rollout",
			plans: func() *replanComparisonPlans {
				replan := replanTestPlan(30, "plan_replan", dropTable)
				return &replanComparisonPlans{plans: []*storage.Plan{
					shownAt(replanTestPlan(10, "plan_shown", dropTable), 0),
					replan, memberOf(replanTestPlan(31, "plan_replan_eu"), replan, "eu"),
				}}
			},
		},
		{
			name: "a target with work left the rollout",
			plans: func() *replanComparisonPlans {
				shown := shownAt(replanTestPlan(10, "plan_shown", dropTable), 0)
				return &replanComparisonPlans{plans: []*storage.Plan{
					shown, memberOf(replanTestPlan(11, "plan_shown_eu", dropColumn), shown, "eu"),
					replanTestPlan(30, "plan_replan", dropTable),
				}}
			},
			wantPost:  true,
			wantEntry: "Target `eu`: `customers` (alter) is no longer planned",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plans := tc.plans()
			got := replanComparisonHandler(plans).replanChangedShownPlan(t.Context(), "octocat/hello-world", 1, "plan_replan", "staging", nil)
			assert.Equal(t, tc.wantPost, got.post, "whether the re-plan posts")
			if tc.noCurrentS {
				assert.Nil(t, got.current, "no stored re-plan to fence the post with")
			} else {
				require.NotNil(t, got.current, "the stored re-plan fences the post")
				assert.Equal(t, "plan_replan", got.current.PlanIdentifier)
			}
			if tc.wantCause == "" && tc.wantEntry == "" {
				assert.Nil(t, got.cause, "no difference to name")
				return
			}
			require.NotNil(t, got.cause)
			assert.Contains(t, got.cause.Heading, tc.wantCause)
			if tc.wantEntry != "" {
				assert.Contains(t, got.cause.Entries, tc.wantEntry)
			}
		})
	}
}

// A plan comment fenced by its stored plan is recorded as posting by one
// conditional claim, never by the unconditional record other comments use, and
// posts only when the claim is made. A claim refused for a newer plan that
// began posting, and one that failed, both leave the comment unposted, the
// failure closed, and nothing recorded as shown or cleared.
func TestPublishPlansClaimsAFencedCommentConditionally(t *testing.T) {
	plan := replanTestPlan(30, "plan_replan", "DROP TABLE `legacy_sessions`")

	for _, tc := range []struct {
		name       string
		fence      *storage.Plan
		newer      string
		claimErr   error
		wantPosted bool
		wantErr    error
	}{
		{name: "claimed", fence: plan, wantPosted: true},
		{name: "a newer plan began posting", fence: plan, newer: "plan_newer", wantErr: errNewerPlanPosting},
		{name: "the claim failed", fence: plan, claimErr: errors.New("storage unavailable")},
		{name: "an unfenced comment records posting unconditionally", wantPosted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plans := &replanComparisonPlans{newerPosting: tc.newer, claimErr: tc.claimErr}
			h := replanComparisonHandler(plans)
			var posted bool
			_, err := h.publishPlans(t.Context(), []string{"plan_replan"}, tc.fence, func() (int64, error) {
				posted = true
				return 1, nil
			})

			assert.Equal(t, tc.wantPosted, posted, "whether the comment posts")
			switch {
			case tc.wantErr != nil:
				assert.ErrorIs(t, err, tc.wantErr)
			case tc.claimErr != nil:
				require.ErrorIs(t, err, tc.claimErr)
				assert.NotErrorIs(t, err, errNewerPlanPosting, "a failed claim is an error, not a newer plan")
			default:
				require.NoError(t, err)
			}
			if tc.fence == nil {
				assert.Equal(t, [][]string{{"plan_replan"}}, plans.marked, "an unfenced comment records posting unconditionally")
				assert.Empty(t, plans.claimed)
			} else {
				assert.Empty(t, plans.marked, "a fenced comment is never recorded unconditionally")
				assert.Equal(t, [][]string{{"plan_replan"}}, plans.claimed)
				assert.Equal(t, "plan_replan", plans.claimedFor.PlanIdentifier, "the claim is made for the plan the comment renders")
			}
			if tc.wantPosted {
				assert.Equal(t, [][]string{{"plan_replan"}}, plans.shown)
			} else {
				assert.Empty(t, plans.shown, "a comment that did not post is not recorded as shown")
				assert.Empty(t, plans.cleared, "a comment that never claimed has no posting record to clear")
			}
		})
	}
}

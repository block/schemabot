package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// twoDeploymentService builds a testapp/production database that fans out to two
// deployments (eu primary, us), each backed by its own registered mock tern
// client, so PlanDeploymentDiffs can be exercised without live databases.
func twoDeploymentService(t *testing.T, eu, us *mockTernClient) *Service {
	t.Helper()
	cfg := &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"testapp": {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{
					"production": {
						Deployments: map[string]DeploymentTarget{
							"eu": {Target: "testapp"},
							"us": {Target: "testapp"},
						},
						DeploymentOrder: []string{"eu", "us"},
					},
				},
			},
		},
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	return New(&mockStorage{}, cfg, map[string]tern.Client{
		"eu/production": eu,
		"us/production": us,
	}, logger)
}

// productionMember names one rollout member of the testapp/production set. Both
// deployments address the same target, so the deployment half is what
// distinguishes them here.
func productionMember(deployment string) routing.ExecutionTarget {
	return routing.ExecutionTarget{Deployment: deployment, Target: "testapp"}
}

// productionTargets resolves the testapp/production deployment set the producer
// tests exercise, so each PlanDeploymentDiffs call is given the same resolved
// targets the rollup would pass in.
func productionTargets(t *testing.T, svc *Service) []routing.ExecutionTarget {
	t.Helper()
	targets, err := svc.config.ResolveDatabaseTargets("testapp", "production")
	require.NoError(t, err)
	return targets
}

func planDiffReq(t *testing.T) PlanRequest {
	t.Helper()
	return PlanRequest{
		Database:    "testapp",
		Environment: "production",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{
			"testapp": {Files: map[string]string{"users.sql": "CREATE TABLE `users` (id bigint primary key)"}},
		},
	}
}

func alterUsersDiff(ddl string) *ternv1.PlanDiffResponse {
	return &ternv1.PlanDiffResponse{
		Engine: ternv1.Engine_ENGINE_SPIRIT,
		Changes: []*ternv1.SchemaChange{{
			Namespace: "testapp",
			TableChanges: []*ternv1.TableChange{{
				TableName:  "users",
				ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl:        ddl,
				Namespace:  "testapp",
			}},
		}},
	}
}

// Every rollout member's diff is asked for the drops the primary planned.
// A member asked without the list would not plan them, and the rollup would
// read the gap as drift.
func TestPlanDeploymentDiffs_CarriesDropTablesToEveryMember(t *testing.T) {
	eu := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	us := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	svc := twoDeploymentService(t, eu, us)
	req := planDiffReq(t)
	req.DropTables = []string{"_users_old"}

	_, err := svc.PlanDeploymentDiffs(t.Context(), req, nil, routing.ExecutionTarget{}, productionTargets(t, svc))

	require.NoError(t, err)
	require.NotNil(t, eu.planDiffReq)
	require.NotNil(t, us.planDiffReq)
	assert.Equal(t, []string{"_users_old"}, eu.planDiffReq.GetDropTables())
	assert.Equal(t, []string{"_users_old"}, us.planDiffReq.GetDropTables())
}

// With the primary plan supplied, the primary member of the rollup is
// the primary plan itself (no redundant live-schema read of the primary), and
// only the non-primary deployments run PlanDiff. Results stay in rollout order.
func TestPlanDeploymentDiffs_PrimaryReusesItsOwnPlan(t *testing.T) {
	eu := &mockTernClient{}
	us := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	svc := twoDeploymentService(t, eu, us)

	primaryPlan := &ternv1.PlanResponse{
		PlanId: "plan_eu",
		Engine: ternv1.Engine_ENGINE_SPIRIT,
		Changes: []*ternv1.SchemaChange{{
			Namespace: "testapp",
			TableChanges: []*ternv1.TableChange{{
				TableName:  "users",
				ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl:        "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
				Namespace:  "testapp",
			}},
		}},
	}

	results, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), primaryPlan, productionMember("eu"), productionTargets(t, svc))
	require.NoError(t, err)
	require.Len(t, results, 2)

	assert.Equal(t, "eu", results[0].Deployment)
	assert.Nil(t, eu.planDiffReq, "primary must reuse the primary target's plan, not re-diff")
	require.NoError(t, results[0].Err)
	assert.Equal(t, primaryPlan.Changes, results[0].Changes)

	assert.Equal(t, "us", results[1].Deployment)
	require.NotNil(t, us.planDiffReq, "non-primary deployment must be diffed")
	assert.Equal(t, "testapp", us.planDiffReq.Target)
	require.NoError(t, results[1].Err)
	require.Len(t, results[1].Changes, 1)
	assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", results[1].Changes[0].TableChanges[0].Ddl)
}

// Without the primary plan, every deployment (including the primary) is diffed
// with PlanDiff.
func TestPlanDeploymentDiffs_DiffsAllDeploymentsWhenNoPrimary(t *testing.T) {
	eu := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	us := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	svc := twoDeploymentService(t, eu, us)

	results, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), nil, routing.ExecutionTarget{}, productionTargets(t, svc))
	require.NoError(t, err)
	require.Len(t, results, 2)

	require.NotNil(t, eu.planDiffReq, "primary must be diffed when no primary target's plan is supplied")
	require.NotNil(t, us.planDiffReq)
	require.NoError(t, results[0].Err)
	require.NoError(t, results[1].Err)
}

// One deployment failing to diff must not abort the rollup or hide the others:
// its error is captured per result (so the rollup can fail closed on it) while
// the healthy deployment still returns its changes.
func TestPlanDeploymentDiffs_PerDeploymentErrorIsCaptured(t *testing.T) {
	eu := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	us := &mockTernClient{planDiffErr: errors.New("deployment unreachable")}
	svc := twoDeploymentService(t, eu, us)

	results, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), nil, routing.ExecutionTarget{}, productionTargets(t, svc))
	require.NoError(t, err, "a single deployment failure must not abort the rollup")
	require.Len(t, results, 2)

	require.NoError(t, results[0].Err)
	require.Len(t, results[0].Changes, 1)

	require.Error(t, results[1].Err)
	assert.Contains(t, results[1].Err.Error(), "deployment unreachable")
	assert.Nil(t, results[1].Changes)
}

// A deployment's PlanDiff can carry per-shard plans, and the deployment and
// shard axes are orthogonal: the producer iterates deployments while each
// deployment's single diff retains its full per-shard set. This guards that the
// producer copies resp.Shards through, so per-shard drift within a deployment
// stays visible to the rollup rather than being flattened away.
func TestPlanDeploymentDiffs_PreservesShards(t *testing.T) {
	usShards := &ternv1.PlanDiffResponse{
		Engine: ternv1.Engine_ENGINE_SPIRIT,
		Shards: []*ternv1.ShardPlan{
			{
				Shard:     "-80",
				Namespace: "testapp",
				Changes: []*ternv1.TableChange{{
					TableName:  "users",
					ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
					Ddl:        "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
					Namespace:  "testapp",
				}},
			},
			{
				Shard:     "80-",
				Namespace: "testapp",
				Changes: []*ternv1.TableChange{{
					TableName:  "users",
					ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
					Ddl:        "ALTER TABLE `users` ADD COLUMN `phone` varchar(32)",
					Namespace:  "testapp",
				}},
			},
		},
	}
	eu := &mockTernClient{}
	us := &mockTernClient{planDiffResp: usShards}
	svc := twoDeploymentService(t, eu, us)

	primaryPlan := &ternv1.PlanResponse{
		PlanId: "plan_eu",
		Engine: ternv1.Engine_ENGINE_SPIRIT,
		Shards: []*ternv1.ShardPlan{{
			Shard:     "0",
			Namespace: "testapp",
			Changes: []*ternv1.TableChange{{
				TableName:  "users",
				ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
				Ddl:        "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
				Namespace:  "testapp",
			}},
		}},
	}

	results, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), primaryPlan, productionMember("eu"), productionTargets(t, svc))
	require.NoError(t, err)
	require.Len(t, results, 2)

	// The primary reuses the primary plan's shard set verbatim.
	require.NoError(t, results[0].Err)
	assert.Equal(t, primaryPlan.Shards, results[0].Shards)

	// The non-primary deployment's full two-shard set survives the producer.
	require.NoError(t, results[1].Err)
	require.Len(t, results[1].Shards, 2)
	assert.Equal(t, "-80", results[1].Shards[0].Shard)
	assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", results[1].Shards[0].Changes[0].Ddl)
	assert.Equal(t, "80-", results[1].Shards[1].Shard)
	assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `phone` varchar(32)", results[1].Shards[1].Changes[0].Ddl)
}

// If the primary plan's origin deployment no longer matches rollout index 0
// (e.g. deployment_order changed between plan and rollup), reusing that plan as
// the primary baseline would compare deployments against a plan built for a
// different deployment. The producer must fail closed instead.
func TestPlanDeploymentDiffs_PrimaryDeploymentMismatchFailsClosed(t *testing.T) {
	eu := &mockTernClient{}
	us := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	svc := twoDeploymentService(t, eu, us)

	primaryPlan := &ternv1.PlanResponse{PlanId: "plan_eu", Engine: ternv1.Engine_ENGINE_SPIRIT}

	// targets[0] is "eu", but the primary plan was created against "us".
	_, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), primaryPlan, productionMember("us"), productionTargets(t, svc))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "primary invariant violated")
	assert.Nil(t, eu.planDiffReq, "must fail before diffing any deployment")
	assert.Nil(t, us.planDiffReq)
}

// The primary plan supplied without its origin deployment cannot be verified
// against rollout index 0, so the producer fails closed rather than trusting
// the positional assumption blindly.
func TestPlanDeploymentDiffs_PrimaryPlanWithoutOriginFailsClosed(t *testing.T) {
	eu := &mockTernClient{}
	us := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	svc := twoDeploymentService(t, eu, us)

	primaryPlan := &ternv1.PlanResponse{PlanId: "plan_eu", Engine: ternv1.Engine_ENGINE_SPIRIT}

	_, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), primaryPlan, routing.ExecutionTarget{}, productionTargets(t, svc))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no origin deployment")
}

// Called with no resolved targets the producer fails closed rather than
// returning an empty result that a caller could mistake for agreement.
func TestPlanDeploymentDiffs_NoTargetsError(t *testing.T) {
	svc := twoDeploymentService(t, &mockTernClient{}, &mockTernClient{})

	_, err := svc.PlanDeploymentDiffs(t.Context(), planDiffReq(t), nil, routing.ExecutionTarget{}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no deployment targets")
}

// leavingCallerTernClient answers a member's diff the way a data plane does
// when the caller closes the request mid-plan: the caller's context ends while
// the diff is in flight, and the diff fails on it.
type leavingCallerTernClient struct {
	*mockTernClient
	leave context.CancelFunc
}

func (c *leavingCallerTernClient) PlanDiff(ctx context.Context, _ *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	c.leave()
	<-ctx.Done()
	return nil, fmt.Errorf("rpc error: code = Canceled desc = %w", ctx.Err())
}

// levelRecorder keeps the level of every record logged through it.
type levelRecorder struct {
	mu     sync.Mutex
	levels []slog.Level
	msgs   []string
}

func (r *levelRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *levelRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.levels = append(r.levels, rec.Level)
	r.msgs = append(r.msgs, rec.Message)
	return nil
}
func (r *levelRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *levelRecorder) WithGroup(string) slog.Handler      { return r }

func (r *levelRecorder) atOrAbove(level slog.Level) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var msgs []string
	for i, l := range r.levels {
		if l >= level {
			msgs = append(msgs, r.msgs[i])
		}
	}
	return msgs
}

// An operator plans a wide environment from the CLI and the CLI gives up while
// members are still being diffed. The plan fails once, saying how far it got,
// and no member logs a failure of its own: the members were not at fault, and
// one error per member is a burst that reads as an outage.
func TestPlanDeploymentDiffs_CallerLeavingMidPlanFailsOnceWithoutMemberErrors(t *testing.T) {
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	eu := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	us := &leavingCallerTernClient{mockTernClient: &mockTernClient{}, leave: leave}
	svc := twoDeploymentService(t, eu, &mockTernClient{})
	svc.ternClients["us/production"] = us
	logs := &levelRecorder{}
	svc.logger = slog.New(logs)

	results, err := svc.PlanDeploymentDiffs(ctx, planDiffReq(t), nil, routing.ExecutionTarget{}, productionTargets(t, svc))
	require.ErrorIs(t, err, context.Canceled)
	assert.ErrorContains(t, err, "plan deployment diffs for testapp/production stopped with")
	assert.ErrorContains(t, err, "of 2 rollout members finished")
	assert.Nil(t, results, "a stopped plan has no rollup to report")
	assert.Empty(t, logs.atOrAbove(slog.LevelWarn), "the members a stopped plan left unfinished log no failure of their own")
}

// hangingTernClient is a data plane that never answers a diff: the call
// returns only when the plan's context ends, with the deadline status a
// remote call reports.
type hangingTernClient struct {
	*mockTernClient
}

func (c *hangingTernClient) PlanDiff(ctx context.Context, _ *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	<-ctx.Done()
	return nil, fmt.Errorf("rpc error: code = DeadlineExceeded desc = %w", ctx.Err())
}

// One deployment's data plane hangs until the plan runs out of budget. The
// plan still fails as a whole, but the hung member is not a stop the caller
// chose: it is logged as a failed diff naming its deployment, so the operator
// can find the deployment that held the plan up.
func TestPlanDeploymentDiffs_MemberHungPastTheBudgetIsLoggedAsAFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	eu := &mockTernClient{planDiffResp: alterUsersDiff("ALTER TABLE `users` ADD COLUMN `email` varchar(255)")}
	svc := twoDeploymentService(t, eu, &mockTernClient{})
	svc.ternClients["us/production"] = &hangingTernClient{mockTernClient: &mockTernClient{}}
	logs := &levelRecorder{}
	svc.logger = slog.New(logs)

	results, err := svc.PlanDeploymentDiffs(ctx, planDiffReq(t), nil, routing.ExecutionTarget{}, productionTargets(t, svc))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorContains(t, err, "plan deployment diffs for testapp/production stopped with")
	assert.ErrorContains(t, err, "of 2 rollout members finished")
	assert.Nil(t, results, "a plan that ran out of budget has no rollup to report")
	assert.Equal(t, []string{"plan deployment diff failed; deployment will block the review rollup"}, logs.atOrAbove(slog.LevelWarn),
		"the member that hung is logged as a failed diff")
}

// A stopped plan counts a member as finished when its diff came back on its
// own: with a result, or with a failure while the plan was still running. A
// diff cut off by the stop is not finished.
func TestDiffReturnedBeforeStop(t *testing.T) {
	stopped, stop := context.WithCancel(t.Context())
	stop()

	assert.True(t, diffReturnedBeforeStop(stopped, nil), "a diff that returned a result is finished")
	assert.True(t, diffReturnedBeforeStop(t.Context(), errors.New("deployment unreachable")), "a diff that failed while the plan ran is finished")
	assert.False(t, diffReturnedBeforeStop(stopped, context.Canceled), "a diff the stop cut off is not finished")
}

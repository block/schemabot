package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// unsafePlanTernClient plans one change on the primary target that narrows a
// column, which the engine marks unsafe. Diffing any other rollout target
// fails.
type unsafePlanTernClient struct{ tern.Client }

func (unsafePlanTernClient) PlanDiff(context.Context, *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	return nil, errors.New("the target is unreachable")
}

func (unsafePlanTernClient) Plan(context.Context, *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	return &ternv1.PlanResponse{PlanId: "plan-after-retry", Changes: []*ternv1.SchemaChange{{
		Namespace: "orders",
		TableChanges: []*ternv1.TableChange{{TableName: "users", Namespace: "orders", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
			Ddl: "ALTER TABLE `users` MODIFY `email` varchar(64)", IsUnsafe: true, UnsafeReason: "narrows a column"}},
	}}}, nil
}

func (unsafePlanTernClient) IsRemote() bool   { return true }
func (unsafePlanTernClient) Endpoint() string { return "remote:9090" }

// confirmedReplanPlans stores the plans an apply-confirm creates. The plan the
// confirmation was given against, plan_confirm123, reads back as the last
// stored re-plan under its own identifier, so the confirmation covers the
// re-plan exactly. No review round stored plans for other targets.
type confirmedReplanPlans struct {
	storage.PlanStore
	mu      sync.Mutex
	created map[string]*storage.Plan
	last    *storage.Plan
}

func (s *confirmedReplanPlans) Create(_ context.Context, plan *storage.Plan) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored := *plan
	s.created[plan.PlanIdentifier] = &stored
	s.last = &stored
	return int64(len(s.created)), nil
}

func (s *confirmedReplanPlans) Get(_ context.Context, id string) (*storage.Plan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == "plan_confirm123" && s.last != nil {
		pinned := *s.last
		pinned.PlanIdentifier = id
		return &pinned, nil
	}
	return s.created[id], nil
}

func (s *confirmedReplanPlans) List(context.Context, storage.ListPlansOptions) ([]*storage.Plan, error) {
	return nil, nil
}

type confirmedReplanStorage struct {
	executeApplyAnswerStorage
	plans *confirmedReplanPlans
}

func (s *confirmedReplanStorage) Plans() storage.PlanStore { return s.plans }

// Checks cannot store the check record a refused rollout writes. The refusal
// then tries to publish a failing aggregate, which the fake GitHub server has
// no route for, and answers the operator either way.
func (s *confirmedReplanStorage) Checks() storage.CheckStore { return unavailableChecks{} }

type unavailableChecks struct{ storage.CheckStore }

func (unavailableChecks) UpsertPlanResult(context.Context, *storage.Check, storage.PlanDriftState, storage.PlanOrder) (bool, error) {
	return false, errors.New("the check store is down")
}

// newConfirmedReplanRun serves an open PR at the head the schema was read at,
// whose base branch has not moved, and whose comment route answers the first
// post with a 503. Staging addresses targets through one deployment, and the
// confirmation was given against the re-plan of the first one.
func newConfirmedReplanRun(t *testing.T, targets ...string) *executeApplyAnswerRun {
	t.Helper()
	cfg := actorAuthTestConfig(false, func(cfg *api.ServerConfig) {
		env := api.EnvironmentConfig{Deployment: "remote"}
		for _, target := range targets {
			env.Targets = append(env.Targets, api.TargetEntry{Target: target})
		}
		db := cfg.Databases["orders"]
		db.Environments["staging"] = env
		cfg.Databases["orders"] = db
		cfg.TernDeployments = api.TernConfig{"remote": {"staging": "remote:9090"}}
	})
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"number":1,"state":"open","merged":false,"head":{"sha":"abc123"},"base":{"ref":"main"}}`))
	})
	registerCurrentBaseSchema(t, mux)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"tree":[]}`))
	})
	run := &executeApplyAnswerRun{posts: &atomic.Int32{}, comments: make(chan string, 4), events: &answerRecordingEvents{},
		delivery: &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments",
		failingCommentPoster(t, run.comments, run.posts, http.StatusServiceUnavailable, 1))

	run.client = ghclient.NewInstallationClient(newGitHubClient(t, gh.WithURLs(new(server.URL+"/"), nil)), testLogger())
	store := &confirmedReplanStorage{executeApplyAnswerStorage: executeApplyAnswerStorage{locks: &actorAuthLockStore{}, events: run.events},
		plans: &confirmedReplanPlans{created: map[string]*storage.Plan{}}}
	run.h = actorAuthStorageTestHandler(cfg, store, run.client)
	run.h.service = api.New(store, cfg, map[string]tern.Client{"remote/staging": unsafePlanTernClient{}}, testLogger())
	return run
}

// A durable apply-confirm refused after its re-plan hands back the
// disposition of the refusal it posts: the refusal is recorded on the delivery
// once, before it is posted, and when GitHub fails to take the post the
// delivery stays retryable, so the durable driver re-drives it and posts the
// recorded refusal. This holds for a re-plan that still has a change the
// engine marks unsafe, given without --allow-unsafe, and for a rollout with a
// target SchemaBot could not plan.
func TestExecuteApplyConfirmReturnsTheDispositionOfItsRefusal(t *testing.T) {
	refusals := map[string]struct {
		targets []string
		comment string
	}{
		"unsafe changes without --allow-unsafe": {
			targets: []string{"orders-target"},
			comment: "narrows a column",
		},
		"a rollout with a target that could not be planned": {
			targets: []string{"orders-target", "orders-other"},
			comment: "SchemaBot could not confirm the plan of every target",
		},
	}
	for name, refusal := range refusals {
		t.Run(name, func(t *testing.T) {
			run := newConfirmedReplanRun(t, refusal.targets...)

			interrupted, retry, err := run.execute(t, true, false)

			assert.False(t, interrupted)
			assert.True(t, retry, "a refusal GitHub did not take keeps the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			require.Len(t, run.events.recorded, 1, "the refusal is recorded once, before it is posted")
			assert.Contains(t, run.events.recorded[0], refusal.comment)

			ran, retry, err := run.reDrive(t)

			require.NoError(t, err)
			assert.False(t, retry, "the refusal landed, so the delivery is done")
			assert.False(t, ran, "the re-drive posts the recorded refusal and never runs the confirmation again")
			assert.Equal(t, run.events.recorded[0], requireComment(t, run.comments, "re-driven refusal"))
			assert.Equal(t, int32(2), run.posts.Load())
		})
	}
}

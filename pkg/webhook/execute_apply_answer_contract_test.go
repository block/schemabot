package webhook

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/webhook/action"
)

// listenOnlyPostTransport refuses every comment post the way the listen-only
// guard does, and sends every other request on to the fake GitHub server.
type listenOnlyPostTransport struct{ next http.RoundTripper }

func (t listenOnlyPostTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPost {
		return nil, ghclient.ErrListenOnlyRepository
	}
	return t.next.RoundTrip(req)
}

// executeApplyAnswerStorage is storage whose lock store records what the
// apply gives back.
type executeApplyAnswerStorage struct {
	planRetryStorage
	locks  *actorAuthLockStore
	events storage.WebhookEventStore
}

func (s *executeApplyAnswerStorage) Locks() storage.LockStore { return s.locks }

func (s *executeApplyAnswerStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

// executeApplyAnswerSite is an answer executeApply gives before it calls the
// schema change engine. It prepares the fake GitHub server and the config so
// that executeApply stops on that answer.
type executeApplyAnswerSite struct {
	prepare func(t *testing.T, mux *http.ServeMux, cfg *api.ServerConfig) (afterBuild func(*Handler))
	comment string
	// planErr, when set, is how every plan the schema change service is asked
	// for fails.
	planErr error
}

// executeApplyAnswerSites are the answers whose post a re-run of executeApply
// gives again.
var executeApplyAnswerSites = map[string]executeApplyAnswerSite{
	// The re-plan fails with an error no retry clears.
	"the re-plan fails": {
		prepare: func(*testing.T, *http.ServeMux, *api.ServerConfig) func(*Handler) { return func(*Handler) {} },
		comment: "SchemaBot could not complete the command",
		planErr: errors.New("the plan cannot be made"),
	},
	// The re-plan succeeds, then the final read of the PR fails.
	"the PR cannot be read": {
		prepare: func(_ *testing.T, mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "not found", http.StatusNotFound)
			})
			return func(*Handler) {}
		},
		comment: "could not verify the current PR state",
	},
	// The PR database limit cannot be checked, which is not a refusal.
	"the PR database limit cannot be verified": {
		prepare: func(_ *testing.T, _ *http.ServeMux, cfg *api.ServerConfig) func(*Handler) {
			cfg.Repos = map[string]api.RepoConfig{"octocat/hello-world": {PRSchemaCap: &api.PRSchemaCapConfig{Label: "schema-cap"}}}
			return func(h *Handler) {
				h.service.OnPRSchemaAdmission = func(context.Context, string, int, string) error {
					return errors.New("the admission store is down")
				}
			}
		},
		comment: "Could not verify the PR database limit",
	},
	// The PR's target branch could not be evaluated after the re-plan.
	"the PR target cannot be evaluated": {
		prepare: func(t *testing.T, mux *http.ServeMux, cfg *api.ServerConfig) func(*Handler) {
			cfg.SkipUnrequiredBranches = true
			serveMutablePRTarget(t, mux, atomicString("parent"))
			mux.HandleFunc("GET /repos/octocat/hello-world/rules/branches/", func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "unavailable", http.StatusInternalServerError)
			})
			return func(*Handler) {}
		},
		comment: "Could not verify the PR target",
	},
}

// executeApplyAnswerRun is one executeApply run that stops on an answer.
type executeApplyAnswerRun struct {
	h        *Handler
	client   *ghclient.InstallationClient
	store    *executeApplyAnswerStorage
	posts    *atomic.Int32
	comments chan string
	// delivery, when set, is the durable delivery the command runs for.
	delivery *storage.WebhookEvent
}

// newExecuteApplyAnswerRun serves a PR whose comment route answers its first
// failures posts with a 503, and a listen-only repository when listenOnly is
// set.
func newExecuteApplyAnswerRun(t *testing.T, siteCase executeApplyAnswerSite, failures int, listenOnly bool) *executeApplyAnswerRun {
	t.Helper()
	cfg := actorAuthTestConfig(false, func(cfg *api.ServerConfig) {
		db := cfg.Databases["orders"]
		db.Environments["staging"] = api.EnvironmentConfig{Deployment: "remote", Target: "orders-target"}
		cfg.Databases["orders"] = db
		cfg.TernDeployments = api.TernConfig{"remote": {"staging": "remote:9090"}}
	})
	mux := http.NewServeMux()
	server := httptest.NewServer(defaultOpenPullRequest(mux))
	t.Cleanup(server.Close)
	afterBuild := siteCase.prepare(t, mux, cfg)
	planClient := &flakyPlanTernClient{}
	if siteCase.planErr != nil {
		planClient = &flakyPlanTernClient{failPlans: math.MaxInt, planErr: siteCase.planErr}
	}
	run := &executeApplyAnswerRun{posts: &atomic.Int32{}, comments: make(chan string, 4)}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments",
		failingCommentPoster(t, run.comments, run.posts, http.StatusServiceUnavailable, failures))

	opts := []gh.ClientOptionsFunc{gh.WithURLs(new(server.URL+"/"), nil)}
	if listenOnly {
		opts = append(opts, gh.WithTransport(listenOnlyPostTransport{next: http.DefaultTransport}))
	}
	run.client = ghclient.NewInstallationClient(newGitHubClient(t, opts...), testLogger())
	run.store = &executeApplyAnswerStorage{locks: &actorAuthLockStore{}}
	run.h = actorAuthStorageTestHandler(cfg, run.store, run.client)
	run.h.service = api.New(run.store, cfg, map[string]tern.Client{"remote/staging": planClient}, testLogger())
	afterBuild(run.h)
	return run
}

// execute runs executeApply as an apply-confirm on a lock that already carries
// its plan, or as an automatic apply when automatic is set.
func (r *executeApplyAnswerRun) execute(t *testing.T, durable, automatic bool) (interrupted, retry bool, err error) {
	t.Helper()
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "orders",
		HeadSHA: "abc123", SchemaFiles: planRetryTestRequest().SchemaFiles}
	result := CommandResult{Action: action.ApplyConfirm, SuppressRetryComments: durable,
		LockFound: &storage.Lock{PendingPlanID: "plan_confirm123"}}
	result.Delivery = r.delivery
	var storedPlan *storage.Plan
	if automatic {
		result.Action = action.Apply
		result.LockFound = nil
		storedPlan = &storage.Plan{}
	}
	return r.h.executeApply(t.Context(), r.client, "octocat/hello-world", 1, schema, nil, "staging", 12345, "hubot",
		result, storedPlan, nil, "plan_confirm123", nil, nil)
}

// An apply-confirm that stops on an answer before it calls the schema change
// engine hands the durable driver the answer's disposition. A post GitHub
// fails to take keeps the delivery retryable, and the re-run reaches the same
// answer, because the pin stays on the lock. A listen-only repository, a
// synchronous run and an automatic apply, which a re-drive resumes from its
// record instead of running again, end the command as before.
func TestExecuteApplyAnswersKeepTheDeliveryRetryableWhenGitHubRefusesThem(t *testing.T) {
	scenarios := []struct {
		name       string
		durable    bool
		automatic  bool
		listenOnly bool
		failures   int
		wantRetry  bool
		wantPosts  int32
		// reRun is the disposition of a second attempt, run when set.
		reRun bool
	}{
		{name: "a durable run whose answer GitHub refuses with 503", durable: true, failures: 1, wantRetry: true, wantPosts: 1},
		{name: "a durable run whose answer lands on the next attempt", durable: true, failures: 1, wantRetry: true, wantPosts: 2, reRun: true},
		{name: "a listen-only repository", durable: true, listenOnly: true},
		{name: "a synchronous run", failures: 1, wantPosts: 1},
		{name: "a durable automatic apply, which a re-drive resumes instead of running again", durable: true, automatic: true, failures: 1, wantPosts: 1},
	}
	for site, siteCase := range executeApplyAnswerSites {
		for _, tc := range scenarios {
			t.Run(site+"/"+tc.name, func(t *testing.T) {
				run := newExecuteApplyAnswerRun(t, siteCase, tc.failures, tc.listenOnly)

				interrupted, retry, err := run.execute(t, tc.durable, tc.automatic)

				assert.False(t, interrupted)
				assert.Equal(t, tc.wantRetry, retry)
				if tc.wantRetry {
					require.ErrorIs(t, err, errAnswerNotPosted)
					assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
					assert.Empty(t, run.comments)
				} else {
					require.NoError(t, err)
				}
				if tc.reRun {
					interrupted, retry, err = run.execute(t, tc.durable, tc.automatic)

					assert.False(t, interrupted)
					assert.False(t, retry, "the answer landed, so the delivery is done")
					require.NoError(t, err)
					assert.Contains(t, requireComment(t, run.comments, "re-driven answer"), siteCase.comment)
					assert.Empty(t, run.comments, "the answer is posted once")
				}
				assert.Equal(t, tc.wantPosts, run.posts.Load())
			})
		}
	}
}

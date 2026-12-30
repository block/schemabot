package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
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
// apply gives back, and whose webhook event store records the answers the
// command writes on its delivery.
type executeApplyAnswerStorage struct {
	planRetryStorage
	locks  storage.LockStore
	events *answerRecordingEvents
}

func (s *executeApplyAnswerStorage) Locks() storage.LockStore { return s.locks }

func (s *executeApplyAnswerStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

// Tasks finds no other pull request owning a table, and Freezes finds no
// freeze, so an unsafe-changes refusal attributes its changes to nobody and
// names no freeze.
func (s *executeApplyAnswerStorage) Tasks() storage.TaskStore { return noTableOwnerTasks{} }

func (s *executeApplyAnswerStorage) Freezes() storage.FreezeStore { return noFreezes{} }

type noTableOwnerTasks struct{ storage.TaskStore }

func (noTableOwnerTasks) FindTableOwners(context.Context, storage.TableRef) ([]storage.TableOwner, error) {
	return nil, nil
}

type noFreezes struct{ storage.FreezeStore }

func (noFreezes) List(context.Context, string, int) (*storage.FreezeListing, error) {
	return &storage.FreezeListing{}, nil
}

// executeApplyAnswerSites are answers executeApply gives before it calls the
// schema change engine. Each site prepares the fake GitHub server and the
// config so that executeApply stops on that answer.
var executeApplyAnswerSites = map[string]struct {
	prepare func(mux *http.ServeMux, cfg *api.ServerConfig) (afterBuild func(*Handler))
	comment string
}{
	// The re-plan succeeds, then the final read of the PR fails.
	"the PR cannot be read": {
		prepare: func(mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "not found", http.StatusNotFound)
			})
			return func(*Handler) {}
		},
		comment: "could not verify the current PR state",
	},
	// The re-plan succeeds, then the final read of the PR finds a draft.
	"the PR turned back to a draft during the re-plan": {
		prepare: func(mux *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"number":1,"state":"open","merged":false,"draft":true}`))
			})
			return func(*Handler) {}
		},
		comment: "Apply Blocked: PR Is a Draft",
	},
	// The PR database limit cannot be checked, which is not a refusal.
	"the PR database limit cannot be verified": {
		prepare: func(_ *http.ServeMux, cfg *api.ServerConfig) func(*Handler) {
			cfg.Repos = map[string]api.RepoConfig{"octocat/hello-world": {PRSchemaCap: &api.PRSchemaCapConfig{Label: "schema-cap"}}}
			return func(h *Handler) {
				h.service.OnPRSchemaAdmission = func(context.Context, string, int, string) error {
					return errors.New("the admission store is down")
				}
			}
		},
		comment: "Could not verify the PR database limit",
	},
	// The re-plan fails, so the confirmation answers as the plan command would.
	"the re-plan fails": {
		prepare: func(_ *http.ServeMux, _ *api.ServerConfig) func(*Handler) {
			return func(h *Handler) {
				failing := &flakyPlanTernClient{failPlans: 100, planErr: errors.New("the schema files do not parse")}
				h.service = api.New(h.service.Storage(), h.service.Config(), map[string]tern.Client{"remote/staging": failing}, testLogger())
			}
		},
		comment: "Plan Failed",
	},
}

// executeApplyAnswerRun is one executeApply run that stops on an answer.
type executeApplyAnswerRun struct {
	h        *Handler
	client   *ghclient.InstallationClient
	posts    *atomic.Int32
	comments chan string
	events   *answerRecordingEvents
	delivery *storage.WebhookEvent
}

// newExecuteApplyAnswerRun serves a PR whose comment route answers its first
// failures posts with a 503, and a listen-only repository when listenOnly is
// set.
func newExecuteApplyAnswerRun(t *testing.T, site string, failures int, listenOnly bool) *executeApplyAnswerRun {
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
	afterBuild := executeApplyAnswerSites[site].prepare(mux, cfg)
	run := &executeApplyAnswerRun{posts: &atomic.Int32{}, comments: make(chan string, 4), events: &answerRecordingEvents{},
		delivery: &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments",
		failingCommentPoster(t, run.comments, run.posts, http.StatusServiceUnavailable, failures))

	opts := []gh.ClientOptionsFunc{gh.WithURLs(new(server.URL+"/"), nil)}
	if listenOnly {
		opts = append(opts, gh.WithTransport(listenOnlyPostTransport{next: http.DefaultTransport}))
	}
	run.client = ghclient.NewInstallationClient(newGitHubClient(t, opts...), testLogger())
	store := &executeApplyAnswerStorage{locks: &actorAuthLockStore{}, events: run.events}
	run.h = actorAuthStorageTestHandler(cfg, store, run.client)
	run.h.service = api.New(store, cfg, map[string]tern.Client{"remote/staging": &flakyPlanTernClient{}}, testLogger())
	afterBuild(run.h)
	return run
}

// execute runs executeApply as an apply-confirm on a lock that already carries
// its plan, or as an automatic apply when automatic is set.
func (r *executeApplyAnswerRun) execute(t *testing.T, durable, automatic bool) (interrupted, retry bool, err error) {
	t.Helper()
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "orders",
		HeadSHA: "abc123", SchemaFiles: planRetryTestRequest().SchemaFiles}
	result := r.command(durable)
	var storedPlan *storage.Plan
	if automatic {
		result.Action = action.Apply
		result.LockFound = nil
		storedPlan = &storage.Plan{}
	}
	return r.h.executeApply(t.Context(), r.client, "octocat/hello-world", 1, schema, nil, "staging", 12345, "hubot",
		result, storedPlan, nil, "plan_confirm123", nil, nil)
}

// command is the apply-confirm this run answers. A durable one carries its
// delivery, which the answer is recorded on.
func (r *executeApplyAnswerRun) command(durable bool) CommandResult {
	result := CommandResult{Action: action.ApplyConfirm, SuppressRetryComments: durable,
		LockFound: &storage.Lock{PendingPlanID: "plan_confirm123"}}
	if durable {
		result.Delivery, result.DeliveryID = r.delivery, r.delivery.DeliveryID
	}
	return result
}

// reDrive runs the next attempt at the delivery as the durable driver does,
// through runDurableCommandCore, and reports whether the command ran again.
func (r *executeApplyAnswerRun) reDrive(t *testing.T) (ran, retry bool, err error) {
	t.Helper()
	core := func(context.Context, *Handler, durableCommand) (bool, error) {
		ran = true
		return false, nil
	}
	retry, err = r.h.runDurableCommandCore(t.Context(), core,
		durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "hubot", result: r.command(true)})
	return ran, retry, err
}

// The refusals executeApply gives through its shared reject helpers, for
// engine-blocked changes and for other targets' work it cannot verify, are
// recorded on the delivery before they are posted, as every other answer an
// apply-confirm stops on is, so a re-drive posts them and never applies.
func TestExecuteApplyRejectHelpersRecordTheirAnswer(t *testing.T) {
	pin := applyLockPin{repo: "octocat/hello-world", pr: 1, database: "orders", dbType: "mysql", environment: "staging",
		planID: "plan_confirm123", found: &storage.Lock{PendingPlanID: "plan_confirm123"}}
	helpers := map[string]struct {
		reject  func(*executeApplyAnswerRun, applyAnswerer) (bool, error)
		comment string
	}{
		"engine-blocked changes": {
			reject: func(run *executeApplyAnswerRun, answers applyAnswerer) (bool, error) {
				schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "orders", HeadSHA: "abc123"}
				return run.h.rejectBlockedChanges(t.Context(), answers, schema, &apitypes.PlanResponse{PlanID: "plan-after-retry"}, nil, answers.result, pin)
			},
			comment: "Apply rejected",
		},
		"other targets' work it cannot verify": {
			reject: func(run *executeApplyAnswerRun, answers applyAnswerer) (bool, error) {
				return run.h.rejectUnverifiedMemberWork(t.Context(), answers, pin, "plan-after-retry",
					"could not verify that the reviewed plans cover the other targets' work", errors.New("storage unavailable"),
					"the plans this apply covers")
			},
			comment: "the plans this apply covers",
		},
		"a rollout whose other targets' work the apply cannot run": {
			reject: func(run *executeApplyAnswerRun, answers applyAnswerer) (bool, error) {
				schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "orders", HeadSHA: "abc123"}
				return run.h.refuseRollout(t.Context(), run.client, answers, schema, &apitypes.PlanResponse{PlanID: "plan-after-retry"},
					reviewDriftOutcome{}, false, "the confirmation does not cover the work the rollout would run")
			},
			comment: "the confirmation does not cover the work the rollout would run",
		},
		"a rollout with work pending that no plan covers": {
			reject: func(run *executeApplyAnswerRun, answers applyAnswerer) (bool, error) {
				schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "orders", HeadSHA: "abc123"}
				return run.h.refusePendingRollout(t.Context(), run.client, answers, schema, &apitypes.PlanResponse{PlanID: "plan-after-retry"},
					reviewDriftOutcome{}, false)
			},
			comment: "so nothing was applied",
		},
		"unsafe changes without --allow-unsafe": {
			reject: func(run *executeApplyAnswerRun, answers applyAnswerer) (bool, error) {
				schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "orders", HeadSHA: "abc123"}
				plan := &apitypes.PlanResponse{PlanID: "plan-after-retry", Changes: []*apitypes.SchemaChangeResponse{{
					Namespace: "orders", TableChanges: []*apitypes.TableChangeResponse{{TableName: "users", ChangeType: "alter",
						DDL: "ALTER TABLE `users` MODIFY `email` varchar(64)", IsUnsafe: true, UnsafeReason: "narrows a column"}},
				}}}
				blocked, retry, err := run.h.blockUnsafeWithoutOptIn(t.Context(), run.client, answers, schema, plan, answers.result, false, nil)
				assert.True(t, blocked)
				return retry, err
			},
			comment: "narrows a column",
		},
	}
	for name, helper := range helpers {
		t.Run(name, func(t *testing.T) {
			run := newExecuteApplyAnswerRun(t, "the PR cannot be read", 1, false)
			answers := applyAnswerer{h: run.h, ctx: t.Context(), repo: "octocat/hello-world", pr: 1, installationID: 12345,
				result: run.command(true), command: action.ApplyConfirm, environment: "staging", requestedBy: "hubot", rerun: true}

			retry, err := helper.reject(run, answers)

			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, retry)
			require.Len(t, run.events.recorded, 1, "the refusal is recorded before it is posted")
			assert.Contains(t, run.events.recorded[0], helper.comment)

			ran, retry, err := run.reDrive(t)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.False(t, ran, "the re-drive posts the recorded refusal and never runs the confirmation again")
			assert.Equal(t, run.events.recorded[0], requireComment(t, run.comments, "re-driven refusal"))
		})
	}
}

// A run stopped part-way, by a cancel or by its deadline, still records the
// answer it gives, so the re-drive posts that answer and never runs the
// confirmation again. Without the record, a re-drive would run the
// confirmation and could start the apply below a comment saying nothing was
// applied.
func TestApplyAnswerOfAStoppedRunIsStillRecorded(t *testing.T) {
	stops := map[string]func(t *testing.T) context.Context{
		"cancelled": func(t *testing.T) context.Context {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			return ctx
		},
		"past its deadline": func(t *testing.T) context.Context {
			ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			t.Cleanup(cancel)
			return ctx
		},
	}
	for name, stopped := range stops {
		t.Run(name, func(t *testing.T) {
			run := newExecuteApplyAnswerRun(t, "the PR cannot be read", 1, false)
			answers := applyAnswerer{h: run.h, ctx: stopped(t), repo: "octocat/hello-world", pr: 1, installationID: 12345,
				result: run.command(true), command: action.ApplyConfirm, environment: "staging", requestedBy: "hubot", rerun: true}

			retry, err := answers.commandError("SchemaBot could not verify the plan this confirmation covers, so nothing was applied.")

			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, retry)
			require.Len(t, run.events.recorded, 1, "the answer is recorded although the run was stopped")

			ran, retry, err := run.reDrive(t)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.False(t, ran, "the re-drive posts the recorded answer and never runs the confirmation again")
			assert.Contains(t, requireComment(t, run.comments, "re-driven answer"), "nothing was applied")
		})
	}
}

// cancelledRun is a command run context whose run was cancelled, as shutdown
// or lease loss cancels a durable driver's run.
func cancelledRun(t *testing.T) context.Context {
	t.Helper()
	parent, cancel := context.WithCancel(t.Context())
	ctx := withRunParent(parent)
	cancel()
	return ctx
}

// A read that fails because the command's run was cancelled is not answered.
// Answering would record "SchemaBot could not verify ..." for a confirmation
// nothing was wrong with, and the re-drive would only post that again, so the
// apply would never run. The delivery stays retryable instead, and the
// re-drive runs the confirmation against reads that complete.
func TestApplyReadFailureOfACancelledRunIsLeftToTheReDrive(t *testing.T) {
	pin := applyLockPin{repo: "octocat/hello-world", pr: 1, database: "orders", dbType: "mysql", environment: "staging",
		planID: "plan_confirm123", found: &storage.Lock{PendingPlanID: "plan_confirm123"}}
	run := newExecuteApplyAnswerRun(t, "the PR cannot be read", 0, false)
	answers := applyAnswerer{h: run.h, ctx: cancelledRun(t), repo: "octocat/hello-world", pr: 1, installationID: 12345,
		result: run.command(true), command: action.ApplyConfirm, environment: "staging", requestedBy: "hubot", rerun: true}

	retry, err := run.h.rejectUnverifiedMemberWork(answers.ctx, answers, pin, "plan-after-retry",
		"could not verify that the reviewed plans cover the other targets' work", context.Canceled,
		"the plans this apply covers")

	assert.True(t, retry, "the re-drive runs the confirmation again")
	require.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, errAnswerNotPosted)
	assert.Empty(t, run.events.recorded, "nothing is recorded for the re-drive to repeat")
	assert.Zero(t, run.posts.Load(), "nothing is posted")

	ran, _, err := run.reDrive(t)

	require.NoError(t, err)
	assert.True(t, ran, "the re-drive runs the confirmation")
}

// A cancelled run whose answer was recorded and posted is done: the answer is
// the command's end, so the delivery completes instead of being re-driven to
// post the same comment again. A cancelled run with no recorded answer may
// have stopped partway, so its delivery stays retryable.
func TestCancelledRunWithAPostedRecordedAnswerCompletesTheDelivery(t *testing.T) {
	run := newExecuteApplyAnswerRun(t, "the PR cannot be read", 0, false)
	ctx := cancelledRun(t)
	answers := applyAnswerer{h: run.h, ctx: ctx, repo: "octocat/hello-world", pr: 1, installationID: 12345,
		result: run.command(true), command: action.ApplyConfirm, environment: "staging", requestedBy: "hubot", rerun: true}

	coreRetry, coreErr := answers.commandError("The comment this confirmation acts on is out of date, so nothing was applied.")
	require.NoError(t, coreErr)
	retry, err := run.h.cancelledRunOutcome(ctx, run.delivery, action.ApplyConfirm, coreRetry)

	require.NoError(t, err)
	assert.False(t, retry, "the answer landed, so the delivery is done")
	assert.Equal(t, int32(1), run.posts.Load(), "the answer is posted once")

	retry, err = run.h.cancelledRunOutcome(ctx, &storage.WebhookEvent{DeliveryID: "delivery-2"}, action.ApplyConfirm, false)

	assert.True(t, retry, "a cancelled run with no recorded answer is re-driven")
	require.ErrorIs(t, err, context.Canceled)
}

// An apply-confirm that stops on an answer before it calls the schema change
// engine records the answer on its delivery before it posts it. A post GitHub
// fails to take keeps the delivery retryable, and the re-drive posts the
// recorded answer without running the confirmation again: running it could
// apply a plan another apply pinned since, or start the apply below a comment
// saying it was rejected. A listen-only repository, a synchronous run and an
// automatic apply, which a re-drive resumes from its record instead of running
// again, end the command as before.
func TestExecuteApplyAnswersKeepTheDeliveryRetryableWhenGitHubRefusesThem(t *testing.T) {
	scenarios := []struct {
		name       string
		durable    bool
		automatic  bool
		listenOnly bool
		failures   int
		wantRetry  bool
		wantPosts  int32
		// wantRecorded says the answer is recorded on the delivery.
		wantRecorded bool
		// reDrive runs a second attempt through the durable driver when set.
		reDrive bool
	}{
		{name: "a durable run whose answer GitHub refuses with 503", durable: true, failures: 1, wantRetry: true, wantPosts: 1, wantRecorded: true},
		{name: "a durable run whose answer lands on the re-drive", durable: true, failures: 1, wantRetry: true, wantPosts: 2, wantRecorded: true, reDrive: true},
		{name: "a durable run whose answer lands", durable: true, wantPosts: 1, wantRecorded: true},
		{name: "a listen-only repository", durable: true, listenOnly: true, wantRecorded: true},
		{name: "a synchronous run", failures: 1, wantPosts: 1},
		{name: "a durable automatic apply, which a re-drive resumes instead of running again", durable: true, automatic: true, failures: 1, wantPosts: 1},
	}
	for site, siteCase := range executeApplyAnswerSites {
		for _, tc := range scenarios {
			t.Run(site+"/"+tc.name, func(t *testing.T) {
				run := newExecuteApplyAnswerRun(t, site, tc.failures, tc.listenOnly)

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
				if tc.wantRecorded {
					require.Len(t, run.events.recorded, 1, "the answer is recorded before it is posted")
					assert.Contains(t, run.events.recorded[0], siteCase.comment)
				} else {
					assert.Empty(t, run.events.recorded)
				}
				if tc.reDrive {
					ran, retry, err := run.reDrive(t)

					assert.False(t, ran, "the re-drive posts the recorded answer and never runs the confirmation again")
					assert.False(t, retry, "the answer landed, so the delivery is done")
					require.NoError(t, err)
					assert.Equal(t, run.events.recorded[0], requireComment(t, run.comments, "re-driven answer"))
					assert.Empty(t, run.comments, "the answer is posted once")
				}
				assert.Equal(t, tc.wantPosts, run.posts.Load())
			})
		}
	}
}

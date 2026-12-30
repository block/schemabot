package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// pinIntentChangedLockStore takes the command's lock and reports that the lock
// was released or pinned to another plan while the rollback was planning, on
// the conditional acquire that pins the rollback plan.
type pinIntentChangedLockStore struct {
	*rollbackTestLockStore
}

func (s *pinIntentChangedLockStore) AcquireIfPendingPlanID(ctx context.Context, lock *storage.Lock, observed string) error {
	if err := s.rollbackTestLockStore.AcquireIfPendingPlanID(ctx, lock, observed); err != nil {
		return err
	}
	return storage.ErrLockIntentChanged
}

// rollbackVanishingPlanStore serves the source plan on the first read and
// reports it missing on every later one, as a plan deleted after the command's
// first validation of the source apply.
type rollbackVanishingPlanStore struct {
	*rollbackTestPlanStore
	calls int
}

func (s *rollbackVanishingPlanStore) GetByID(ctx context.Context, id int64) (*storage.Plan, error) {
	s.calls++
	if s.calls > 1 {
		return nil, nil
	}
	return s.rollbackTestPlanStore.GetByID(ctx, id)
}

// rollbackResumeApplyStore reports that no rollback apply was stored from the
// plan a re-driven delivery recorded.
type rollbackResumeApplyStore struct{ *rollbackTestApplyStore }

func (rollbackResumeApplyStore) GetByPlan(context.Context, int64) (*storage.Apply, error) {
	return nil, nil
}

// rollbackResumePlanStore serves the plan a re-driven delivery recorded, or
// none when recorded is nil.
type rollbackResumePlanStore struct {
	*rollbackTestPlanStore
	recorded *storage.Plan
}

func (s rollbackResumePlanStore) Get(context.Context, string) (*storage.Plan, error) {
	return s.recorded, nil
}

// listenOnlyCommentTransport refuses every comment post the way the listen-only
// guard does and sends every read on.
type listenOnlyCommentTransport struct{}

func (listenOnlyCommentTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPost {
		return nil, ghclient.ErrListenOnlyRepository
	}
	return http.DefaultTransport.RoundTrip(r)
}

// rollbackPlannedStorage is remotePlanRollbackStorage with a plan store that
// accepts the rollback plan the engine generated.
func rollbackPlannedStorage(locks storage.LockStore) *rollbackTestStorage {
	st := remotePlanRollbackStorage(locks)
	st.plans = &planStoringPlanStore{rollbackTestPlanStore: st.plans.(*rollbackTestPlanStore)}
	return st
}

// rollbackResumeStorage is validRollbackStorage for a delivery whose earlier
// attempt recorded a pinned plan that the given lock store may or may not
// still pin. recorded is the plan storage holds under that record.
func rollbackResumeStorage(locks storage.LockStore, recorded *storage.Plan) *rollbackTestStorage {
	st := validRollbackStorage(locks)
	st.applies = rollbackResumeApplyStore{st.applies.(*rollbackTestApplyStore)}
	st.plans = rollbackResumePlanStore{rollbackTestPlanStore: st.plans.(*rollbackTestPlanStore), recorded: recorded}
	return st
}

// rollbackResumeCommand is a rollback delivery an earlier attempt already
// planned and pinned as plan-rollback under this PR's lock owner.
func rollbackResumeCommand(command *CommandResult) {
	command.DeliveryID = "delivery-1"
	command.Delivery = &storage.WebhookEvent{
		ID: 5,
		CommandProgress: &storage.WebhookCommandProgress{
			WebhookCommandPlan: storage.WebhookCommandPlan{PlanID: "plan-rollback", LockOwner: "octocat/hello-world#1"},
		},
	}
}

// rollbackPlanOfOneChange is a remote deployment's rollback plan with a single
// change in the given execution mode.
func rollbackPlanOfOneChange(executionMode string) tern.Client {
	return &rollbackPlanTernClient{planResp: &ternv1.PlanResponse{
		PlanId: "plan-rollback",
		Changes: []*ternv1.SchemaChange{{
			Namespace: "default",
			TableChanges: []*ternv1.TableChange{{
				Namespace:     "default",
				TableName:     "users",
				Ddl:           "ALTER TABLE `users` DROP INDEX `idx_email`",
				ChangeType:    ternv1.ChangeType_CHANGE_TYPE_ALTER,
				ExecutionMode: executionMode,
			}},
		}},
	}}
}

// rollbackAnswerHandler is a handler whose PR comment route answers its first
// post with a 503, or, when listenOnly is set, refuses every post as a
// listen-only repository does. The channel receives the comments that land and
// posts counts every post that reaches the server.
func rollbackAnswerHandler(t *testing.T, st storage.Storage, engine tern.Client, listenOnly bool) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(defaultOpenPullRequest(mux))
	t.Cleanup(server.Close)
	opts := []gh.ClientOptionsFunc{gh.WithURLs(new(server.URL+"/"), nil)}
	if listenOnly {
		opts = append(opts, gh.WithTransport(listenOnlyCommentTransport{}))
	}
	posts = &atomic.Int32{}
	comments = make(chan string, 2)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, 1))
	h = unlockTestHandler(t, st, ghclient.NewInstallationClient(newGitHubClient(t, opts...), testLogger()))
	if engine != nil {
		h.service.RegisterTernClient("tenant-a", "staging", engine)
	}
	return h, comments, posts
}

// rollbackAnswerCase is one terminal answer of the rollback command core and
// the comment it posts.
type rollbackAnswerCase struct {
	name string
	// command adjusts the rollback command the core runs.
	command func(*CommandResult)
	storage func() storage.Storage
	// tern serves the source apply's remote deployment; nil keeps the plan
	// local.
	tern func() tern.Client
	want string
}

// rollbackLockedByAnotherPR is a lock store whose lock another PR holds.
func rollbackLockedByAnotherPR() *rollbackTestLockStore {
	return &rollbackTestLockStore{lock: &storage.Lock{
		DatabaseName: "orders", DatabaseType: storage.DatabaseTypeMySQL,
		Repository: "octocat/other-repo", PullRequest: 7, Owner: "octocat/other-repo#7",
	}}
}

// rollbackAnswersBeforeTheLock are the answers the command gives before it
// takes any lock.
func rollbackAnswersBeforeTheLock() []rollbackAnswerCase {
	return []rollbackAnswerCase{
		{
			name:    "a missing apply ID",
			command: func(c *CommandResult) { c.ApplyID = "" },
			storage: func() storage.Storage { return &rollbackTestStorage{} },
			want:    "Missing Apply ID",
		},
		{
			name:    "an apply that does not exist",
			storage: func() storage.Storage { return &rollbackTestStorage{applies: &rollbackTestApplyStore{}} },
			want:    "Apply Not Found",
		},
		{
			name:    "a lock held by another PR",
			storage: func() storage.Storage { return validRollbackStorage(rollbackLockedByAnotherPR()) },
			want:    "Rollback Blocked",
		},
		{
			name: "a source apply the guardrails reject",
			storage: func() storage.Storage {
				running := completedSourceApply()
				running.State = "running"
				return &rollbackTestStorage{applies: &rollbackTestApplyStore{apply: running}, plans: &rollbackTestPlanStore{}, tasks: &rollbackTestTaskStore{}}
			},
			want: "Rollback Not Allowed",
		},
		{
			name: "a source plan that is missing from storage",
			storage: func() storage.Storage {
				return &rollbackTestStorage{applies: &rollbackTestApplyStore{apply: completedSourceApply()}, plans: &rollbackTestPlanStore{}, tasks: &rollbackTestTaskStore{}}
			},
			want: "source plan 10 not found",
		},
		{
			name: "a source apply that goes missing before the validation",
			storage: func() storage.Storage {
				st := validRollbackStorage(&rollbackTestLockStore{})
				st.applies = &rollbackVanishingApplyStore{apply: completedSourceApply()}
				return st
			},
			want: "Apply Not Found",
		},
	}
}

// rollbackAnswersAfterTheLock are the answers the command gives after it took
// the lock. It releases the lock before it answers.
func rollbackAnswersAfterTheLock() []rollbackAnswerCase {
	return []rollbackAnswerCase{
		{
			name: "a lock another command took while this one acquired it",
			storage: func() storage.Storage {
				return validRollbackStorage(&rollbackTestLockStore{acquireErr: storage.ErrLockHeld})
			},
			want: "Someone else took the lock",
		},
		{
			name: "a rejection at the revalidation after the lock",
			storage: func() storage.Storage {
				st := validRollbackStorage(&rollbackTestLockStore{})
				st.tasks = &rollbackShrinkingTaskStore{tasks: []*storage.Task{latestCompletedSourceTask()}}
				return st
			},
			want: "Rollback Not Allowed",
		},
		{
			name: "a source plan that goes missing after the lock",
			storage: func() storage.Storage {
				st := validRollbackStorage(&rollbackTestLockStore{})
				st.plans = &rollbackVanishingPlanStore{rollbackTestPlanStore: st.plans.(*rollbackTestPlanStore)}
				return st
			},
			want: "source plan 10 not found",
		},
		{
			name: "a rollback plan the engine refuses for good",
			storage: func() storage.Storage {
				st := remotePlanRollbackStorage(&rollbackTestLockStore{})
				st.applies.(*rollbackTestApplyStore).apply.Deployment = "tenant-a"
				st.plans.(*rollbackTestPlanStore).plan.Target = ""
				return st
			},
			want: "missing server-side routing metadata",
		},
		{
			name: "an apply across multiple targets",
			storage: func() storage.Storage {
				st := remotePlanRollbackStorage(&rollbackTestLockStore{})
				for i, target := range []string{"orders-staging", "orders-staging-b", "orders-staging-c", "orders-staging-d"} {
					st.operations = append(st.operations, &storage.ApplyOperation{
						ID: int64(i + 1), ApplyID: 7, Deployment: "tenant-a", Target: target,
						OperationKey: storage.TargetOperationKey(target, ""), OperationKind: storage.ApplyOperationKindWork,
					})
				}
				return st
			},
			want: "Rollback Not Supported",
		},
	}
}

// rollbackAnswersAfterThePlan are the answers the command gives once the
// engine has made the rollback plan, still holding the lock it took. It
// releases the lock before it answers, and nothing has pinned the plan.
func rollbackAnswersAfterThePlan() []rollbackAnswerCase {
	return []rollbackAnswerCase{
		{
			name:    "a rollback plan with nothing to do",
			storage: func() storage.Storage { return rollbackPlannedStorage(&rollbackTestLockStore{}) },
			tern: func() tern.Client {
				return &rollbackPlanTernClient{planResp: &ternv1.PlanResponse{PlanId: "plan-rollback"}}
			},
			want: "Nothing to Rollback",
		},
		{
			name:    "a rollback plan with an engine-blocked change",
			storage: func() storage.Storage { return rollbackPlannedStorage(&rollbackTestLockStore{}) },
			tern:    func() tern.Client { return rollbackPlanOfOneChange("blocked") },
			want:    "Rollback rejected",
		},
		{
			name: "a lock that changed while the plan was made",
			storage: func() storage.Storage {
				return rollbackPlannedStorage(&pinIntentChangedLockStore{rollbackTestLockStore: &rollbackTestLockStore{}})
			},
			tern: func() tern.Client { return rollbackPlanOfOneChange("") },
			want: "is no longer the pending rollback",
		},
		{
			name: "a lock another command took when the plan was pinned",
			storage: func() storage.Storage {
				return rollbackPlannedStorage(&pinLockTakenStore{rollbackTestLockStore: &rollbackTestLockStore{}})
			},
			tern: func() tern.Client { return rollbackPlanOfOneChange("") },
			want: "Someone else took the lock",
		},
	}
}

// rollbackAnswersOfAResumedDelivery are the answers a re-driven delivery gives
// from the plan an earlier attempt pinned. They touch no lock.
func rollbackAnswersOfAResumedDelivery() []rollbackAnswerCase {
	return []rollbackAnswerCase{
		{
			name:    "a re-driven delivery whose pinned plan is not stored",
			command: rollbackResumeCommand,
			storage: func() storage.Storage { return rollbackResumeStorage(&rollbackTestLockStore{}, nil) },
			want:    "is no longer the pending rollback",
		},
		{
			name:    "a re-driven delivery whose lock a newer plan now pins",
			command: rollbackResumeCommand,
			storage: func() storage.Storage {
				newerPin := &storage.Lock{Owner: "octocat/hello-world#1", PendingPlanID: rollbackPendingPlanID("plan-newer")}
				return rollbackResumeStorage(&rollbackTestLockStore{lock: newerPin}, &storage.Plan{ID: 11, PlanIdentifier: "plan-rollback"})
			},
			want: "is no longer the pending rollback",
		},
	}
}

// A rollback that ends with an answer for the PR must not finish its durable
// delivery when GitHub fails to take that answer. Every terminal answer the
// rollback command core posts is covered, including the answers that follow
// the lock the command took, which it has already released, and the answers a
// re-driven delivery gives from the plan an earlier attempt pinned.
//
// Under the durable driver, GitHub answering the post with a 503 keeps the
// delivery retryable, and running the command again posts the answer once. A
// listen-only repository and a synchronous run end the command either way,
// since nothing is written there and nothing re-drives a synchronous run.
func TestRollbackCommandCoreAnswersSurviveAFailedGitHubPost(t *testing.T) {
	cases := slices.Concat(rollbackAnswersBeforeTheLock(), rollbackAnswersAfterTheLock(),
		rollbackAnswersAfterThePlan(), rollbackAnswersOfAResumedDelivery())
	modes := []struct {
		name       string
		durable    bool
		listenOnly bool
	}{
		{name: "durable run re-drives the answer", durable: true},
		{name: "listen-only repository ends the command", durable: true, listenOnly: true},
		{name: "synchronous run ends the command"},
	}
	for _, tc := range cases {
		for _, mode := range modes {
			t.Run(tc.name+"/"+mode.name, func(t *testing.T) {
				var engine tern.Client
				if tc.tern != nil {
					engine = tc.tern()
				}
				h, comments, posts := rollbackAnswerHandler(t, tc.storage(), engine, mode.listenOnly)
				command := rollbackCommand()
				command.SuppressRetryComments = mode.durable
				if tc.command != nil {
					tc.command(&command)
				}

				retry, err := h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", command)

				if !mode.durable || mode.listenOnly {
					require.NoError(t, err)
					assert.False(t, retry, "nothing re-drives this run, so the command ends")
					assert.Empty(t, comments)
					return
				}
				require.ErrorIs(t, err, errAnswerNotPosted)
				assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
				assert.Empty(t, comments)

				retry, err = h.rollbackCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", command)

				require.NoError(t, err)
				assert.False(t, retry, "the answer landed, so the delivery is done")
				assert.Contains(t, requireComment(t, comments, "re-driven rollback answer"), tc.want)
				assert.Empty(t, comments, "the answer is posted once")
				assert.EqualValues(t, 2, posts.Load())
			})
		}
	}
}

package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// unlockAnswerCase is an unlock that ends by refusing to release a lock: the
// state it runs against, the command, and a line of the answer it posts.
type unlockAnswerCase struct {
	name    string
	command CommandResult
	serve   func(t *testing.T, mux *http.ServeMux)
	locks   func(issuedAt time.Time) *unlockTestLockStore
	applies storage.ApplyStore
	want    string
}

func unlockAnswerCases() []unlockAnswerCase {
	return append(unlockAnswerCasesBeforeRelease(), unlockAnswerCasesAtRelease()...)
}

// unlockAnswerCasesBeforeRelease are the refusals reached before any release is
// attempted.
func unlockAnswerCasesBeforeRelease() []unlockAnswerCase {
	return []unlockAnswerCase{
		{
			name:    "a force unlock in a repository with no config",
			command: CommandResult{Action: action.Unlock, Force: true},
			serve:   func(t *testing.T, mux *http.ServeMux) { serveConfiglessRepo(t, mux) },
			locks:   func(time.Time) *unlockTestLockStore { return &unlockTestLockStore{} },
			applies: &noActiveAppliesStore{},
			want:    "Failed to infer database for force unlock",
		},
		{
			name:    "a force unlock of a lock another PR holds",
			command: CommandResult{Action: action.Unlock, Force: true, Database: "orders"},
			locks: func(time.Time) *unlockTestLockStore {
				return &unlockTestLockStore{locks: []*storage.Lock{{
					DatabaseName: "orders",
					DatabaseType: storage.DatabaseTypeMySQL,
					Repository:   "octocat/other-repo",
					PullRequest:  7,
					Owner:        "octocat/other-repo#7",
				}}}
			},
			applies: &noActiveAppliesStore{},
			want:    "held by octocat/other-repo#7",
		},
		{
			name:    "a command older than every lock it matched",
			command: CommandResult{Action: action.Unlock, Force: true, Database: "orders"},
			locks: func(issuedAt time.Time) *unlockTestLockStore {
				return &unlockTestLockStore{locks: []*storage.Lock{{
					DatabaseName: "orders",
					DatabaseType: storage.DatabaseTypeMySQL,
					Owner:        "cli:someone@host",
					CreatedAt:    issuedAt.Add(time.Minute),
				}}}
			},
			applies: &noActiveAppliesStore{},
			want:    "acquired after the command was received",
		},
		{
			name:    "a PR that holds no lock",
			command: CommandResult{Action: action.Unlock},
			locks:   func(time.Time) *unlockTestLockStore { return &unlockTestLockStore{} },
			applies: &noActiveAppliesStore{},
			want:    "No Locks Found",
		},
		{
			name:    "a lock an active apply protects",
			command: CommandResult{Action: action.Unlock},
			locks: func(time.Time) *unlockTestLockStore {
				return &unlockTestLockStore{locks: []*storage.Lock{prOwnedOrdersLock()}}
			},
			applies: &activeApplyStore{},
			want:    "apply-123",
		},
	}
}

// unlockAnswerCasesAtRelease are the refusals reached because a release was
// attempted and the lock stayed held or was already gone.
func unlockAnswerCasesAtRelease() []unlockAnswerCase {
	return []unlockAnswerCase{
		{
			name:    "a lock a stopped apply still holds when the release is attempted",
			command: CommandResult{Action: action.Unlock},
			locks: func(time.Time) *unlockTestLockStore {
				return &unlockTestLockStore{
					locks: []*storage.Lock{prOwnedOrdersLock()},
					releaseErrs: map[string]error{"orders": &storage.LockInUseError{
						LockID: 1,
						Apply:  &storage.Apply{ApplyIdentifier: "apply-456", Environment: "staging", State: state.Apply.Stopped},
					}},
				}
			},
			applies: &noActiveAppliesStore{},
			want:    "Apply `apply-456` is stopped and still holds this lock",
		},
		{
			name:    "a lock acquired again after the command was vetted",
			command: CommandResult{Action: action.Unlock},
			locks: func(time.Time) *unlockTestLockStore {
				return &unlockTestLockStore{
					locks:       []*storage.Lock{prOwnedOrdersLock()},
					releaseErrs: map[string]error{"orders": storage.ErrLockIntentChanged},
				}
			},
			applies: &noActiveAppliesStore{},
			want:    "At least one current lock",
		},
		{
			name:    "every matched lock released by a concurrent unlock",
			command: CommandResult{Action: action.Unlock},
			locks: func(time.Time) *unlockTestLockStore {
				return &unlockTestLockStore{
					locks:       []*storage.Lock{prOwnedOrdersLock()},
					releaseErrs: map[string]error{"orders": storage.ErrLockNotFound},
				}
			},
			applies: &noActiveAppliesStore{},
			want:    "Locks Already Released",
		},
	}
}

// commentWriteRefusingTransport refuses every PR comment post with err, as the
// listen-only guard does, and sends every read to the fake GitHub.
type commentWriteRefusingTransport struct{ err error }

func (t commentWriteRefusingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPost {
		return nil, t.err
	}
	return http.DefaultTransport.RoundTrip(req)
}

// unlockAnswerRun is one unlock against a fake GitHub, with its handler, its
// lock storage and the comments GitHub took.
type unlockAnswerRun struct {
	h         *Handler
	storage   *unlockTestStorage
	lockStore *unlockTestLockStore
	events    *answerRecordingEvents
	comments  chan string
	posts     *atomic.Int32
	issuedAt  time.Time
	command   CommandResult
	// commentRoute, when set, answers comment posts in place of the
	// mode's failing poster.
	commentRoute *atomic.Pointer[commentHandler]
}

// commentHandler answers one comment post, given its body.
type commentHandler = func(w http.ResponseWriter, req *http.Request, body string)

// unlockAnswerMode is how the unlock runs: by the durable driver or
// synchronously, how many comment posts GitHub answers with a 503 before it
// takes one, and whether the repository is listen-only.
type unlockAnswerMode struct {
	durable    bool
	failures   int
	listenOnly bool
}

func (tc unlockAnswerCase) run(t *testing.T, mode unlockAnswerMode) *unlockAnswerRun {
	t.Helper()
	client, mux := setupGitHubServer(t)
	if tc.serve != nil {
		tc.serve(t, mux)
	}
	comments := make(chan string, 2)
	posts := &atomic.Int32{}
	route := &atomic.Pointer[commentHandler]{}
	poster := failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, mode.failures)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		handle := route.Load()
		if handle == nil {
			poster(w, r)
			return
		}
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.Unmarshal(raw, &body))
		r.Body = io.NopCloser(bytes.NewReader(raw))
		(*handle)(w, r, body.Body)
	})
	if mode.listenOnly {
		err := fmt.Errorf("POST create_issue_comment for octocat/hello-world: %w", ghclient.ErrListenOnlyRepository)
		client = newFakeGitHubClient(t, client.BaseURL(), gh.WithTransport(commentWriteRefusingTransport{err: err}))
	}
	issuedAt := time.Now()
	lockStore := tc.locks(issuedAt)
	events := &answerRecordingEvents{}
	st := &unlockTestStorage{locks: lockStore, applies: tc.applies}
	command := tc.command
	command.SuppressRetryComments = mode.durable
	if mode.durable {
		st.events = events
		command.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
		command.DeliveryID = command.Delivery.DeliveryID
	}
	return &unlockAnswerRun{
		h:            unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger())),
		storage:      st,
		lockStore:    lockStore,
		events:       events,
		comments:     comments,
		posts:        posts,
		issuedAt:     issuedAt,
		command:      command,
		commentRoute: route,
	}
}

func (r *unlockAnswerRun) unlock(t *testing.T) (bool, error) {
	t.Helper()
	return r.h.unlockCommandCore(t.Context(), r.issuedAt, "octocat/hello-world", 1, 12345, "testuser", r.command)
}

// reDrive runs the unlock as the durable driver runs the next attempt at the
// same delivery: through runDurableCommandCore, which posts an answer the
// earlier attempt recorded instead of running the command again.
func (r *unlockAnswerRun) reDrive(t *testing.T) (bool, error) {
	t.Helper()
	core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.unlockCommandCore(ctx, r.issuedAt, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	}
	return r.h.runDurableCommandCore(t.Context(), core, durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser", result: r.command})
}

// freeEveryLock changes the state the unlock decided against, as happens
// between attempts: the PR now holds one lock nothing protects, which an unlock
// run again would release.
func (r *unlockAnswerRun) freeEveryLock() {
	r.storage.applies = &noActiveAppliesStore{}
	r.lockStore.locks = []*storage.Lock{prOwnedOrdersLock()}
	r.lockStore.releaseErrs = nil
}

// An unlock that ends by refusing to release a lock posts its refusal as the
// command's answer. When GitHub fails to take that answer with a 503, the
// durable core asks for a re-drive instead of completing the delivery with
// nothing on the PR. The refusal was recorded on the delivery before its post,
// so the re-drive posts it once and does not run the unlock again, even though
// by then the PR holds a lock nothing protects: the operator was told no, and
// the lock must not be released on its own minutes later. Run synchronously,
// or on a listen-only repository, nothing re-drives the command, so it ends
// after the one post.
func TestUnlockCommandCoreAnswerIsRedrivenWhenGitHubRefusesIt(t *testing.T) {
	for _, tc := range unlockAnswerCases() {
		t.Run(tc.name+"/durable 503 then lands", func(t *testing.T) {
			run := tc.run(t, unlockAnswerMode{durable: true, failures: 1})

			retry, err := run.unlock(t)

			require.Error(t, err)
			assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			assert.Empty(t, run.comments)
			assert.Empty(t, run.lockStore.released, "the refusal releases nothing")
			run.freeEveryLock()

			retry, err = run.reDrive(t)

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			body := requireComment(t, run.comments, "re-driven unlock answer")
			assert.Contains(t, body, tc.want)
			assert.Empty(t, run.comments, "the answer is posted once")
			assert.EqualValues(t, 2, run.posts.Load())
			assert.Empty(t, run.lockStore.released, "the re-drive posts the refusal and does not run the unlock again")
			assert.Equal(t, []string{body}, run.events.recorded, "the refusal is recorded once, before its first post, and the re-drive posts it")
		})

		t.Run(tc.name+"/synchronous 503", func(t *testing.T) {
			run := tc.run(t, unlockAnswerMode{failures: 1})

			retry, err := run.unlock(t)

			require.NoError(t, err)
			assert.False(t, retry, "nothing re-drives a command run synchronously")
			assert.Empty(t, run.comments)
			assert.EqualValues(t, 1, run.posts.Load())
		})

		t.Run(tc.name+"/listen-only repository", func(t *testing.T) {
			run := tc.run(t, unlockAnswerMode{durable: true, listenOnly: true})

			retry, err := run.unlock(t)

			require.NoError(t, err)
			assert.False(t, retry, "SchemaBot never writes to a listen-only repository, so there is nothing to post again")
			assert.Empty(t, run.comments)
			assert.Zero(t, run.posts.Load())
		})

		t.Run(tc.name+"/durable post lands", func(t *testing.T) {
			run := tc.run(t, unlockAnswerMode{durable: true})

			retry, err := run.unlock(t)

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Contains(t, requireComment(t, run.comments, "unlock answer"), tc.want)
			assert.Empty(t, run.comments, "the command is answered once")
		})
	}
}

// The PR holds two locks. The unlock releases orders and keeps payments for a
// stopped apply. The success and the refusal are one recorded answer, which
// GitHub refuses once with a 503. Before the re-drive the stopped apply is
// cancelled and payments is released elsewhere, so an unlock run again would
// find no locks and answer No Locks Found. The re-drive instead posts the
// answer the first attempt recorded, and touches neither lock.
func TestUnlockCommandCoreReDrivesTheRefusalOfAMixedPassAsRecorded(t *testing.T) {
	payments := prOwnedOrdersLock()
	payments.DatabaseName = "payments"
	tc := unlockAnswerCase{
		command: CommandResult{Action: action.Unlock},
		locks: func(time.Time) *unlockTestLockStore {
			return &unlockTestLockStore{
				locks: []*storage.Lock{prOwnedOrdersLock(), payments},
				releaseErrs: map[string]error{"payments": &storage.LockInUseError{
					LockID: 2,
					Apply:  &storage.Apply{ApplyIdentifier: "apply-456", Environment: "staging", State: state.Apply.Stopped},
				}},
			}
		},
		applies: &noActiveAppliesStore{},
	}
	run := tc.run(t, unlockAnswerMode{durable: true})
	refused := &atomic.Int32{}
	record := commentRecorder(t, run.comments)
	run.serveComments(func(w http.ResponseWriter, r *http.Request, body string) {
		if strings.Contains(body, "Cannot Unlock") && refused.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		record(w, r)
	})

	retry, err := run.unlock(t)

	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry)
	assert.Empty(t, run.comments)
	assert.Equal(t, []string{"orders"}, run.lockStore.released)
	run.lockStore.locks = nil

	retry, err = run.reDrive(t)

	require.NoError(t, err)
	assert.False(t, retry)
	body := requireComment(t, run.comments, "the re-driven answer")
	assert.Contains(t, body, "Lock Released")
	assert.Contains(t, body, "orders")
	assert.Contains(t, body, "Apply `apply-456` is stopped and still holds this lock")
	assert.NotContains(t, body, "No Locks Found")
	assert.Empty(t, run.comments, "the success and the refusal are one comment")
	assert.Equal(t, []string{"orders"}, run.lockStore.released, "the re-drive releases nothing")
	assert.Equal(t, []string{body}, run.events.recorded)
}

// Two locks kept for stopped applies end the unlock with two refusals. They go
// out as one comment, recorded once, so a re-drive cannot post the first one
// again after GitHub took it and refused the second.
func TestUnlockCommandCoreRefusesSeveralKeptLocksInOneComment(t *testing.T) {
	payments := prOwnedOrdersLock()
	payments.DatabaseName = "payments"
	stopped := func(id string) error {
		return &storage.LockInUseError{Apply: &storage.Apply{ApplyIdentifier: id, Environment: "staging", State: state.Apply.Stopped}}
	}
	tc := unlockAnswerCase{
		command: CommandResult{Action: action.Unlock},
		locks: func(time.Time) *unlockTestLockStore {
			return &unlockTestLockStore{
				locks:       []*storage.Lock{prOwnedOrdersLock(), payments},
				releaseErrs: map[string]error{"orders": stopped("apply-1"), "payments": stopped("apply-2")},
			}
		},
		applies: &noActiveAppliesStore{},
	}
	run := tc.run(t, unlockAnswerMode{durable: true, failures: 1})

	retry, err := run.unlock(t)
	require.ErrorIs(t, err, errAnswerNotPosted)
	require.True(t, retry)
	retry, err = run.reDrive(t)

	require.NoError(t, err)
	assert.False(t, retry)
	body := requireComment(t, run.comments, "the refusals")
	assert.Contains(t, body, "Apply `apply-1` is stopped")
	assert.Contains(t, body, "Apply `apply-2` is stopped")
	assert.Empty(t, run.comments, "both refusals are one comment")
	assert.EqualValues(t, 2, run.posts.Load(), "one failed post and one that landed")
}

// serveComments replaces the fake GitHub's comment route with handle, which
// gets each post's body.
func (r *unlockAnswerRun) serveComments(handle commentHandler) {
	r.commentRoute.Store(&handle)
}

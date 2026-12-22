package webhook

import (
	"fmt"
	"net/http"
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
	lockStore *unlockTestLockStore
	comments  chan string
	posts     *atomic.Int32
	issuedAt  time.Time
	command   CommandResult
}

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
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, mode.failures))
	if mode.listenOnly {
		err := fmt.Errorf("POST create_issue_comment for octocat/hello-world: %w", ghclient.ErrListenOnlyRepository)
		client = newFakeGitHubClient(t, client.BaseURL(), gh.WithTransport(commentWriteRefusingTransport{err: err}))
	}
	issuedAt := time.Now()
	lockStore := tc.locks(issuedAt)
	st := &unlockTestStorage{locks: lockStore, applies: tc.applies}
	command := tc.command
	command.SuppressRetryComments = mode.durable
	return &unlockAnswerRun{
		h:         unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger())),
		lockStore: lockStore,
		comments:  comments,
		posts:     posts,
		issuedAt:  issuedAt,
		command:   command,
	}
}

func (r *unlockAnswerRun) unlock(t *testing.T) (bool, error) {
	t.Helper()
	return r.h.unlockCommandCore(t.Context(), r.issuedAt, "octocat/hello-world", 1, 12345, "testuser", r.command)
}

// An unlock that ends by refusing to release a lock posts its refusal as the
// command's answer. When GitHub fails to take that answer with a 503, the
// durable core asks for a re-drive instead of completing the delivery with
// nothing on the PR. The re-drive reads the same state, releases nothing again
// and posts the answer once. Run synchronously, or on a listen-only repository,
// nothing re-drives the command, so it ends after the one post.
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
			assert.Empty(t, run.lockStore.released, "the refusal releases nothing, so a re-drive is safe")

			retry, err = run.unlock(t)

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			assert.Contains(t, requireComment(t, run.comments, "re-driven unlock answer"), tc.want)
			assert.Empty(t, run.comments, "the answer is posted once")
			assert.EqualValues(t, 2, run.posts.Load())
			assert.Empty(t, run.lockStore.released, "the refusal releases nothing")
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

package webhook

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
)

// durableWebhookTestDeadline bounds waits for async driver work in these
// unit tests so a hang fails fast instead of stalling the suite.
const durableWebhookTestDeadline = 5 * time.Second

type durableWebhookTestStorage struct {
	emptyStorage
	webhookEvents storage.WebhookEventStore
	locks         storage.LockStore
	applies       storage.ApplyStore
	plans         storage.PlanStore
	settings      storage.SettingsStore
	controls      storage.ControlRequestStore
	overrides     storage.FreezeOverrideStore
	applyLogs     storage.ApplyLogStore
	checks        storage.CheckStore
	applyComments storage.ApplyCommentStore
}

// Checks falls back to the embedded emptyStorage store when a test leaves it
// unset; a test that has a command write check rows sets its own.
func (s *durableWebhookTestStorage) Checks() storage.CheckStore {
	if s.checks != nil {
		return s.checks
	}
	return s.emptyStorage.Checks()
}

// ApplyComments serves the tracked comment store a test sets, for commands
// that post a tracked progress comment.
func (s *durableWebhookTestStorage) ApplyComments() storage.ApplyCommentStore {
	return s.applyComments
}

// ApplyLogs serves the apply log store a test sets, for commands that record
// an apply log, such as a release answered while its latch is pending.
func (s *durableWebhookTestStorage) ApplyLogs() storage.ApplyLogStore { return s.applyLogs }

// Plans serves the plan store a test sets, for commands that load a stored
// plan, such as rollback-confirm loading the plan its lock pins.
func (s *durableWebhookTestStorage) Plans() storage.PlanStore { return s.plans }

func (s *durableWebhookTestStorage) WebhookEvents() storage.WebhookEventStore {
	return s.webhookEvents
}

func (s *durableWebhookTestStorage) ControlRequests() storage.ControlRequestStore {
	return s.controls
}

func (s *durableWebhookTestStorage) FreezeOverrides() storage.FreezeOverrideStore {
	return s.overrides
}

// Locks and Applies fall back to the embedded emptyStorage stores when a test
// leaves the optional fields unset, so harnesses that only exercise the inbox
// keep working non-nil stores instead of panicking on a nil interface.
func (s *durableWebhookTestStorage) Locks() storage.LockStore {
	if s.locks != nil {
		return s.locks
	}
	return s.emptyStorage.Locks()
}

func (s *durableWebhookTestStorage) Applies() storage.ApplyStore {
	if s.applies != nil {
		return s.applies
	}
	return s.emptyStorage.Applies()
}

// TestDurableWebhookTestStorageDefaults pins the shared-fixture contract: a
// zero-value durableWebhookTestStorage must hand back working no-op stores for
// every accessor, so harnesses that leave optional fields unset never see a
// nil interface inside a driver goroutine.
func TestDurableWebhookTestStorageDefaults(t *testing.T) {
	s := &durableWebhookTestStorage{}
	require.NotNil(t, s.Locks())
	require.NotNil(t, s.Applies())
	require.NotNil(t, s.Checks())
}

func (s *durableWebhookTestStorage) Settings() storage.SettingsStore {
	return s.settings
}

type recordingWebhookEventStore struct {
	mu     sync.Mutex
	nextID int64
	events map[string]*storage.WebhookEvent
}

func newRecordingWebhookEventStore() *recordingWebhookEventStore {
	return &recordingWebhookEventStore{events: make(map[string]*storage.WebhookEvent)}
}

func (s *recordingWebhookEventStore) Create(_ context.Context, event *storage.WebhookEvent) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := event.Provider + ":" + event.DeliveryID
	if existing, ok := s.events[key]; ok {
		// Mirror the real store's duplicate-GUID branch: terminal rows are
		// reopened as fresh pending deliveries; live rows dedup.
		if existing.State == storage.WebhookEventFailed || existing.State == storage.WebhookEventFailedPermanent ||
			existing.State == storage.WebhookEventCompleted || existing.State == storage.WebhookEventSuperseded {
			existing.State = storage.WebhookEventPending
			existing.Attempts = 0
			existing.Reopens++
			existing.Payload = append([]byte(nil), event.Payload...)
			existing.LeaseOwner = ""
			existing.LeaseToken = ""
			existing.LeaseExpiresAt = nil
			existing.RetryAfter = nil
			existing.StartedAt = nil
			existing.CompletedAt = nil
			return true, nil
		}
		return false, nil
	}
	// Mirror the real store's insert contract: a fresh insert populates the
	// caller's event.ID, while the reopen branch above leaves it zero — the
	// discriminator callers use to tell the two apart.
	s.nextID++
	event.ID = s.nextID
	copy := *event
	copy.Payload = append([]byte(nil), event.Payload...)
	if copy.State == "" {
		copy.State = storage.WebhookEventPending
	}
	// Mirror the real store's updated_at, which every insert stamps. A test
	// that seeds an older write time keeps it.
	if copy.UpdatedAt.IsZero() {
		copy.UpdatedAt = time.Now()
	}
	s.events[key] = &copy
	return true, nil
}

func (s *recordingWebhookEventStore) GetByDeliveryID(_ context.Context, provider, deliveryID string) (*storage.WebhookEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	event := s.events[provider+":"+deliveryID]
	if event == nil {
		return nil, nil
	}
	copy := *event
	copy.Payload = append([]byte(nil), event.Payload...)
	return &copy, nil
}

func (s *recordingWebhookEventStore) HasEventForHead(_ context.Context, provider, repository string, pullRequest int, headSHA string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, event := range s.events {
		if event.Provider == provider && event.Repository == repository &&
			event.PullRequest == pullRequest && event.HeadSHA == headSHA &&
			event.Event == "pull_request" && isAutoPlannablePullRequestAction(event.Action) &&
			event.State != storage.WebhookEventSuperseded &&
			(event.State != storage.WebhookEventFailed || failedOrganicRowInCoolOff(event)) {
			return true, nil
		}
	}
	return false, nil
}

// failedOrganicRowInCoolOff mirrors the real store's rule for a failed row:
// only an organic delivery that failed less than
// storage.WebhookEventFailedCoverageCoolOff ago still covers its head. A row
// without a completion time is measured from its last write, as the real
// query's COALESCE(completed_at, updated_at) does.
func failedOrganicRowInCoolOff(event *storage.WebhookEvent) bool {
	if strings.HasPrefix(event.DeliveryID, storage.SynthesizedWebhookDeliveryIDPrefix) {
		return false
	}
	failedAt := event.UpdatedAt
	if event.CompletedAt != nil {
		failedAt = *event.CompletedAt
	}
	return time.Since(failedAt) < storage.WebhookEventFailedCoverageCoolOff
}

func (s *recordingWebhookEventStore) FindNext(context.Context, string, time.Duration) (*storage.WebhookEvent, error) {
	return nil, errors.New("FindNext not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) Heartbeat(context.Context, int64, string, time.Duration) error {
	return errors.New("Heartbeat not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkCompleted(context.Context, int64, string) error {
	return errors.New("MarkCompleted not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkSuperseded(context.Context, int64, string) error {
	return errors.New("MarkSuperseded not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkFailed(context.Context, int64, string, string, *time.Time) error {
	return errors.New("MarkFailed not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkFailedUncharged(context.Context, int64, string, string, time.Time) error {
	return errors.New("MarkFailedUncharged not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) RecordQuotaWaitNote(context.Context, int64, string) (bool, error) {
	return false, errors.New("RecordQuotaWaitNote not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) RecordCommandPlan(context.Context, int64, string, storage.WebhookCommandPlan) error {
	return errors.New("RecordCommandPlan not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) ClearCommandPlan(context.Context, int64, string) error {
	return errors.New("ClearCommandPlan not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) RecordCommandAnswer(context.Context, int64, string, string) error {
	return errors.New("RecordCommandAnswer not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkCommandCommentPosting(context.Context, int64, string, storage.WebhookCommandCommentKind) error {
	return errors.New("MarkCommandCommentPosting not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkCommandCommentPosted(context.Context, int64, string, int64) error {
	return errors.New("MarkCommandCommentPosted not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkCommandHandedOver(context.Context, int64, string) error {
	return errors.New("MarkCommandHandedOver not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) MarkFailedPermanent(context.Context, int64, string, string) error {
	return errors.New("MarkFailedPermanent not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) Release(context.Context, int64, string) error {
	return errors.New("Release not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) HasCoveringSuccessor(context.Context, *storage.WebhookEvent) (bool, error) {
	return false, errors.New("HasCoveringSuccessor not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) SupersedeIfCovered(context.Context, *storage.WebhookEvent) (bool, error) {
	return false, errors.New("SupersedeIfCovered not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) InboxStats(context.Context) (*storage.WebhookInboxStats, error) {
	return nil, errors.New("InboxStats not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) DeleteTerminalOlderThan(_ context.Context, _ time.Duration, _ int, after storage.WebhookEventPurgeCursor) (int64, storage.WebhookEventPurgeCursor, error) {
	return 0, after, errors.New("DeleteTerminalOlderThan not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) CountTerminalOlderThan(context.Context, time.Duration) (int64, error) {
	return 0, errors.New("CountTerminalOlderThan not implemented by recordingWebhookEventStore")
}

func (s *recordingWebhookEventStore) TerminateStuckProcessing(_ context.Context, reason string) ([]*storage.WebhookEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	var terminated []*storage.WebhookEvent
	for _, event := range s.events {
		leaseExpired := event.LeaseExpiresAt != nil && !event.LeaseExpiresAt.After(now)
		if event.State == storage.WebhookEventProcessing && leaseExpired &&
			event.Attempts >= storage.MaxWebhookEventAttempts {
			// The caller gets the row as it was before the update.
			before := *event
			event.State = storage.WebhookEventFailed
			event.LastError = reason
			event.LeaseOwner = ""
			event.LeaseToken = ""
			event.LeaseExpiresAt = nil
			event.RetryAfter = nil
			// Mirror the real SQL's completed_at = COALESCE(completed_at, NOW()).
			if event.CompletedAt == nil {
				completedAt := now
				event.CompletedAt = &completedAt
			}
			terminated = append(terminated, &before)
		}
	}
	return terminated, nil
}

func TestDurablePullRequestWebhookQueuesAndAcks(t *testing.T) {
	events := newRecordingWebhookEventStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	service := api.New(&durableWebhookTestStorage{webhookEvents: events}, &api.ServerConfig{}, nil, logger)
	clientFactory := &fakeClientFactory{forInstallationStarted: make(chan struct{})}
	h := NewHandler(service, clientFactory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "opened", headSHA: "head-sha"}, nil)
	req.Header.Set(headerDeliveryID, "delivery-1")
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	require.JSONEq(t, `{"message":"auto-plan queued"}`, rr.Body.String())
	event, err := events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "delivery-1")
	require.NoError(t, err)
	require.NotNil(t, event)
	require.Equal(t, "pull_request", event.Event)
	require.Equal(t, "opened", event.Action)
	require.Equal(t, "octocat/hello-world", event.Repository)
	require.Equal(t, 1, event.PullRequest)
	require.Equal(t, "head-sha", event.HeadSHA)
	require.Equal(t, "12345", event.TenantID)
	require.NotEmpty(t, event.Payload)

	select {
	case <-clientFactory.forInstallationStarted:
		require.FailNow(t, "durable request path should not create a GitHub client")
	default:
	}
}

func TestDurablePullRequestWebhookCanonicalizesRepository(t *testing.T) {
	events := newRecordingWebhookEventStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	service := api.New(&durableWebhookTestStorage{webhookEvents: events}, &api.ServerConfig{
		Repos: map[string]api.RepoConfig{"mixedcase/sample-repo": {}},
	}, nil, logger)
	h := NewHandler(service, &fakeClientFactory{}, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action: "opened", repo: "MixedCase/Sample-Repo", headSHA: "MixedCaseSHA", headRef: "MixedCaseBranch",
	}, nil)
	req.Header.Set(headerDeliveryID, "mixed-case-pull-request")
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	require.JSONEq(t, `{"message":"auto-plan queued"}`, rr.Body.String())
	event, err := events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "mixed-case-pull-request")
	require.NoError(t, err)
	require.NotNil(t, event)
	assert.Equal(t, "mixedcase/sample-repo", event.Repository)
	assert.Equal(t, "mixedcase/sample-repo#1", fmt.Sprintf("%s#%d", event.Repository, event.PullRequest))
	assert.Equal(t, "MixedCaseSHA", event.HeadSHA)

	var payload pullRequestPayload
	require.NoError(t, json.Unmarshal(event.Payload, &payload))
	assert.Equal(t, "MixedCaseBranch", payload.PullRequest.Head.Ref)
}

func TestDurablePullRequestWebhookDeduplicatesDelivery(t *testing.T) {
	events := newRecordingWebhookEventStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	service := api.New(&durableWebhookTestStorage{webhookEvents: events}, &api.ServerConfig{}, nil, logger)
	h := NewHandler(service, &fakeClientFactory{}, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())

	for range 2 {
		req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "synchronize"}, nil)
		req.Header.Set(headerDeliveryID, "delivery-1")
		rr := httptest.NewRecorder()

		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
	}

	events.mu.Lock()
	defer events.mu.Unlock()
	require.Len(t, events.events, 1)
}

// scriptedWebhookEventStore feeds queued events to the driver claim path and
// records terminal outcomes so tests can assert on MarkCompleted/MarkFailed.
type scriptedWebhookEventStore struct {
	recordingWebhookEventStore

	queueMu      sync.Mutex
	queue        []*storage.WebhookEvent
	nextID       int64
	heartbeatErr error

	// coveringSuccessor makes HasCoveringSuccessor report every claimed
	// auto-plannable pull_request event as having a covering successor, so
	// tests can exercise the live-head confirmation and supersede paths.
	coveringSuccessor bool
	// coveringSuccessorErr is returned by HasCoveringSuccessor so tests can
	// exercise the driver's fail-open (process anyway) probe-error path.
	coveringSuccessorErr error
	// coveringSuccessorCalls counts HasCoveringSuccessor invocations so
	// tests can assert the driver only probes auto-plannable pull_request
	// claims.
	coveringSuccessorCalls int
	// supersedeCovered makes SupersedeIfCovered report every claimed
	// auto-plannable pull_request event as covered by a newer delivery, so
	// tests can exercise the driver's superseded claim path.
	supersedeCovered bool
	// supersedeErr is returned by SupersedeIfCovered so tests can exercise
	// the driver's fail-open (process anyway) coalescing-error path.
	supersedeErr error
	// supersedeCalls counts SupersedeIfCovered invocations so tests can
	// assert the guarded write only runs after live-head confirmation.
	supersedeCalls int

	// Optional injected finish errors, returned before the corresponding
	// outcome channel send so tests can exercise the storage-failure paths.
	markCompletedErr       error
	markFailedErr          error
	markSupersededErr      error
	markFailedPermanentErr error
	releaseErr             error
	recordQuotaWaitNoteErr error

	// quotaWaitNoted holds the row ids whose quota wait note is recorded.
	quotaWaitNoted map[int64]bool

	completed       chan scriptedWebhookOutcome
	superseded      chan scriptedWebhookOutcome
	failed          chan scriptedWebhookFailure
	failedUncharged chan scriptedWebhookFailure
	failedPermanent chan scriptedWebhookPermanentFailure
	released        chan scriptedWebhookOutcome
}

type scriptedWebhookOutcome struct {
	id         int64
	leaseToken string
}

type scriptedWebhookFailure struct {
	id         int64
	leaseToken string
	errMsg     string
	retryAfter *time.Time
}

type scriptedWebhookPermanentFailure struct {
	id         int64
	leaseToken string
	errMsg     string
}

func newScriptedWebhookEventStore(queue ...*storage.WebhookEvent) *scriptedWebhookEventStore {
	return &scriptedWebhookEventStore{
		recordingWebhookEventStore: *newRecordingWebhookEventStore(),
		queue:                      queue,
		completed:                  make(chan scriptedWebhookOutcome, 8),
		superseded:                 make(chan scriptedWebhookOutcome, 8),
		failed:                     make(chan scriptedWebhookFailure, 8),
		failedUncharged:            make(chan scriptedWebhookFailure, 8),
		failedPermanent:            make(chan scriptedWebhookPermanentFailure, 8),
		released:                   make(chan scriptedWebhookOutcome, 8),
	}
}

func (s *scriptedWebhookEventStore) FindNext(_ context.Context, owner string, _ time.Duration) (*storage.WebhookEvent, error) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()

	if len(s.queue) == 0 {
		return nil, nil
	}
	event := s.queue[0]
	s.queue = s.queue[1:]
	s.nextID++
	claimed := *event
	if claimed.ID == 0 {
		claimed.ID = s.nextID
	}
	claimed.LeaseOwner = owner
	claimed.LeaseToken = fmt.Sprintf("token-%d", claimed.ID)
	claimed.Attempts = event.Attempts + 1
	// Mirror the real claim contract: the claim consumes retry_after and the
	// returned event carries ClaimableSince, the later of receipt and the
	// consumed not-before time.
	claimed.ClaimableSince = claimed.ReceivedAt
	if claimed.RetryAfter != nil && claimed.RetryAfter.After(claimed.ClaimableSince) {
		claimed.ClaimableSince = *claimed.RetryAfter
	}
	claimed.RetryAfter = nil
	return &claimed, nil
}

func (s *scriptedWebhookEventStore) Heartbeat(context.Context, int64, string, time.Duration) error {
	return s.heartbeatErr
}

func (s *scriptedWebhookEventStore) HasCoveringSuccessor(context.Context, *storage.WebhookEvent) (bool, error) {
	s.queueMu.Lock()
	s.coveringSuccessorCalls++
	s.queueMu.Unlock()
	if s.coveringSuccessorErr != nil {
		return false, s.coveringSuccessorErr
	}
	return s.coveringSuccessor, nil
}

func (s *scriptedWebhookEventStore) SupersedeIfCovered(_ context.Context, event *storage.WebhookEvent) (bool, error) {
	s.queueMu.Lock()
	s.supersedeCalls++
	s.queueMu.Unlock()
	if s.supersedeErr != nil {
		return false, s.supersedeErr
	}
	if !s.supersedeCovered {
		return false, nil
	}
	event.State = storage.WebhookEventSuperseded
	return true, nil
}

func (s *scriptedWebhookEventStore) MarkCompleted(_ context.Context, id int64, leaseToken string) error {
	if s.markCompletedErr != nil {
		return s.markCompletedErr
	}
	s.completed <- scriptedWebhookOutcome{id: id, leaseToken: leaseToken}
	return nil
}

func (s *scriptedWebhookEventStore) MarkSuperseded(_ context.Context, id int64, leaseToken string) error {
	if s.markSupersededErr != nil {
		return s.markSupersededErr
	}
	s.superseded <- scriptedWebhookOutcome{id: id, leaseToken: leaseToken}
	return nil
}

func (s *scriptedWebhookEventStore) MarkFailed(_ context.Context, id int64, leaseToken string, errMsg string, retryAfter *time.Time) error {
	if s.markFailedErr != nil {
		return s.markFailedErr
	}
	s.failed <- scriptedWebhookFailure{id: id, leaseToken: leaseToken, errMsg: errMsg, retryAfter: retryAfter}
	return nil
}

func (s *scriptedWebhookEventStore) MarkFailedUncharged(_ context.Context, id int64, leaseToken string, errMsg string, retryAfter time.Time) error {
	s.failedUncharged <- scriptedWebhookFailure{id: id, leaseToken: leaseToken, errMsg: errMsg, retryAfter: &retryAfter}
	return nil
}

// RecordQuotaWaitNote mirrors the real store's once-per-delivery record: the
// first call for a row id records the note and later calls for the same id do
// not, whichever claim makes them.
func (s *scriptedWebhookEventStore) RecordQuotaWaitNote(_ context.Context, id int64, _ string) (bool, error) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	if s.recordQuotaWaitNoteErr != nil {
		return false, s.recordQuotaWaitNoteErr
	}
	if s.quotaWaitNoted == nil {
		s.quotaWaitNoted = map[int64]bool{}
	}
	if s.quotaWaitNoted[id] {
		return false, nil
	}
	s.quotaWaitNoted[id] = true
	return true, nil
}

func (s *scriptedWebhookEventStore) MarkFailedPermanent(_ context.Context, id int64, leaseToken string, errMsg string) error {
	if s.markFailedPermanentErr != nil {
		return s.markFailedPermanentErr
	}
	s.failedPermanent <- scriptedWebhookPermanentFailure{id: id, leaseToken: leaseToken, errMsg: errMsg}
	return nil
}

func (s *scriptedWebhookEventStore) Release(_ context.Context, id int64, leaseToken string) error {
	if s.releaseErr != nil {
		return s.releaseErr
	}
	s.released <- scriptedWebhookOutcome{id: id, leaseToken: leaseToken}
	return nil
}

func newDurableDriverHandler(t *testing.T, store storage.WebhookEventStore, config *api.ServerConfig, factory *fakeClientFactory) *Handler {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if config == nil {
		config = &api.ServerConfig{}
	}
	service := api.New(&durableWebhookTestStorage{webhookEvents: store}, config, nil, logger)
	if factory == nil {
		factory = &fakeClientFactory{}
	}
	return NewHandler(service, factory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
}

// newDurableDriverHarness builds a durable-dispatch Handler backed by a stub
// GitHub server and returns it with the channel that receives every PR comment
// the driver posts. It is the shared harness for durable command-driver tests:
// st supplies the scripted webhook-event storage the driver claims from, a nil
// config defaults to an empty ServerConfig, and a nil configureGitHub installs
// only the default PR-comment capture route; pass configureGitHub to add or
// replace stub routes (it receives the mux and the comment channel and must
// register its own comment capture if it wants one).
func newDurableDriverHarness(
	t *testing.T,
	st *durableWebhookTestStorage,
	config *api.ServerConfig,
	configureGitHub func(*http.ServeMux, chan string),
) (*Handler, chan string) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	if configureGitHub == nil {
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", commentRecorder(t, comments))
	} else {
		configureGitHub(mux, comments)
	}
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if config == nil {
		config = &api.ServerConfig{}
	}
	service := api.New(st, config, nil, logger)
	return NewHandler(service, &fakeClientFactory{client: installClient}, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification()), comments
}

func durablePullRequestEvent(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	payload := []byte(`{
		"action": "opened",
		"pull_request": {"number": 7, "head": {"sha": "head-sha", "ref": "feature"}},
		"repository": {"full_name": "octocat/hello-world"},
		"installation": {"id": 12345}
	}`)
	return &storage.WebhookEvent{
		Provider:    storage.ProviderGitHub,
		DeliveryID:  "delivery-driver-1",
		Event:       "pull_request",
		Action:      "opened",
		Repository:  "octocat/hello-world",
		PullRequest: 7,
		HeadSHA:     "head-sha",
		TenantID:    "12345",
		Payload:     payload,
		ReceivedAt:  time.Now(),
	}
}

// newLiveHeadGitHubFactory wires a fakeClientFactory whose installation
// client is backed by a fake GitHub server serving the claimed PR
// (octocat/hello-world#7) with the given live head SHA and state, so tests
// can script the live-head confirmation that gates coalescing. The returned
// counter reports how many live PR fetches the driver issued.
func newLiveHeadGitHubFactory(t *testing.T, liveHeadSHA, state string) (*fakeClientFactory, *atomic.Int32) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	fetches := &atomic.Int32{}
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/7", func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"number": 7,
			"state":  state,
			"head":   map[string]any{"sha": liveHeadSHA, "ref": "feature"},
		}))
	})
	installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
	return &fakeClientFactory{client: installClient}, fetches
}

func TestDurableWebhookDriverCompletesUnsupportedEvent(t *testing.T) {
	store := newScriptedWebhookEventStore(&storage.WebhookEvent{
		Provider:   storage.ProviderGitHub,
		DeliveryID: "delivery-unsupported",
		Event:      "issue_comment",
		Payload:    []byte(`{}`),
	})
	h := newDurableDriverHandler(t, store, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case outcome := <-store.completed:
		require.Equal(t, int64(1), outcome.id)
		require.Equal(t, "token-1", outcome.leaseToken)
	default:
		require.FailNow(t, "expected unsupported event to be marked completed")
	}
	require.Empty(t, store.failed)
}

func TestDurableWebhookDriverFailsMalformedPullRequestTerminally(t *testing.T) {
	store := newScriptedWebhookEventStore(&storage.WebhookEvent{
		Provider:   storage.ProviderGitHub,
		DeliveryID: "delivery-malformed",
		Event:      "pull_request",
		Payload:    []byte(`{not json`),
	})
	h := newDurableDriverHandler(t, store, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failedPermanent:
		require.Contains(t, failure.errMsg, "decode durable pull_request delivery")
	default:
		require.FailNow(t, "expected malformed event to be dead-lettered")
	}
	require.Empty(t, store.failed, "a malformed payload is deterministic and must not burn retry budget")
	require.Empty(t, store.completed)
}

// autoPlanFailureIsPermanent gates dead-lettering, so it must recognize the
// file-listing cap and an invalid schemabot.yaml through the wrapping the
// discovery path applies, and must leave transient failures — GitHub outages,
// unreadable configs, timeouts — retryable.
func TestAutoPlanFailureIsPermanent(t *testing.T) {
	truncatedListing := fmt.Errorf("fetch PR files for octocat/hello-world#7: %w",
		fmt.Errorf("list PR files for octocat/hello-world#7 reached GitHub API limit: %w", ghclient.ErrPRFilesIncomplete))
	assert.True(t, autoPlanFailureIsPermanent(truncatedListing),
		"the file-listing cap is deterministic for the head and must dead-letter")
	assert.True(t, autoPlanFailureIsPermanent(fmt.Errorf("discover configs for octocat/hello-world#7: %w",
		fmt.Errorf("fetch changed config schema/schemabot.yaml: %w", ghclient.ErrInvalidConfig))),
		"an invalid schemabot.yaml at the head is deterministic and must dead-letter")
	assert.False(t, autoPlanFailureIsPermanent(fmt.Errorf("fetch changed config schema/schemabot.yaml: %w",
		&ghclient.ConfigReadError{Path: "schema/schemabot.yaml", Err: ghclient.ErrGitHubUnavailable})),
		"a config GitHub could not return must stay retryable")

	assert.False(t, autoPlanFailureIsPermanent(errors.New("github unavailable: connection refused")),
		"a transient GitHub failure must stay retryable")
	assert.False(t, autoPlanFailureIsPermanent(fmt.Errorf("list PR files: %w", ghclient.ErrGitHubUnavailable)),
		"a classified GitHub outage must stay retryable")
	assert.False(t, autoPlanFailureIsPermanent(context.DeadlineExceeded),
		"a timeout must stay retryable")
}

func TestDurableInstallationID(t *testing.T) {
	tests := []struct {
		name        string
		event       string
		pullRequest int
		tenantID    string
		wantID      int64
		wantErr     string
	}{
		{name: "valid tenant", event: "pull_request", pullRequest: 7, tenantID: "12345", wantID: 12345},
		{name: "unparseable tenant", event: "pull_request", pullRequest: 7, tenantID: "not-an-installation-id", wantErr: "unparseable tenant ID"},
		{name: "missing tenant", event: "pull_request", pullRequest: 7, tenantID: "", wantErr: "missing its stored tenant"},
		{name: "zero tenant", event: "pull_request", pullRequest: 7, tenantID: "0", wantErr: "non-positive installation ID"},
		{name: "negative tenant", event: "pull_request", pullRequest: 7, tenantID: "-42", wantErr: "non-positive installation ID"},
		{name: "zero tenant on PR-less event", event: "push", tenantID: "0", wantErr: "non-positive installation ID"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := &storage.WebhookEvent{
				DeliveryID:  "delivery-tenant",
				Event:       tt.event,
				Repository:  "octocat/hello-world",
				PullRequest: tt.pullRequest,
				TenantID:    tt.tenantID,
			}
			id, err := durableInstallationID(event)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				require.ErrorContains(t, err, "octocat/hello-world")
				if tt.pullRequest > 0 {
					require.ErrorContains(t, err, "octocat/hello-world#7")
				} else {
					require.NotContains(t, err.Error(), "#0", "PR-less deliveries must not render a fabricated #0 location")
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantID, id)
		})
	}
}

func TestDurableWebhookDriverFailsUnparseableTenantTerminally(t *testing.T) {
	event := durablePullRequestEvent(t)
	event.TenantID = "not-an-installation-id"
	store := newScriptedWebhookEventStore(event)
	h := newDurableDriverHandler(t, store, nil, nil)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failedPermanent:
		require.Contains(t, failure.errMsg, "unparseable tenant ID")
	default:
		require.FailNow(t, "expected unparseable tenant to be dead-lettered")
	}
	require.Empty(t, store.failed, "a corrupted persisted tenant is deterministic and must not burn retry budget")
	require.Empty(t, store.completed)
}

// servePRFileListPastCap registers a PR-files endpoint that keeps handing out
// another page, the way GitHub answers a pull request whose diff is larger than
// it will report in full: SchemaBot walks pages until it reaches the per-PR file
// cap and then refuses to plan from the partial list. The fake never encodes the
// cap's value, so it cannot go stale, and it stops paginating far past the cap so
// a lost cap check fails the test instead of hanging it.
//
// visibleSchemaPath, when non-empty, is served as the first file of the first
// page, so the truncated listing SchemaBot sees contains that schema change.
// When empty, every reported file is a plain source file — the shape of a large
// refactor PR with no visible schema change.
func servePRFileListPastCap(t *testing.T, mux *http.ServeMux, pr int, pages *atomic.Int64, visibleSchemaPath string) {
	t.Helper()
	const (
		filesPerPage = 100
		lastPage     = 500
	)
	mux.HandleFunc(fmt.Sprintf("GET /repos/octocat/hello-world/pulls/%d/files", pr), func(w http.ResponseWriter, r *http.Request) {
		pages.Add(1)
		page, err := strconv.Atoi(r.URL.Query().Get("page"))
		if err != nil || page < 1 {
			page = 1
		}
		files := make([]map[string]any, filesPerPage)
		for i := range files {
			files[i] = map[string]any{
				"filename": fmt.Sprintf("apps/service/src/file_%d_%d.go", page, i),
				"status":   "modified",
			}
		}
		if page == 1 && visibleSchemaPath != "" {
			files[0] = map[string]any{
				"filename": visibleSchemaPath,
				"status":   "modified",
			}
		}
		if page < lastPage {
			w.Header().Set("Link", fmt.Sprintf(`<%s?page=%d>; rel="next"`, r.URL.Path, page+1))
		}
		require.NoError(t, json.NewEncoder(w).Encode(files))
	})
}

// checksDisabledRepoConfig scopes a driver test to the delivery's retry
// classification: with check publishing off, the run stops at the discovery
// failure instead of reaching the aggregate publish path.
func checksDisabledRepoConfig() *api.ServerConfig {
	return &api.ServerConfig{Repos: map[string]api.RepoConfig{
		"octocat/hello-world": {EnableChecks: new(false)},
	}}
}

// A pull request that changes more files than GitHub will report for a single
// PR dead-letters on its first attempt instead of retrying. The cap is a
// property of the PR, so every retry would list the same truncated diff, spend
// the retry budget, and end in a terminal-drop log that reads like a lost
// delivery.
func TestDurableWebhookDriverFailsPRFileCapTerminally(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	ghClient, mux := setupGitHubServer(t)
	serveCheckRunPRHead(t, mux, "head-sha")
	var filePages atomic.Int64
	servePRFileListPastCap(t, mux, 7, &filePages, "")
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(ghClient, testLogger())}
	h := newDurableDriverHandler(t, store, checksDisabledRepoConfig(), factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failedPermanent:
		require.Contains(t, failure.errMsg, "reached GitHub API limit")
		require.Contains(t, failure.errMsg, "config discovery is incomplete")
	default:
		require.FailNow(t, "expected an over-cap PR to be dead-lettered")
	}
	require.Empty(t, store.failed, "GitHub's per-PR file cap is deterministic and must not burn retry budget")
	require.Empty(t, store.completed, "a delivery SchemaBot could not plan must not be completed")
	require.Positive(t, filePages.Load(), "the driver must have listed PR files before failing closed")
}

// serveAutoPlanChangingRootConfig serves the reads an auto-plan of
// octocat/hello-world#7 at head-sha makes when the PR changes only the root
// schemabot.yaml: the PR, its changed files, the default branch the files are
// compared against, and the file modes. config answers the read of the
// schemabot.yaml itself and returns how many times it was read.
func serveAutoPlanChangingRootConfig(t *testing.T, mux *http.ServeMux, config http.HandlerFunc) *atomic.Int64 {
	t.Helper()
	serveCheckRunPRHead(t, mux, "head-sha")
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/7/files", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]map[string]string{{"filename": "schemabot.yaml", "status": "modified"}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{"default_branch": "main"}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"object": map[string]string{"sha": "def456"}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/{range}", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			writeRegularFilesDiff(t, w, []string{"schemabot.yaml"})
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"merge_base_commit": map[string]string{"sha": "def456"}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/", func(w http.ResponseWriter, r *http.Request) {
		entries := []map[string]string{}
		if strings.HasSuffix(r.URL.Path, "/head-sha") {
			entries = append(entries, map[string]string{"path": "schemabot.yaml", "type": "blob", "sha": "config-head"})
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": entries, "truncated": false}))
	})
	var reads atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schemabot.yaml", func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		config(w, r)
	})
	return &reads
}

// A pull request whose schemabot.yaml does not parse dead-letters its
// auto-plan delivery on the first attempt. The file's content at that commit
// never changes, so a retry would read GitHub again only to fail the same
// way; the author fixes the file with a new push. The dead letter carries the
// invalid_config reason, so an operator can tell it from a failure they must
// act on.
func TestDurableWebhookDriverFailsInvalidConfigTerminally(t *testing.T) {
	reader := newDispatchMetricsReader(t)
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	ghClient, mux := setupGitHubServer(t)
	reads := serveAutoPlanChangingRootConfig(t, mux, func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
			"type": "file", "encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte("database: [orders\n")),
		}))
	})
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(ghClient, testLogger())}
	h := newDurableDriverHandler(t, store, checksDisabledRepoConfig(), factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failedPermanent:
		require.Contains(t, failure.errMsg, "invalid schemabot.yaml at schemabot.yaml")
	default:
		require.FailNow(t, "expected a PR with an invalid schemabot.yaml to be dead-lettered")
	}
	require.Empty(t, store.failed, "an invalid schemabot.yaml at the head is deterministic and must not burn retry budget")
	require.Empty(t, store.completed, "a delivery SchemaBot could not plan must not be completed")
	require.Equal(t, int64(1), reads.Load(), "the driver must have read the config before failing closed")

	var reasons []string
	for _, dp := range collectCounterPoints(t, reader, "schemabot.webhook.events_total") {
		if reason, ok := dp.Attributes.Value("failure_reason"); ok {
			reasons = append(reasons, reason.AsString())
		}
	}
	assert.Equal(t, []string{string(metrics.WebhookFailureInvalidConfig)}, reasons)
}

// An invalid schemabot.yaml dead-letters its auto-plan delivery only once the
// failing check telling the author is on the head. The dead letter covers the
// head, so if GitHub refuses the check, nothing would post it later: the
// delivery stays retryable instead, and a later attempt posts the check.
func TestDurableWebhookDriverDeadLettersInvalidConfigOnlyAfterTheCheckIsPosted(t *testing.T) {
	for name, tc := range map[string]struct {
		checkRunStatus int
		wantDeadLetter bool
	}{
		"check posted":     {checkRunStatus: http.StatusCreated, wantDeadLetter: true},
		"check not posted": {checkRunStatus: http.StatusInternalServerError, wantDeadLetter: false},
	} {
		t.Run(name, func(t *testing.T) {
			store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
			ghClient, mux := setupGitHubServer(t)
			serveAutoPlanChangingRootConfig(t, mux, func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
					"type": "file", "encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte("database: [orders\n")),
				}))
			})
			type checkRun struct {
				Conclusion string `json:"conclusion"`
				Output     struct {
					Summary string `json:"summary"`
				} `json:"output"`
			}
			var checkPosts atomic.Int64
			checkRuns := make(chan checkRun, 4)
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				checkPosts.Add(1)
				var posted checkRun
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&posted))
				select {
				case checkRuns <- posted:
				default:
				}
				w.WriteHeader(tc.checkRunStatus)
				_, err := w.Write([]byte(`{"id": 99}`))
				assert.NoError(t, err)
			})
			checks := &foldCheckStore{}
			service := api.New(&durableWebhookTestStorage{webhookEvents: store, checks: checks}, &api.ServerConfig{}, nil, testLogger())
			factory := &fakeClientFactory{client: ghclient.NewInstallationClient(ghClient, testLogger())}
			h := NewHandler(service, factory, nil, testLogger(), WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			require.Positive(t, checkPosts.Load(), "the auto-plan must try to post the failing check")
			// The check the author sees fails closed, tells them to push a
			// fix, and never carries the parser's text.
			posted := <-checkRuns
			assert.Equal(t, checkConclusionFailure, posted.Conclusion)
			assert.Equal(t, invalidConfigBlock.message, posted.Output.Summary)
			assert.NotContains(t, posted.Output.Summary, "database: [orders")
			assert.Equal(t, tc.wantDeadLetter, checks.upsertCalls > 0, "only a posted check is stored")
			if tc.wantDeadLetter {
				require.Len(t, checks.upserted, 1)
				assert.Equal(t, invalidConfigBlock.blockingReason, checks.upserted[0].BlockingReason)
				assert.Equal(t, checkConclusionFailure, checks.upserted[0].Conclusion)
				select {
				case failure := <-store.failedPermanent:
					require.Contains(t, failure.errMsg, "invalid schemabot.yaml at schemabot.yaml")
				default:
					require.FailNow(t, "expected the delivery to be dead-lettered once the check was posted")
				}
				require.Empty(t, store.failed)
				return
			}
			select {
			case failure := <-store.failed:
				require.NotNil(t, failure.retryAfter, "a delivery whose check was not posted must stay retryable")
				require.Contains(t, failure.errMsg, "was not posted, so the delivery stays retryable")
				require.Contains(t, failure.errMsg, "invalid schemabot.yaml at schemabot.yaml")
			default:
				require.FailNow(t, "expected the delivery to be marked failed for retry")
			}
			require.Empty(t, store.failedPermanent, "a delivery whose check was not posted must not be dead-lettered")
			require.Empty(t, store.completed)
		})
	}
}

// A schemabot.yaml GitHub could not return says nothing about the config, so
// the auto-plan delivery stays retryable instead of being dead-lettered.
func TestDurableWebhookDriverRetriesConfigReadFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	ghClient, mux := setupGitHubServer(t)
	serveAutoPlanChangingRootConfig(t, mux, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	})
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(ghClient, testLogger())}
	h := newDurableDriverHandler(t, store, checksDisabledRepoConfig(), factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "a config GitHub could not return must stay retryable")
		require.Contains(t, failure.errMsg, "fetch config at schemabot.yaml")
	default:
		require.FailNow(t, "expected a config read failure to be marked failed for retry")
	}
	require.Empty(t, store.failedPermanent, "a config read failure must not be dead-lettered")
	require.Empty(t, store.completed)
}

func TestDurableWebhookDriverRetriesBootstrapFailure(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	factory := &fakeClientFactory{forInstallationErr: errors.New("installation token unavailable")}
	h := newDurableDriverHandler(t, store, nil, factory)

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "bootstrap failure must stay retryable")
		require.True(t, failure.retryAfter.After(before), "retry must be scheduled in the future")
		require.Contains(t, failure.errMsg, "installation token unavailable")
	default:
		require.FailNow(t, "expected bootstrap failure to be marked failed")
	}
	require.Empty(t, store.completed)
}

func TestDurableWebhookDriverCompletesUnregisteredRepo(t *testing.T) {
	reader := newDispatchMetricsReader(t)
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	config := &api.ServerConfig{Repos: map[string]api.RepoConfig{"other/repo": {}}}
	factory := &fakeClientFactory{forInstallationStarted: make(chan struct{})}
	h := newDurableDriverHandler(t, store, config, factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected unregistered-repo event to be marked completed")
	}
	require.Empty(t, store.failed)
	select {
	case <-factory.forInstallationStarted:
		require.FailNow(t, "unregistered repo must not create a GitHub client")
	default:
	}
	requireUnregisteredRepositoryCounted(t, reader, "pull_request", "opened")
}

// A claimed auto-plan delivery covered by a newer delivery for the same PR —
// with GitHub confirming its head is no longer the PR's current head — is
// discarded at claim time: the driver marks it superseded and never plans the
// stale head, so a burst of pushes plans only the newest head.
func TestDurableWebhookDriverSupersedesCoveredAutoPlan(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessor = true
	store.supersedeCovered = true
	factory, fetches := newLiveHeadGitHubFactory(t, "newer-head", "open")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		assert.Fail(t, "a superseded delivery must not be processed")
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Empty(t, store.completed, "a superseded delivery must not be marked completed")
	require.Empty(t, store.failed, "a superseded delivery must not be marked failed")
	require.Equal(t, int32(1), fetches.Load(), "staleness must be confirmed against the live PR")
}

// A closed PR's auto-plan delivery is coalesced without a head comparison:
// planning a closed PR is pointless, and the covering successor (the closed
// delivery) runs the cleanup.
func TestDurableWebhookDriverSupersedesAutoPlanForClosedPR(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessor = true
	store.supersedeCovered = true
	factory, _ := newLiveHeadGitHubFactory(t, "head-sha", "closed")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		assert.Fail(t, "a superseded delivery must not be processed")
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Empty(t, store.completed)
	require.Empty(t, store.failed)
}

// received_at is arrival order, not push order: a delayed or redelivered
// old-head delivery can arrive after the delivery that carries the PR's real
// current head. When GitHub confirms the claimed head IS the live head, the
// claim must survive — discarding it could leave the newest head unplanned in
// configurations without reconciler synthesis.
func TestDurableWebhookDriverKeepsAutoPlanCarryingLiveHead(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessor = true
	store.supersedeCovered = true
	factory, fetches := newLiveHeadGitHubFactory(t, "head-sha", "open")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Len(t, store.completed, 1, "the delivery carrying the live head must process normally")
	require.Empty(t, store.failed)
	require.Equal(t, int32(1), fetches.Load())
	store.queueMu.Lock()
	supersedes := store.supersedeCalls
	store.queueMu.Unlock()
	require.Zero(t, supersedes, "a delivery confirmed to carry the live head must never reach the supersede write")
}

// Without a covering successor there is nothing to coalesce against, so the
// driver must not spend a GitHub call verifying the head: the common
// no-successor claim stays storage-only.
func TestDurableWebhookDriverSkipsHeadCheckWithoutCoveringSuccessor(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	factory, fetches := newLiveHeadGitHubFactory(t, "newer-head", "open")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Len(t, store.completed, 1)
	require.Zero(t, fetches.Load(), "no covering successor must mean no live PR fetch")
	store.queueMu.Lock()
	supersedes := store.supersedeCalls
	store.queueMu.Unlock()
	require.Zero(t, supersedes)
}

// Coalescing is an optimization: when the covering-successor probe itself
// fails, the claim stays alive and the delivery processes normally — planning
// a possibly stale head is idempotent, dropping the claim on a query error is
// not safe.
func TestDurableWebhookDriverProcessesWhenSuccessorProbeFails(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessorErr = errors.New("storage briefly unavailable")
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Len(t, store.completed, 1, "a delivery whose coalescing probe failed must process normally")
	require.Empty(t, store.failed)
}

// When the live-PR fetch that would confirm staleness fails, the driver
// cannot know whether the claimed head is current, so it fails open and
// processes the delivery normally instead of discarding it.
func TestDurableWebhookDriverProcessesWhenLiveHeadFetchFails(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessor = true
	store.supersedeCovered = true
	client, _ := setupGitHubServer(t) // no PR route: the live fetch 404s
	factory := &fakeClientFactory{client: ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")}
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Len(t, store.completed, 1, "a delivery whose live-head check failed must process normally")
	require.Empty(t, store.failed)
	store.queueMu.Lock()
	supersedes := store.supersedeCalls
	store.queueMu.Unlock()
	require.Zero(t, supersedes, "an unconfirmed head must never reach the supersede write")
}

// The synchronize quiet period defers only pushes. An opened or reopened PR
// has no earlier head to coalesce with, so it is claimable at once, while a
// synchronize delivery waits out the window.
func TestDurablePullRequestWebhookDefersOnlySynchronize(t *testing.T) {
	const quietPeriod = time.Minute
	for _, tc := range []struct {
		name        string
		quietPeriod time.Duration
		action      string
		wantDefer   bool
	}{
		{"opened is never deferred", quietPeriod, "opened", false},
		{"reopened is never deferred", quietPeriod, "reopened", false},
		{"synchronize waits out the quiet period", quietPeriod, "synchronize", true},
		{"synchronize is claimable at once without a quiet period", 0, "synchronize", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := newRecordingWebhookEventStore()
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			service := api.New(&durableWebhookTestStorage{webhookEvents: events}, &api.ServerConfig{}, nil, logger)
			h := NewHandler(service, &fakeClientFactory{}, nil, logger,
				WithDurableWebhookDispatch(), WithSynchronizeQuietPeriod(tc.quietPeriod), WithInsecureSkipSignatureVerification())

			req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: tc.action, beforeSHA: "previous-head", headSHA: "head-sha"}, nil)
			req.Header.Set(headerDeliveryID, "delivery-1")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			require.Equal(t, http.StatusOK, rr.Code)

			event, err := events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, "delivery-1")
			require.NoError(t, err)
			require.NotNil(t, event)
			assert.Equal(t, tc.action, event.Action)
			if !tc.wantDefer {
				assert.Nil(t, event.RetryAfter, "the delivery must be claimable as soon as it is stored")
				return
			}
			require.NotNil(t, event.RetryAfter)
			assert.Equal(t, event.ReceivedAt.Add(quietPeriod), *event.RetryAfter,
				"the delivery must wait out the quiet period measured from its receipt")
		})
	}
}

// A claimed delivery without a stored head SHA cannot be verified against the
// live PR, so it processes normally rather than being discarded on an
// unverifiable comparison.
func TestDurableWebhookDriverProcessesAutoPlanWithoutHeadSHA(t *testing.T) {
	event := durablePullRequestEvent(t)
	event.HeadSHA = ""
	store := newScriptedWebhookEventStore(event)
	store.coveringSuccessor = true
	store.supersedeCovered = true
	factory, fetches := newLiveHeadGitHubFactory(t, "newer-head", "open")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Len(t, store.completed, 1)
	require.Zero(t, fetches.Load(), "a delivery without a head SHA must not attempt live-head verification")
}

// The covering successor can disappear between the advisory probe and the
// guarded write — the write re-evaluates the predicate atomically and answers
// false, and the claim processes normally.
func TestDurableWebhookDriverProcessesWhenSuccessorVanishesBeforeWrite(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessor = true
	store.supersedeCovered = false
	factory, _ := newLiveHeadGitHubFactory(t, "newer-head", "open")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Len(t, store.completed, 1, "a claim whose successor vanished must process normally")
	require.Empty(t, store.failed)
	store.queueMu.Lock()
	supersedes := store.supersedeCalls
	store.queueMu.Unlock()
	require.Equal(t, 1, supersedes, "the guarded write must have re-evaluated the predicate")
}

// When the guarded supersede write fails on storage, the claim stays alive
// and the delivery processes normally.
func TestDurableWebhookDriverProcessesWhenSupersedeWriteFails(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessor = true
	store.supersedeErr = errors.New("storage briefly unavailable")
	factory, _ := newLiveHeadGitHubFactory(t, "newer-head", "open")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Len(t, store.completed, 1, "a delivery whose supersede write failed must process normally")
	require.Empty(t, store.failed)
}

// Losing the claim while superseding means another driver owns the delivery;
// this driver walks away without processing or writing a terminal state.
func TestDurableWebhookDriverStopsWhenSupersedeLosesLease(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.coveringSuccessor = true
	store.supersedeErr = storage.ErrWebhookEventLeaseLost
	factory, _ := newLiveHeadGitHubFactory(t, "newer-head", "open")
	h := newDurableDriverHandler(t, store, nil, factory)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		assert.Fail(t, "a lease-lost delivery must not be processed")
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Empty(t, store.completed)
	require.Empty(t, store.failed)
}

// Only auto-plannable pull_request claims are coalesced. A closed delivery's
// cleanup must always run, and non-PR events have no per-PR successor notion,
// so neither may reach the covering-successor probe.
func TestDurableWebhookDriverSkipsSupersedeForNonAutoPlanClaims(t *testing.T) {
	closed := durablePullRequestEvent(t)
	closed.Action = "closed"
	store := newScriptedWebhookEventStore(closed, &storage.WebhookEvent{
		Provider:   storage.ProviderGitHub,
		DeliveryID: "delivery-non-pr",
		Event:      "issue_comment",
		Payload:    []byte(`{}`),
	})
	store.coveringSuccessor = true
	store.supersedeCovered = true
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	store.queueMu.Lock()
	probes := store.coveringSuccessorCalls
	calls := store.supersedeCalls
	store.queueMu.Unlock()
	require.Zero(t, probes, "closed and non-pull_request claims must never be probed for a covering successor")
	require.Zero(t, calls, "closed and non-pull_request claims must never reach the supersede write")
	require.Len(t, store.completed, 2, "both deliveries must process to completion")
}

func TestDurableWebhookHeartbeatLossCancelsRun(t *testing.T) {
	store := newScriptedWebhookEventStore()
	store.heartbeatErr = storage.ErrWebhookEventLeaseLost
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookLeaseDuration = 30 * time.Millisecond

	runCtx, cancelRun := context.WithCancel(t.Context())
	defer cancelRun()
	event := durablePullRequestEvent(t)
	event.ID = 1
	event.LeaseToken = "token-1"

	stop := h.startDurableWebhookHeartbeat(runCtx, 0, event, cancelRun)

	select {
	case <-runCtx.Done():
	case <-time.After(durableWebhookTestDeadline):
		require.FailNow(t, "expected heartbeat lease loss to cancel the run context")
	}
	require.ErrorIs(t, stop(), storage.ErrWebhookEventLeaseLost)
}

func TestDurableWebhookHeartbeatLossSkipsCompletion(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	store.heartbeatErr = storage.ErrWebhookEventLeaseLost
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookLeaseDuration = 30 * time.Millisecond
	h.durableWebhookProcessOverride = func(ctx context.Context, _ *storage.WebhookEvent) (bool, error) {
		// Simulate work that finishes successfully just as the lease is lost:
		// wait for the failed heartbeat to cancel the run, then report success.
		<-ctx.Done()
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	require.Empty(t, store.completed, "lease-lost delivery must not be marked completed")
	require.Empty(t, store.failed, "delivery must be left processing so lease expiry hands it to another driver")
}

func TestDurableWebhookRetryDelay(t *testing.T) {
	tests := []struct {
		name    string
		attempt int
		want    time.Duration
	}{
		{"non-positive attempt is treated as the first", 0, time.Minute},
		{"negative attempt is treated as the first", -3, time.Minute},
		{"first failure waits the base delay", 1, time.Minute},
		{"second failure doubles it", 2, 2 * time.Minute},
		{"third failure doubles again", 3, 4 * time.Minute},
		{"fourth failure is the last retry the budget allows", 4, 8 * time.Minute},
		{"doubling stops at the cap", 5, durableWebhookRetryMaxDelay},
		{"a very large attempt stays at the cap", 1 << 30, durableWebhookRetryMaxDelay},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, durableWebhookRetryDelay(tt.attempt))
		})
	}
}

// Every retry the attempt budget allows must wait longer than the one before,
// and the whole schedule must still fit the budget: the last claim (the
// terminal one) schedules no retry.
func TestDurableWebhookRetryDelayGrowsAcrossTheAttemptBudget(t *testing.T) {
	var previous, total time.Duration
	for attempt := 1; attempt < maxDurableWebhookAttempts; attempt++ {
		delay := durableWebhookRetryDelay(attempt)
		assert.Greater(t, delay, previous, "attempt %d must wait longer than the one before", attempt)
		previous = delay
		total += delay
	}
	assert.Greater(t, total, 10*time.Minute, "the retries must outlast a ten minute GitHub outage")
}

// The random extra on a retry wait stays between zero and its limit, so a
// wait is never shorter than the backoff delay and never more than a quarter
// longer.
func TestDurableWebhookRetryJitterStaysWithinItsLimit(t *testing.T) {
	assert.Zero(t, durableWebhookRetryJitter(0))
	assert.Zero(t, durableWebhookRetryJitter(-time.Second))
	limit := durableWebhookRetryDelay(1) / 4
	for range 1000 {
		jitter := durableWebhookRetryJitter(limit)
		require.GreaterOrEqual(t, jitter, time.Duration(0))
		require.LessOrEqual(t, jitter, limit)
	}
}

// The retry wait is the backoff delay plus the random extra, which is given a
// quarter of the delay as its limit. The cap applies before the extra, so the
// longest wait is a quarter more than the cap.
func TestDurableWebhookRetryWaitAddsUpToAQuarterOfTheDelay(t *testing.T) {
	noJitter := func(time.Duration) time.Duration { return 0 }
	fullJitter := func(limit time.Duration) time.Duration { return limit }
	for attempt := 1; attempt <= maxDurableWebhookAttempts; attempt++ {
		delay := durableWebhookRetryDelay(attempt)
		assert.Equal(t, delay, durableWebhookRetryWait(attempt, noJitter), "attempt %d with no extra", attempt)
		assert.Equal(t, delay+delay/4, durableWebhookRetryWait(attempt, fullJitter), "attempt %d with the full extra", attempt)
	}
	assert.Equal(t, durableWebhookRetryMaxDelay*5/4, durableWebhookRetryWait(1<<30, fullJitter))
}

// The driver stores a later retry time after each consecutive failure of the
// same delivery, following durableWebhookRetryDelay plus up to a quarter more.
func TestDurableWebhookDriverBacksOffBetweenRetries(t *testing.T) {
	for attempt := 1; attempt < maxDurableWebhookAttempts; attempt++ {
		t.Run(fmt.Sprintf("failure_%d", attempt), func(t *testing.T) {
			event := durablePullRequestEvent(t)
			event.Attempts = attempt - 1 // FindNext claim increments to attempt
			store := newScriptedWebhookEventStore(event)
			h := newDurableDriverHandler(t, store, nil, nil)
			h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
				return true, errors.New("github unavailable")
			}

			before := time.Now()
			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")
			after := time.Now()

			var failure scriptedWebhookFailure
			select {
			case failure = <-store.failed:
			default:
				require.FailNow(t, "expected the failed delivery to be marked for retry")
			}
			require.NotNil(t, failure.retryAfter, "a failure under the attempt cap must stay retryable")
			delay := durableWebhookRetryDelay(attempt)
			longest := delay + delay/4
			assert.False(t, failure.retryAfter.Before(before.Add(delay)), "retry must wait at least %s", delay)
			assert.False(t, failure.retryAfter.After(after.Add(longest)), "retry must not wait longer than %s", longest)
		})
	}
}

// The driver adds the random extra to the backoff delay when it stores the
// retry time, using the delivery's attempt to pick the delay.
func TestDurableWebhookDriverSpreadsRetriesWithJitter(t *testing.T) {
	const attempt = 3
	event := durablePullRequestEvent(t)
	event.Attempts = attempt - 1 // FindNext claim increments to attempt
	store := newScriptedWebhookEventStore(event)
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, errors.New("github unavailable")
	}
	var gotLimit time.Duration
	h.durableWebhookRetryJitterOverride = func(limit time.Duration) time.Duration {
		gotLimit = limit
		return limit
	}

	before := time.Now()
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")
	after := time.Now()

	var failure scriptedWebhookFailure
	select {
	case failure = <-store.failed:
	default:
		require.FailNow(t, "expected the failed delivery to be marked for retry")
	}
	require.NotNil(t, failure.retryAfter)
	delay := durableWebhookRetryDelay(attempt)
	assert.Equal(t, delay/4, gotLimit, "the extra is limited to a quarter of the delay")
	want := delay + delay/4
	assert.False(t, failure.retryAfter.Before(before.Add(want)), "retry must wait the delay plus the extra, %s", want)
	assert.False(t, failure.retryAfter.After(after.Add(want)), "retry must wait the delay plus the extra, %s", want)
}

// The failure log tells an operator how many attempts the delivery has used
// and when it runs next, and carries the head SHA it was planning. A terminal
// failure has no next run, so it logs no retry time.
func TestDurableWebhookDriverLogsAttemptsAndRetryTime(t *testing.T) {
	tests := []struct {
		name          string
		priorAttempts int
		wantRetry     bool
	}{
		{name: "retrying", priorAttempts: 2, wantRetry: true},
		{name: "terminal at the attempt cap", priorAttempts: maxDurableWebhookAttempts - 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			event := durablePullRequestEvent(t)
			event.Attempts = tc.priorAttempts
			store := newScriptedWebhookEventStore(event)
			h := newDurableDriverHandler(t, store, nil, nil)
			var logs bytes.Buffer
			h.logger = slog.New(slog.NewJSONHandler(&logs, nil))
			h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
				return true, errors.New("github unavailable")
			}

			require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

			var failure scriptedWebhookFailure
			select {
			case failure = <-store.failed:
			default:
				require.FailNow(t, "expected the failed delivery to be marked failed")
			}
			var matched int
			for line := range strings.Lines(logs.String()) {
				var entry map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &entry))
				if entry["msg"] != "durable webhook driver recorded delivery failure" {
					continue
				}
				matched++
				assert.Equal(t, event.HeadSHA, entry["head_sha"])
				assert.Equal(t, float64(tc.priorAttempts+1), entry["attempts"])
				if tc.wantRetry {
					require.NotNil(t, failure.retryAfter)
					assert.Equal(t, "retrying", entry["disposition"])
					assert.Equal(t, failure.retryAfter.UTC().Format(time.RFC3339), entry["retry_at"])
				} else {
					require.Nil(t, failure.retryAfter)
					assert.Equal(t, "failed", entry["disposition"])
					assert.NotContains(t, entry, "retry_at")
				}
			}
			assert.Equal(t, 1, matched, "exactly one delivery failure log line: %s", logs.String())
		})
	}
}

func TestDurableWebhookDriverStopsRetryingAtAttemptCap(t *testing.T) {
	event := durablePullRequestEvent(t)
	event.Attempts = maxDurableWebhookAttempts - 1 // FindNext claim increments to the cap
	store := newScriptedWebhookEventStore(event)
	factory := &fakeClientFactory{forInstallationErr: errors.New("installation token unavailable")}
	h := newDurableDriverHandler(t, store, nil, factory)

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.Nil(t, failure.retryAfter, "delivery at the attempt cap must fail terminally")
		require.Contains(t, failure.errMsg, "installation token unavailable")
	default:
		require.FailNow(t, "expected exhausted delivery to be marked failed")
	}
	require.Empty(t, store.completed)
}

// An acknowledged command receives one terminal answer when its final drive
// fails, using the repository and PR carried by the stored payload. An error
// SchemaBot did not write is answered with a fixed line that names no
// hostname, and the server log carries the error itself.
func TestDurableWebhookDriverPostsTerminalCommandCommentAtAttemptCap(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e production")
	event.Repository = "wrong/denormalized-repo"
	event.PullRequest = 99
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: installClient})
	var logs bytes.Buffer
	h.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, fmt.Errorf("apply command plan: %w", errors.New("dial tcp 10.1.2.3:3306: connect: connection refused"))
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	failure := <-store.failed
	require.Nil(t, failure.retryAfter)
	body := requireComment(t, comments, "terminal command answer")
	require.Contains(t, body, "Apply Failed")
	require.Contains(t, body, "> SchemaBot could not complete the command. Run the command again. If it fails again, the SchemaBot server logs have the cause.")
	require.NotContains(t, body, "10.1.2.3")
	require.NotContains(t, body, "connection refused")
	require.Contains(t, logs.String(), "durable webhook delivery exhausted its retry budget and is now terminal")
	require.Contains(t, logs.String(), "10.1.2.3:3306: connect: connection refused")
}

// A freeze approve whose retries run out is answered under the command the
// approver typed, so the heading does not read as a freeze that failed.
func TestDurableWebhookDriverNamesFreezeApproveInItsTerminalComment(t *testing.T) {
	event := durableIssueCommentEvent("schemabot freeze approve ovr-1a2b3c")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: installClient})
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, fmt.Errorf("freeze approve ovr-1a2b3c on octocat/hello-world#7: %w", errors.New(rawInfrastructureError))
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	<-store.failed
	body := requireComment(t, comments, "terminal freeze approve answer")
	assert.Contains(t, body, "Freeze approve Failed")
	requireNoInfrastructureDetail(t, body)
}

// An apply that kept failing because its remote deployment never answered is
// answered, once its retries run out, with the deployment and target to look
// at and without the transport error.
func TestDurableWebhookDriverNamesTheUnreachableDeploymentAtAttemptCap(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e staging")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: installClient})
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, fmt.Errorf("apply command plan octocat/hello-world#7: %w", &api.RemoteDeploymentUnavailableError{
			Deployment: "tenant-a", Target: "orders-staging",
			Err: errors.New("rpc error: code = Unavailable desc = dial tcp 10.0.4.17:9090: connect: connection refused"),
		})
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	<-store.failed
	body := requireComment(t, comments, "terminal command answer")
	assert.Contains(t, body, "SchemaBot could not complete this command after retrying, because it could not reach the remote deployment `tenant-a` for target `orders-staging`. "+
		"Comment the command again once that deployment is healthy. The SchemaBot server logs have the cause.")
	assert.NotContains(t, body, "10.0.4.17")
	assert.NotContains(t, body, "connection refused")
}

// An apply that kept failing because its pull request is past GitHub's
// changed-file cap is answered, once its retries run out, with the split the
// author needs, since running the command again returns the same list.
func TestDurableWebhookDriverNamesThePRFileCapAtAttemptCap(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e staging")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: installClient})
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, fmt.Errorf("apply command managed-schema check octocat/hello-world#7: list PR files for octocat/hello-world#7 reached GitHub API limit: %w", ghclient.ErrPRFilesIncomplete)
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	<-store.failed
	body := requireComment(t, comments, "terminal command answer")
	assert.Contains(t, body, "Apply Failed")
	assert.Contains(t, body, "SchemaBot could not complete this command. "+prFileCapExceededSentence+
		" Running the command again returns the same list. "+prFileCapSplitAdvice)
	assert.NotContains(t, body, rerunAdvice)
	assert.NotContains(t, body, "GitHub API limit")
}

// Retry exhaustion for non-command deliveries remains operator-facing only
// and must not create unrelated PR timeline noise.
func TestDurableWebhookDriverDoesNotPostTerminalCommentForNonCommand(t *testing.T) {
	event := durablePullRequestEvent(t)
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	client, mux := setupGitHubServer(t)
	commentRequests := make(chan struct{}, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", func(w http.ResponseWriter, _ *http.Request) {
		commentRequests <- struct{}{}
		w.WriteHeader(http.StatusCreated)
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: installClient})
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, errors.New("temporary failure")
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	failure := <-store.failed
	require.Nil(t, failure.retryAfter)
	require.Empty(t, commentRequests)
}

// A failed best-effort terminal comment never reopens or otherwise changes
// the exhausted inbox row's terminal disposition.
func TestDurableWebhookDriverTerminalCommentFailureKeepsTerminalDisposition(t *testing.T) {
	event := durableIssueCommentEvent("schemabot unlock")
	event.Attempts = maxDurableWebhookAttempts - 1
	store := newScriptedWebhookEventStore(event)
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: installClient})
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, errors.New("temporary failure")
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	failure := <-store.failed
	require.Nil(t, failure.retryAfter)
	require.Empty(t, store.completed)
}

// A single wake drains the whole backlog rather than one delivery per signal, so
// a burst of queued deliveries is worked down without waiting for the next tick.
func TestDurableWebhookDrainProcessesBacklogInOnePass(t *testing.T) {
	store := newScriptedWebhookEventStore(
		&storage.WebhookEvent{Provider: storage.ProviderGitHub, DeliveryID: "d1", Event: "issue_comment", Payload: []byte(`{}`)},
		&storage.WebhookEvent{Provider: storage.ProviderGitHub, DeliveryID: "d2", Event: "issue_comment", Payload: []byte(`{}`)},
		&storage.WebhookEvent{Provider: storage.ProviderGitHub, DeliveryID: "d3", Event: "issue_comment", Payload: []byte(`{}`)},
	)
	h := newDurableDriverHandler(t, store, nil, nil)

	h.drainDurableWebhooks(t.Context(), 0, "test-host/1/webhook-driver-0")

	for i := range 3 {
		select {
		case <-store.completed:
		default:
			require.FailNow(t, fmt.Sprintf("expected delivery %d of 3 to be drained in a single pass", i+1))
		}
	}
	require.Empty(t, store.failed)
}

func TestDurableWebhookDriverRecoversPanic(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		panic("poison payload")
	}

	// Must not crash the process: a panicking delivery stays claimable after
	// lease expiry, so an unrecovered panic would crash-loop every replica.
	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case failure := <-store.failed:
		require.NotNil(t, failure.retryAfter, "recovered panic must consume the normal retry budget")
		require.Contains(t, failure.errMsg, "panic processing durable webhook delivery")
		require.Contains(t, failure.errMsg, "poison payload")
	default:
		require.FailNow(t, "expected recovered panic to be recorded as a delivery failure")
	}
	require.Empty(t, store.completed)
}

func TestDurableWebhookShutdownReleasesClaim(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	h := newDurableDriverHandler(t, store, nil, nil)

	driverCtx, cancelDriver := context.WithCancel(t.Context())
	defer cancelDriver()
	h.durableWebhookProcessOverride = func(ctx context.Context, _ *storage.WebhookEvent) (bool, error) {
		// Simulate shutdown arriving mid-run: the driver context is cancelled
		// while the delivery is being processed.
		cancelDriver()
		<-ctx.Done()
		return true, fmt.Errorf("auto-plan interrupted: %w", ctx.Err())
	}

	h.driveNextDurableWebhook(driverCtx, 0, "test-host/1/webhook-driver-0")

	select {
	case released := <-store.released:
		require.Equal(t, "token-1", released.leaseToken)
	default:
		require.FailNow(t, "expected shutdown-cancelled claim to be released")
	}
	require.Empty(t, store.failed, "shutdown cancellation must not consume the attempt budget")
	require.Empty(t, store.completed)
}

func TestDurableWebhookShutdownReleasesClaimWhenCancelErrorIsStringified(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	h := newDurableDriverHandler(t, store, nil, nil)

	driverCtx, cancelDriver := context.WithCancel(t.Context())
	defer cancelDriver()
	h.durableWebhookProcessOverride = func(ctx context.Context, _ *storage.WebhookEvent) (bool, error) {
		cancelDriver()
		<-ctx.Done()
		// A client that stringifies the cancellation drops the context.Canceled
		// sentinel from the error chain. The refund must still fire off the
		// driver-context cancellation rather than an errors.Is unwrap, or the
		// interrupted claim burns an attempt via MarkFailed.
		return true, errors.New(ctx.Err().Error())
	}

	h.driveNextDurableWebhook(driverCtx, 0, "test-host/1/webhook-driver-0")

	select {
	case released := <-store.released:
		require.Equal(t, "token-1", released.leaseToken)
	default:
		require.FailNow(t, "expected shutdown-cancelled claim to be released even when the cancel error is stringified")
	}
	require.Empty(t, store.failed, "shutdown cancellation must not consume the attempt budget")
	require.Empty(t, store.completed)
}

func TestDurableWebhookHeartbeatTransientErrorKeepsRunAlive(t *testing.T) {
	store := newScriptedWebhookEventStore(&storage.WebhookEvent{
		Provider:   storage.ProviderGitHub,
		DeliveryID: "delivery-transient-heartbeat",
		Event:      "push",
		Payload:    []byte(`{}`),
	})
	store.heartbeatErr = errors.New("transient store blip")
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookLeaseDuration = 30 * time.Millisecond
	h.durableWebhookProcessOverride = func(ctx context.Context, _ *storage.WebhookEvent) (bool, error) {
		// Outlast several failing heartbeats; a transient heartbeat error must
		// not cancel the run or block completion.
		select {
		case <-ctx.Done():
			return true, fmt.Errorf("run cancelled by transient heartbeat error: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
			return false, nil
		}
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected delivery to complete despite transient heartbeat errors")
	}
	require.Empty(t, store.failed)
}

func TestDurableWebhookDispatchLifecycleDrainsQueuedEvent(t *testing.T) {
	store := newScriptedWebhookEventStore(&storage.WebhookEvent{
		Provider:   storage.ProviderGitHub,
		DeliveryID: "delivery-lifecycle",
		Event:      "push",
		Payload:    []byte(`{"ref": "refs/heads/feature", "after": "abc123def456", "repository": {"full_name": "octocat/hello-world", "default_branch": "main"}}`),
	})
	h := newDurableDriverHandler(t, store, nil, nil)
	h.durableWebhookPollInterval = 10 * time.Millisecond

	h.StartDurableWebhookDispatch(t.Context())

	select {
	case outcome := <-store.completed:
		require.Equal(t, "token-1", outcome.leaseToken)
	case <-time.After(durableWebhookTestDeadline):
		require.FailNow(t, "expected driver pool to drain the queued event")
	}

	h.StopDurableWebhookDispatch()
	// Stop must be idempotent.
	h.StopDurableWebhookDispatch()
}

// An answer GitHub refused on every attempt is told to the operator. GitHub's
// redelivery is the remedy only when nothing was recorded: a recorded answer,
// such as an environment-order block, is not posted by a redelivery, which runs
// the command again and could start the apply the answer refused.
func TestAnswerNotPostedAdvisesRedeliveryOnlyWithoutARecordedAnswer(t *testing.T) {
	for recorded, want := range map[string]string{
		"":                                   "redeliver it from GitHub once GitHub is reachable",
		"Apply Blocked: staging is not done": "runs the command again against current state",
	} {
		var logs bytes.Buffer
		h := &Handler{logger: slog.New(slog.NewTextHandler(&logs, nil))}

		h.postDurableCommandTerminalComment(&storage.WebhookEvent{Event: "issue_comment", CommandAnswer: recorded},
			fmt.Errorf("post refused: %w", errAnswerNotPosted))

		assert.Contains(t, logs.String(), want, "recorded answer %q", recorded)
	}
}

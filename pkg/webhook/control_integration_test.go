//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
)

// TestE2EStopCommandRecordsDurableRequest verifies that a PR comment stop
// command records durable operator intent, acknowledges duplicate stop requests,
// and preserves each caller in apply logs for incident triage.
func TestE2EStopCommandRecordsDurableRequest(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_abcd1234"
	database := "stop_pr_comments_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	now := time.Now().UTC()
	apply := &storage.Apply{
		ApplyIdentifier: applyIdentifier,
		PlanID:          1,
		Database:        database,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Deployment:      database,
		Caller:          "github:creator@octocat/hello-world#1",
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Running,
		Options:         []byte("{}"),
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	tasks := []*storage.Task{
		{
			TaskIdentifier: "task_stop_pr_comments_users",
			PlanID:         1,
			Database:       database,
			DatabaseType:   storage.DatabaseTypeMySQL,
			Engine:         storage.EngineSpirit,
			Repository:     "octocat/hello-world",
			PullRequest:    1,
			Environment:    "staging",
			State:          state.Task.Running,
			Namespace:      database,
			TableName:      "users",
			DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			DDLAction:      "alter",
			Options:        []byte("{}"),
			CreatedAt:      now,
			UpdatedAt:      now,
		},
	}
	applyID, err := store.Applies().CreateWithTasks(ctx, apply, tasks)
	require.NoError(t, err)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{remote: true})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postStopCommand(t, h, applyIdentifier, "alice")
	firstComment := readComment(t, comments)
	assert.Contains(t, firstComment, "Stop Request Accepted")
	assert.Contains(t, firstComment, "`"+applyIdentifier+"`")
	assert.Contains(t, firstComment, "@alice")

	controlReq, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, controlReq)
	assert.Equal(t, "github:alice@octocat/hello-world#1", controlReq.RequestedBy)
	assert.Equal(t, storage.ControlRequestPending, controlReq.Status)

	postStopCommand(t, h, applyIdentifier, "bob")
	secondComment := readComment(t, comments)
	assert.Contains(t, secondComment, "Stop was already requested")
	assert.Contains(t, secondComment, "@bob")

	logs, err := store.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: applyID, Limit: 20})
	require.NoError(t, err)
	assert.True(t, applyLogContains(logs, "Stop requested by user (caller: github:alice@octocat/hello-world#1)"))
	assert.True(t, applyLogContains(logs, "Stop requested by user while stop request already pending (caller: github:bob@octocat/hello-world#1)"))

	assertReactionEventually(t, reactions)
	assertReactionEventually(t, reactions)
}

// TestE2ECancelCommandRecordsDurableRequest verifies that a PR comment cancel
// command records permanent cancel intent and preserves the caller in apply logs.
func TestE2ECancelCommandRecordsDurableRequest(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_cace1234"
	database := "cancel_pr_comments_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})
	applyID := createStopCommandApply(t, store, applyIdentifier, database)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{remote: true})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postCancelCommand(t, h, applyIdentifier, "alice")
	comment := readComment(t, comments)
	assert.Contains(t, comment, "Cancel Request Accepted")
	assert.Contains(t, comment, "`"+applyIdentifier+"`")
	assert.Contains(t, comment, "@alice")

	controlReq, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationCancel)
	require.NoError(t, err)
	require.NotNil(t, controlReq)
	assert.Equal(t, "github:alice@octocat/hello-world#1", controlReq.RequestedBy)
	assert.Equal(t, storage.ControlRequestPending, controlReq.Status)
	logs, err := store.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: applyID, Limit: 20})
	require.NoError(t, err)
	assert.True(t, applyLogContains(logs, "Cancel requested by user (caller: github:alice@octocat/hello-world#1)"))
	assertReactionEventually(t, reactions)
}

// TestE2EStopCommandQueuesDeferredCutoverLocalApplyWithoutRunner verifies that
// a PR comment stop command records durable stop intent when storage has an
// active local schema change but this process does not own the Spirit runner.
func TestE2EStopCommandQueuesDeferredCutoverLocalApplyWithoutRunner(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_bcde2345"
	database := "stop_pr_comments_active_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.WaitingForCutover
	storedApply.SetOptions(storage.ApplyOptions{DeferCutover: true})
	require.NoError(t, store.Applies().Update(ctx, storedApply))
	storedTasks, err := store.Tasks().GetByApplyID(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, storedTasks, 1)
	storedTasks[0].State = state.Task.WaitingForCutover
	storedTasks[0].UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Tasks().Update(ctx, storedTasks[0]))

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	localClient, err := tern.NewLocalClient(tern.LocalConfig{
		Database:  database,
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: e2eTargetDSN,
	}, store, testLogger())
	require.NoError(t, err)
	t.Cleanup(func() {
		utils.CloseAndLog(localClient)
	})
	service.RegisterTernClient(database, "staging", localClient)
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postStopCommand(t, h, applyIdentifier, "alice")
	comment := readComment(t, comments)
	assert.Contains(t, comment, "Stop Request Accepted")
	assert.Contains(t, comment, "@alice")

	storedApply, err = store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	assert.Equal(t, state.Apply.WaitingForCutover, storedApply.State)
	assert.True(t, storedApply.GetOptions().DeferCutover)
	storedTasks, err = store.Tasks().GetByApplyID(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, storedTasks, 1)
	assert.Equal(t, state.Task.WaitingForCutover, storedTasks[0].State)
	pendingStop, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, pendingStop)
	assert.Equal(t, storage.ControlRequestPending, pendingStop.Status)
	assertReactionEventually(t, reactions)
}

// A start comment waits in the durable inbox while the operator stops the
// schema change from the CLI. The driver runs the start after the stop arrived,
// but the comment was posted before it, so the stop wins: the start is refused,
// no start request is recorded, and the apply stays stopped. A start comment
// posted after that stop is accepted and records the start. Both run through
// the durable driver against real storage.
func TestE2EQueuedStartIsOrderedAgainstACLIStop(t *testing.T) {
	ctx := t.Context()
	th := newDurableStartHarness(t, "apply_cdef3456", "queued_start_order_db")
	store, applyID, applyIdentifier := th.store, th.applyID, th.applyIdentifier

	th.queue("queued-start-before-stop", 42, "alice", time.Now().UTC().Add(-time.Minute).Truncate(time.Second))

	_, err := th.service.ExecuteStop(ctx, apitypes.ControlRequest{ApplyID: applyIdentifier, Environment: "staging", Caller: "cli:bob"})
	require.Error(t, err, "a stop on a stopped apply is refused as already stopped")
	assert.Equal(t, apitypes.ErrCodeAlreadyStopped, api.ControlOperationErrorCode(err))
	stopRow, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, stopRow, "the refused stop still records when it was sent")
	stopSentAt, found, err := stopRow.StopSentAt()
	require.NoError(t, err)
	require.True(t, found)

	th.drive("queued-start-before-stop")
	refusal := readComment(t, th.comments)
	assert.Contains(t, refusal, "A stop sent after this start keeps apply `"+applyIdentifier+"` stopped.")
	pending, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.Nil(t, pending, "the refused start records no start request")
	reloaded, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Stopped, reloaded.State)

	th.queue("queued-start-after-stop", 43, "alice", stopSentAt.Add(2*time.Second).Truncate(time.Second))
	th.drive("queued-start-after-stop")
	accepted := readComment(t, th.comments)
	assert.Contains(t, accepted, "Start Request Accepted")
	pending, err = store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, pending, "the start posted after the stop is recorded")
	assert.Equal(t, "github:alice@octocat/hello-world#1", pending.RequestedBy)
}

// Two operators comment `start` on a stopped schema change, and the durable
// driver runs the first comment's start and then the second's while nothing
// resumes the apply. The first start is recorded and acknowledged as accepted.
// The second finds that start still pending and joins it instead of recording
// another: the apply keeps one pending start request, owned by the first
// operator, that now carries the second comment's command and is unchanged
// otherwise. The second comment is answered as already requested.
func TestE2EDurableStartsFromTwoCommentsJoinOnePendingStart(t *testing.T) {
	ctx := t.Context()
	th := newDurableStartHarness(t, "apply_def04567", "durable_start_join_db")
	posted := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	th.queue("durable-start-first-comment", 42, "alice", posted)
	th.drive("durable-start-first-comment")
	first := readComment(t, th.comments)
	assert.Contains(t, first, "Start request accepted. SchemaBot will resume this schema change")
	assert.Contains(t, first, "`"+th.applyIdentifier+"`")
	assert.Contains(t, first, "@alice")
	recorded := th.startRequest()
	assert.Equal(t, storage.ControlRequestPending, recorded.Status)
	assert.Equal(t, "github:alice@octocat/hello-world#1", recorded.RequestedBy)
	assert.Equal(t, 1, th.startRequestCount())
	assertControlCommandID(t, recorded, storage.NewControlCommandID(th.applyID, 42))

	th.queue("durable-start-second-comment", 43, "bob", posted.Add(time.Second))
	th.drive("durable-start-second-comment")
	second := readComment(t, th.comments)
	assert.Contains(t, second, "Start was already requested. SchemaBot will keep the existing start request pending")
	assert.NotContains(t, second, "will resume this schema change")
	assert.Contains(t, second, "@bob")
	assert.Empty(t, th.comments, "each comment is answered once")

	joined := th.startRequest()
	assert.Equal(t, 1, th.startRequestCount(), "the second comment joins the pending start instead of recording another")
	assert.Equal(t, recorded.ID, joined.ID)
	assert.Equal(t, recorded.Revision, joined.Revision, "joining a pending start does not re-arm it")
	assert.Equal(t, storage.ControlRequestPending, joined.Status)
	assert.Equal(t, "github:alice@octocat/hello-world#1", joined.RequestedBy, "the first operator still owns the start")
	assertControlCommandID(t, joined, storage.NewControlCommandID(th.applyID, 43))

	reloaded, err := th.store.Applies().GetByApplyIdentifier(ctx, th.applyIdentifier)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Stopped, reloaded.State, "nothing resumes the apply while the start is pending")
	assert.Equal(t, map[string]int{
		"Start requested by user (caller: github:alice@octocat/hello-world#1)": 1,
		"Start requested by user (caller: github:bob@octocat/hello-world#1)":   1,
	}, th.startRequestedLogs(), "each comment logs one start")
}

// An operator comments `start` on a stopped schema change and the durable
// driver records the start and acknowledges it. GitHub then redelivers that
// comment, reusing its delivery ID, while the start is still pending, and the
// driver runs the comment again. The comment is the same command that already
// holds the pending start, so it is answered as already requested: the apply
// still has one start request, with the same revision and command, and the
// start is logged once. The operator sees one acceptance, followed by one
// reply saying the start was already requested. The inbox does not stop the
// second run here, since GitHub's Redeliver reopens a completed delivery:
// the start request's command ID does, so a redelivery cannot record or
// re-arm a start a second time (CO-1, CO-2).
func TestE2EDurableStartRedeliveredWhilePendingIsAnsweredAsAlreadyRequested(t *testing.T) {
	ctx := t.Context()
	th := newDurableStartHarness(t, "apply_efa15678", "durable_start_redeliver_db")
	deliveryID := "durable-start-redelivered-comment"
	posted := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)

	th.queue(deliveryID, 42, "alice", posted)
	th.drive(deliveryID)
	acceptance := readComment(t, th.comments)
	assert.Contains(t, acceptance, "Start request accepted. SchemaBot will resume this schema change")
	assert.Contains(t, acceptance, "@alice")
	recorded := th.startRequest()
	assert.Equal(t, storage.ControlRequestPending, recorded.Status)
	assertControlCommandID(t, recorded, storage.NewControlCommandID(th.applyID, 42))

	// A completed delivery is reopened by the same delivery ID, so this is the
	// redelivery GitHub's Redeliver action sends, not a duplicate the inbox drops.
	th.queue(deliveryID, 42, "alice", posted)
	reopened, err := th.store.WebhookEvents().GetByDeliveryID(ctx, storage.ProviderGitHub, deliveryID)
	require.NoError(t, err)
	require.NotNil(t, reopened)
	assert.Equal(t, storage.WebhookEventPending, reopened.State, "the redelivery is queued to run again")
	th.drive(deliveryID)

	reply := readComment(t, th.comments)
	assert.Contains(t, reply, "Start was already requested. SchemaBot will keep the existing start request pending")
	assert.NotContains(t, reply, "will resume this schema change")
	assert.Contains(t, reply, "@alice")
	assert.Empty(t, th.comments, "the redelivery is answered once")

	after := th.startRequest()
	assert.Equal(t, 1, th.startRequestCount(), "the redelivery records no second start request")
	assert.Equal(t, recorded.ID, after.ID)
	assert.Equal(t, recorded.Revision, after.Revision, "the redelivery does not re-arm the start")
	assert.Equal(t, storage.ControlRequestPending, after.Status)
	assertControlCommandID(t, after, storage.NewControlCommandID(th.applyID, 42))

	reloaded, err := th.store.Applies().GetByApplyIdentifier(ctx, th.applyIdentifier)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Stopped, reloaded.State, "nothing resumes the apply while the start is pending")
	assert.Equal(t, map[string]int{
		"Start requested by user (caller: github:alice@octocat/hello-world#1)": 1,
	}, th.startRequestedLogs(), "the redelivery logs no second start")
}

// durableStartHarness is a stopped schema change whose start comments run
// through the durable webhook inbox and driver against real storage. Nothing
// resumes the apply, so a recorded start stays pending.
type durableStartHarness struct {
	t               *testing.T
	store           storage.Storage
	db              *sql.DB
	service         *api.Service
	handler         *Handler
	applyID         int64
	applyIdentifier string
	// comments receives each comment posted to the PR, in order.
	comments chan string
}

func newDurableStartHarness(t *testing.T, applyIdentifier, database string) *durableStartHarness {
	t.Helper()
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})
	// The inbox is shared across this package's tests, so leftover rows would
	// otherwise be claimed ahead of this test's deliveries.
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM webhook_events")
	require.NoError(t, err)

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.Stopped
	storedApply.UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Applies().Update(ctx, storedApply))
	storedTasks, err := store.Tasks().GetByApplyID(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, storedTasks, 1)
	storedTasks[0].State = state.Task.Stopped
	storedTasks[0].UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Tasks().Update(ctx, storedTasks[0]))

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/{id}/reactions", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{})
	h := NewHandler(service, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}, nil, testLogger(),
		WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
	return &durableStartHarness{
		t:               t,
		store:           store,
		db:              schemabotDB,
		service:         service,
		handler:         h,
		applyID:         applyID,
		applyIdentifier: applyIdentifier,
		comments:        comments,
	}
}

// queue delivers a start comment to the webhook endpoint and expects it to be
// queued in the inbox for the driver.
func (th *durableStartHarness) queue(deliveryID string, commentID int64, user string, posted time.Time) {
	th.t.Helper()
	req := buildWebhookRequest(th.t, webhookPayloadOpts{
		comment:   "schemabot start " + th.applyIdentifier + " -e staging",
		userLogin: user,
		isPR:      true,
		commentID: commentID,
		createdAt: posted,
	}, nil)
	req.Header.Set(headerDeliveryID, deliveryID)
	rr := httptest.NewRecorder()
	th.handler.ServeHTTP(rr, req)
	require.Equal(th.t, http.StatusOK, rr.Code)
	require.JSONEq(th.t, `{"message":"start queued"}`, rr.Body.String())
}

// drive runs the next queued delivery and expects it to be the one named.
func (th *durableStartHarness) drive(deliveryID string) {
	th.t.Helper()
	ctx := th.t.Context()
	require.True(th.t, th.handler.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0"), "expected the queued start to be claimed")
	row, err := th.store.WebhookEvents().GetByDeliveryID(ctx, storage.ProviderGitHub, deliveryID)
	require.NoError(th.t, err)
	require.NotNil(th.t, row)
	assert.Equal(th.t, storage.WebhookEventCompleted, row.State, "the start delivery completes rather than retrying")
}

// startRequest returns the apply's start control request, which must exist.
func (th *durableStartHarness) startRequest() *storage.ApplyControlRequest {
	th.t.Helper()
	req, err := th.store.ControlRequests().GetByOperation(th.t.Context(), th.applyID, storage.ControlOperationStart)
	require.NoError(th.t, err)
	require.NotNil(th.t, req, "the apply has a start request")
	return req
}

// startRequestCount counts the apply's start control request rows.
func (th *durableStartHarness) startRequestCount() int {
	th.t.Helper()
	var count int
	err := th.db.QueryRowContext(th.t.Context(),
		"SELECT COUNT(*) FROM `apply_control_requests` WHERE `apply_id` = ? AND `operation` = ?",
		th.applyID, storage.ControlOperationStart).Scan(&count)
	require.NoError(th.t, err)
	return count
}

// startRequestedLogs counts the apply's "Start requested by user" log entries
// by message.
func (th *durableStartHarness) startRequestedLogs() map[string]int {
	th.t.Helper()
	logs, err := th.store.ApplyLogs().List(th.t.Context(), storage.ApplyLogFilter{ApplyID: th.applyID, Limit: 20})
	require.NoError(th.t, err)
	counts := map[string]int{}
	for _, entry := range logs {
		if strings.HasPrefix(entry.Message, "Start requested by user") {
			counts[entry.Message]++
		}
	}
	return counts
}

func assertControlCommandID(t *testing.T, req *storage.ApplyControlRequest, want string) {
	t.Helper()
	got, err := req.ControlCommandID()
	require.NoError(t, err)
	assert.Equal(t, want, got, "the command recorded on the start request")
}

// TestE2EStartCommandRecordsDurableRequest verifies that a PR comment start
// command records durable operator intent for a stopped apply without directly
// claiming execution from the webhook process. A newer comment gets its own
// answer, and a command that runs again while its start is pending answers the
// PR once: not at all when its answer is already recorded, and once when it is
// not.
func TestE2EStartCommandRecordsDurableRequest(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_bcdf2345"
	database := "start_pr_comments_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.Stopped
	storedApply.UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Applies().Update(ctx, storedApply))
	storedTasks, err := store.Tasks().GetByApplyID(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, storedTasks, 1)
	storedTasks[0].State = state.Task.Stopped
	storedTasks[0].UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Tasks().Update(ctx, storedTasks[0]))

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	recordReaction := func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", recordReaction)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/43/reactions", recordReaction)

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postStartCommand(t, h, applyIdentifier, "alice")
	firstComment := readComment(t, comments)
	assert.Contains(t, firstComment, "Start Request Accepted")
	assert.Contains(t, firstComment, "`"+applyIdentifier+"`")
	assert.Contains(t, firstComment, "@alice")

	controlReq, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, controlReq)
	assert.Equal(t, "github:alice@octocat/hello-world#1", controlReq.RequestedBy)
	assert.Equal(t, storage.ControlRequestPending, controlReq.Status)

	// Bob's is a comment of his own, so it is a new start command that joins
	// the pending start rather than a re-send of alice's.
	bobReq := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot start " + applyIdentifier + " -e staging",
		userLogin: "bob",
		isPR:      true,
		commentID: 43,
	}, nil)
	bobRR := httptest.NewRecorder()
	h.ServeHTTP(bobRR, bobReq)
	require.Equal(t, http.StatusOK, bobRR.Code)
	assert.Contains(t, bobRR.Body.String(), "start started")
	secondComment := readComment(t, comments)
	assert.Contains(t, secondComment, "Start was already requested")
	assert.Contains(t, secondComment, "@bob")

	// Each command's answer is recorded on the start request once it lands.
	// The two answers are recorded by their own runs, in either order.
	aliceCommand := storage.NewControlCommandID(applyID, 42)
	bobCommand := storage.NewControlCommandID(applyID, 43)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		start, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
		if !assert.NoError(collect, err) || !assert.NotNil(collect, start) {
			return
		}
		notice, _, err := decodePRNotice(start)
		if !assert.NoError(collect, err) {
			return
		}
		assert.ElementsMatch(collect, []string{aliceCommand, bobCommand}, notice.AcknowledgedCommands)
	}, webhookIntegrationCheckRunDeadline, 20*time.Millisecond, "both start commands' answers are recorded on the start request")

	// alice's comment runs again while the start is pending, as a re-drive of
	// its delivery does. It is the same command and the PR already has its
	// answer, so it posts nothing and logs no second start.
	aliceStart := NewCommandParser().ParseCommand("schemabot start " + applyIdentifier + " -e staging")
	aliceStart.CommentID = 42
	retry, err := h.startCommandCore(ctx, "octocat/hello-world", 1, 12345, "alice", aliceStart)
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Empty(t, comments, "a re-drive whose answer is already on the PR posts nothing")

	// When the first run stopped after recording the start but before its
	// answer was recorded, the re-drive answers alice once, as already
	// requested, and records that the answer landed.
	found, err := store.ControlRequests().UpdateMetadata(ctx, applyID, storage.ControlOperationStart, func(start *storage.ApplyControlRequest) ([]byte, error) {
		fields := map[string]json.RawMessage{}
		require.NoError(t, json.Unmarshal(start.Metadata, &fields))
		delete(fields, prNoticeMetadataKey)
		return json.Marshal(fields)
	})
	require.NoError(t, err)
	require.True(t, found)
	retry, err = h.startCommandCore(ctx, "octocat/hello-world", 1, 12345, "alice", aliceStart)
	require.NoError(t, err)
	assert.False(t, retry)
	thirdComment := readComment(t, comments)
	assert.Contains(t, thirdComment, "Start was already requested")
	assert.Contains(t, thirdComment, "@alice")
	assert.Empty(t, comments, "the re-drive posts only one answer")
	start, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	notice, _, err := decodePRNotice(start)
	require.NoError(t, err)
	assert.Equal(t, []string{aliceCommand}, notice.AcknowledgedCommands)

	logs, err := store.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: applyID, Limit: 20})
	require.NoError(t, err)
	startLogs := map[string]int{}
	for _, entry := range logs {
		if strings.HasPrefix(entry.Message, "Start requested by user") {
			startLogs[entry.Message]++
		}
	}
	assert.Equal(t, map[string]int{
		"Start requested by user (caller: github:alice@octocat/hello-world#1)": 1,
		"Start requested by user (caller: github:bob@octocat/hello-world#1)":   1,
	}, startLogs, "each start command logs one start, however often it is delivered")

	assertReactionEventually(t, reactions)
	assertReactionEventually(t, reactions)
}

// TestE2EStartAnswerIsRecordedOnlyOnceItLands: an operator starts a stopped
// schema change from its PR, and GitHub fails the post of SchemaBot's answer.
// The start is recorded, but its answer is not, so the command's re-drive
// answers it. That re-drive's run is cancelled right after its answer lands,
// and the answer is recorded anyway, so a later re-drive posts nothing.
func TestE2EStartAnswerIsRecordedOnlyOnceItLands(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_bcdf3456"
	database := "start_answer_recorded_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.Stopped
	storedApply.UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Applies().Update(ctx, storedApply))
	storedTasks, err := store.Tasks().GetByApplyID(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, storedTasks, 1)
	storedTasks[0].State = state.Task.Stopped
	storedTasks[0].UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Tasks().Update(ctx, storedTasks[0]))

	// onPost decides how GitHub answers the next comment post.
	var mu sync.Mutex
	var onPost func(w http.ResponseWriter, body string)
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		mu.Lock()
		respond := onPost
		mu.Unlock()
		respond(w, body.Body)
	})
	setOnPost := func(respond func(w http.ResponseWriter, body string)) {
		mu.Lock()
		defer mu.Unlock()
		onPost = respond
	}
	landed := func(w http.ResponseWriter, body string) {
		comments <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	}

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}
	aliceStart := NewCommandParser().ParseCommand("schemabot start " + applyIdentifier + " -e staging")
	aliceStart.CommentID = 42
	aliceCommand := storage.NewControlCommandID(applyID, 42)
	recordedAnswers := func() []string {
		t.Helper()
		start, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
		require.NoError(t, err)
		require.NotNil(t, start)
		notice, _, err := decodePRNotice(start)
		require.NoError(t, err)
		return notice.AcknowledgedCommands
	}

	setOnPost(func(w http.ResponseWriter, _ string) { w.WriteHeader(http.StatusInternalServerError) })
	retry, err := h.startCommandCore(ctx, "octocat/hello-world", 1, 12345, "alice", aliceStart)
	require.NoError(t, err)
	assert.False(t, retry)
	pending, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, pending, "the start is recorded although its answer did not land")
	assert.Empty(t, recordedAnswers(), "an answer that never landed is not recorded")

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	setOnPost(func(w http.ResponseWriter, body string) {
		landed(w, body)
		cancelRun()
	})
	retry, err = h.startCommandCore(runCtx, "octocat/hello-world", 1, 12345, "alice", aliceStart)
	require.NoError(t, err)
	assert.False(t, retry)
	answer := readComment(t, comments)
	assert.Contains(t, answer, "Start was already requested")
	assert.Equal(t, []string{aliceCommand}, recordedAnswers(), "an answer that landed is recorded although the run was cancelled")

	setOnPost(landed)
	retry, err = h.startCommandCore(ctx, "octocat/hello-world", 1, 12345, "alice", aliceStart)
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Empty(t, comments, "a re-drive whose answer is already on the PR posts nothing")
}

// TestE2EStartAcknowledgementDelayedPastAWithdrawal: an operator starts a
// stopped schema change from its PR, and while the start's acknowledgement is
// still being posted, a stop from the CLI withdraws the start. The stop holds
// its withdrawal notice back until the acknowledgement has landed, and the
// start command then posts it, so the PR reads acknowledgement, then
// withdrawal, once each, and ends on the withdrawal, matching the stopped apply.
func TestE2EStartAcknowledgementDelayedPastAWithdrawal(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_bcdf6789"
	database := "start_withdrawn_pr_comments_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.Stopped
	storedApply.UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Applies().Update(ctx, storedApply))
	// The apply was started from this PR's installation, so a stop from
	// elsewhere has a PR to tell.
	_, err = schemabotDB.ExecContext(ctx, "UPDATE applies SET installation_id = ? WHERE id = ?", 12345, applyID)
	require.NoError(t, err)
	storedTasks, err := store.Tasks().GetByApplyID(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, storedTasks, 1)
	storedTasks[0].State = state.Task.Stopped
	storedTasks[0].UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Tasks().Update(ctx, storedTasks[0]))

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{})

	client, mux := setupGitHubServer(t)
	var (
		mu     sync.Mutex
		landed []string
	)
	land := func(body string) {
		mu.Lock()
		defer mu.Unlock()
		landed = append(landed, body)
	}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		if strings.Contains(body.Body, "Start Request Accepted") {
			// Hold the acknowledgement until a CLI stop has withdrawn the
			// start and the withdrawal is recorded on the start request.
			resp, err := service.ExecuteStop(ctx, apitypes.ControlRequest{ApplyID: applyIdentifier, Environment: "staging", Caller: "cli:bob@laptop.local"})
			assert.NoError(t, err)
			if assert.NotNil(t, resp) {
				assert.Equal(t, apitypes.ControlStatusStartWithdrawn, resp.Status)
			}
			assert.Eventually(t, func() bool {
				start, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationStart)
				if err != nil || start == nil {
					return false
				}
				var metadata struct {
					Notice prNotice `json:"pr_notice"`
				}
				return json.Unmarshal(start.Metadata, &metadata) == nil && metadata.Notice.Withdrawn
			}, webhookIntegrationCheckRunDeadline, 20*time.Millisecond, "the withdrawal is recorded on the start request")
		}
		land(body.Body)
		w.WriteHeader(http.StatusCreated)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99}))
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 1}))
	})

	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}
	service.OnQueuedStartWithdrawn = h.reportQueuedStartWithdrawn

	postStartCommand(t, h, applyIdentifier, "alice")

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(landed) == 2
	}, webhookIntegrationCheckRunDeadline, 50*time.Millisecond, "the acknowledgement and the notice")
	drainCtx, cancel := context.WithTimeout(ctx, webhookIntegrationCheckRunDeadline)
	defer cancel()
	h.DrainInProcessWebhookWork(drainCtx)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, landed, 2, "the notice is posted once")
	assert.Contains(t, landed[0], "Start Request Accepted")
	assert.Contains(t, landed[1], "## Start Withdrawn", "the PR ends on the withdrawal")
	assert.NotContains(t, landed[1], "Stopped by", "a CLI stopper is not named")
	final, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, final)
	assert.Equal(t, state.Apply.Stopped, final.State, "the stop won; the apply stays stopped")
}

// TestE2EStartCommandRejectsCompletedApply verifies that a PR comment start
// command surfaces an actionable error when the apply is already terminal and
// does not record a durable start request.
func TestE2EStartCommandRejectsCompletedApply(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_cfab3456"
	database := "start_pr_comments_completed_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.Completed
	storedApply.UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Applies().Update(ctx, storedApply))

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postStartCommand(t, h, applyIdentifier, "alice")
	comment := readComment(t, comments)
	assert.Contains(t, comment, "Start Failed")
	assert.Contains(t, comment, "already completed and cannot be started")

	pendingStart, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.Nil(t, pendingStart)
	assertReactionEventually(t, reactions)
}

// An operator comments cancel or stop on a schema change that already
// finished. The command has nothing to act on, so the reply is headed by that
// outcome rather than as a failure, its line says how the schema change
// finished, and no control request is recorded.
func TestE2EControlCommandOnFinishedApplyIsHeadedByTheOutcome(t *testing.T) {
	tests := []struct {
		name            string
		applyIdentifier string
		database        string
		finished        string
		operation       storage.ControlOperation
		post            func(t *testing.T, h *Handler, applyIdentifier, user string)
		heading         string
		want            string
	}{
		{
			name:            "cancel of a completed schema change",
			applyIdentifier: "apply_cfab3457",
			database:        "cancel_pr_comments_completed_db",
			finished:        state.Apply.Completed,
			operation:       storage.ControlOperationCancel,
			post:            postCancelCommand,
			heading:         "## ℹ️ Nothing to Cancel",
			want:            "Schema change already completed, so there is nothing to cancel.",
		},
		{
			name:            "stop of a failed schema change",
			applyIdentifier: "apply_cfab3458",
			database:        "stop_pr_comments_failed_db",
			finished:        state.Apply.Failed,
			operation:       storage.ControlOperationStop,
			post:            postStopCommand,
			heading:         "## ℹ️ Nothing to Stop",
			want:            "Schema change already failed, so there is nothing to stop.",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
			require.NoError(t, err)
			require.NoError(t, schemabotDB.PingContext(ctx))

			store := mysqlstore.New(schemabotDB)
			cleanupStopCommandTestRows(t, schemabotDB, tt.applyIdentifier, tt.database)
			t.Cleanup(func() {
				cleanupStopCommandTestRows(t, schemabotDB, tt.applyIdentifier, tt.database)
				utils.CloseAndLog(schemabotDB)
			})

			applyID := createStopCommandApply(t, store, tt.applyIdentifier, tt.database)
			storedApply, err := store.Applies().GetByApplyIdentifier(ctx, tt.applyIdentifier)
			require.NoError(t, err)
			require.NotNil(t, storedApply)
			storedApply.State = tt.finished
			storedApply.UpdatedAt = time.Now().UTC()
			require.NoError(t, store.Applies().Update(ctx, storedApply))

			client, mux := setupGitHubServer(t)
			comments := make(chan string, 10)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Body string `json:"body"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				comments <- body.Body
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
			})
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
			})

			service := apiServiceForStopCommandTest(t, store, tt.database)
			service.RegisterTernClient(tt.database, "staging", &stopCommandTernClient{})
			h := &Handler{
				insecureSkipSignatureVerification: true,
				service:                           service,
				ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
				logger:                            testLogger(),
			}

			tt.post(t, h, tt.applyIdentifier, "alice")
			comment := readComment(t, comments)
			assert.True(t, strings.HasPrefix(comment, tt.heading), "the heading names the outcome, got: %q", comment)
			assert.Contains(t, comment, tt.want)
			assert.Contains(t, comment, "@alice")
			assert.NotContains(t, comment, "Failed")
			assert.NotContains(t, comment, "### Error")

			pending, err := store.ControlRequests().GetPending(ctx, applyID, tt.operation)
			require.NoError(t, err)
			assert.Nil(t, pending, "a command with nothing to act on records no request")
		})
	}
}

// TestE2ECutoverCommandRecordsDurableRequest verifies that a PR comment
// cutover command records durable operator intent for the exact apply and
// environment, then leaves the operator owner to perform the data-plane action.
func TestE2ECutoverCommandRecordsDurableRequest(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_cdef3456"
	database := "cutover_pr_comments_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.WaitingForCutover
	storedApply.SetOptions(storage.ApplyOptions{DeferCutover: true})
	require.NoError(t, store.Applies().Update(ctx, storedApply))
	storedTasks, err := store.Tasks().GetByApplyID(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, storedTasks, 1)
	storedTasks[0].State = state.Task.WaitingForCutover
	storedTasks[0].UpdatedAt = time.Now().UTC()
	require.NoError(t, store.Tasks().Update(ctx, storedTasks[0]))

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{remote: true})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postCutoverCommand(t, h, applyIdentifier, "alice")
	comment := readComment(t, comments)
	assert.Contains(t, comment, "Cutover Request Accepted")
	assert.Contains(t, comment, "`"+applyIdentifier+"`")
	assert.Contains(t, comment, "@alice")

	controlReq, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, controlReq)
	assert.Equal(t, "github:alice@octocat/hello-world#1", controlReq.RequestedBy)
	assert.Equal(t, storage.ControlRequestPending, controlReq.Status)

	logs, err := store.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: applyID, Limit: 20})
	require.NoError(t, err)
	assert.True(t, applyLogContains(logs, "Cutover requested by user (caller: github:alice@octocat/hello-world#1)"))
	assertReactionEventually(t, reactions)
}

// TestE2ESkipRevertCommandAcceptsApplyID is the regression guard for the
// "Missing Apply ID" bug: a `schemabot skip-revert <apply-id> -e staging` PR
// comment must parse the positional apply ID and be accepted, not rejected as
// missing. It drives the full comment → dispatch → handler path against a
// PlanetScale apply in its revert window.
func TestE2ESkipRevertCommandAcceptsApplyID(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_5e6f7890"
	database := "skip_revert_pr_comments_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	// Skip-revert is only valid for a PlanetScale apply in its revert window, so
	// seed the engine at creation and move the apply into the revert window.
	applyID := createStopCommandApplyWithEngine(t, store, applyIdentifier, database, storage.EnginePlanetScale)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.RevertWindow
	require.NoError(t, store.Applies().Update(ctx, storedApply))

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	service.RegisterTernClient(database, "staging", &stopCommandTernClient{remote: true})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postSkipRevertCommand(t, h, applyIdentifier, "alice")
	comment := readComment(t, comments)
	// Accepted (not the "Missing Apply ID" rejection) proves the positional apply
	// ID was parsed from the comment.
	assert.Contains(t, comment, "Skip-Revert Request Accepted")
	assert.Contains(t, comment, "`"+applyIdentifier+"`")

	logs, err := store.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: applyID, Limit: 20})
	require.NoError(t, err)
	assert.True(t, applyLogContains(logs, "Skip-revert triggered by user"))

	assertReactionEventually(t, reactions)
}

// TestE2ERevertCommandRevertsApply verifies that a `schemabot revert <apply-id>
// -e staging` PR comment reverts a schema change during its revert window: the
// apply ID is parsed, a durable revert control request is recorded, the
// data-plane revert is invoked immediately, and the PR shows the
// acknowledgement. The durable request is the apply owner's retry path if the
// immediate attempt cannot land.
func TestE2ERevertCommandRevertsApply(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_abcd1234"
	database := "revert_pr_comments_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	// Revert is only valid for a PlanetScale apply in its revert window, so seed
	// the engine at creation and move the apply into the revert window.
	applyID := createStopCommandApplyWithEngine(t, store, applyIdentifier, database, storage.EnginePlanetScale)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.RevertWindow
	require.NoError(t, store.Applies().Update(ctx, storedApply))

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	ternClient := &stopCommandTernClient{remote: true}
	service.RegisterTernClient(database, "staging", ternClient)
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postRevertCommand(t, h, applyIdentifier, "alice")
	comment := readComment(t, comments)
	assert.Contains(t, comment, "Revert Request Accepted")
	assert.Contains(t, comment, "`"+applyIdentifier+"`")
	assert.Contains(t, comment, "@alice")

	logs, err := store.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: applyID, Limit: 20})
	require.NoError(t, err)
	assert.True(t, applyLogContains(logs, "Revert triggered by user"))

	ternClient.mu.Lock()
	revertCalls := ternClient.revertCalls
	ternClient.mu.Unlock()
	assert.Equal(t, 1, revertCalls, "the data-plane revert should be invoked exactly once")

	// Revert is a durable control request, like the other control operations, so
	// it survives an API restart and can be driven by the apply owner. The
	// immediate attempt succeeded here, so the request lands completed.
	controlReq, err := store.ControlRequests().GetByOperation(ctx, applyID, storage.ControlOperationRevert)
	require.NoError(t, err)
	require.NotNil(t, controlReq, "revert should record a durable control request")
	assert.Equal(t, storage.ControlRequestCompleted, controlReq.Status)

	assertReactionEventually(t, reactions)
}

// TestE2ECutoverCommandRejectsPendingStop verifies that a PR comment cutover
// command honors an outstanding stop request for the same apply, preserving the
// operator's stop intent and surfacing the rejection back to the PR.
func TestE2ECutoverCommandRejectsPendingStop(t *testing.T) {
	ctx := t.Context()
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	require.NoError(t, schemabotDB.PingContext(ctx))

	store := mysqlstore.New(schemabotDB)
	applyIdentifier := "apply_defa4567"
	database := "cutover_pr_comments_stop_pending_db"
	cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
	t.Cleanup(func() {
		cleanupStopCommandTestRows(t, schemabotDB, applyIdentifier, database)
		utils.CloseAndLog(schemabotDB)
	})

	applyID := createStopCommandApply(t, store, applyIdentifier, database)
	storedApply, err := store.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	require.NoError(t, err)
	require.NotNil(t, storedApply)
	storedApply.State = state.Apply.WaitingForCutover
	storedApply.SetOptions(storage.ApplyOptions{DeferCutover: true})
	require.NoError(t, store.Applies().Update(ctx, storedApply))
	_, alreadyPending, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     applyID,
		Operation:   storage.ControlOperationStop,
		RequestedBy: "github:stopper@octocat/hello-world#1",
	})
	require.NoError(t, err)
	require.False(t, alreadyPending)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	reactions := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	service := apiServiceForStopCommandTest(t, store, database)
	ternClient := &stopCommandTernClient{remote: true}
	service.RegisterTernClient(database, "staging", ternClient)
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	postCutoverCommand(t, h, applyIdentifier, "cutter")
	comment := readComment(t, comments)
	assert.Contains(t, comment, "pending stop request")
	assert.Contains(t, comment, "cutover")

	pendingStop, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, pendingStop)
	assert.Equal(t, "github:stopper@octocat/hello-world#1", pendingStop.RequestedBy)
	pendingCutover, err := store.ControlRequests().GetPending(ctx, applyID, storage.ControlOperationCutover)
	require.NoError(t, err)
	assert.Nil(t, pendingCutover)
	logs, err := store.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: applyID, Limit: 20})
	require.NoError(t, err)
	assert.True(t, applyLogContains(logs, "Pending stop request blocked cutover (caller: github:stopper@octocat/hello-world#1)"))
	assertReactionEventually(t, reactions)
}

func apiServiceForStopCommandTest(t *testing.T, store storage.Storage, database string) *api.Service {
	t.Helper()
	return api.New(store, &api.ServerConfig{
		Databases: map[string]api.DatabaseConfig{
			database: {
				Type: storage.DatabaseTypeMySQL,
				Environments: map[string]api.EnvironmentConfig{
					"staging": {},
				},
			},
		},
	}, nil, testLogger())
}

func createStopCommandApply(t *testing.T, store storage.Storage, applyIdentifier, database string) int64 {
	t.Helper()
	return createStopCommandApplyWithEngine(t, store, applyIdentifier, database, storage.EngineSpirit)
}

// createStopCommandApplyWithEngine seeds a running apply (and its single task)
// for the given engine. The engine is set at creation because Applies().Update
// does not persist the engine column — a control command that gates on engine
// (skip-revert is PlanetScale-only) must have it right from the insert.
func createStopCommandApplyWithEngine(t *testing.T, store storage.Storage, applyIdentifier, database, engine string) int64 {
	t.Helper()
	now := time.Now().UTC()
	apply := &storage.Apply{
		ApplyIdentifier: applyIdentifier,
		PlanID:          1,
		Database:        database,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Deployment:      database,
		Caller:          "github:creator@octocat/hello-world#1",
		Engine:          engine,
		State:           state.Apply.Running,
		Options:         []byte("{}"),
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	tasks := []*storage.Task{
		{
			TaskIdentifier: "task_" + applyIdentifier,
			PlanID:         1,
			Database:       database,
			DatabaseType:   storage.DatabaseTypeMySQL,
			Engine:         engine,
			Repository:     "octocat/hello-world",
			PullRequest:    1,
			Environment:    "staging",
			State:          state.Task.Running,
			Namespace:      database,
			TableName:      "users",
			DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			DDLAction:      "alter",
			Options:        []byte("{}"),
			CreatedAt:      now,
			UpdatedAt:      now,
		},
	}
	applyID, err := store.Applies().CreateWithTasks(t.Context(), apply, tasks)
	require.NoError(t, err)
	return applyID
}

func cleanupStopCommandTestRows(t *testing.T, db *sql.DB, applyIdentifier, database string) {
	t.Helper()
	cleanupCtx := context.WithoutCancel(t.Context())
	statements := []string{
		"DELETE al FROM `apply_logs` al JOIN `applies` a ON al.`apply_id` = a.`id` WHERE a.`apply_identifier` = ?",
		"DELETE acr FROM `apply_control_requests` acr JOIN `applies` a ON acr.`apply_id` = a.`id` WHERE a.`apply_identifier` = ?",
		"DELETE FROM `tasks` WHERE `database_name` = ?",
		"DELETE FROM `applies` WHERE `apply_identifier` = ?",
	}
	args := [][]any{{applyIdentifier}, {applyIdentifier}, {database}, {applyIdentifier}}
	for i, stmt := range statements {
		_, err := db.ExecContext(cleanupCtx, stmt, args[i]...)
		require.NoError(t, err)
	}
}

func postStopCommand(t *testing.T, h *Handler, applyIdentifier, user string) {
	t.Helper()
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot stop " + applyIdentifier + " -e staging",
		userLogin: user,
		isPR:      true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "stop started")
}

func postCancelCommand(t *testing.T, h *Handler, applyIdentifier, user string) {
	t.Helper()
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot cancel " + applyIdentifier + " -e staging",
		userLogin: user,
		isPR:      true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "cancel started")
}

func postStartCommand(t *testing.T, h *Handler, applyIdentifier, user string) {
	t.Helper()
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot start " + applyIdentifier + " -e staging",
		userLogin: user,
		isPR:      true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "start started")
}

func postCutoverCommand(t *testing.T, h *Handler, applyIdentifier, user string) {
	t.Helper()
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot cutover " + applyIdentifier + " -e staging",
		userLogin: user,
		isPR:      true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "cutover started")
}

func postSkipRevertCommand(t *testing.T, h *Handler, applyIdentifier, user string) {
	t.Helper()
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot skip-revert " + applyIdentifier + " -e staging",
		userLogin: user,
		isPR:      true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "skip-revert started")
}

func postRevertCommand(t *testing.T, h *Handler, applyIdentifier, user string) {
	t.Helper()
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:   "schemabot revert " + applyIdentifier + " -e staging",
		userLogin: user,
		isPR:      true,
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "revert started")
}

func readComment(t *testing.T, comments chan string) string {
	t.Helper()
	select {
	case body := <-comments:
		return body
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for control command comment")
		return ""
	}
}

func assertReactionEventually(t *testing.T, reactions chan string) {
	t.Helper()
	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for acknowledgment reaction")
	}
}

func applyLogContains(logs []*storage.ApplyLog, want string) bool {
	for _, log := range logs {
		if strings.Contains(log.Message, want) {
			return true
		}
	}
	return false
}

type stopCommandTernClient struct {
	tern.Client
	mu          sync.Mutex
	remote      bool
	stopCalls   int
	cancelCalls int
	revertCalls int
	onStop      func(context.Context, *ternv1.StopRequest) (*ternv1.StopResponse, error)
}

func (c *stopCommandTernClient) Plan(context.Context, *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	return nil, nil
}

func (c *stopCommandTernClient) Apply(context.Context, *ternv1.ApplyRequest) (*ternv1.ApplyResponse, error) {
	return nil, nil
}

func (c *stopCommandTernClient) Progress(context.Context, *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	return nil, nil
}
func (c *stopCommandTernClient) Logs(context.Context, *ternv1.LogsRequest) (*ternv1.LogsResponse, error) {
	return &ternv1.LogsResponse{}, nil
}

func (c *stopCommandTernClient) Cutover(context.Context, *ternv1.CutoverRequest) (*ternv1.CutoverResponse, error) {
	return nil, nil
}

func (c *stopCommandTernClient) Stop(ctx context.Context, req *ternv1.StopRequest) (*ternv1.StopResponse, error) {
	c.mu.Lock()
	c.stopCalls++
	c.mu.Unlock()
	if c.onStop != nil {
		return c.onStop(ctx, req)
	}
	return &ternv1.StopResponse{Accepted: true, StoppedCount: 1}, nil
}

func (c *stopCommandTernClient) Cancel(context.Context, *ternv1.CancelRequest) (*ternv1.CancelResponse, error) {
	c.mu.Lock()
	c.cancelCalls++
	c.mu.Unlock()
	return &ternv1.CancelResponse{Accepted: true, CancelledCount: 1}, nil
}

func (c *stopCommandTernClient) Start(context.Context, *ternv1.StartRequest) (*ternv1.StartResponse, error) {
	return nil, nil
}

func (c *stopCommandTernClient) Revert(context.Context, *ternv1.RevertRequest) (*ternv1.RevertResponse, error) {
	c.mu.Lock()
	c.revertCalls++
	c.mu.Unlock()
	return &ternv1.RevertResponse{Accepted: true}, nil
}

func (c *stopCommandTernClient) SkipRevert(context.Context, *ternv1.SkipRevertRequest) (*ternv1.SkipRevertResponse, error) {
	return &ternv1.SkipRevertResponse{Accepted: true}, nil
}

func (c *stopCommandTernClient) Health(context.Context) error { return nil }

func (c *stopCommandTernClient) ResumeApply(context.Context, *storage.Apply) error { return nil }

func (c *stopCommandTernClient) Endpoint() string { return "stop-command-test" }

func (c *stopCommandTernClient) IsRemote() bool { return c.remote }

func (c *stopCommandTernClient) SetPendingObserver(tern.ProgressObserver) {}

func (c *stopCommandTernClient) SetObserver(int64, tern.ProgressObserver) {}

func (c *stopCommandTernClient) Close() error { return nil }

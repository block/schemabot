package planetscale

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	ps "github.com/planetscale/planetscale-go/planetscale"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/lint"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/spirit/pkg/table"
)

const (
	resumeUsersTable  = "CREATE TABLE `users` (\n  `id` bigint NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	resumeOrdersTable = "CREATE TABLE `orders` (\n  `id` bigint NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
	resumeItemsTable  = "CREATE TABLE `items` (\n  `id` bigint NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
)

// shortenEngineWaits compresses the branch poll and wait heartbeat so a test
// can watch several of each without waiting on production pacing.
func shortenEngineWaits(t *testing.T) {
	t.Helper()
	origPoll, origHeartbeat := branchReadyPollInterval, waitHeartbeatInterval
	branchReadyPollInterval, waitHeartbeatInterval = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() {
		branchReadyPollInterval, waitHeartbeatInterval = origPoll, origHeartbeat
	})
}

// A resumed branch that already carries some of the plan's tables gets only
// the tables it lacks: the diff starts from the branch's real schema, so a
// table that exists is never re-created.
func TestDiffBranchForResume_DiffsFromTheBranchesRealSchema(t *testing.T) {
	e := &Engine{linter: lint.New(), logger: slog.New(slog.NewTextHandler(os.Stdout, nil))}
	current := map[string][]table.TableSchema{
		"commerce": {{Name: "users", Schema: resumeUsersTable}},
	}
	desired := schema.SchemaFiles{
		"commerce": {Files: map[string]string{"users.sql": resumeUsersTable + ";", "orders.sql": resumeOrdersTable + ";"}},
	}

	diff, err := e.diffBranchForResume(current, desired)

	require.NoError(t, err)
	require.Len(t, diff["commerce"], 1)
	assert.Equal(t, "orders", diff["commerce"][0].Table)
	assert.Equal(t, ddl.StatementCreateTable, diff["commerce"][0].Operation)
	assert.Contains(t, diff["commerce"][0].DDL, "CREATE TABLE `orders`")
}

// The branch is a copy of main, so it carries the tables ignore_tables withheld
// from the plan. They are left out of the resume's diff as the plan left them
// out, rather than proposed for DROP TABLE and refused as unplanned.
func TestDiffBranchForResume_LeavesOutIgnoredTables(t *testing.T) {
	e := &Engine{linter: lint.New(), logger: slog.New(slog.NewTextHandler(os.Stdout, nil))}
	current := map[string][]table.TableSchema{
		"commerce": {{Name: "users", Schema: resumeUsersTable}, {Name: "legacy_audit", Schema: "CREATE TABLE `legacy_audit` (\n  `id` bigint NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"}},
	}
	desired := schema.SchemaFiles{
		"commerce": {Files: map[string]string{"users.sql": resumeUsersTable + ";"}},
	}

	unfiltered, err := e.diffBranchForResume(current, desired)
	require.NoError(t, err)
	require.Len(t, unfiltered["commerce"], 1, "without the filter the ignored table reads as a drop")
	assert.Equal(t, ddl.StatementDropTable, unfiltered["commerce"][0].Operation)

	diff, err := e.diffBranchForResume(withoutIgnoredTables(current, mustIgnoredTables(t, []string{"legacy_audit"})), desired)
	require.NoError(t, err)
	assert.Empty(t, diff["commerce"])
}

// A resume runs only what the plan approved. Planned tables the branch already
// has are skipped, planned tables it still lacks run with the planned DDL, a
// keyspace whose only remaining work is its planned VSchema keeps that work,
// and a branch that differs on a table the plan never changes, or on a planned
// table in a way the plan never reviewed, is refused outright rather than
// "repaired" with DDL nobody reviewed.
func TestRemainingPlannedChanges(t *testing.T) {
	createOrders := engine.TableChange{Table: "orders", Operation: ddl.StatementCreateTable, DDL: resumeOrdersTable}
	createItems := engine.TableChange{Table: "items", Operation: ddl.StatementCreateTable, DDL: resumeItemsTable}
	vschemaFiles := schema.SchemaFiles{
		"commerce": {Files: map[string]string{"vschema.json": `{"sharded":true}`}},
	}

	tests := []struct {
		name        string
		planned     []engine.SchemaChange
		branchDiff  map[string][]engine.TableChange
		schemaFiles schema.SchemaFiles
		want        []engine.SchemaChange
		wantRefusal string
	}{
		{
			name: "planned tables the branch already has are skipped",
			planned: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{createOrders, createItems},
			}},
			branchDiff: map[string][]engine.TableChange{
				"commerce": {{Table: "items", Operation: ddl.StatementCreateTable, DDL: resumeItemsTable}},
			},
			want: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{createItems},
			}},
		},
		{
			name: "the reviewed DDL is matched by meaning, not by its formatting",
			planned: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}},
			}},
			branchDiff: map[string][]engine.TableChange{
				"commerce": {{Table: "users", Operation: ddl.StatementAlterTable, DDL: "alter table users add column email varchar(255)"}},
			},
			want: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}},
			}},
		},
		{
			name: "a planned table that also differs in a way nobody reviewed is refused",
			planned: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}},
			}},
			branchDiff: map[string][]engine.TableChange{
				"commerce": {{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255), DROP COLUMN `admin`"}},
			},
			wantRefusal: "still needs changes on `commerce.users` that differ from the reviewed DDL",
		},
		{
			name: "a branch with every planned table has nothing left",
			planned: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{createOrders},
			}},
			branchDiff: map[string][]engine.TableChange{},
			want:       nil,
		},
		{
			name: "a planned VSchema change is kept when no DDL remains",
			planned: []engine.SchemaChange{{
				Namespace:    "commerce",
				Metadata:     map[string]string{"vschema_changed": "true"},
				TableChanges: []engine.TableChange{createOrders},
			}},
			branchDiff:  map[string][]engine.TableChange{},
			schemaFiles: vschemaFiles,
			want: []engine.SchemaChange{{
				Namespace: "commerce",
				Metadata:  map[string]string{"vschema_changed": "true"},
			}},
		},
		{
			name: "the table is read from the planned DDL when the change does not name it",
			planned: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}},
			}},
			branchDiff: map[string][]engine.TableChange{
				"commerce": {{Table: "users", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}},
			},
			want: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{{DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)"}},
			}},
		},
		{
			name: "a difference on a table the plan does not change is refused",
			planned: []engine.SchemaChange{{
				Namespace:    "commerce",
				TableChanges: []engine.TableChange{createOrders},
			}},
			branchDiff: map[string][]engine.TableChange{
				"commerce": {
					{Table: "orders", Operation: ddl.StatementCreateTable, DDL: resumeOrdersTable},
					{Table: "users", Operation: ddl.StatementCreateTable, DDL: resumeUsersTable},
				},
				"inventory": {{Table: "stock", Operation: ddl.StatementCreateTable, DDL: "CREATE TABLE `stock` (`id` bigint)"}},
			},
			wantRefusal: "on `commerce.users` and `inventory.stock`, which the plan does not change",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := remainingPlannedChanges(tt.planned, tt.branchDiff, tt.schemaFiles)
			if tt.wantRefusal != "" {
				require.Error(t, err)
				var permanent *engine.PermanentError
				assert.ErrorAs(t, err, &permanent, "a branch that differs outside the plan cannot be fixed by retrying")
				assert.Contains(t, err.Error(), tt.wantRefusal)
				assert.Contains(t, err.Error(), "SchemaBot will not run DDL outside the plan. Plan and apply again.")
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// readinessClient reports the branch as not ready until the test releases it,
// so a test controls exactly how long a branch takes to prepare.
type readinessClient struct {
	psclient.PSClient

	mu       sync.Mutex
	ready    bool
	getErr   error
	created  []string
	getCalls int
}

func (c *readinessClient) GetBranch(_ context.Context, req *ps.GetDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.getCalls++
	if c.getErr != nil {
		return nil, c.getErr
	}
	return &ps.DatabaseBranch{Name: req.Branch, Ready: c.ready}, nil
}

func (c *readinessClient) CreateBranch(_ context.Context, req *ps.CreateDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.created = append(c.created, req.Name)
	return &ps.DatabaseBranch{Name: req.Name}, nil
}

func (c *readinessClient) markReady() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ready = true
}

func (c *readinessClient) createdBranches() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.created...)
}

// A branch of a large database can take longer to prepare than the driver's
// stall window. The wait reports itself on the apply's timeline while it
// continues, which is what keeps the driver from cancelling a healthy drive as
// wedged, and it still returns as soon as the branch is ready.
func TestWaitForBranchReady_ReportsTheWaitWhileTheBranchPrepares(t *testing.T) {
	shortenEngineWaits(t)
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &readinessClient{}

	var heartbeats []engine.ApplyEvent
	emit := func(event engine.ApplyEvent) {
		heartbeats = append(heartbeats, event)
		if len(heartbeats) == 2 {
			client.markReady()
		}
	}

	err := e.waitForBranchReady(t.Context(), client, "org", "testdb", "schemabot-testdb-slow", emit)

	require.NoError(t, err)
	require.Len(t, heartbeats, 2, "the wait returns at the first ready poll after the branch is released")
	for _, event := range heartbeats {
		assert.Contains(t, event.Message, "Waiting for branch schemabot-testdb-slow to be ready")
		assert.Contains(t, event.Message, "elapsed")
		assert.Equal(t, "schemabot-testdb-slow", event.Metadata["branch"])
	}
}

// A wait ended by the drive's own cancellation says so, so the caller can tell
// it apart from a branch that is gone.
func TestWaitForBranchReady_CancelledDriveIsNotAMissingBranch(t *testing.T) {
	shortenEngineWaits(t)
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := e.waitForBranchReady(ctx, &readinessClient{}, "org", "testdb", "schemabot-testdb-slow", nil)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.False(t, isNotFound(err))
}

// A drive cancelled while its resume waits on the branch leaves the branch and
// the stored resume state alone. Only the next driver, resuming against the
// same branch, picks the work back up — a cancelled wait never forks a second
// branch beside the first.
func TestResumeApply_CancelledBranchWaitDoesNotStartFresh(t *testing.T) {
	shortenEngineWaits(t)
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &readinessClient{}
	req := resumeRequest(t, &psMetadata{BranchName: "schemabot-testdb-slow"}, "apply-1a2b3c4d5e6f7890")
	resumeState := req.ResumeState

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := e.resumeApply(ctx, client, "org", req)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, client.createdBranches(), "a cancelled wait must not create a new branch")
	assert.Same(t, resumeState, req.ResumeState, "the stored resume state must survive for the next driver")
}

// branchGoneOnResumeClient reports the resumed branch as missing until the
// drive creates a branch, then carries the fresh drive to a deploy whose
// outcome is unknown. It records the deploy requests the drives create and
// read so a later resume can be checked against them.
type branchGoneOnResumeClient struct {
	unansweredDeployClient

	goneBranch           string
	branchMu             sync.Mutex
	branchCreated        bool
	deployRequestCreates int
	deployRequestReads   []uint64
}

func (c *branchGoneOnResumeClient) CreateDeployRequest(ctx context.Context, req *ps.CreateDeployRequestRequest) (*ps.DeployRequest, error) {
	c.branchMu.Lock()
	c.deployRequestCreates++
	c.branchMu.Unlock()
	return c.unansweredDeployClient.CreateDeployRequest(ctx, req)
}

func (c *branchGoneOnResumeClient) GetDeployRequest(ctx context.Context, req *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	c.branchMu.Lock()
	c.deployRequestReads = append(c.deployRequestReads, req.Number)
	c.branchMu.Unlock()
	return c.unansweredDeployClient.GetDeployRequest(ctx, req)
}

func (c *branchGoneOnResumeClient) GetBranch(ctx context.Context, req *ps.GetDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	c.branchMu.Lock()
	created := c.branchCreated
	c.branchMu.Unlock()
	if req.Branch == c.goneBranch && !created {
		return nil, &ps.Error{Code: ps.ErrNotFound}
	}
	return c.unansweredDeployClient.GetBranch(ctx, req)
}

func (c *branchGoneOnResumeClient) CreateBranch(ctx context.Context, req *ps.CreateDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	c.branchMu.Lock()
	c.branchCreated = true
	c.branchMu.Unlock()
	return c.unansweredDeployClient.CreateBranch(ctx, req)
}

// A resume whose branch is gone — deleted between the crash and the recovery —
// starts the apply fresh under the apply's own MigrationContext, so the fresh
// branch, which takes the plan's branch name again, and its deploy request are
// saved for the next resume. That deploy request is then the one recovery
// re-reads, so a deploy whose outcome is unknown pauses the apply rather than
// failing it beside a deploy that may be running, and the resume that follows
// reattaches to that deploy request instead of opening another branch or
// deploy request beside it.
func TestResumeApply_DeletedBranchStartsFreshAndSavesTheNewBranch(t *testing.T) {
	shortenEngineWaits(t)
	const planID = "plan-0123456789abcdef"
	gone := GenerateBranchName("testdb", planID)
	client := &branchGoneOnResumeClient{goneBranch: gone}
	req := resumeRequest(t, &psMetadata{BranchName: gone}, "apply-1a2b3c4d5e6f7890")
	req.PlanID = planID
	req.Credentials = conformanceCredentials()
	persisted := captureStateChanges(req)

	_, err := conformanceEngine(client).resumeApply(t.Context(), client, "org", req)

	assertUnknownDeployOutcome(t, err, true)
	require.Equal(t, []string{gone}, client.created, "the resume creates one fresh branch under the plan's branch name")
	require.NotEmpty(t, *persisted, "the fresh drive saves its resume state")
	for _, rs := range *persisted {
		assert.Equal(t, "apply-1a2b3c4d5e6f7890", rs.MigrationContext)
	}
	saved := (*persisted)[len(*persisted)-1]
	last, decodeErr := decodePSMetadata(saved.Metadata)
	require.NoError(t, decodeErr)
	assert.Equal(t, client.created[0], last.BranchName, "the saved state names the fresh branch")
	assert.Equal(t, uint64(93), last.DeployRequestID, "the saved state names the fresh deploy request")
	require.Equal(t, 1, client.deployRequestCreates)

	// The next resume starts from the saved state and goes to deploy request
	// #93, whose outcome is still unknown; it opens nothing new beside it.
	readsBefore := len(client.deployRequestReads)
	next := resumeRequest(t, last, saved.MigrationContext)
	next.PlanID = planID
	next.Credentials = conformanceCredentials()

	_, err = conformanceEngine(client).resumeApply(t.Context(), client, "org", next)

	require.Error(t, err)
	assert.ErrorContains(t, err, "get deploy request #93 on resume")
	assert.Equal(t, []uint64{93}, client.deployRequestReads[readsBefore:], "the resume re-reads the saved deploy request")
	assert.Equal(t, []string{gone}, client.created, "the resume creates no second branch")
	assert.Equal(t, 1, client.deployRequestCreates, "the resume opens no second deploy request")
}

// pendingThenReadyClient keeps a deploy request pending until the test
// releases it.
type pendingThenReadyClient struct {
	psclient.PSClient

	mu    sync.Mutex
	ready bool
}

func (c *pendingThenReadyClient) GetDeployRequest(_ context.Context, req *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ready {
		return &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.Ready}, nil
	}
	return &ps.DeployRequest{Number: req.Number, DeploymentState: deployState.Pending}, nil
}

func (c *pendingThenReadyClient) markReady() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ready = true
}

// PlanetScale can take minutes to compute a large deploy request's schema
// diff. The wait reports itself on the apply's timeline while it continues.
func TestWaitForDeployRequestPending_ReportsTheWait(t *testing.T) {
	shortenEngineWaits(t)
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &pendingThenReadyClient{}

	var heartbeats []engine.ApplyEvent
	emit := func(event engine.ApplyEvent) {
		heartbeats = append(heartbeats, event)
		client.markReady()
	}

	dr, err := e.waitForDeployRequestPending(t.Context(), client, "org", "testdb",
		&ps.DeployRequest{Number: 21, DeploymentState: deployState.Pending}, emit)

	require.NoError(t, err)
	assert.Equal(t, deployState.Ready, dr.DeploymentState)
	require.Len(t, heartbeats, 1)
	assert.Contains(t, heartbeats[0].Message, "Waiting for PlanetScale to compute the schema diff of deploy request #21")
}

// A deploy request PlanetScale never finishes diffing fails the wait once its
// bound runs out, rather than holding the drive forever.
func TestWaitForDeployRequestPending_GivesUpAfterItsBound(t *testing.T) {
	orig := deployRequestPendingWait
	deployRequestPendingWait = 10 * time.Millisecond
	t.Cleanup(func() { deployRequestPendingWait = orig })
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))

	_, err := e.waitForDeployRequestPending(t.Context(), &pendingThenReadyClient{}, "org", "testdb",
		&ps.DeployRequest{Number: 22, DeploymentState: deployState.Pending}, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "deploy request #22 was still pending after < 1s, because PlanetScale had not finished computing its schema diff")
}

// snapshotThenAcceptClient rejects VSchema writes with PlanetScale's
// snapshot-in-progress error a set number of times, then accepts them.
type snapshotThenAcceptClient struct {
	psclient.PSClient

	rejections int
	calls      int
}

func (c *snapshotThenAcceptClient) UpdateKeyspaceVSchema(context.Context, *ps.UpdateKeyspaceVSchemaRequest) (*ps.VSchema, error) {
	c.calls++
	if c.calls <= c.rejections {
		return nil, errors.New("Cannot update VSchema while a schema snapshot is in progress")
	}
	return &ps.VSchema{}, nil
}

// shortenKeyspaceRetries makes keyspace retries immediate and bounds the
// snapshot retry window to the given duration.
func shortenKeyspaceRetries(t *testing.T, delay, snapshotWait time.Duration) {
	t.Helper()
	origDelay, origWait := retryDelay, snapshotRetryWait
	retryDelay = func(int, error) time.Duration { return delay }
	snapshotRetryWait = snapshotWait
	t.Cleanup(func() { retryDelay, snapshotRetryWait = origDelay, origWait })
}

func applySnapshotDeferredKeyspace(t *testing.T, client *snapshotThenAcceptClient) ([]engine.ApplyEvent, error) {
	t.Helper()
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	var events []engine.ApplyEvent
	err := e.applyKeyspaceChanges(t.Context(),
		engine.SchemaChange{Namespace: "commerce", Metadata: map[string]string{"vschema_changed": "true"}},
		schema.SchemaFiles{"commerce": {Files: map[string]string{"vschema.json": "{}"}}},
		&ps.DatabaseBranchPassword{}, client, "org", "testdb", "schemabot-testdb-snap",
		func(event engine.ApplyEvent) { events = append(events, event) },
	)
	return events, err
}

// A VSchema write deferred by a schema snapshot keeps being retried for as long
// as the snapshot window allows, well past the attempt count a transient error
// gets, and each retry is on the apply's timeline with a fixed reason rather
// than the raw error.
func TestApplyKeyspaceChanges_SnapshotDeferralIsRetriedAndReported(t *testing.T) {
	shortenKeyspaceRetries(t, time.Millisecond, time.Minute)
	client := &snapshotThenAcceptClient{rejections: 3 * maxRetries}

	events, err := applySnapshotDeferredKeyspace(t, client)

	require.NoError(t, err)
	assert.Equal(t, 3*maxRetries+1, client.calls)
	require.Len(t, events, 3*maxRetries)
	assert.Contains(t, events[0].Message, "Retrying keyspace commerce on branch schemabot-testdb-snap")
	assert.Contains(t, events[0].Message, "(attempt 2)")
	assert.Contains(t, events[0].Message, "PlanetScale is taking a schema snapshot of the branch. SchemaBot retries for up to 1m more.")
	assert.NotContains(t, events[0].Message, "Cannot update VSchema")
}

// A snapshot that outlasts the retry window fails the keyspace with an error
// that says PlanetScale was still snapshotting the branch, so the failure reads
// as PlanetScale's wait rather than as a broken change.
func TestApplyKeyspaceChanges_SnapshotDeferralGivesUpAfterItsWindow(t *testing.T) {
	shortenKeyspaceRetries(t, 5*time.Millisecond, 50*time.Millisecond)
	client := &snapshotThenAcceptClient{rejections: 1 << 20}

	_, err := applySnapshotDeferredKeyspace(t, client)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "PlanetScale was still taking a schema snapshot of branch schemabot-testdb-snap after 50ms")
	assert.Contains(t, err.Error(), "Cannot update VSchema while a schema snapshot is in progress")
	assert.Greater(t, client.calls, maxRetries, "the snapshot window must allow more attempts than a transient error gets")
	assert.Less(t, client.calls, 1<<20)
}

// Each snapshot retry reports how much of the window is left rather than the
// whole window, so a retry late in the window does not promise time that is
// already spent.
func TestApplyKeyspaceChanges_SnapshotRetryReportsTheWindowLeft(t *testing.T) {
	shortenKeyspaceRetries(t, time.Second, 3*time.Second)
	client := &snapshotThenAcceptClient{rejections: 2}

	events, err := applySnapshotDeferredKeyspace(t, client)

	require.NoError(t, err)
	require.Len(t, events, 2)
	assert.Contains(t, events[0].Message, "retries for up to 3s more.")
	assert.Contains(t, events[1].Message, "retries for up to 2s more.")
}

// scriptedVSchemaClient answers each VSchema write with the next error in its
// script, then accepts every write after the script runs out.
type scriptedVSchemaClient struct {
	psclient.PSClient

	script []error
	calls  int
}

func (c *scriptedVSchemaClient) UpdateKeyspaceVSchema(context.Context, *ps.UpdateKeyspaceVSchemaRequest) (*ps.VSchema, error) {
	c.calls++
	if c.calls <= len(c.script) {
		return nil, c.script[c.calls-1]
	}
	return &ps.VSchema{}, nil
}

// The transient budget counts failures in a row, independent of the snapshot
// window: a snapshot rejection between transient failures starts their count
// again, so unrelated blips scattered across a long snapshot wait do not add up
// to a failed keyspace. Each transient retry says how many more the keyspace
// can take.
func TestApplyKeyspaceChanges_SnapshotRejectionResetsTheTransientBudget(t *testing.T) {
	shortenKeyspaceRetries(t, time.Millisecond, time.Minute)
	transient := &ps.Error{Code: ps.ErrInternal}
	snapshot := errors.New("Cannot update VSchema while a schema snapshot is in progress")
	client := &scriptedVSchemaClient{script: []error{transient, transient, snapshot, transient, transient}}
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	var events []engine.ApplyEvent

	err := e.applyKeyspaceChanges(t.Context(),
		engine.SchemaChange{Namespace: "commerce", Metadata: map[string]string{"vschema_changed": "true"}},
		schema.SchemaFiles{"commerce": {Files: map[string]string{"vschema.json": "{}"}}},
		&ps.DatabaseBranchPassword{}, client, "org", "testdb", "schemabot-testdb-snap",
		func(event engine.ApplyEvent) { events = append(events, event) },
	)

	require.NoError(t, err, "four transient failures split by a snapshot rejection are never three in a row")
	assert.Equal(t, 6, client.calls)
	require.Len(t, events, 5)
	assert.Contains(t, events[0].Message, "(attempt 2): the previous attempt hit a temporary error. SchemaBot retries up to 2 more times")
	assert.Contains(t, events[1].Message, "(attempt 3): the previous attempt hit a temporary error. SchemaBot retries up to 1 more time. The server log has the cause.")
	assert.Contains(t, events[3].Message, "(attempt 5): the previous attempt hit a temporary error. SchemaBot retries up to 2 more times")
}

// Transient failures in a row still fail the keyspace once the budget is spent.
func TestApplyKeyspaceChanges_TransientFailuresInARowFailTheKeyspace(t *testing.T) {
	shortenKeyspaceRetries(t, time.Millisecond, time.Minute)
	transient := &ps.Error{Code: ps.ErrInternal}
	client := &scriptedVSchemaClient{script: []error{transient, transient, transient}}
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))

	err := e.applyKeyspaceChanges(t.Context(),
		engine.SchemaChange{Namespace: "commerce", Metadata: map[string]string{"vschema_changed": "true"}},
		schema.SchemaFiles{"commerce": {Files: map[string]string{"vschema.json": "{}"}}},
		&ps.DatabaseBranchPassword{}, client, "org", "testdb", "schemabot-testdb-snap",
		func(engine.ApplyEvent) {},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "after 3 transient failures in a row, 3 attempts in all")
	assert.Equal(t, maxRetries, client.calls)
}

// One branch password carries every keyspace's changes and the validation
// after them, so it must outlive the longest apply the retry budgets allow:
// every batch of maxConcurrentKeyspaces waiting out a full snapshot window,
// then the validation waiting out one more and spending its bounded retries
// on top. It never drops below an hour.
func TestBranchPasswordTTLOutlivesTheLongestApply(t *testing.T) {
	assert.Equal(t, 3600, branchPasswordTTL(0))
	assert.Equal(t, 3600, branchPasswordTTL(1))
	for keyspaces := 1; keyspaces <= 256; keyspaces++ {
		batches := (keyspaces + maxConcurrentKeyspaces - 1) / maxConcurrentKeyspaces
		validationRetries := time.Duration(branchValidationAttempts) * branchValidationPollInterval
		longest := time.Duration(batches+1)*snapshotRetryWait + validationRetries
		assert.Greater(t, time.Duration(branchPasswordTTL(keyspaces))*time.Second, longest, "%d keyspaces", keyspaces)
	}
}

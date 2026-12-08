package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// memPendingDrops is an in-memory pending drops index with the store's
// first-record-wins and leave-quarantine-once rules.
type memPendingDrops struct {
	mu   sync.Mutex
	rows map[string]*storage.PendingDrop
}

func newMemPendingDrops() *memPendingDrops {
	return &memPendingDrops{rows: map[string]*storage.PendingDrop{}}
}

func (m *memPendingDrops) Record(_ context.Context, drop *storage.PendingDrop) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.rows[drop.DropIdentifier]; ok {
		return false, nil
	}
	row := *drop
	row.State = storage.PendingDropQuarantined
	m.rows[drop.DropIdentifier] = &row
	return true, nil
}

func (m *memPendingDrops) Get(_ context.Context, dropID string) (*storage.PendingDrop, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[dropID]
	if !ok {
		return nil, nil
	}
	out := *row
	return &out, nil
}

func (m *memPendingDrops) ListByApply(context.Context, int64) ([]*storage.PendingDrop, error) {
	return nil, errors.New("not used by the sweep")
}

func (m *memPendingDrops) ListQuarantinedOnTarget(_ context.Context, environment, deployment, target string) ([]*storage.PendingDrop, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*storage.PendingDrop
	for _, row := range m.rows {
		if row.Environment == environment && row.Deployment == deployment && row.Target == target && row.State == storage.PendingDropQuarantined {
			copied := *row
			out = append(out, &copied)
		}
	}
	return out, nil
}

func (m *memPendingDrops) move(dropID string, to storage.PendingDropState, from ...storage.PendingDropState) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[dropID]
	if !ok || !slices.Contains(append(from, storage.PendingDropQuarantined), row.State) {
		return false, nil
	}
	row.State = to
	return true, nil
}

func (m *memPendingDrops) MarkRestored(_ context.Context, dropID, restoredBy string) (bool, error) {
	marked, err := m.move(dropID, storage.PendingDropRestored, storage.PendingDropMissing)
	if marked {
		m.mu.Lock()
		defer m.mu.Unlock()
		now := time.Now().UTC()
		m.rows[dropID].RestoredAt = &now
		m.rows[dropID].RestoredBy = restoredBy
	}
	return marked, err
}

func (m *memPendingDrops) MarkDropped(_ context.Context, dropID string) (bool, error) {
	return m.move(dropID, storage.PendingDropDropped)
}

func (m *memPendingDrops) MarkMissing(_ context.Context, dropID string) (bool, error) {
	return m.move(dropID, storage.PendingDropMissing)
}

func (m *memPendingDrops) Sweep(ctx context.Context, pass func(context.Context) error) error {
	return pass(ctx)
}

func (m *memPendingDrops) state(t *testing.T, dropID string) storage.PendingDropState {
	t.Helper()
	row, err := m.Get(t.Context(), dropID)
	require.NoError(t, err)
	require.NotNil(t, row, "drop ID %s has an index row", dropID)
	return row.State
}

// remoteApplyOperations maps a data plane's apply identifiers to this
// control plane's, as apply_operations.external_id does.
type remoteApplyOperations struct {
	staticApplyOperationStore
	remote map[string]string
}

func (s *remoteApplyOperations) ApplyIdentifierForRemoteApply(_ context.Context, externalID string) (string, error) {
	return s.remote[externalID], nil
}

type sweepStorage struct {
	mockStorageWithApplyStores
	drops storage.PendingDropStore
}

func (s *sweepStorage) PendingDrops() storage.PendingDropStore { return s.drops }

// sweepTernClient is a data plane that lists a fixed quarantine and answers
// each drop with a fixed refusal or a drop.
type sweepTernClient struct {
	mockTernClient
	listed   *ternv1.ListPendingDropsResponse
	listErr  error
	refusals map[string]ternv1.DropPendingDropRefusal
	dropErr  error
	asked    []*ternv1.DropPendingDropRequest
	// onList, when set, runs while the server is being read.
	onList func()
}

func (c *sweepTernClient) ListPendingDrops(context.Context, *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	if c.onList != nil {
		c.onList()
	}
	return c.listed, c.listErr
}

func (c *sweepTernClient) DropPendingDrop(_ context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	c.asked = append(c.asked, req)
	if c.dropErr != nil {
		return nil, c.dropErr
	}
	if refusal, ok := c.refusals[req.GetTable()]; ok {
		return &ternv1.DropPendingDropResponse{Refusal: refusal}, nil
	}
	return &ternv1.DropPendingDropResponse{Dropped: &ternv1.PendingDropCopy{Table: req.GetTable(), DropId: req.GetDropId()}}, nil
}

func (c *sweepTernClient) askedTables() []string {
	var out []string
	for _, req := range c.asked {
		out = append(out, req.GetTable())
	}
	return out
}

const sweepRetention = 7 * 24 * time.Hour

// quarantinedCopy is a copy of shop.<table> the data plane's apply
// remote-drop quarantined age ago.
func quarantinedCopy(table, dropID string, age time.Duration) *ternv1.PendingDropCopy {
	return &ternv1.PendingDropCopy{
		Table: "q_" + table, DropId: dropID, ApplyIdentifier: "remote-drop",
		QuarantinedAt: time.Now().Add(-age).UTC().Format(time.RFC3339Nano),
		SourceSchema:  "shop", SourceTable: table, Reason: ternv1.PendingDropReason_PENDING_DROP_REASON_DROP,
	}
}

func listedCopies(copies ...*ternv1.PendingDropCopy) *ternv1.ListPendingDropsResponse {
	return &ternv1.ListPendingDropsResponse{
		QuarantineEnabled: true,
		RetentionSeconds:  int64(sweepRetention / time.Second),
		Cleanup:           ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS,
		Copies:            copies,
	}
}

// newSweepService is a control plane whose shop and shop_archive databases
// share one staging server on a data plane, and whose only record of the
// apply that dropped the tables maps it from the data plane's identifier.
func newSweepService(t *testing.T, client *sweepTernClient) (*Service, *memPendingDrops) {
	t.Helper()
	return newSweepServiceRouting(t, client, "shop-eu")
}

// newSweepServiceRouting is newSweepService with shop_archive routed to
// archiveTarget.
func newSweepServiceRouting(t *testing.T, client *sweepTernClient, archiveTarget string) (*Service, *memPendingDrops) {
	t.Helper()
	drops := newMemPendingDrops()
	applies := &restoreApplyStore{applies: []*storage.Apply{{
		ID: 41, ApplyIdentifier: "apply-drop", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "staging", State: state.Apply.Completed,
	}}}
	stor := &sweepStorage{
		mockStorageWithApplyStores: mockStorageWithApplyStores{
			plans: &staticPlanStore{}, applies: applies,
			operations: &remoteApplyOperations{remote: map[string]string{"remote-drop": "apply-drop"}},
		},
		drops: drops,
	}
	svc := New(stor, &ServerConfig{
		Databases: map[string]DatabaseConfig{
			"shop": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: "shop-eu"}},
			},
			"shop_archive": {
				Type:         storage.DatabaseTypeMySQL,
				Environments: map[string]EnvironmentConfig{"staging": {Deployment: "dataplane", Target: archiveTarget}},
			},
		},
		TernDeployments: TernConfig{"dataplane": TernEndpoints{"staging": "localhost:9090"}},
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.RegisterTernClient("dataplane", "staging", client)
	return svc, drops
}

// A listing can record a copy while the sweep reads the server, after the
// server answered without it. The sweep judges only the rows it read before
// the server, so that copy's row stays quarantined and restorable by ID.
func TestSweepJudgesOnlyRowsReadBeforeTheServer(t *testing.T) {
	ctx := t.Context()
	client := &sweepTernClient{listed: listedCopies()}
	svc, drops := newSweepService(t, client)
	client.onList = func() {
		_, err := drops.Record(ctx, &storage.PendingDrop{
			DropIdentifier: "drop-dddddddddddddddd", ApplyID: 41, Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
			Environment: "staging", Deployment: "dataplane", Target: "shop-eu", QuarantineTable: "q_payouts",
			SourceSchema: "shop", SourceTable: "payouts", Reason: "drop", QuarantinedAt: time.Now(),
		})
		require.NoError(t, err)
	}

	svc.runPendingDropsSweepPass(ctx)

	assert.Equal(t, storage.PendingDropQuarantined, drops.state(t, "drop-dddddddddddddddd"),
		"a row recorded after the sweep read the index is not judged against that read")
}

// shop and shop_archive reach one server through two routes, and only shop's
// route is shop's. Listing shop_archive sees shop's copy but does not index
// it, so its row never names a route shop does not use. Listing shop then
// indexes it under shop-eu.
func TestListingIndexesACopyOnlyThroughItsDatabasesRoute(t *testing.T) {
	client := &sweepTernClient{listed: listedCopies(quarantinedCopy("refunds", "drop-aaaaaaaaaaaaaaaa", time.Hour))}
	svc, drops := newSweepServiceRouting(t, client, "shop-archive-eu")

	rec := getPendingDrops(t, svc, "/api/pending-drops/shop_archive?environment=staging")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	row, err := drops.Get(t.Context(), "drop-aaaaaaaaaaaaaaaa")
	require.NoError(t, err)
	assert.Nil(t, row, "shop_archive's route is not shop's, so its listing does not index shop's copy")

	rec = getPendingDrops(t, svc, "/api/pending-drops/shop?environment=staging")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	row, err = drops.Get(t.Context(), "drop-aaaaaaaaaaaaaaaa")
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, "shop", row.Database)
	assert.Equal(t, "shop-eu", row.Target)
}

// Two databases routed to the same target share its quarantine, so the
// sweep reads that server once, through the first database by name.
func TestPendingDropsServersReadsEachTargetOnce(t *testing.T) {
	svc, _ := newSweepService(t, &sweepTernClient{})
	servers, err := svc.pendingDropsServers()
	require.NoError(t, err)
	require.Len(t, servers, 1)
	assert.Equal(t, pendingDropsServer{
		Environment: "staging", Deployment: "dataplane", Target: "shop-eu", DatabaseType: storage.DatabaseTypeMySQL,
		Database: "shop", Databases: []string{"shop", "shop_archive"},
	}, servers[0])
}

// One pass on a data plane's server: the copies are indexed under the
// control plane's apply, the expired copy is dropped and its row marked
// dropped, the fresh copy is kept, and a row whose copy the server no longer
// holds is marked missing.
func TestSweepIndexesDropsAndMarksMissing(t *testing.T) {
	ctx := t.Context()
	client := &sweepTernClient{listed: listedCopies(
		quarantinedCopy("refunds", "drop-aaaaaaaaaaaaaaaa", 8*24*time.Hour),
		quarantinedCopy("refund_notes", "drop-bbbbbbbbbbbbbbbb", time.Hour),
	)}
	svc, drops := newSweepService(t, client)
	_, err := drops.Record(ctx, &storage.PendingDrop{
		DropIdentifier: "drop-cccccccccccccccc", ApplyID: 41, Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "staging", Deployment: "dataplane", Target: "shop-eu", QuarantineTable: "q_ledger",
		SourceSchema: "shop", SourceTable: "ledger", Reason: "drop", QuarantinedAt: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)

	svc.runPendingDropsSweepPass(ctx)

	assert.Equal(t, []string{"q_refunds"}, client.askedTables(), "only the copy past the reported retention is asked for")
	assert.Equal(t, "drop-aaaaaaaaaaaaaaaa", client.asked[0].GetDropId())
	assert.Equal(t, "shop", client.asked[0].GetDatabase())
	assert.Equal(t, "shop-eu", client.asked[0].GetTarget())
	assert.Equal(t, storage.PendingDropDropped, drops.state(t, "drop-aaaaaaaaaaaaaaaa"))
	assert.Equal(t, storage.PendingDropQuarantined, drops.state(t, "drop-bbbbbbbbbbbbbbbb"))
	assert.Equal(t, storage.PendingDropMissing, drops.state(t, "drop-cccccccccccccccc"))

	fresh, err := drops.Get(ctx, "drop-bbbbbbbbbbbbbbbb")
	require.NoError(t, err)
	assert.Equal(t, int64(41), fresh.ApplyID, "the data plane's apply maps to the control plane's")
	assert.Equal(t, "shop", fresh.Database)
	assert.Equal(t, "dataplane", fresh.Deployment)
	assert.Equal(t, "shop-eu", fresh.Target)
	assert.Equal(t, "q_refund_notes", fresh.QuarantineTable)
	assert.Equal(t, "refund_notes", fresh.SourceTable)
	assert.Equal(t, "drop", fresh.Reason)
}

// A copy the deployment refuses to drop is kept with its row quarantined, and
// a deployment that does not drop expired copies is never asked.
func TestSweepKeepsWhatTheDeploymentKeeps(t *testing.T) {
	expired := quarantinedCopy("refunds", "drop-aaaaaaaaaaaaaaaa", 8*24*time.Hour)

	t.Run("refused", func(t *testing.T) {
		client := &sweepTernClient{
			listed:   listedCopies(expired),
			refusals: map[string]ternv1.DropPendingDropRefusal{"q_refunds": ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED},
		}
		svc, drops := newSweepService(t, client)
		svc.runPendingDropsSweepPass(t.Context())
		assert.Equal(t, []string{"q_refunds"}, client.askedTables())
		assert.Equal(t, storage.PendingDropQuarantined, drops.state(t, "drop-aaaaaaaaaaaaaaaa"))
	})

	t.Run("drop failed", func(t *testing.T) {
		client := &sweepTernClient{listed: listedCopies(expired), dropErr: errors.New("data plane unavailable")}
		svc, drops := newSweepService(t, client)
		svc.runPendingDropsSweepPass(t.Context())
		assert.Equal(t, storage.PendingDropQuarantined, drops.state(t, "drop-aaaaaaaaaaaaaaaa"))
	})

	// A deployment in dry-run mode is still asked, so it logs each copy it
	// would drop, and it refuses every one.
	t.Run("dry run", func(t *testing.T) {
		listed := listedCopies(expired)
		listed.Cleanup = ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN
		client := &sweepTernClient{
			listed:   listed,
			refusals: map[string]ternv1.DropPendingDropRefusal{"q_refunds": ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_DRY_RUN},
		}
		svc, drops := newSweepService(t, client)
		svc.runPendingDropsSweepPass(t.Context())
		assert.Equal(t, []string{"q_refunds"}, client.askedTables())
		assert.Equal(t, storage.PendingDropQuarantined, drops.state(t, "drop-aaaaaaaaaaaaaaaa"))
	})

	for name, cleanup := range map[string]ternv1.PendingDropsCleanup{
		"cleanup off": ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_OFF,
		"unreported":  ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_UNSPECIFIED,
	} {
		t.Run(name, func(t *testing.T) {
			listed := listedCopies(expired)
			listed.Cleanup = cleanup
			client := &sweepTernClient{listed: listed}
			svc, drops := newSweepService(t, client)
			svc.runPendingDropsSweepPass(t.Context())
			assert.Empty(t, client.asked, "the deployment is not asked to drop")
			assert.Equal(t, storage.PendingDropQuarantined, drops.state(t, "drop-aaaaaaaaaaaaaaaa"), "the copy is still indexed")
		})
	}
}

// A server that cannot be read changes none of its rows, so an outage never
// reads as an empty quarantine, and nothing is dropped.
func TestSweepLeavesAnUnreadableServersRowsAlone(t *testing.T) {
	for name, listErr := range map[string]error{
		"list failed":       errors.New("data plane unavailable"),
		"old data plane":    tern.ErrPendingDropsUnimplemented,
		"engine without it": tern.ErrPendingDropsUnsupported,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			client := &sweepTernClient{listErr: listErr}
			svc, drops := newSweepService(t, client)
			_, err := drops.Record(ctx, &storage.PendingDrop{
				DropIdentifier: "drop-cccccccccccccccc", ApplyID: 41, Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
				Environment: "staging", Deployment: "dataplane", Target: "shop-eu", QuarantineTable: "q_ledger",
				SourceSchema: "shop", SourceTable: "ledger", Reason: "drop", QuarantinedAt: time.Now().Add(-time.Hour),
			})
			require.NoError(t, err)

			svc.runPendingDropsSweepPass(ctx)

			assert.Empty(t, client.asked)
			assert.Equal(t, storage.PendingDropQuarantined, drops.state(t, "drop-cccccccccccccccc"))
		})
	}
}

// A copy whose apply this control plane has no record of is not indexed,
// since nothing can say which database may restore it, but it is still
// dropped once it expires.
func TestSweepDropsButDoesNotIndexACopyOfAnUnknownApply(t *testing.T) {
	ctx := t.Context()
	unknown := quarantinedCopy("refunds", "drop-aaaaaaaaaaaaaaaa", 8*24*time.Hour)
	unknown.ApplyIdentifier = "remote-unknown"
	legacy := quarantinedCopy("ledger", "", 8*24*time.Hour)
	client := &sweepTernClient{listed: listedCopies(unknown, legacy)}
	svc, drops := newSweepService(t, client)

	svc.runPendingDropsSweepPass(ctx)

	assert.ElementsMatch(t, []string{"q_refunds", "q_ledger"}, client.askedTables())
	row, err := drops.Get(ctx, "drop-aaaaaaaaaaaaaaaa")
	require.NoError(t, err)
	assert.Nil(t, row)
}

package api

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// expiryDrops is a pending drop store holding one drop, claimable for
// expiry while one of its copies is due, as the claim query decides.
type expiryDrops struct {
	storage.PendingDropStore
	drop         *storage.PendingDrop
	targets      []*storage.PendingDropTarget
	request      storage.PendingDropRequest
	heartbeatErr error
	afters       []int64
	claims       int
	released     int
}

func (d *expiryDrops) ClaimNext(_ context.Context, _ string, arm storage.PendingDropArm, after int64) (*storage.PendingDrop, error) {
	if arm != storage.PendingDropArmExpiry {
		return nil, errors.New("the expiry driver claims only for expiry")
	}
	d.afters = append(d.afters, after)
	if d.request != storage.PendingDropRequestNone || d.drop.ID <= after {
		return nil, nil
	}
	for _, target := range d.targets {
		if target.ExpiryDue(time.Now()) {
			d.claims++
			claimed := *d.drop
			return &claimed, nil
		}
	}
	return nil, nil
}

func (d *expiryDrops) Get(context.Context, string) (*storage.PendingDrop, error) {
	current := *d.drop
	current.Request = d.request
	return &current, nil
}

func (d *expiryDrops) ListTargets(context.Context, int64) ([]*storage.PendingDropTarget, error) {
	listed := make([]*storage.PendingDropTarget, len(d.targets))
	for i, target := range d.targets {
		copied := *target
		listed[i] = &copied
	}
	return listed, nil
}

func (d *expiryDrops) Heartbeat(context.Context, *storage.PendingDrop) error { return d.heartbeatErr }

func (d *expiryDrops) Release(context.Context, *storage.PendingDrop) error {
	d.released++
	return nil
}

func (d *expiryDrops) UpdateTarget(_ context.Context, _ *storage.PendingDrop, target *storage.PendingDropTarget) error {
	for i, stored := range d.targets {
		if stored.ID == target.ID {
			written := *target
			d.targets[i] = &written
			return nil
		}
	}
	return errors.New("the drop has no such copy")
}

type expiryStorage struct {
	mockStorage
	drops   *expiryDrops
	applies *heldTargets
}

func (s *expiryStorage) PendingDrops() storage.PendingDropStore { return s.drops }
func (s *expiryStorage) Applies() storage.ApplyStore            { return s.applies }

// heldTargets holds an apply target by running fn, and records each hold, or
// refuses every hold with err.
type heldTargets struct {
	storage.ApplyStore
	held []string
	err  error
}

func (h *heldTargets) WithTargetHeld(ctx context.Context, database, dbType, environment string, fn func(context.Context) error) error {
	if h.err != nil {
		return h.err
	}
	h.held = append(h.held, database+"/"+dbType+"/"+environment)
	return fn(ctx)
}

// droppingTernClient answers DropPendingDrop with a fixed answer and keeps
// the requests.
type droppingTernClient struct {
	*mockTernClient
	answer *ternv1.DropPendingDropResponse
	err    error
	calls  []*ternv1.DropPendingDropRequest
}

func (c *droppingTernClient) DropPendingDrop(_ context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	c.calls = append(c.calls, req)
	return c.answer, c.err
}

const weekSeconds = int64(7 * 24 * 60 * 60)

// newExpiryFixture is a drop of shop.orders with a copy on db-a, moved eight
// days ago under a deployment that has not reported its retention, and a copy
// on db-b, moved yesterday under a seven-day retention.
func newExpiryFixture(t *testing.T, client *droppingTernClient) (*Service, *expiryDrops) {
	svc, drops, _ := newExpiryFixtureWithTargets(t, client)
	return svc, drops
}

// newExpiryFixtureWithTargets is newExpiryFixture, also returning the apply
// targets the driver holds.
func newExpiryFixtureWithTargets(t *testing.T, client *droppingTernClient) (*Service, *expiryDrops, *heldTargets) {
	t.Helper()
	eightDaysAgo := time.Now().UTC().Add(-8 * 24 * time.Hour)
	yesterday := time.Now().UTC().Add(-24 * time.Hour)
	drops := &expiryDrops{
		drop: &storage.PendingDrop{
			ID: 7, DropIdentifier: "drop-3e9b0c7d21a4f586", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
			Environment: "staging", SchemaName: "shop", TableName: "orders", LeaseToken: "token-1",
		},
		targets: []*storage.PendingDropTarget{
			{ID: 1, PendingDropID: 7, Deployment: "primary", Target: "db-a", SourceNamespace: "shop", QuarantineTable: "_20261203T140509Z_orders",
				QuarantinedAt: &eightDaysAgo, State: storage.PendingDropTargetQuarantined},
			{ID: 2, PendingDropID: 7, Deployment: "primary", Target: "db-b", SourceNamespace: "shop", QuarantineTable: "_20261210T091500Z_orders",
				QuarantinedAt: &yesterday, RetentionSeconds: weekSeconds, State: storage.PendingDropTargetQuarantined},
		},
		request: storage.PendingDropRequestNone,
	}
	held := &heldTargets{}
	svc := New(&expiryStorage{drops: drops, applies: held}, testServerConfig(), map[string]tern.Client{"primary/staging": client}, slog.New(slog.DiscardHandler))
	return svc, drops, held
}

// A pass drops the copy that is due, records it dropped with the retention
// its deployment reported, leaves the copy still within retention alone, and
// releases the drop.
func TestPendingDropExpiryPassDropsTheCopyThatIsDue(t *testing.T) {
	client := &droppingTernClient{mockTernClient: &mockTernClient{}, answer: &ternv1.DropPendingDropResponse{
		Copy: &ternv1.PendingDropCopy{Table: "_20261203T140509Z_orders"}, ServerIdentity: "server-1", RetentionSeconds: weekSeconds,
	}}
	svc, drops := newExpiryFixture(t, client)

	require.NoError(t, svc.runPendingDropExpiryPass(t.Context()))

	require.Len(t, client.calls, 1, "only the copy that is due is dropped")
	call := client.calls[0]
	assert.Equal(t, "shop", call.GetDatabase())
	assert.Equal(t, storage.DatabaseTypeMySQL, call.GetType())
	assert.Equal(t, "staging", call.GetEnvironment())
	assert.Equal(t, "db-a", call.GetTarget())
	assert.Equal(t, "shop", call.GetSourceNamespace())
	assert.Equal(t, "_20261203T140509Z_orders", call.GetTable())
	assert.Equal(t, "drop-3e9b0c7d21a4f586", call.GetDropId())

	dropped := drops.targets[0]
	assert.Equal(t, storage.PendingDropTargetDropped, dropped.State)
	assert.Empty(t, dropped.Outcome)
	assert.Equal(t, weekSeconds, dropped.RetentionSeconds, "the deployment's retention is recorded from its answer")
	require.NotNil(t, dropped.OutcomeAt)
	assert.Equal(t, storage.PendingDropTargetQuarantined, drops.targets[1].State)
	assert.Nil(t, drops.targets[1].OutcomeAt, "a copy within retention is not called")
	assert.Equal(t, 1, drops.claims)
	assert.Equal(t, 1, drops.released)
}

// Each answer that keeps the copy records why, and the copy waits before it
// is claimed again, so one pass calls each copy once.
func TestPendingDropExpiryPassRecordsEachAnswer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answer  *ternv1.DropPendingDropResponse
		err     error
		state   storage.PendingDropTargetState
		outcome string
		// backsOff is an outcome that only an operator's change to the
		// deployment or the record can clear, so the copy waits the long
		// backoff rather than the short retry. An object that blocks the
		// drop is retried soon, so the drop follows its removal.
		backsOff bool
	}{
		{name: "not expired by the target's clock", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED, RetentionSeconds: weekSeconds,
		}, state: storage.PendingDropTargetQuarantined, outcome: "NOT_EXPIRED"},
		{name: "gone from the quarantine", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_NOT_FOUND,
		}, state: storage.PendingDropTargetMissing, outcome: "COPY_NOT_FOUND"},
		{name: "renamed back to its source by a restore", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RESTORED,
		}, state: storage.PendingDropTargetRestored, outcome: storage.PendingDropOutcomeRestored},
		{name: "cleanup off", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF,
		}, state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeCleanupOff, backsOff: true},
		{name: "the log no longer records the copy as this drop's", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RECORD_CHANGED,
		}, state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeRecordChanged, backsOff: true},
		{name: "a copy whose age the target cannot tell", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_AGE_UNKNOWN,
		}, state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeAgeUnknown, backsOff: true},
		{name: "a deployment that drops without a retention", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NO_RETENTION,
		}, state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeNoRetention, backsOff: true},
		{name: "a quarantine schema that holds other objects", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NAMESPACE_HOLDS_OTHER_OBJECTS,
		}, state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeNamespaceHoldsOtherObjects},
		{name: "a copy another object depends on", answer: &ternv1.DropPendingDropResponse{
			Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_HAS_DEPENDENTS,
		}, state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeCopyHasDependents},
		{name: "a data plane that predates the call", err: tern.ErrPendingDropDropUnimplemented,
			state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeUnimplemented, backsOff: true},
		{name: "a target with no quarantine", err: tern.ErrPendingDropsUnsupported,
			state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeNoQuarantine, backsOff: true},
		{name: "a target that does not answer", err: errors.New("connection refused"),
			state: storage.PendingDropTargetQuarantined, outcome: storage.PendingDropOutcomeError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &droppingTernClient{mockTernClient: &mockTernClient{}, answer: tc.answer, err: tc.err}
			svc, drops := newExpiryFixture(t, client)

			require.NoError(t, svc.runPendingDropExpiryPass(t.Context()))

			assert.Len(t, client.calls, 1, "the copy waits before it is claimed again")
			kept := drops.targets[0]
			assert.Equal(t, tc.state, kept.State)
			assert.Equal(t, tc.outcome, kept.Outcome)
			require.NotNil(t, kept.OutcomeAt)
			assert.False(t, kept.ExpiryDue(time.Now()), "the outcome makes the copy wait")
			if tc.backsOff {
				assert.False(t, kept.ExpiryDue(time.Now().Add(storage.PendingDropRetryAfter+time.Minute)),
					"an outcome only an operator can change is not retried after the short retry")
				assert.True(t, kept.ExpiryDue(time.Now().Add(storage.PendingDropBackoff+time.Minute)),
					"the copy is due again after the backoff")
			}
		})
	}
}

// A restore requested while the drop is claimed beats expiry: the driver
// rereads the request before each copy and drops nothing.
func TestPendingDropExpiryYieldsToARestore(t *testing.T) {
	client := &droppingTernClient{mockTernClient: &mockTernClient{}, answer: &ternv1.DropPendingDropResponse{}}
	svc, drops := newExpiryFixture(t, client)
	claimed := *drops.drop

	drops.request = storage.PendingDropRequestRestore
	require.NoError(t, svc.expirePendingDrop(t.Context(), &claimed))

	assert.Empty(t, client.calls)
	assert.Equal(t, storage.PendingDropTargetQuarantined, drops.targets[0].State)
}

// A driver whose lease another driver took changes nothing and calls no
// target, and the pass moves on past that drop rather than claiming it again.
func TestPendingDropExpiryStopsWhenTheLeaseIsLost(t *testing.T) {
	client := &droppingTernClient{mockTernClient: &mockTernClient{}, answer: &ternv1.DropPendingDropResponse{}}
	svc, drops := newExpiryFixture(t, client)
	drops.heartbeatErr = storage.ErrPendingDropLeaseLost

	require.NoError(t, svc.runPendingDropExpiryPass(t.Context()))

	assert.Empty(t, client.calls)
	assert.Equal(t, storage.PendingDropTargetQuarantined, drops.targets[0].State)
	assert.Equal(t, 1, drops.claims, "a pass claims a drop once")
	assert.Equal(t, []int64{0, 7}, drops.afters, "the next claim starts above the drop the pass claimed")
}

// A copy is dropped only while its database's apply target is held, the hold
// a restore takes, and a hold that cannot be had drops nothing and records an
// error so the copy waits before the next claim.
func TestPendingDropExpiryDropsUnderTheRestoreHold(t *testing.T) {
	client := &droppingTernClient{mockTernClient: &mockTernClient{}, answer: &ternv1.DropPendingDropResponse{}}
	svc, drops, held := newExpiryFixtureWithTargets(t, client)
	claimed := *drops.drop
	require.NoError(t, svc.expirePendingDrop(t.Context(), &claimed))
	assert.Equal(t, []string{"shop/" + storage.DatabaseTypeMySQL + "/staging"}, held.held)
	require.Len(t, client.calls, 1)

	client = &droppingTernClient{mockTernClient: &mockTernClient{}, answer: &ternv1.DropPendingDropResponse{}}
	svc, drops, held = newExpiryFixtureWithTargets(t, client)
	held.err = errors.New("acquire apply target lock: context deadline exceeded")
	claimed = *drops.drop
	require.NoError(t, svc.expirePendingDrop(t.Context(), &claimed))
	assert.Empty(t, client.calls)
	assert.Equal(t, storage.PendingDropTargetQuarantined, drops.targets[0].State)
	assert.Equal(t, storage.PendingDropOutcomeError, drops.targets[0].Outcome)
}

// The refusals that wait out the long backoff are recorded under the names
// the claim query's backoff list holds.
func TestPendingDropRefusalNamesMatchTheBackoffOutcomes(t *testing.T) {
	assert.Equal(t, storage.PendingDropOutcomeCleanupOff, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF))
	assert.Equal(t, storage.PendingDropOutcomeCleanupDryRun, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_DRY_RUN))
	assert.Equal(t, storage.PendingDropOutcomeRecordChanged, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RECORD_CHANGED))
	assert.Equal(t, storage.PendingDropOutcomeAgeUnknown, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_AGE_UNKNOWN))
	assert.Equal(t, storage.PendingDropOutcomeNoRetention, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NO_RETENTION))
	assert.Equal(t, storage.PendingDropOutcomeRestored, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RESTORED))
	assert.Equal(t, storage.PendingDropOutcomeNamespaceHoldsOtherObjects, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NAMESPACE_HOLDS_OTHER_OBJECTS))
	assert.Equal(t, storage.PendingDropOutcomeCopyHasDependents, pendingDropRefusalName(ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_HAS_DEPENDENTS))
}

// A process with the quarantine off starts no driver, since the rows it
// holds promise nothing about expiry.
func TestPendingDropsDriverStartsOnlyWithTheQuarantine(t *testing.T) {
	svc, _ := newExpiryFixture(t, &droppingTernClient{mockTernClient: &mockTernClient{}})
	svc.StartPendingDropsDriver(t.Context())
	svc.pendingDropDriverMu.Lock()
	started := svc.pendingDropDriverCancel != nil
	svc.pendingDropDriverMu.Unlock()
	assert.False(t, started)
	svc.StopPendingDropsDriver()
}

// A server that still sets the retired cleanup_enabled key says at startup
// that it is ignored.
func TestPendingDropsStartupWarnings(t *testing.T) {
	warnings := func(cfg *ServerConfig) string {
		var logs strings.Builder
		warnPendingDropsConfig(slog.New(slog.NewTextHandler(&logs, nil)), cfg)
		return logs.String()
	}

	retired := warnings(&ServerConfig{PendingDrops: PendingDropsConfig{Enabled: new(true), CleanupEnabled: new(true)}})
	assert.Contains(t, retired, "pending_drops.cleanup_enabled is retired and ignored")
	assert.Contains(t, retired, "cleanup_enabled=true")

	quiet := warnings(&ServerConfig{PendingDrops: PendingDropsConfig{Enabled: new(true)}})
	assert.Empty(t, quiet, "a config without the retired key logs nothing")
}

package api

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// A cancelled apply that ran on two deployments left a constraint on each,
// and a third release belongs to an apply that has since been deleted. One
// pass retries each release through the client for the deployment it left
// its constraint on, abandons the one whose apply is gone, and claims no more
// than its batch.
func TestRunArtifactReleasePassRoutesEachReleaseToItsDeployment(t *testing.T) {
	releases := &queuedArtifactReleases{}
	for i := range artifactReleaseBatch + 2 {
		releases.due = append(releases.due, &storage.ArtifactRelease{ApplyID: 1, ApplyOperationID: int64(i + 10), Deployment: "replica-set-2", Outcome: "cancelled"})
	}
	releases.due[0] = &storage.ArtifactRelease{ApplyID: 1, ApplyOperationID: 7, Deployment: "", Outcome: "cancelled"}
	releases.due[1] = &storage.ArtifactRelease{ApplyID: 2, ApplyOperationID: 0, Deployment: "primary", Outcome: "cancelled"}
	applies := &appliesByID{applies: map[int64]*storage.Apply{
		1: {ID: 1, ApplyIdentifier: "apply_orders", Database: "orders", Environment: "staging"},
	}}
	defaultClient := &retryingTernClient{}
	replicaClient := &retryingTernClient{}
	svc := New(&artifactReleaseStorage{releases: releases, applies: applies}, &ServerConfig{}, map[string]tern.Client{
		"default/staging":       defaultClient,
		"replica-set-2/staging": replicaClient,
	}, slog.New(slog.DiscardHandler))

	svc.runArtifactReleasePass(t.Context())

	require.Len(t, defaultClient.retried, 1)
	assert.Equal(t, int64(7), defaultClient.retried[0].ApplyOperationID, "a release with no deployment routes to the default deployment")
	assert.Len(t, replicaClient.retried, artifactReleaseBatch-2, "the pass claims no more than its batch")
	for _, release := range replicaClient.retried {
		assert.Equal(t, "replica-set-2", release.Deployment)
	}
	require.Len(t, releases.settled, 1)
	assert.Equal(t, int64(2), releases.settled[0].release.ApplyID)
	assert.Equal(t, storage.ArtifactReleaseAbandoned, releases.settled[0].status)
	assert.Equal(t, "the apply no longer exists", releases.settled[0].reason)
	assert.Len(t, releases.due, 2, "two releases wait for the next pass")
}

// The pass that finds a release an expiry owed, because the process that
// recorded it stopped before it ran, hands it to the client for its
// deployment like any other release. On a deployment whose schema changes run
// on a remote data plane it abandons an owed release, because that plane
// releases the artifacts of its own applies, and it leaves a release that
// was already looked at where it is, so the warning keeps showing.
func TestRunArtifactReleasePassRunsAnOwedReleaseOrLeavesItToTheRemotePlane(t *testing.T) {
	owed := &storage.ArtifactRelease{ApplyID: 1, ApplyOperationID: 1, Deployment: "local", Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleasePending}
	remoteOwed := &storage.ArtifactRelease{ApplyID: 1, ApplyOperationID: 2, Deployment: "remote", Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleasePending}
	remoteInspected := &storage.ArtifactRelease{ApplyID: 1, ApplyOperationID: 3, Deployment: "remote", Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleasePending, Attempts: 1}
	releases := &queuedArtifactReleases{due: []*storage.ArtifactRelease{owed, remoteOwed, remoteInspected}}
	applies := &appliesByID{applies: map[int64]*storage.Apply{
		1: {ID: 1, ApplyIdentifier: "apply_orders", Database: "orders", Environment: "staging"},
	}}
	local := &retryingTernClient{}
	svc := New(&artifactReleaseStorage{releases: releases, applies: applies}, &ServerConfig{}, map[string]tern.Client{
		"local/staging":  local,
		"remote/staging": &mockTernClient{},
	}, slog.New(slog.DiscardHandler))

	svc.runArtifactReleasePass(t.Context())

	require.Len(t, local.retried, 1)
	assert.Equal(t, int64(1), local.retried[0].ApplyOperationID)
	require.Len(t, releases.settled, 1, "only the release nothing has looked at is abandoned")
	assert.Equal(t, int64(2), releases.settled[0].release.ApplyOperationID)
	assert.Equal(t, storage.ArtifactReleaseAbandoned, releases.settled[0].status)
	assert.Equal(t, `deployment "remote" runs its schema changes on a remote data plane, which releases the artifacts of its own applies`, releases.settled[0].reason)
}

// artifactReleaseStorage serves artifact releases and applies from memory.
type artifactReleaseStorage struct {
	mockStorage
	releases *queuedArtifactReleases
	applies  *appliesByID
}

func (m *artifactReleaseStorage) ArtifactReleases() storage.ArtifactReleaseStore { return m.releases }
func (m *artifactReleaseStorage) Applies() storage.ApplyStore                    { return m.applies }

// queuedArtifactReleases hands out its due releases in order and records each
// settle.
type queuedArtifactReleases struct {
	noArtifactReleases
	due     []*storage.ArtifactRelease
	settled []settledRelease
}

type settledRelease struct {
	release *storage.ArtifactRelease
	status  storage.ArtifactReleaseStatus
	reason  string
}

func (q *queuedArtifactReleases) ClaimNext(context.Context, time.Duration) (*storage.ArtifactRelease, error) {
	if len(q.due) == 0 {
		return nil, nil
	}
	release := q.due[0]
	q.due = q.due[1:]
	return release, nil
}

func (q *queuedArtifactReleases) Settle(_ context.Context, claimed *storage.ArtifactRelease, status storage.ArtifactReleaseStatus, reason string) (bool, error) {
	q.settled = append(q.settled, settledRelease{release: claimed, status: status, reason: reason})
	return true, nil
}

// appliesByID is an apply store that only loads applies by row ID.
type appliesByID struct {
	storage.ApplyStore
	applies map[int64]*storage.Apply
}

func (a *appliesByID) Get(_ context.Context, id int64) (*storage.Apply, error) {
	return a.applies[id], nil
}

// retryingTernClient is a client that executes against its target and records
// each artifact release it was asked to retry.
type retryingTernClient struct {
	mockTernClient
	retried []*storage.ArtifactRelease
}

func (c *retryingTernClient) RetryArtifactRelease(_ context.Context, release *storage.ArtifactRelease) error {
	c.retried = append(c.retried, release)
	return nil
}

// owedRelease is the row an expiry records for one operation: pending, owed,
// and naming no constraint because nothing has looked at the target.
func owedRelease(operationID int64, deployment string) *storage.ArtifactRelease {
	return &storage.ArtifactRelease{ApplyID: 42, ApplyOperationID: operationID, Deployment: deployment,
		Outcome: storage.ArtifactReleaseOutcomeExpired, Status: storage.ArtifactReleasePending}
}

// owedReleaseStorage serves the artifact releases an expiry owes on top of
// the apply stores the expiry pass reads.
type owedReleaseStorage struct {
	mockStorageWithApplyStores
	releases storage.ArtifactReleaseStore
}

func (s *owedReleaseStorage) ArtifactReleases() storage.ArtifactReleaseStore { return s.releases }

// owedArtifactReleases lists the rows an expiry owes and records each claim and
// settle the pass makes on them.
type owedArtifactReleases struct {
	noArtifactReleases
	rows    []*storage.ArtifactRelease
	listErr error
	claimed []int64
	settled []settledRelease
}

func (o *owedArtifactReleases) ListByApply(context.Context, int64) ([]*storage.ArtifactRelease, error) {
	return slices.Clone(o.rows), o.listErr
}

func (o *owedArtifactReleases) ClaimOwed(_ context.Context, _, operationID int64, _ time.Duration) (*storage.ArtifactRelease, error) {
	for _, row := range o.rows {
		if row.ApplyOperationID == operationID && row.AwaitsFirstInspection() {
			o.claimed = append(o.claimed, operationID)
			claimed := *row
			claimed.ClaimToken = "claim"
			return &claimed, nil
		}
	}
	return nil, nil
}

func (o *owedArtifactReleases) Settle(_ context.Context, claimed *storage.ArtifactRelease, status storage.ArtifactReleaseStatus, reason string) (bool, error) {
	o.settled = append(o.settled, settledRelease{release: claimed, status: status, reason: reason})
	return true, nil
}

// routedRemoteTernClient is a router whose target's client runs the schema
// change on a remote data plane: it takes a release and reports that it has
// nothing here to run.
type routedRemoteTernClient struct {
	mockTernClient
}

func (c *routedRemoteTernClient) RetryArtifactRelease(context.Context, *storage.ArtifactRelease) error {
	return fmt.Errorf("route the release: %w", tern.ErrArtifactReleaseNotLocal)
}

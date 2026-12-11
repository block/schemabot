package api

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// A control plane running 64 operations of one apply at once sends a
// deployment whose data plane runs only 32 at most 32: its claims hold that
// deployment to the lower cap. A deployment reporting a cap at least as high
// as the server's, and one running on this plane's own drivers, add nothing to
// the claim. A deployment that cannot be read keeps the cap it last reported,
// and one that stops reporting a cap, or moves onto this plane, is bounded by
// the server's cap alone.
func TestOperatorClaimsHoldEachDeploymentToTheLowerOfTheTwoCaps(t *testing.T) {
	eastStaging := &capacityReportingTernClient{
		mockTernClient: &mockTernClient{isRemote: true},
		capacity:       &tern.DriverCapacity{LiveServers: 4, Drivers: 128, MaxDriversPerApply: 32},
	}
	eastProduction := &capacityReportingTernClient{
		mockTernClient: &mockTernClient{isRemote: true},
		capacity:       &tern.DriverCapacity{LiveServers: 4, Drivers: 128, MaxDriversPerApply: 64},
	}
	localStaging := &capacityReportingTernClient{
		mockTernClient: &mockTernClient{},
		err:            errors.New("a deployment on this plane is never asked"),
	}
	cfg := testServerConfig()
	cfg.MaxDriversPerApply = 64
	cfg.TernDeployments = TernConfig{
		"east":  {"staging": "tern-east-staging:9090", "production": "tern-east-production:9090"},
		"local": {"staging": "tern-local-staging:9090"},
	}
	svc := New(&mockStorageWithApplyStores{}, cfg, map[string]tern.Client{
		"east/staging":    eastStaging,
		"east/production": eastProduction,
		"local/staging":   localStaging,
	}, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))

	claimCaps := func() []storage.DeploymentDriverCap {
		return storage.BuildOperationClaimFilter(svc.dataPlaneDriverCapClaimOptions()...).DeploymentDriverCaps
	}
	eastStagingAt32 := []storage.DeploymentDriverCap{{Deployment: "east", Environment: "staging", MaxDriversPerApply: 32}}

	assert.Empty(t, claimCaps(), "a deployment that has not reported yet is bounded by the server's cap alone")

	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Equal(t, eastStagingAt32, claimCaps(), "only the deployment below the server's cap is listed")
	assert.Equal(t, eastStagingAt32, storage.BuildOperationClaimFilter(svc.operationClaimOptions(1)...).DeploymentDriverCaps,
		"every driver's claim carries the deployment caps")

	eastStaging.capacity, eastStaging.err = nil, errors.New("rpc error: code = Unavailable")
	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Equal(t, eastStagingAt32, claimCaps(), "a read that fails keeps the cap the deployment last reported")

	eastStaging.capacity, eastStaging.err = &tern.DriverCapacity{LiveServers: 4, Drivers: 128}, nil
	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Empty(t, claimCaps(), "a deployment that reports no cap is bounded by the server's cap alone")

	eastStaging.capacity = &tern.DriverCapacity{LiveServers: 4, Drivers: 128, MaxDriversPerApply: 32}
	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Equal(t, eastStagingAt32, claimCaps(), "a deployment that reports its cap again is held to it")
	eastStaging.isRemote = false
	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Empty(t, claimCaps(), "a deployment that moved onto this plane drops the cap it reported while remote")
}

// A data plane an embedder registers at runtime, with no endpoint in the
// server config, is held to the cap it reports like a configured one.
func TestOperatorClaimsHoldARegisteredDeploymentToItsCap(t *testing.T) {
	cfg := testServerConfig()
	cfg.MaxDriversPerApply = 64
	svc := New(&mockStorageWithApplyStores{}, cfg, nil, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	svc.RegisterTernClient("west", "staging", &capacityReportingTernClient{
		mockTernClient: &mockTernClient{isRemote: true},
		capacity:       &tern.DriverCapacity{LiveServers: 2, Drivers: 32, MaxDriversPerApply: 8},
	})

	svc.refreshDataPlaneDriverCaps(t.Context())

	assert.Equal(t, []storage.DeploymentDriverCap{{Deployment: "west", Environment: "staging", MaxDriversPerApply: 8}},
		storage.BuildOperationClaimFilter(svc.dataPlaneDriverCapClaimOptions()...).DeploymentDriverCaps)
}

// hangingCapacityTernClient is a remote deployment that never answers a
// capacity read until the caller gives up.
type hangingCapacityTernClient struct{ *mockTernClient }

func (c *hangingCapacityTernClient) DriverCapacity(ctx context.Context) (*tern.DriverCapacity, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// Two data planes that never answer share one refresh timeout with the rest,
// and a data plane read after them in order still reports in time to be held
// to its cap. The ones that missed the refresh are bounded by the server's cap
// alone.
func TestDataPlaneDriverCapRefreshIsBoundedAsAWhole(t *testing.T) {
	cfg := testServerConfig()
	cfg.MaxDriversPerApply = 64
	cfg.TernDeployments = TernConfig{
		"north": {"staging": "tern-north-staging:9090"},
		"south": {"staging": "tern-south-staging:9090"},
		"west":  {"staging": "tern-west-staging:9090"},
	}
	svc := New(&mockStorageWithApplyStores{}, cfg, map[string]tern.Client{
		"west/staging":  &capacityReportingTernClient{mockTernClient: &mockTernClient{isRemote: true}, capacity: &tern.DriverCapacity{LiveServers: 4, Drivers: 128, MaxDriversPerApply: 32}},
		"north/staging": &hangingCapacityTernClient{&mockTernClient{isRemote: true}},
		"south/staging": &hangingCapacityTernClient{&mockTernClient{isRemote: true}},
	}, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	svc.dataPlaneDriverCapTimeout = 200 * time.Millisecond

	svc.refreshDataPlaneDriverCaps(t.Context())

	assert.Equal(t, []storage.DeploymentDriverCap{{Deployment: "west", Environment: "staging", MaxDriversPerApply: 32}},
		storage.BuildOperationClaimFilter(svc.dataPlaneDriverCapClaimOptions()...).DeploymentDriverCaps)
}

// A sharded apply of 128 shard operations on a deployment whose data plane
// runs 16 of an apply's operations at once reads "16 at a time", not the
// control plane's 32. A rollout across deployments adds up what each one runs
// at once, and the server's own cap still bounds the whole apply. A deployment
// that has not reported a cap is bounded by the server's cap alone.
func TestOperationsAtOnceNamesTheCapTheDataPlaneHoldsTheApplyTo(t *testing.T) {
	cfg := testServerConfig()
	cfg.MaxDriversPerApply = 32
	svc := New(&mockStorageWithApplyStores{}, cfg, map[string]tern.Client{},
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	svc.storeDataPlaneDriverCap(deploymentCapKey{deployment: "east", environment: "staging"}, 16)
	svc.storeDataPlaneDriverCap(deploymentCapKey{deployment: "west", environment: "staging"}, 8)

	shards := make([]*storage.ApplyOperation, 128)
	for i := range shards {
		shards[i] = &storage.ApplyOperation{Deployment: "east"}
	}
	apply := &storage.Apply{Environment: "staging"}
	assert.Equal(t, 16, svc.OperationsAtOnceForApply(apply, shards), "the data plane's lower cap bounds a sharded apply")
	assert.Equal(t, 32, svc.OperationsAtOnceForApply(&storage.Apply{Environment: "production"}, shards),
		"a cap reported for staging does not bound the same deployment in production")

	assert.Equal(t, 24, svc.OperationsAtOnceFor("staging", map[string]int{"east": 40, "west": 40}),
		"a rollout runs what each deployment runs at once, added up")
	assert.Equal(t, 19, svc.OperationsAtOnceFor("staging", map[string]int{"east": 40, "west": 3}),
		"a deployment with fewer operations than its cap runs all of them")
	assert.Equal(t, 32, svc.OperationsAtOnceFor("staging", map[string]int{"east": 40, "north": 40}),
		"the server's cap bounds the apply as a whole")
	assert.Equal(t, 32, svc.OperationsAtOnceFor("staging", nil), "no deployments leaves the server's cap")
}

// cutoverClaimRecordingStore records the filter each cutover claim runs under
// and finds nothing to cut over.
type cutoverClaimRecordingStore struct {
	stubApplyOperationStore
	filters []storage.OperationClaimFilter
}

func (s *cutoverClaimRecordingStore) FindNextApplyOperationCutover(_ context.Context, _ string, opts ...storage.OperationClaimOption) (*storage.ApplyOperation, error) {
	s.filters = append(s.filters, storage.BuildOperationClaimFilter(opts...))
	return nil, nil
}

// A deployment whose data plane runs 8 of an apply's operations at once is
// held to 8 at the cutover as well as at the copy, so the cutover claim carries
// the same deployment caps the copy claim does.
func TestOperatorCutoverClaimsHoldEachDeploymentToItsCap(t *testing.T) {
	cfg := testServerConfig()
	cfg.MaxDriversPerApply = 64
	ops := &cutoverClaimRecordingStore{}
	svc := New(&recoverTestStorage{applies: &casApplyStore{}, ops: ops, control: &fakeControlRequestStore{}}, cfg, nil,
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	svc.storeDataPlaneDriverCap(deploymentCapKey{deployment: "west", environment: "staging"}, 8)

	assert.Equal(t, claimFellThrough, svc.recoverApplyOperationCutover(t.Context(), 1, "driver-1"))

	if assert.Len(t, ops.filters, 1, "the cutover claim runs once") {
		assert.Equal(t, []storage.DeploymentDriverCap{{Deployment: "west", Environment: "staging", MaxDriversPerApply: 8}},
			ops.filters[0].DeploymentDriverCaps)
	}
}

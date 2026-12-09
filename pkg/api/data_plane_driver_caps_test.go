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
// and one that stops reporting a cap is bounded by the server's cap alone.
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

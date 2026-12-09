package api

import (
	"errors"
	"log/slog"
	"os"
	"testing"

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
	cakeStaging := &capacityReportingTernClient{
		mockTernClient: &mockTernClient{isRemote: true},
		capacity:       &tern.DriverCapacity{LiveServers: 4, Drivers: 128, MaxDriversPerApply: 32},
	}
	cakeProduction := &capacityReportingTernClient{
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
		"cake":  {"staging": "tern-cake-staging:9090", "production": "tern-cake-production:9090"},
		"local": {"staging": "tern-local-staging:9090"},
	}
	svc := New(&mockStorageWithApplyStores{}, cfg, map[string]tern.Client{
		"cake/staging":    cakeStaging,
		"cake/production": cakeProduction,
		"local/staging":   localStaging,
	}, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))

	claimCaps := func() []storage.DeploymentDriverCap {
		return storage.BuildOperationClaimFilter(svc.dataPlaneDriverCapClaimOptions()...).DeploymentDriverCaps
	}
	cakeStagingAt32 := []storage.DeploymentDriverCap{{Deployment: "cake", Environment: "staging", MaxDriversPerApply: 32}}

	assert.Empty(t, claimCaps(), "a deployment that has not reported yet is bounded by the server's cap alone")

	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Equal(t, cakeStagingAt32, claimCaps(), "only the deployment below the server's cap is listed")
	assert.Equal(t, cakeStagingAt32, storage.BuildOperationClaimFilter(svc.operationClaimOptions(1)...).DeploymentDriverCaps,
		"every driver's claim carries the deployment caps")

	cakeStaging.capacity, cakeStaging.err = nil, errors.New("rpc error: code = Unavailable")
	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Equal(t, cakeStagingAt32, claimCaps(), "a read that fails keeps the cap the deployment last reported")

	cakeStaging.capacity, cakeStaging.err = &tern.DriverCapacity{LiveServers: 4, Drivers: 128}, nil
	svc.refreshDataPlaneDriverCaps(t.Context())
	assert.Empty(t, claimCaps(), "a deployment that reports no cap is bounded by the server's cap alone")
}

package api

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/block/schemabot/pkg/storage"
)

// DataPlaneDriverCapInterval is how often the operator reads the
// max_drivers_per_apply of every remote deployment. A deployment's cap changes
// only when its configuration does, so the read is cheap and infrequent.
const DataPlaneDriverCapInterval = time.Minute

// deploymentCapKey identifies one deployment in one environment.
type deploymentCapKey struct {
	deployment  string
	environment string
}

// refreshDataPlaneDriverCaps reads the max_drivers_per_apply of every remote
// deployment and remembers it, so the operator's claims never hand a
// deployment more operations of one apply at once than that deployment runs.
// A deployment whose report cannot be read keeps the cap it last reported,
// and one that has never reported is bounded by this server's cap alone.
func (s *Service) refreshDataPlaneDriverCaps(ctx context.Context) {
	for _, target := range s.remoteDeploymentHealthTargets() {
		if err := ctx.Err(); err != nil {
			s.logger.Debug("data plane driver caps: refresh stopped because the context is done", "error", err)
			return
		}
		s.refreshDataPlaneDriverCap(ctx, deploymentCapKey(target))
	}
}

func (s *Service) refreshDataPlaneDriverCap(ctx context.Context, key deploymentCapKey) {
	client, err := s.ternClientContext(ctx, key.deployment, key.environment)
	if err != nil {
		s.logger.Warn("data plane driver caps: could not resolve the deployment, so its last reported cap stays in force",
			"deployment", key.deployment, "environment", key.environment, "error", err)
		return
	}
	if !client.IsRemote() {
		s.logger.Debug("data plane driver caps: deployment runs on this plane's drivers, which this server's cap already bounds",
			"deployment", key.deployment, "environment", key.environment)
		return
	}
	capacity, err := s.readDriverCapacity(ctx, client)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			s.logger.Debug("data plane driver caps: read stopped because the context is done",
				"deployment", key.deployment, "environment", key.environment, "error", err)
			return
		}
		s.logger.Warn("data plane driver caps: could not read the deployment's max_drivers_per_apply, so its last reported cap stays in force",
			"deployment", key.deployment, "environment", key.environment, "error", err)
		return
	}
	if capacity == nil || capacity.MaxDriversPerApply <= 0 {
		s.logger.Debug("data plane driver caps: deployment does not report its max_drivers_per_apply, so this server's cap alone bounds it",
			"deployment", key.deployment, "environment", key.environment)
		s.storeDataPlaneDriverCap(key, 0)
		return
	}
	s.storeDataPlaneDriverCap(key, capacity.MaxDriversPerApply)
}

// storeDataPlaneDriverCap records a deployment's reported cap, or forgets it
// when maxDrivers is 0. A change is logged, so an operator asking why an
// apply runs fewer operations at once than this server's cap can see the
// deployment's cap that bounds it.
func (s *Service) storeDataPlaneDriverCap(key deploymentCapKey, maxDrivers int) {
	s.dataPlaneDriverCapsMu.Lock()
	defer s.dataPlaneDriverCapsMu.Unlock()
	previous := s.dataPlaneDriverCaps[key]
	if previous == maxDrivers {
		return
	}
	if maxDrivers == 0 {
		delete(s.dataPlaneDriverCaps, key)
	} else {
		if s.dataPlaneDriverCaps == nil {
			s.dataPlaneDriverCaps = make(map[deploymentCapKey]int)
		}
		s.dataPlaneDriverCaps[key] = maxDrivers
	}
	s.logger.Info("data plane driver caps: deployment reported a new max_drivers_per_apply",
		"deployment", key.deployment, "environment", key.environment,
		"max_drivers_per_apply", maxDrivers, "previous_max_drivers_per_apply", previous,
		"server_max_drivers_per_apply", s.config.OperationsAtOnce())
}

// dataPlaneDriverCapClaimOptions returns the claim option that holds each
// remote deployment to its own max_drivers_per_apply, listing only the
// deployments whose cap is lower than this server's: the server's cap already
// bounds the rest. It returns nil when no deployment is lower.
func (s *Service) dataPlaneDriverCapClaimOptions() []storage.OperationClaimOption {
	serverCap := s.config.OperationsAtOnce()
	s.dataPlaneDriverCapsMu.Lock()
	var caps []storage.DeploymentDriverCap
	for key, maxDrivers := range s.dataPlaneDriverCaps {
		if maxDrivers >= serverCap {
			continue
		}
		caps = append(caps, storage.DeploymentDriverCap{
			Deployment:         key.deployment,
			Environment:        key.environment,
			MaxDriversPerApply: maxDrivers,
		})
	}
	s.dataPlaneDriverCapsMu.Unlock()
	if len(caps) == 0 {
		return nil
	}
	// A stable order keeps the claim query's text, and so its prepared plan,
	// the same from one claim to the next.
	slices.SortFunc(caps, func(a, b storage.DeploymentDriverCap) int {
		return cmp.Or(cmp.Compare(a.Deployment, b.Deployment), cmp.Compare(a.Environment, b.Environment))
	})
	return []storage.OperationClaimOption{storage.CapDeploymentDrivers(caps...)}
}

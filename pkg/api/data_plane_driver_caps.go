package api

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/block/schemabot/pkg/storage"
)

// DataPlaneDriverCapInterval is how often the operator reads the
// max_drivers_per_apply of every remote deployment. A deployment's cap changes
// only when its configuration does, so the read is cheap and infrequent.
const DataPlaneDriverCapInterval = time.Minute

// dataPlaneDriverCapRefreshTimeout bounds one refresh of every remote
// deployment's cap as a whole. The reads run at once, so a deployment that does
// not answer costs the refresh this bound once rather than once per
// deployment, and the first refresh at startup delays the first claims by at
// most this much. A deployment that misses it is bounded by this server's cap
// alone until a later refresh reads it.
const dataPlaneDriverCapRefreshTimeout = RemoteDeploymentHealthCheckTimeout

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
	ctx, cancel := context.WithTimeout(ctx, s.dataPlaneDriverCapRefreshTimeout())
	defer cancel()
	var wg sync.WaitGroup
	for _, key := range s.dataPlaneDriverCapTargets() {
		wg.Go(func() { s.refreshDataPlaneDriverCap(ctx, key) })
	}
	wg.Wait()
}

func (s *Service) dataPlaneDriverCapRefreshTimeout() time.Duration {
	if s.dataPlaneDriverCapTimeout > 0 {
		return s.dataPlaneDriverCapTimeout
	}
	return dataPlaneDriverCapRefreshTimeout
}

// dataPlaneDriverCapTargets lists every deployment whose cap the refresh
// reads: each one the server config names an endpoint for, and each client an
// embedder registered without one. refreshDataPlaneDriverCap skips the ones
// that run on this plane's drivers.
func (s *Service) dataPlaneDriverCapTargets() []deploymentCapKey {
	seen := make(map[deploymentCapKey]bool)
	var keys []deploymentCapKey
	add := func(key deploymentCapKey) {
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	for _, target := range s.remoteDeploymentHealthTargets() {
		add(deploymentCapKey(target))
	}
	s.ternMu.Lock()
	registered := make([]string, 0, len(s.ternClients))
	for key := range s.ternClients {
		registered = append(registered, key)
	}
	s.ternMu.Unlock()
	slices.Sort(registered)
	for _, key := range registered {
		// Clients are keyed "deployment/environment"; an environment name
		// carries no slash, so the last one separates the two.
		i := strings.LastIndex(key, "/")
		if i < 0 {
			s.logger.Warn("data plane driver caps: registered tern client key does not name a deployment and environment, so its cap is not read",
				"key", key)
			continue
		}
		add(deploymentCapKey{deployment: key[:i], environment: key[i+1:]})
	}
	return keys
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
		// A deployment that moved onto this plane drops the cap it reported
		// while it was remote, which no longer bounds anything.
		s.storeDataPlaneDriverCap(key, 0)
		return
	}
	capacity, err := s.readDriverCapacity(ctx, client, slog.LevelDebug)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			s.logger.Debug("data plane driver caps: read stopped because the context is done",
				"deployment", key.deployment, "environment", key.environment, "error", err)
			return
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			s.logger.Warn("data plane driver caps: deployment did not report its max_drivers_per_apply within the refresh timeout, so its last reported cap stays in force",
				"deployment", key.deployment, "environment", key.environment,
				"timeout", s.dataPlaneDriverCapRefreshTimeout().String(), "error", err)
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

// OperationsAtOnceFor is how many of an apply's operations run at once in
// environment, given how many of them each deployment runs. This server's
// max_drivers_per_apply bounds the apply as a whole, and a remote deployment
// that reported a lower cap runs at most that many of its own operations at
// once, so a status that states the limit names the one the apply is actually
// held to rather than this server's alone.
func (s *Service) OperationsAtOnceFor(environment string, operationsByDeployment map[string]int) int {
	serverCap := s.config.OperationsAtOnce()
	if len(operationsByDeployment) == 0 {
		return serverCap
	}
	s.dataPlaneDriverCapsMu.Lock()
	defer s.dataPlaneDriverCapsMu.Unlock()
	total := 0
	for deployment, operations := range operationsByDeployment {
		running := operations
		if reported := s.dataPlaneDriverCaps[deploymentCapKey{deployment: deployment, environment: environment}]; reported > 0 && reported < running {
			running = reported
		}
		total += running
	}
	return min(serverCap, total)
}

// OperationsAtOnceForApply is OperationsAtOnceFor over the apply's own
// operation rows.
func (s *Service) OperationsAtOnceForApply(apply *storage.Apply, ops []*storage.ApplyOperation) int {
	operationsByDeployment := make(map[string]int, len(ops))
	for _, op := range ops {
		operationsByDeployment[op.Deployment]++
	}
	return s.OperationsAtOnceFor(apply.Environment, operationsByDeployment)
}

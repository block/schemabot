package api

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// pendingDropRestoreHoldTimeout bounds how long a restore holds the apply
// target. Every apply competing for the target waits behind it, and a restore
// is a check and a RENAME TABLE on each target of the database.
const pendingDropRestoreHoldTimeout = 2 * time.Minute

// pendingDropIDPattern is the form of a drop ID: drop- and 16 hex characters.
var pendingDropIDPattern = regexp.MustCompile(`^drop-[0-9a-f]{16}$`)

// pendingDropRestoreRefusal is a restore SchemaBot declined because a copy or
// the database is in a state that makes the rename unsafe. Nothing changed.
type pendingDropRestoreRefusal struct {
	status  int
	code    string
	message string
}

func (r *pendingDropRestoreRefusal) Error() string { return r.message }

// PendingDropRestoreRefusalMessage returns the words SchemaBot wrote for a
// restore it declined, wrapped anywhere in err, so a surface that shows the
// refusal never shows the text of another cause.
func PendingDropRestoreRefusalMessage(err error) (string, bool) {
	refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err)
	if !ok {
		return "", false
	}
	return refusal.message, true
}

func refuseRestore(code string, status int, format string, args ...any) error {
	return &pendingDropRestoreRefusal{status: status, code: code, message: fmt.Sprintf(format, args...)}
}

// pendingDrop is a drop found in an environment's quarantines: its ID and the
// apply, and so the database, that made it.
type pendingDrop struct {
	DropID      string
	Database    string
	Environment string
	Apply       *storage.Apply
	// refusal is a refusal that names the apply that made the drop. It is
	// returned only once the caller is authorized against the drop's
	// database, so a caller scoped to another database learns nothing about
	// that apply.
	refusal error
}

// handlePendingDropRestore handles POST /api/pending-drops/restore. It renames
// every copy of a drop back to the tables their quarantine log records name,
// on every target of the database that made the drop.
func (s *Service) handlePendingDropRestore(w http.ResponseWriter, r *http.Request) {
	var req apitypes.PendingDropRestoreRequest
	if err := decodeStrictJSONBody(r, &req); err != nil {
		s.writeBodyDecodeError(w, err)
		return
	}
	req.Environment = storage.CanonicalKey(req.Environment)
	req.DropID = strings.TrimSpace(req.DropID)
	switch {
	case req.Environment == "":
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "environment is required")
		return
	case req.DropID == "":
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "drop_id is required")
		return
	case !pendingDropIDPattern.MatchString(req.DropID):
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest,
			fmt.Sprintf("%q is not a drop ID. A drop ID is drop- followed by 16 hex characters, as 'schemabot pending-drops' lists it.", req.DropID))
		return
	}

	drop, err := s.findPendingDrop(r.Context(), req.Environment, req.DropID)
	if err != nil {
		s.writeRestoreError(w, req, "", err)
		return
	}
	if !s.authorizeDirectWrite(w, r, "restore_pending_drop", drop.Database, drop.Environment) {
		return
	}
	if drop.refusal != nil {
		s.writeRestoreError(w, req, drop.Database, drop.refusal)
		return
	}
	// The renames run to the end even when the caller hangs up: a restore cut
	// off part-way leaves some targets holding their copy, and the hold bounds
	// how long it can take.
	resp, err := s.RestorePendingDrop(context.WithoutCancel(r.Context()), *drop)
	if err != nil {
		s.writeRestoreError(w, req, drop.Database, err)
		return
	}
	s.writeJSON(w, http.StatusOK, resp)
}

func (s *Service) writeRestoreError(w http.ResponseWriter, req apitypes.PendingDropRestoreRequest, database string, err error) {
	attrs := []any{"database", database, "environment", req.Environment, "drop_id", req.DropID, "error", err}
	if refusal, ok := errors.AsType[*pendingDropRestoreRefusal](err); ok {
		s.logger.Warn("restore pending drop refused", attrs...)
		s.writeErrorCode(w, refusal.status, refusal.code, refusal.message)
		return
	}
	switch {
	case requestedRouteNotConfigured(err):
		s.logger.Warn("restore pending drop rejected for unconfigured database route", attrs...)
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeRouteNotConfigured, s.unconfiguredRouteMessage(err))
	case errors.Is(err, tern.ErrPendingDropsUnsupported):
		s.logger.Warn("restore pending drop rejected for a database without the quarantine", attrs...)
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodePendingDropsUnsupported,
			fmt.Sprintf("Database %s does not quarantine dropped tables, because its engine has no pending drops quarantine. Nothing was restored.", database))
	case errors.Is(err, tern.ErrPendingDropsUnimplemented), errors.Is(err, tern.ErrPendingDropRestoreUnimplemented):
		s.logger.Warn("restore pending drop failed because a data plane predates it; nothing was restored", attrs...)
		s.writeErrorCode(w, http.StatusNotImplemented, apitypes.ErrCodeDataPlaneOutdated,
			fmt.Sprintf("A data plane for %s runs a SchemaBot version that cannot restore pending drops. Nothing was restored. Upgrade it and try again.", req.Environment))
	default:
		s.logger.Error("restore pending drop failed; nothing was restored", attrs...)
		s.writeError(w, http.StatusInternalServerError,
			fmt.Sprintf("Restoring %s in %s failed before any table was renamed. See the server logs.", req.DropID, req.Environment))
	}
}

// findPendingDrop finds the drop with dropID in environment and the database
// whose apply made it.
//
// The pending drops database belongs to a server, not to a SchemaBot database,
// so the drop is looked for in the quarantine of every database the
// environment executes against. Routes with the same deployment and target
// reach the same server, so that server is listed once. A route whose engine
// has no quarantine cannot hold the drop, so it is left out of the search. The database comes
// from the apply the copies' records name, never from the caller or from where
// a copy was listed, so the caller is authorized against the database that
// owns the table. A quarantine that cannot be read fails the search when it
// could hold copies of the drop: always when no copy was found, since the
// drop may be there, and otherwise when it is a server of the drop's
// database, since a restore that skipped it would restore only part of the
// drop. A server only other databases execute against is left out.
func (s *Service) findPendingDrop(ctx context.Context, environment, dropID string) (*pendingDrop, error) {
	routes, err := s.pendingDropSearchRoutes(environment, dropID)
	if err != nil {
		return nil, err
	}
	listed, failures := s.searchQuarantines(ctx, routes, environment, dropID)
	recordedApplies := map[string]bool{}
	for _, target := range listed {
		for _, copied := range target.Copies {
			if copied.DropID == dropID {
				recordedApplies[copied.ApplyID] = true
			}
		}
	}
	s.logger.Info("looked up pending drop by ID",
		"environment", environment, "drop_id", dropID, "servers_searched", len(routes), "recorded_applies", len(recordedApplies))
	if len(recordedApplies) == 0 {
		if err := s.failSearch(routes, failures, environment, dropID); err != nil {
			return nil, err
		}
		return nil, refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"No quarantined table has ID %s in %s. Run 'schemabot pending-drops -d <database> -e %s' to list a database's pending drops.", dropID, environment, environment)
	}

	// The database is not resolved until one apply is, so these refusals do
	// not name the applies: the caller has not been authorized against any
	// database yet. The logs name them.
	var made *storage.Apply
	for _, recorded := range slices.Sorted(maps.Keys(recordedApplies)) {
		apply, err := s.applyOfQuarantineRecord(ctx, recorded)
		if err != nil {
			return nil, fmt.Errorf("read apply %s that quarantined pending drop %s: %w", recorded, dropID, err)
		}
		if apply == nil {
			s.logger.Error("a pending drop's copies name an apply SchemaBot has no record of; nothing was restored",
				"environment", environment, "drop_id", dropID, "recorded_apply", recorded)
			return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
				"SchemaBot has no record of the apply that quarantined %s, so it cannot confirm which database the table belongs to. Nothing was restored.", dropID)
		}
		if made != nil && made.ApplyIdentifier != apply.ApplyIdentifier {
			s.logger.Error("copies of one pending drop name two applies; nothing was restored",
				"environment", environment, "drop_id", dropID, "apply_id", made.ApplyIdentifier, "other_apply_id", apply.ApplyIdentifier)
			return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
				"The copies of %s were quarantined by two different applies, so SchemaBot cannot tell which drop to restore. Nothing was restored. The server logs name both applies.",
				dropID)
		}
		made = apply
	}
	drop := &pendingDrop{DropID: dropID, Database: storage.CanonicalKey(made.Database), Environment: environment, Apply: made}
	if storage.CanonicalKey(made.Environment) != environment {
		drop.refusal = refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s was quarantined by apply %s in %s, not %s. Restore it with -e %s.", dropID, made.ApplyIdentifier, made.Environment, environment, made.Environment)
		s.logUnreadQuarantines(routes, failures, environment, dropID)
		return drop, nil
	}
	if err := s.failOnUnreadDropServers(routes, failures, *drop); err != nil {
		return nil, err
	}
	return drop, nil
}

// failOnUnreadDropServers returns the search failure of a server drop's
// database executes against, preferring one retrying will not clear, and logs
// the failures of servers only other databases execute against, which cannot
// hold the drop's copies.
func (s *Service) failOnUnreadDropServers(routes []pendingDropSearchRoute, failures []error, drop pendingDrop) error {
	if firstSearchFailure(failures) < 0 {
		s.logger.Debug("every quarantine the pending drop search reached was read",
			"database", drop.Database, "environment", drop.Environment, "drop_id", drop.DropID)
		return nil
	}
	targets, err := s.config.ResolveDatabaseTargets(drop.Database, drop.Environment)
	if err != nil {
		return fmt.Errorf("resolve targets for %s/%s to check the unread quarantines of pending drop %s: %w", drop.Database, drop.Environment, drop.DropID, err)
	}
	dropServers := map[string]bool{}
	for _, target := range targets {
		dropServers[searchServerKey(target)] = true
	}
	ofDrop := make([]error, len(failures))
	others := make([]error, len(failures))
	for i, err := range failures {
		if err == nil {
			continue
		}
		if dropServers[searchServerKey(routes[i].target)] {
			ofDrop[i] = err
			continue
		}
		others[i] = err
	}
	s.logUnreadQuarantines(routes, others, drop.Environment, drop.DropID)
	return s.failSearch(routes, ofDrop, drop.Environment, drop.DropID)
}

// logUnreadQuarantines logs each quarantine the search could not read that
// the restore goes on without.
func (s *Service) logUnreadQuarantines(routes []pendingDropSearchRoute, failures []error, environment, dropID string) {
	for i, err := range failures {
		if err == nil {
			continue
		}
		s.logger.Warn("left a server out of the pending drop restore: its quarantine could not be read, and the drop's database does not execute against it",
			"database", routes[i].database, "environment", environment, "deployment", routes[i].target.Deployment, "target", routes[i].target.Target,
			"drop_id", dropID, "error", err)
	}
}

// searchServerKey names the server a route reaches: routes with the same
// deployment and target reach the same one.
func searchServerKey(target routing.ExecutionTarget) string {
	return target.Deployment + "/" + target.Target
}

// pendingDropSearchRoute is a server findPendingDrop reads the quarantine of,
// through the first database that routes to it.
type pendingDropSearchRoute struct {
	database string
	target   routing.ExecutionTarget
}

// pendingDropSearchRoutes returns one route to each server the databases of
// environment execute against. Routes with the same deployment and target
// reach the same server, so that server is read once.
func (s *Service) pendingDropSearchRoutes(environment, dropID string) ([]pendingDropSearchRoute, error) {
	var routes []pendingDropSearchRoute
	searched := map[string]bool{}
	databases := s.config.DatabaseConfigs()
	for _, database := range slices.Sorted(maps.Keys(databases)) {
		dbConfig := databases[database]
		if _, ok := dbConfig.Environments[environment]; !ok {
			continue
		}
		targets, err := s.config.ResolveDatabaseTargets(database, environment)
		if err != nil {
			return nil, fmt.Errorf("resolve targets for %s/%s to find pending drop %s: %w", database, environment, dropID, err)
		}
		for _, target := range targets {
			server := searchServerKey(target)
			if searched[server] {
				s.logger.Debug("quarantine already searched through another database on the same route",
					"database", database, "environment", environment, "deployment", target.Deployment, "target", target.Target, "drop_id", dropID)
				continue
			}
			searched[server] = true
			routes = append(routes, pendingDropSearchRoute{database: database, target: target})
		}
	}
	return routes, nil
}

// searchQuarantines lists the quarantine of every route, as many at once as a
// list reads, and returns the listings and the failures in route order. Every
// route is read to the end, so the caller decides from all of them which
// failures the drop cannot be found without.
func (s *Service) searchQuarantines(ctx context.Context, routes []pendingDropSearchRoute, environment, dropID string) ([]apitypes.PendingDropsTarget, []error) {
	listed := make([]apitypes.PendingDropsTarget, len(routes))
	failures := make([]error, len(routes))
	recorded := &recordedDrops{}
	var wg sync.WaitGroup
	slots := make(chan struct{}, pendingDropsListConcurrency)
	for i, route := range routes {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			out, err := s.listTargetPendingDrops(ctx, route.database, environment, route.target, recorded)
			if errors.Is(err, tern.ErrPendingDropsUnsupported) {
				s.logger.Debug("left a server out of the pending drop search: its engine has no quarantine",
					"database", route.database, "environment", environment, "deployment", route.target.Deployment, "target", route.target.Target,
					"drop_id", dropID)
				return
			}
			if err != nil {
				failures[i] = err
				return
			}
			listed[i] = out
		})
	}
	wg.Wait()
	return listed, failures
}

// failSearch returns the error of the failure firstSearchFailure picks, and
// logs the others, or returns nil when none failed.
func (s *Service) failSearch(routes []pendingDropSearchRoute, failures []error, environment, dropID string) error {
	failed := firstSearchFailure(failures)
	if failed < 0 {
		return nil
	}
	for i, err := range failures {
		if err != nil && i != failed {
			s.logSearchFailure(routes[i], environment, dropID, err)
		}
	}
	return s.searchFailure(routes[failed], environment, dropID, failures[failed])
}

// firstSearchFailure returns the index of the failure a search reports, or -1
// when none failed. It is the same whichever route answers first: the first by
// route order that retrying will not clear, and otherwise the first by route
// order.
func firstSearchFailure(failures []error) int {
	failed := -1
	for i, err := range failures {
		if err == nil {
			continue
		}
		if !isRemoteDeploymentUnavailable(err) {
			return i
		}
		if failed < 0 {
			failed = i
		}
	}
	return failed
}

// logSearchFailure logs a quarantine the search could not read.
func (s *Service) logSearchFailure(route pendingDropSearchRoute, environment, dropID string, err error) {
	s.logger.Error("restore pending drop failed because a quarantine could not be read; nothing was restored",
		"database", route.database, "environment", environment, "deployment", route.target.Deployment, "target", route.target.Target,
		"drop_id", dropID, "error", err)
}

// searchFailure is the error a search returns when a quarantine cannot be
// read. Only a data plane that does not answer is worth retrying; any other
// failure, such as a data plane too old to list, is returned as it is so the
// response says what to fix.
func (s *Service) searchFailure(route pendingDropSearchRoute, environment, dropID string, err error) error {
	s.logSearchFailure(route, environment, dropID, err)
	if isRemoteDeploymentUnavailable(err) {
		return refuseRestore(apitypes.ErrCodeEngineUnavailable, http.StatusServiceUnavailable,
			"SchemaBot could not read the quarantine of %s, so it cannot tell where %s is. Nothing was restored. Try again once it answers.",
			restoreTargetName(route.target), dropID)
	}
	return fmt.Errorf("search the quarantine of %s/%s target %q for pending drop %s: %w", route.database, environment, route.target.Target, dropID, err)
}

// applyOfQuarantineRecord returns the apply a quarantine log record names, or
// nil when this server has no record of it. The log carries the identifier of
// the apply on the server that executed it: this server's own when it
// executes against the target, and the data plane's when it dispatched the
// apply over Tern, which external_id on the apply or its operation maps back.
func (s *Service) applyOfQuarantineRecord(ctx context.Context, identifier string) (*storage.Apply, error) {
	if identifier == "" {
		return nil, nil
	}
	apply, err := s.storage.Applies().GetByApplyIdentifier(ctx, identifier)
	if err != nil {
		return nil, fmt.Errorf("read apply %s: %w", identifier, err)
	}
	if apply != nil {
		return apply, nil
	}
	local, err := s.storage.ApplyOperations().ApplyIdentifierForRemoteApply(ctx, identifier)
	if err != nil {
		return nil, fmt.Errorf("map remote apply %s: %w", identifier, err)
	}
	if local == "" {
		return nil, nil
	}
	apply, err = s.storage.Applies().GetByApplyIdentifier(ctx, local)
	if err != nil {
		return nil, fmt.Errorf("read apply %s dispatched as remote apply %s: %w", local, identifier, err)
	}
	return apply, nil
}

// RestorePendingDrop restores a drop on every target of its database's
// environment that holds a copy of it.
//
// It holds the environment's apply target throughout, so no apply is created
// or claimed until it returns, and refuses while any apply of the database in
// the environment is unsettled: a DROP phase that ran again would drop the
// restored tables. It checks every target before it renames on any, so a
// refusal that can be known in advance restores nothing anywhere. A rename
// that fails after the checks leaves the copies already renamed restored, and
// the response names each target that still holds one.
func (s *Service) RestorePendingDrop(ctx context.Context, drop pendingDrop) (*apitypes.PendingDropRestoreResponse, error) {
	targets, err := s.config.ResolveDatabaseTargets(drop.Database, drop.Environment)
	if err != nil {
		return nil, fmt.Errorf("resolve targets for %s/%s: %w", drop.Database, drop.Environment, err)
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("database %s has no targets in %s", drop.Database, drop.Environment)
	}
	databaseType := targets[0].DatabaseType

	holdCtx, cancel := context.WithTimeout(ctx, pendingDropRestoreHoldTimeout)
	defer cancel()
	var resp *apitypes.PendingDropRestoreResponse
	err = s.storage.Applies().WithTargetHeld(holdCtx, drop.Database, databaseType, drop.Environment, func(ctx context.Context) error {
		if err := s.refuseRestoreWhileApplyUnsettled(ctx, drop, databaseType); err != nil {
			return err
		}
		checked, err := s.checkPendingDropRestore(ctx, drop, targets)
		if err != nil {
			return err
		}
		resp = s.renamePendingDropCopies(ctx, drop, checked)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// refuseRestoreWhileApplyUnsettled refuses while an apply of the database in
// the environment can still change it. Terminal is not enough: a stopped apply
// can be started again, and a settled parent's operation can still be running
// and reopen it. It reads under the held target, so no apply is created or
// claimed between the read and the renames.
func (s *Service) refuseRestoreWhileApplyUnsettled(ctx context.Context, drop pendingDrop, databaseType string) error {
	work, err := s.storage.Applies().UnsettledWorkOnTarget(ctx, drop.Database, databaseType, drop.Environment)
	if err != nil {
		return fmt.Errorf("read unsettled applies of %s/%s to restore %s: %w", drop.Database, drop.Environment, drop.DropID, err)
	}
	if work == nil {
		return nil
	}
	s.logger.Info("refused to restore pending drop while an apply can still change the database",
		"database", drop.Database, "environment", drop.Environment, "drop_id", drop.DropID,
		"apply_id", work.ApplyIdentifier, "apply_state", work.ApplyState,
		"operation_deployment", work.OperationDeployment, "operation_state", work.OperationState)
	if work.OperationDeployment != "" {
		return refuseRestore(apitypes.ErrCodeActiveApplyExists, http.StatusConflict,
			"Apply %s is %s, but its work on deployment %s is still %s on %s/%s. A table cannot be restored while an apply can still run, because the apply could drop it again. Wait for that work to finish or cancel the apply, then try again.",
			work.ApplyIdentifier, work.ApplyState, work.OperationDeployment, work.OperationState, drop.Database, drop.Environment)
	}
	return refuseRestore(apitypes.ErrCodeActiveApplyExists, http.StatusConflict,
		"Apply %s is %s on %s/%s. A table cannot be restored while an apply can still run, because the apply could drop it again. Wait for the apply to finish or cancel it, then try again.",
		work.ApplyIdentifier, work.ApplyState, drop.Database, drop.Environment)
}

// checkedTarget is one target's answer to the check: the copies its restore
// renames, or the outcome that leaves it out of the renames.
type checkedTarget struct {
	target routing.ExecutionTarget
	copies []*ternv1.PendingDropCopy
	// restored are the copies an earlier restore renamed back, when the
	// target holds no other.
	restored []*ternv1.PendingDropCopy
	outcome  string
}

// checkPendingDropRestore checks the drop on every target and returns each
// target's copies. Any refusal, and any target that cannot be checked, fails
// the whole restore before anything is renamed, so no command restores a table
// on some targets and leaves it on others it could have known about.
func (s *Service) checkPendingDropRestore(ctx context.Context, drop pendingDrop, targets []routing.ExecutionTarget) ([]checkedTarget, error) {
	checked := make([]checkedTarget, 0, len(targets))
	// servers maps each server identity to the copies a target on it already
	// covers, so a second target that reaches the same schemas restores them
	// once.
	servers := map[string][]*ternv1.PendingDropCopy{}
	// restoredOn maps each server identity to the copies an earlier restore
	// renamed back there, so two targets on one server report them once.
	restoredOn := map[string][]*ternv1.PendingDropCopy{}
	holding, alreadyRestored := 0, 0
	answers := s.checkTargetsConcurrently(ctx, drop, targets)
	for i, target := range targets {
		resp, err := answers[i].resp, answers[i].err
		if err != nil {
			if isRemoteDeploymentUnavailable(err) {
				s.logger.Error("could not check a target's copy of a pending drop; nothing was restored",
					"database", drop.Database, "environment", drop.Environment, "deployment", target.Deployment, "target", target.Target,
					"drop_id", drop.DropID, "error", err)
				return nil, refuseRestore(apitypes.ErrCodeEngineUnavailable, http.StatusServiceUnavailable,
					"SchemaBot could not reach %s, so it cannot check its copy of %s. Nothing was restored. Try again once it answers.",
					restoreTargetName(target), drop.DropID)
			}
			return nil, err
		}
		switch resp.GetRefusal() {
		case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED:
		case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND:
			s.logger.Info("target holds no copy of the pending drop",
				"database", drop.Database, "environment", drop.Environment, "deployment", target.Deployment, "target", target.Target, "drop_id", drop.DropID)
			checked = append(checked, checkedTarget{target: target, outcome: apitypes.PendingDropRestoreNoCopy})
			continue
		default:
			return nil, checkRefusalError(drop, target, resp.GetRefusal(), resp.GetRefusedCopy())
		}
		if len(resp.GetCopies()) == 0 {
			if err := s.checkCopiesBelongToDrop(ctx, drop, target, resp.GetAlreadyRestored()); err != nil {
				return nil, err
			}
			entry, counted := s.alreadyRestoredTarget(drop, target, resp, restoredOn)
			if counted {
				alreadyRestored++
			}
			checked = append(checked, entry)
			continue
		}
		if err := s.checkCopiesBelongToDrop(ctx, drop, target, resp.GetCopies()); err != nil {
			return nil, err
		}

		if covered, ok := servers[resp.GetServerIdentity()]; ok && resp.GetServerIdentity() != "" {
			coveredNames, names := comparableNames(covered, resp.GetCopies())
			switch {
			case slices.Equal(coveredNames, names):
				s.logger.Info("target reaches the same server and copies as an earlier target; restoring them once",
					"database", drop.Database, "environment", drop.Environment, "deployment", target.Deployment, "target", target.Target, "drop_id", drop.DropID)
				checked = append(checked, checkedTarget{target: target, outcome: apitypes.PendingDropRestoreSameServer})
				continue
			case slicesOverlap(coveredNames, names):
				s.logger.Error("two targets on one server cover overlapping copies of a pending drop; nothing was restored",
					"database", drop.Database, "environment", drop.Environment, "deployment", target.Deployment, "target", target.Target,
					"drop_id", drop.DropID, "covered", coveredNames, "copies", names)
				return nil, refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
					"%s shares a server with another target of %s/%s, and the two cover some of the same copies of %s, so SchemaBot cannot tell which target restores them. Nothing was restored.",
					restoreTargetName(target), drop.Database, drop.Environment, drop.DropID)
			}
		}
		servers[resp.GetServerIdentity()] = append(servers[resp.GetServerIdentity()], resp.GetCopies()...)
		holding++
		checked = append(checked, checkedTarget{target: target, copies: resp.GetCopies(), outcome: apitypes.PendingDropRestoreRestored})
	}
	if holding == 0 && alreadyRestored == 0 {
		return nil, refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"No target of %s/%s holds a copy of %s any more. They may have expired. Run 'schemabot pending-drops -d %s -e %s' to list them.",
			drop.Database, drop.Environment, drop.DropID, drop.Database, drop.Environment)
	}
	return checked, nil
}

// checkAnswer is one target's answer to the check, or the error that kept it
// from answering.
type checkAnswer struct {
	resp *ternv1.RestorePendingDropResponse
	err  error
}

// checkTargetsConcurrently sends the check to every target, as many at once
// as a list reads, and returns the answers in the targets' order. Each check
// opens a connection to its target's server, and a sharded database has to be
// checked and renamed inside the hold.
func (s *Service) checkTargetsConcurrently(ctx context.Context, drop pendingDrop, targets []routing.ExecutionTarget) []checkAnswer {
	answers := make([]checkAnswer, len(targets))
	var wg sync.WaitGroup
	slots := make(chan struct{}, pendingDropsListConcurrency)
	for i, target := range targets {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			resp, err := s.restoreOnTarget(ctx, drop, target, &ternv1.RestorePendingDropRequest{CheckOnly: true})
			answers[i] = checkAnswer{resp: resp, err: err}
		})
	}
	wg.Wait()
	return answers
}

// alreadyRestoredTarget is the outcome of a target whose check found no copy
// left to rename. It reports the copies an earlier restore renamed back there,
// once per server, and reports whether it counted them. A target with neither
// answered without refusing and named nothing, which is treated as holding no
// copy.
func (s *Service) alreadyRestoredTarget(drop pendingDrop, target routing.ExecutionTarget, resp *ternv1.RestorePendingDropResponse, restoredOn map[string][]*ternv1.PendingDropCopy) (checkedTarget, bool) {
	attrs := []any{"database", drop.Database, "environment", drop.Environment, "deployment", target.Deployment, "target", target.Target, "drop_id", drop.DropID}
	if len(resp.GetAlreadyRestored()) == 0 {
		s.logger.Warn("target answered the check with no copy and no refusal; treating it as holding no copy", attrs...)
		return checkedTarget{target: target, outcome: apitypes.PendingDropRestoreNoCopy}, false
	}
	if covered, ok := restoredOn[resp.GetServerIdentity()]; ok && resp.GetServerIdentity() != "" && sameCopies(covered, resp.GetAlreadyRestored()) {
		s.logger.Info("target reaches the same server and restored copies as an earlier target; reporting them once", attrs...)
		return checkedTarget{target: target, outcome: apitypes.PendingDropRestoreSameServer}, false
	}
	restoredOn[resp.GetServerIdentity()] = resp.GetAlreadyRestored()
	s.logger.Info("an earlier restore renamed the target's copies of the pending drop back", append(attrs, "copies", copyNames(resp.GetAlreadyRestored()))...)
	return checkedTarget{target: target, restored: resp.GetAlreadyRestored(), outcome: apitypes.PendingDropRestoreAlreadyRestored}, true
}

// checkCopiesBelongToDrop refuses a copy whose record names an apply other
// than the one that made the drop. A drop ID is derived from its apply, so a
// copy under the same ID from another apply is not one SchemaBot can vouch for.
func (s *Service) checkCopiesBelongToDrop(ctx context.Context, drop pendingDrop, target routing.ExecutionTarget, copies []*ternv1.PendingDropCopy) error {
	for _, copied := range copies {
		apply, err := s.applyOfQuarantineRecord(ctx, copied.GetApplyIdentifier())
		if err != nil {
			return fmt.Errorf("read apply %s that quarantined %s on %s: %w", copied.GetApplyIdentifier(), copied.GetTable(), restoreTargetName(target), err)
		}
		if apply == nil || apply.ApplyIdentifier != drop.Apply.ApplyIdentifier {
			s.logger.Error("a copy of a pending drop names another apply; nothing was restored",
				"database", drop.Database, "environment", drop.Environment, "deployment", target.Deployment, "target", target.Target,
				"drop_id", drop.DropID, "apply_id", drop.Apply.ApplyIdentifier, "quarantine_table", copied.GetTable(), "recorded_apply", copied.GetApplyIdentifier())
			return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
				"A copy of %s on %s was quarantined by apply %s, not %s, so SchemaBot cannot confirm it belongs to this drop. Nothing was restored.",
				drop.DropID, restoreTargetName(target), copied.GetApplyIdentifier(), drop.Apply.ApplyIdentifier)
		}
	}
	return nil
}

// renamePendingDropCopies renames the checked copies back on every target that
// holds them, as many targets at once as a list reads. Targets on one server
// were already folded into one, so no two renames reach the same schemas. A
// failure on one target leaves it holding its copy and does not stop the
// others, since every target was checked and renaming back is the safe
// direction. Running the restore again restores what is left.
func (s *Service) renamePendingDropCopies(ctx context.Context, drop pendingDrop, checked []checkedTarget) *apitypes.PendingDropRestoreResponse {
	resp := &apitypes.PendingDropRestoreResponse{
		Database:    drop.Database,
		Environment: drop.Environment,
		DropID:      drop.DropID,
		ApplyID:     drop.Apply.ApplyIdentifier,
		Complete:    true,
		Targets:     make([]apitypes.PendingDropRestoreTarget, 0, len(checked)),
	}
	outcomes := make([]apitypes.PendingDropRestoreTarget, len(checked))
	var wg sync.WaitGroup
	slots := make(chan struct{}, pendingDropsListConcurrency)
	for i, entry := range checked {
		outcomes[i] = apitypes.PendingDropRestoreTarget{Deployment: entry.target.Deployment, Target: entry.target.Target, Outcome: entry.outcome}
		switch entry.outcome {
		case apitypes.PendingDropRestoreRestored:
			wg.Go(func() {
				slots <- struct{}{}
				defer func() { <-slots }()
				outcomes[i] = s.renameOnTarget(ctx, drop, entry)
			})
		case apitypes.PendingDropRestoreAlreadyRestored:
			for _, copied := range entry.restored {
				outcomes[i].Restored = append(outcomes[i].Restored, pendingDropCopyFromProto(copied))
			}
		}
	}
	wg.Wait()
	resp.SourceTable = checkedSourceTable(checked)
	for _, outcome := range outcomes {
		if outcome.Outcome == apitypes.PendingDropRestoreNotRestored {
			resp.Complete = false
		}
		resp.Targets = append(resp.Targets, outcome)
	}
	s.logger.Info("restored pending drop",
		"database", drop.Database, "environment", drop.Environment, "drop_id", drop.DropID, "apply_id", drop.Apply.ApplyIdentifier,
		"targets", len(resp.Targets), "complete", resp.Complete)
	return resp
}

func (s *Service) renameOnTarget(ctx context.Context, drop pendingDrop, entry checkedTarget) apitypes.PendingDropRestoreTarget {
	out := apitypes.PendingDropRestoreTarget{Deployment: entry.target.Deployment, Target: entry.target.Target}
	tables := copyTables(entry.copies)
	attrs := []any{"database", drop.Database, "environment", drop.Environment, "deployment", entry.target.Deployment,
		"target", entry.target.Target, "drop_id", drop.DropID, "tables", tables}
	notRestored := func(held []string, reason string) apitypes.PendingDropRestoreTarget {
		out.Outcome = apitypes.PendingDropRestoreNotRestored
		out.NotRestored = held
		out.Reason = reason
		return out
	}

	resp, err := s.restoreOnTarget(ctx, drop, entry.target, renameRequest(entry.copies))
	if err != nil {
		if isRemoteDeploymentUnavailable(err) {
			s.logger.Error("could not reach a target to restore its copy of a pending drop; it still holds it", append(attrs, "error", err)...)
			return notRestored(tables, "the target could not be reached")
		}
		s.logger.Error("restoring a target's copy of a pending drop failed; it still holds it", append(attrs, "error", err)...)
		return notRestored(tables, "the server logs say why the restore failed")
	}
	switch refusal := resp.GetRefusal(); refusal {
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED:
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND:
		// The copy expired between the check and the rename, so the target
		// holds nothing a second run could restore.
		s.logger.Error("a target's copy of a pending drop left the quarantine after the check; it cannot be restored", append(attrs, "refusal", refusal.String())...)
		return notRestored(nil, renameRefusalReason(refusal))
	default:
		s.logger.Warn("target refused to restore its copy of a pending drop after the check; it still holds it", append(attrs, "refusal", refusal.String())...)
		return notRestored(tables, renameRefusalReason(refusal))
	}
	for _, copied := range resp.GetCopies() {
		out.Restored = append(out.Restored, pendingDropCopyFromProto(copied))
	}
	for _, copied := range resp.GetAlreadyRestored() {
		out.Restored = append(out.Restored, pendingDropCopyFromProto(copied))
	}
	out.LogRecordsKept = resp.GetLogRecordsKept()
	if resp.GetIncomplete() {
		s.logger.Error("a target restored part of its copies of a pending drop; it still holds the rest",
			append(attrs, "failed_table", resp.GetFailedTable(), "restored", len(resp.GetCopies()))...)
		return notRestored(stillHeld(entry.copies, resp.GetCopies()), "the server logs say why a rename failed")
	}
	out.Outcome = apitypes.PendingDropRestoreRestored
	return out
}

// restoreOnTarget sends req, with the drop and the target filled in, to the
// deployment that executes against target.
func (s *Service) restoreOnTarget(ctx context.Context, drop pendingDrop, target routing.ExecutionTarget, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	client, err := s.ternClientContext(ctx, target.Deployment, drop.Environment)
	if err != nil {
		return nil, fmt.Errorf("database %q (%s) deployment %q: %w", drop.Database, drop.Environment, target.Deployment, err)
	}
	req.Database = drop.Database
	req.Type = target.DatabaseType
	req.Environment = drop.Environment
	req.Target = target.Target
	req.DropId = drop.DropID
	resp, err := tern.RestorePendingDropWith(ctx, client, req)
	if err != nil {
		if client.IsRemote() && grpcstatus.Code(err) == grpccodes.Unavailable {
			return nil, &RemoteDeploymentUnavailableError{Deployment: target.Deployment, Target: target.Target, Err: err}
		}
		return nil, fmt.Errorf("restore pending drop %s for %s/%s deployment %q target %q (check only: %t): %w",
			drop.DropID, drop.Database, drop.Environment, target.Deployment, target.Target, req.GetCheckOnly(), err)
	}
	return resp, nil
}

// checkRefusalError says why a target refused the check and what to do.
func checkRefusalError(drop pendingDrop, target routing.ExecutionTarget, refusal ternv1.RestorePendingDropRefusal, copied *ternv1.PendingDropCopy) error {
	on := restoreTargetName(target)
	schema, table := copied.GetSourceNamespace(), copied.GetSourceTable()
	switch refusal {
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_SCHEMA_MISSING:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"Schema %s, which %s came from, no longer exists on %s. Nothing was restored. Create the schema again, then retry.", schema, drop.DropID, on)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"Table %s.%s already exists on %s, so %s was not restored. Check whether %s.%s holds rows you need. Then remove %s.sql from the schema repository, apply that change, and retry.",
			schema, table, on, drop.DropID, schema, table, table)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_DUPLICATE_COPIES:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"Schema %s on %s holds two copies of %s, so SchemaBot cannot tell which to restore. Nothing was restored.", schema, on, drop.DropID)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_CHANGED:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"The copies of %s on %s changed during the check. Nothing was restored. Run the same command again.", drop.DropID, on)
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CLEANUP_RUNNING:
		return refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"Another pending drops operation holds the lock on %s. Nothing was restored. Try again in a minute.", on)
	default:
		return fmt.Errorf("check pending drop %s for %s/%s on %s: target refused with unknown reason %s", drop.DropID, drop.Database, drop.Environment, on, refusal)
	}
}

// renameRefusalReason says, in a few words, why a target that passed the check
// refused the rename. Something changed on the target in between.
func renameRefusalReason(refusal ternv1.RestorePendingDropRefusal) string {
	switch refusal {
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND:
		return "its copy left the quarantine after the check"
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_CHANGED:
		return "its copies changed after the check"
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_DUPLICATE_COPIES:
		return "a schema gained a second copy after the check"
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_SCHEMA_MISSING:
		return "the source schema was dropped after the check"
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS:
		return "a table took the source name after the check"
	case ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CLEANUP_RUNNING:
		return "another pending drops operation held the lock"
	default:
		return "the server logs say why the target refused the restore"
	}
}

// restoreTargetName names a target for messages: its target name, or its
// deployment for a target configured without one.
func restoreTargetName(target routing.ExecutionTarget) string {
	if target.Target != "" {
		return target.Target
	}
	return target.Deployment
}

// copyTables returns the copies' table names, sorted, as a restore reports
// them.
func copyTables(copies []*ternv1.PendingDropCopy) []string {
	tables := make([]string, 0, len(copies))
	for _, copied := range copies {
		tables = append(tables, copied.GetTable())
	}
	slices.Sort(tables)
	return tables
}

// copyName names a copy by its quarantine namespace and table together,
// which tells apart copies that keep one table name in different quarantine
// namespaces. A copy from a data plane that predates the namespace has its
// table alone.
func copyName(copied *ternv1.PendingDropCopy) string {
	if copied.GetQuarantineNamespace() == "" {
		return copied.GetTable()
	}
	return copied.GetQuarantineNamespace() + "." + copied.GetTable()
}

// copyNames returns the copies' names, sorted.
func copyNames(copies []*ternv1.PendingDropCopy) []string {
	names := make([]string, 0, len(copies))
	for _, copied := range copies {
		names = append(names, copyName(copied))
	}
	slices.Sort(names)
	return names
}

// byTableAlone reports whether a restore compares two sets of copies by table
// alone. A data plane that predates the quarantine namespace names a copy by
// its table alone, so while data planes on both versions run, one copy can
// come back under either name. When either set has a copy without a
// namespace, both sets are named by table alone. That loses nothing: an
// engine whose copies share a table name across namespaces always reports
// the namespace.
func byTableAlone(a, b []*ternv1.PendingDropCopy) bool {
	return predatesNamespace(a) || predatesNamespace(b)
}

// comparableName names a copy for comparison, by table alone or by namespace
// and table, as byTableAlone decided for the sets it belongs to.
func comparableName(copied *ternv1.PendingDropCopy, tableAlone bool) string {
	if tableAlone {
		return copied.GetTable()
	}
	return copyName(copied)
}

// comparableNames names two sets of copies, sorted, so a restore can compare
// them.
func comparableNames(a, b []*ternv1.PendingDropCopy) ([]string, []string) {
	tableAlone := byTableAlone(a, b)
	name := func(copies []*ternv1.PendingDropCopy) []string {
		names := make([]string, 0, len(copies))
		for _, copied := range copies {
			names = append(names, comparableName(copied, tableAlone))
		}
		slices.Sort(names)
		return names
	}
	return name(a), name(b)
}

// predatesNamespace reports whether any of the copies came from a data plane
// that does not report the quarantine namespace.
func predatesNamespace(copies []*ternv1.PendingDropCopy) bool {
	return slices.ContainsFunc(copies, func(copied *ternv1.PendingDropCopy) bool { return copied.GetQuarantineNamespace() == "" })
}

// sameCopies reports whether two sets name the same copies.
func sameCopies(a, b []*ternv1.PendingDropCopy) bool {
	namesA, namesB := comparableNames(a, b)
	return slices.Equal(namesA, namesB)
}

// renameRequest names the checked copies a restore renames: each one's table,
// and its quarantine namespace at the same index, so a data plane can tell
// apart copies that share a table name. Copies from a data plane that
// predates the namespace are named by their tables alone.
func renameRequest(copies []*ternv1.PendingDropCopy) *ternv1.RestorePendingDropRequest {
	sorted := slices.Clone(copies)
	slices.SortFunc(sorted, func(a, b *ternv1.PendingDropCopy) int { return strings.Compare(copyName(a), copyName(b)) })
	req := &ternv1.RestorePendingDropRequest{}
	hasNamespace := slices.ContainsFunc(sorted, func(copied *ternv1.PendingDropCopy) bool { return copied.GetQuarantineNamespace() != "" })
	for _, copied := range sorted {
		req.Tables = append(req.Tables, copied.GetTable())
		if hasNamespace {
			req.QuarantineNamespaces = append(req.QuarantineNamespaces, copied.GetQuarantineNamespace())
		}
	}
	return req
}

// checkedSourceTable returns the table the checked copies were dropped from.
// A drop is of one table, so every copy names the same one.
func checkedSourceTable(checked []checkedTarget) string {
	for _, entry := range checked {
		for _, copied := range slices.Concat(entry.copies, entry.restored) {
			if copied.GetSourceTable() != "" {
				return copied.GetSourceTable()
			}
		}
	}
	return ""
}

// stillHeld returns the tables of the copies a target was asked to rename
// that are not among the copies it renamed.
func stillHeld(asked, renamed []*ternv1.PendingDropCopy) []string {
	_, done := comparableNames(asked, renamed)
	tableAlone := byTableAlone(asked, renamed)
	var held []string
	for _, copied := range asked {
		if !slices.Contains(done, comparableName(copied, tableAlone)) {
			held = append(held, copied.GetTable())
		}
	}
	slices.Sort(held)
	return held
}

func slicesOverlap(a, b []string) bool {
	return slices.ContainsFunc(a, func(table string) bool { return slices.Contains(b, table) })
}

func pendingDropCopyFromProto(copied *ternv1.PendingDropCopy) apitypes.PendingDropCopy {
	return apitypes.PendingDropCopy{
		QuarantineNamespace: copied.GetQuarantineNamespace(),
		Table:               copied.GetTable(),
		DropID:              copied.GetDropId(),
		QuarantinedAt:       copied.GetQuarantinedAt(),
		SourceNamespace:     copied.GetSourceNamespace(),
		SourceTable:         copied.GetSourceTable(),
		ApplyID:             copied.GetApplyIdentifier(),
		Rows:                copied.GetRows(),
		Bytes:               copied.GetBytes(),
	}
}

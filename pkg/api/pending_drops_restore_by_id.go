package api

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
)

// pendingDropDatabase finds the database whose apply quarantined the copy with
// dropID in environment, so an operator can restore by ID alone.
//
// The pending drops database belongs to a server, not to a SchemaBot
// database, so the copy is looked for in the quarantine of every MySQL
// database the environment executes against. Routes with the same deployment
// and target reach the same server, so that server is listed once. Routes
// that differ are listed apart and count apart, even when they return the
// same record: SchemaBot cannot prove they reach one server, so a match on
// each is two copies and the ID is refused as ambiguous. The database comes
// from the apply the copy's record names, never from where the copy was
// listed, so the caller authorizes the restore against the database that owns
// the table. Any quarantine that cannot be read fails the lookup: a partial
// search could miss the copy, or miss a second copy with the same ID.
func (s *Service) pendingDropDatabase(ctx context.Context, environment, dropID string) (string, error) {
	type match struct{ table, applyID string }
	var matches []match
	searched := map[string]bool{}
	databases := s.config.DatabaseConfigs()
	for _, database := range slices.Sorted(maps.Keys(databases)) {
		dbConfig := databases[database]
		if dbConfig.Type != storage.DatabaseTypeMySQL {
			continue
		}
		if _, ok := dbConfig.Environments[environment]; !ok {
			continue
		}
		targets, err := s.config.ResolveDatabaseTargets(database, environment)
		if err != nil {
			return "", fmt.Errorf("resolve targets for %s/%s to find pending drop %s: %w", database, environment, dropID, err)
		}
		for _, target := range targets {
			server := target.Deployment + "/" + target.Target
			if searched[server] {
				s.logger.Debug("quarantine already searched through another database on the same route",
					"database", database, "environment", environment, "deployment", target.Deployment, "target", target.Target, "drop_id", dropID)
				continue
			}
			listed, err := s.listTargetPendingDrops(ctx, database, environment, target)
			if err != nil {
				s.logger.Error("restore by drop ID failed because a quarantine could not be read; nothing was restored",
					"database", database, "environment", environment, "deployment", target.Deployment, "target", target.Target,
					"drop_id", dropID, "error", err)
				return "", refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusServiceUnavailable,
					"SchemaBot could not read the quarantine of %s/%s, so it cannot tell where %s is. Restore it by table name with -d instead.",
					database, environment, dropID)
			}
			searched[server] = true
			for _, copied := range listed.Copies {
				if copied.DropID == dropID {
					matches = append(matches, match{table: strings.ToLower(copied.Table), applyID: copied.ApplyID})
				}
			}
		}
	}
	s.logger.Info("looked up pending drop by ID",
		"environment", environment, "drop_id", dropID, "servers_searched", len(searched), "matches", len(matches))

	switch len(matches) {
	case 0:
		return "", refuseRestore(apitypes.ErrCodeNotFound, http.StatusNotFound,
			"No quarantined table has ID %s in %s. Run 'schemabot pending-drops -d <database> -e %s' to list them.", dropID, environment, environment)
	case 1:
	default:
		return "", refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%d quarantined tables in %s have ID %s, so SchemaBot cannot tell which to restore. Restore one by table name with -d.", len(matches), environment, dropID)
	}

	apply, err := s.storage.Applies().GetByApplyIdentifier(ctx, matches[0].applyID)
	if err != nil {
		return "", fmt.Errorf("read apply %s that quarantined pending drop %s: %w", matches[0].applyID, dropID, err)
	}
	if apply == nil {
		return "", refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s was quarantined by apply %s, which SchemaBot has no record of, so it cannot confirm which database the table belongs to.", dropID, matches[0].applyID)
	}
	if storage.CanonicalKey(apply.Environment) != environment {
		return "", refuseRestore(apitypes.ErrCodePendingDropRefused, http.StatusConflict,
			"%s was quarantined by apply %s in %s, not %s. Restore it with -e %s.", dropID, apply.ApplyIdentifier, apply.Environment, environment, apply.Environment)
	}
	return storage.CanonicalKey(apply.Database), nil
}

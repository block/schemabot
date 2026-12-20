package api

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/storage"
)

// maxNamesInScopeRefusal is how many deployments or databases a refused
// freeze scope lists before it counts the rest.
const maxNamesInScopeRefusal = 5

// freezeScopeMember is one deployment a database runs on in an environment:
// the unit a change gate asks a freeze about.
type freezeScopeMember struct {
	deployment string
	database   string
}

// checkFreezeScopeHoldsSomething refuses a freeze scope with an entry that
// holds nothing. A deployment must be one the environment has, and each named
// deployment and database must meet the other half of the scope on at least
// one deployment the database runs on. "Holds" is freeze.Covers, the check the
// change gate makes, so a freeze is accepted only when some change could meet
// it (AZ-10).
func checkFreezeScopeHoldsSomething(config *ServerConfig, freeze *storage.EnvironmentFreeze, logger *slog.Logger) error {
	if len(freeze.Deployments) == 0 {
		// Every named database has the environment, which the caller checked,
		// and a freeze with no deployments covers every deployment it runs on.
		return nil
	}
	members, err := freezeScopeMembers(config, freeze, logger)
	if err != nil {
		return err
	}
	for _, deployment := range freeze.Deployments {
		if !slices.ContainsFunc(members, func(m freezeScopeMember) bool { return m.deployment == deployment }) {
			return fmt.Errorf("deployment %q is not configured in environment %q. Its deployments are %s",
				deployment, freeze.Environment, listedNames(distinct(members, func(m freezeScopeMember) string { return m.deployment })))
		}
		held := func(m freezeScopeMember) bool {
			return m.deployment == deployment && freeze.Covers(m.deployment, m.database)
		}
		if !slices.ContainsFunc(members, held) {
			onDeployment := slices.DeleteFunc(slices.Clone(members), func(m freezeScopeMember) bool { return m.deployment != deployment })
			return fmt.Errorf("deployment %q runs none of the databases this freeze names, so the freeze would hold nothing there. In environment %q it runs %s",
				deployment, freeze.Environment, listedNames(distinct(onDeployment, func(m freezeScopeMember) string { return m.database })))
		}
	}
	for _, database := range freeze.Databases {
		held := func(m freezeScopeMember) bool {
			return m.database == database && freeze.Covers(m.deployment, m.database)
		}
		if !slices.ContainsFunc(members, held) {
			ofDatabase := slices.DeleteFunc(slices.Clone(members), func(m freezeScopeMember) bool { return m.database != database })
			return fmt.Errorf("database %q runs on none of the deployments this freeze names, so the freeze would hold nothing there. In environment %q it runs on %s",
				database, freeze.Environment, listedNames(distinct(ofDatabase, func(m freezeScopeMember) string { return m.deployment })))
		}
	}
	return nil
}

// freezeScopeMembers lists every deployment each database runs on in the
// freeze's environment, by the routing a change in that environment uses, in
// canonical form. A database the freeze names whose routing cannot be read is
// an error: its part of the scope cannot be checked. Any other such database
// is logged and left out, so a routing fault elsewhere never blocks a freeze
// set during an incident.
func freezeScopeMembers(config *ServerConfig, freeze *storage.EnvironmentFreeze, logger *slog.Logger) ([]freezeScopeMember, error) {
	environment := freeze.Environment
	var members []freezeScopeMember
	databases := config.DatabaseConfigs()
	names := make([]string, 0, len(databases))
	for name, dbConfig := range databases {
		if _, ok := dbConfig.Environments[environment]; ok {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		targets, err := config.ResolveDatabaseTargets(name, environment)
		if err != nil {
			if slices.Contains(freeze.Databases, storage.CanonicalKey(name)) {
				return nil, fmt.Errorf("read the deployments of database %q in environment %q: %w", name, environment, err)
			}
			logger.Warn("freeze scope check leaves out a database whose deployments cannot be read; the freeze does not name it",
				"freeze_id", freeze.Identifier, "environment", environment, "database", name,
				"deployments", freeze.Deployments, "error", err)
			continue
		}
		for _, target := range targets {
			member := freezeScopeMember{deployment: storage.CanonicalKey(target.Deployment), database: storage.CanonicalKey(name)}
			if !slices.Contains(members, member) {
				members = append(members, member)
			}
		}
	}
	return members, nil
}

// distinct returns the sorted distinct values key gives for members.
func distinct(members []freezeScopeMember, key func(freezeScopeMember) string) []string {
	var values []string
	for _, member := range members {
		values = append(values, key(member))
	}
	slices.Sort(values)
	return slices.Compact(values)
}

// listedNames joins names for a refusal, counting those past the first few.
func listedNames(names []string) string {
	if len(names) <= maxNamesInScopeRefusal {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(names[:maxNamesInScopeRefusal], ", "), len(names)-maxNamesInScopeRefusal)
}

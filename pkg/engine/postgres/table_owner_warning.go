package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
)

// linterTableOwner names the warning for a new table whose owner differs
// from every other table in its schema.
const linterTableOwner = "table_owner"

// tableOwnerWarnings warns when a new table will be owned by a role that owns
// none of the schema's other tables. Grants an application relies on usually
// follow the owner of its tables, through default privileges or a shared
// owner role, so a table owned by the role SchemaBot connects as is one the
// application cannot use until someone grants it access. A configured
// table_owner is a deliberate choice and raises no warning, and neither does
// the first table in a schema, which has no neighbors to compare against.
//
// The create check already ran for the plan, so a missing grant is reported
// there; here it only means there is no owner to compare.
func tableOwnerWarnings(ctx context.Context, pool *pgxpool.Pool, database string, report pgplan.Report, changes []engine.TableChange, tableOwner string) ([]engine.LintViolation, error) {
	if tableOwner != "" || !isGreenfieldTable(report) || !hasExecutableChanges(changes) {
		return nil, nil
	}
	role, err := preflight.CheckCreatePrivileges(ctx, pool, report.Schema)
	if _, ok := errors.AsType[*preflight.PrivilegeError](err); ok {
		slog.Debug("PostgreSQL table owner warning skipped: the create check refused the role, and the plan names the grant",
			"database", database, "namespace", report.Schema, "table", report.Table)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read owners of the tables in schema %q: %w", report.Schema, err)
	}
	owners := role.SchemaTableOwners()
	if len(owners) == 0 || slices.Contains(owners, role.Owner()) {
		return nil, nil
	}
	suggestion := "the role the app's grants follow"
	if len(owners) == 1 {
		suggestion = findingName(owners[0])
	}
	return []engine.LintViolation{{
		Table:    report.Table,
		Linter:   linterTableOwner,
		Severity: "warning",
		Message: fmt.Sprintf("Table %s will be owned by %s, the role SchemaBot connects as, but the other tables in schema %s are owned by %s. Set table_owner to %s so the app can use the new table",
			findingName(report.Table), findingName(role.Owner()), findingName(report.Schema), quotedOwners(owners), suggestion),
	}}, nil
}

// quotedOwners lists role names the way the warning names every other
// identifier.
func quotedOwners(owners []string) string {
	quoted := make([]string, len(owners))
	for i, owner := range owners {
		quoted[i] = findingName(owner)
	}
	return findingList(quoted)
}

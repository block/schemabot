package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// populatedPostgresSchemas lists the schemas that hold at least one table a
// schema file could declare: an ordinary or partitioned table that is neither
// a partition nor owned by an extension, the set schemadiff.ListManagedTables
// returns per schema. Like that listing, every catalog relation and operator
// is pg_catalog qualified, so a search_path that lists a user schema first
// cannot change the answer.
const populatedPostgresSchemas = `
SELECT n.nspname
FROM pg_catalog.pg_namespace AS n
WHERE EXISTS (
  SELECT 1
  FROM pg_catalog.pg_class AS c
  WHERE c.relnamespace OPERATOR(pg_catalog.=) n.oid
    AND (c.relkind OPERATOR(pg_catalog.=) 'r' OR c.relkind OPERATOR(pg_catalog.=) 'p')
    AND NOT c.relispartition
    AND NOT EXISTS (
      SELECT 1 FROM pg_catalog.pg_depend AS d
      WHERE d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
        AND d.objid OPERATOR(pg_catalog.=) c.oid
        AND d.deptype OPERATOR(pg_catalog.=) 'e'
    )
)
ORDER BY n.nspname`

// namespaceCatalog is the target's catalog as the unmanaged namespace
// disclosure reads it.
type namespaceCatalog interface {
	// PopulatedNamespaces lists every schema holding at least one declarable
	// table, in one read.
	PopulatedNamespaces(ctx context.Context) ([]string, error)

	// DeclarableTables lists a schema's tables, which a schema file could
	// declare.
	DeclarableTables(ctx context.Context, namespace string) ([]string, error)
}

// poolNamespaceCatalog reads the namespaceCatalog from a live target.
type poolNamespaceCatalog struct {
	pool *pgxpool.Pool
}

func (c poolNamespaceCatalog) PopulatedNamespaces(ctx context.Context) ([]string, error) {
	rows, err := c.pool.Query(ctx, populatedPostgresSchemas)
	if err != nil {
		return nil, fmt.Errorf("query the PostgreSQL schemas that hold tables: %w", err)
	}
	defer rows.Close()
	var namespaces []string
	for rows.Next() {
		var namespace string
		if err := rows.Scan(&namespace); err != nil {
			return nil, fmt.Errorf("scan a PostgreSQL schema name: %w", err)
		}
		namespaces = append(namespaces, namespace)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the PostgreSQL schemas that hold tables: %w", err)
	}
	return namespaces, nil
}

func (c poolNamespaceCatalog) DeclarableTables(ctx context.Context, namespace string) ([]string, error) {
	return schemadiff.ListManagedTables(ctx, c.pool, namespace)
}

// unmanagedNamespaceExemptions discloses the live tables of every namespace
// SchemaBot managed before that the plan's schema files leave out. A namespace
// with no schema directory is never diffed, so without a disclosure a deleted
// directory plans as "no schema changes" while its tables stay live and
// unmanaged. Nothing is planned for it: a directory that vanished is as likely
// renamed or moved as retired, so dropping its tables is a decision the
// schema files have to state.
//
// Only a plan a person reviews asks (req.NamespacesManaged is nil on an
// internal re-plan). The catalog costs one read, and the populated schemas no
// schema file declares are looked up in the history together, in one call;
// only those the history says SchemaBot managed have their tables listed. The
// history lookup is not bounded by the catalog: it reads the plan of each
// completed apply in the environment, newest first, until it has seen every
// schema asked about. A populated schema no apply ever addressed, such as a
// tenant's or an extension's, is never seen, so while one exists every review
// plan reads the operations and plans of every completed apply once.
//
// A schema the history never addressed is the target's own, not SchemaBot's,
// and is not disclosed. So is a schema with no table a plan could have dropped:
// tables the ignore_tables config withholds and archive tables are left alone
// whichever way a namespace is declared.
//
// It also returns, in name order, the managed namespaces ignore_namespaces
// withholds that would otherwise have been disclosed, so the plan can say
// which ignore_namespaces entries kept something out.
func unmanagedNamespaceExemptions(ctx context.Context, catalog namespaceCatalog, req *engine.PlanRequest, ignored engine.IgnoredTables) ([]*engine.ExemptTables, []string, error) {
	if req.NamespacesManaged == nil {
		return nil, nil, nil
	}
	populated, err := catalog.PopulatedNamespaces(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list the schemas of PostgreSQL database %q that hold tables: %w", req.Database, err)
	}
	var undeclared []string
	for _, namespace := range populated {
		if _, declared := req.SchemaFiles[namespace]; declared {
			continue
		}
		if schema.IsReservedPullNamespaceForDialect(schema.DialectPostgres, namespace) {
			continue
		}
		undeclared = append(undeclared, namespace)
	}
	if len(undeclared) == 0 {
		return nil, nil, nil
	}
	answer, err := req.NamespacesManaged(ctx, undeclared)
	if err != nil {
		return nil, nil, fmt.Errorf("check which of %d undeclared schemas SchemaBot managed: %w", len(undeclared), err)
	}
	var exemptions []*engine.ExemptTables
	var ignoredManaged []string
	for _, namespace := range undeclared {
		disclosed := slices.Contains(answer.Managed, namespace)
		if !disclosed && !slices.Contains(answer.Ignored, namespace) {
			continue
		}
		live, err := disclosableTables(ctx, catalog, namespace, ignored)
		if err != nil {
			return nil, nil, err
		}
		if len(live) == 0 {
			slog.Debug("managed namespace holds no table a plan could drop; nothing to disclose",
				"database", req.Database, "namespace", namespace)
			continue
		}
		if !disclosed {
			slog.Debug("managed namespace is withheld by ignore_namespaces; its live tables are not disclosed",
				"database", req.Database, "namespace", namespace, "tables", len(live))
			ignoredManaged = append(ignoredManaged, namespace)
			continue
		}
		slog.Info("namespace SchemaBot managed has no schema files in this plan; its live tables are left in place rather than dropped",
			"database", req.Database, "namespace", namespace, "tables", len(live))
		exemptions = append(exemptions, &engine.ExemptTables{
			Namespace: namespace,
			Tables:    live,
			Reason:    engine.ExemptReasonUnmanagedNamespace,
		})
	}
	slices.Sort(ignoredManaged)
	return exemptions, ignoredManaged, nil
}

// disclosableTables lists the live tables of namespace that the unmanaged
// namespace disclosure names: every declarable table except those the
// ignore_tables config withholds and archive tables.
func disclosableTables(ctx context.Context, catalog namespaceCatalog, namespace string, ignored engine.IgnoredTables) ([]string, error) {
	live, err := catalog.DeclarableTables(ctx, namespace)
	if err != nil {
		return nil, fmt.Errorf("list the live tables of namespace %q that no schema file declares: %w", namespace, err)
	}
	return slices.DeleteFunc(live, func(table string) bool {
		return ignored.Withholds(table) || utils.IsArchiveTable(table)
	}), nil
}

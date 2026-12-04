package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
)

// linterPartitionedTableWithoutPartitions names the warning for a
// partitioned table with no partitions, which a schema file cannot give it.
const linterPartitionedTableWithoutPartitions = "partitioned_table_without_partitions"

// partitionedTableWarnings warns when a table the file declares as
// partitioned has no partitions. A partitioned table holds no rows itself, and
// a schema file declares only the parent, so every insert into the table fails
// until someone creates a partition outside SchemaBot. A plan that creates the
// table always warns. A plan that changes a partitioned table that already
// exists warns while the live table still has no partitions. A plan that
// leaves the table alone does not warn: its warning is about the change a
// reviewer is reading, and the plan that created the table already said so.
// Neither change is unsafe, so this is a warning, not a block. A file that also declares row security never reaches
// here with a partitioned table: row security on one is refused.
func partitionedTableWarnings(ctx context.Context, pool *pgxpool.Pool, database, namespace string, definition statement.DesiredSchema, changes []engine.TableChange) ([]engine.LintViolation, error) {
	if !definition.Partitioned() {
		return nil, nil
	}
	table := definition.Table()
	creates := slices.ContainsFunc(changes, func(change engine.TableChange) bool {
		return change.Operation == ddl.StatementCreateTable
	})
	if creates {
		return []engine.LintViolation{partitionedTableWarning(table,
			"before the application writes to it")}, nil
	}
	if len(changes) == 0 {
		slog.Debug("PostgreSQL partitioned table warning skipped: the plan leaves the table alone",
			"database", database, "namespace", namespace, "table", table)
		return nil, nil
	}
	empty, err := livePartitionedTableIsEmpty(ctx, pool, namespace, table)
	if err != nil {
		return nil, fmt.Errorf("count the partitions of table %q in namespace %q: %w", table, namespace, err)
	}
	if !empty {
		slog.Debug("PostgreSQL partitioned table warning skipped: the live table has partitions",
			"database", database, "namespace", namespace, "table", table)
		return nil, nil
	}
	slog.Info("PostgreSQL plan warns that an existing partitioned table has no partitions",
		"database", database, "namespace", namespace, "table", table)
	return []engine.LintViolation{partitionedTableWarning(table,
		"to accept writes")}, nil
}

// partitionedTableWarning is the warning for a partitioned table with no
// partitions. when says by what point the partitions have to exist.
func partitionedTableWarning(table, when string) engine.LintViolation {
	return engine.LintViolation{
		Table:    table,
		Linter:   linterPartitionedTableWithoutPartitions,
		Severity: "warning",
		Message: fmt.Sprintf("Table %s has no partitions, so every insert into it fails until one exists. Create its partitions outside SchemaBot, with CREATE TABLE ... PARTITION OF, %s",
			findingName(table), when),
	}
}

// livePartitionedTableIsEmpty reports whether table in namespace is a live
// partitioned table with no partitions. A table that does not exist, or is
// not partitioned, is not one: the plan itself handles those.
func livePartitionedTableIsEmpty(ctx context.Context, pool *pgxpool.Pool, namespace, table string) (bool, error) {
	var empty bool
	err := pool.QueryRow(ctx, `
SELECT NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind = 'p'`, namespace, table).Scan(&empty)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return empty, nil
}

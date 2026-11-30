package postgres

import (
	"fmt"
	"log/slog"
	"slices"

	"github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
)

// linterPartitionedTableWithoutPartitions names the warning for a new
// partitioned table, which a schema file cannot give partitions.
const linterPartitionedTableWithoutPartitions = "partitioned_table_without_partitions"

// partitionedTableWarnings warns when the plan creates a partitioned table. A
// partitioned table holds no rows itself, and a schema file declares only the
// parent, so once the create applies every insert into the table fails until
// someone creates a partition outside SchemaBot. The create itself is safe, so
// this is a warning, not a block. A partitioned table that already exists has
// whatever partitions it was given, and is not warned about. A file that also
// declares row security never reaches here with a partitioned table: row
// security on one is refused.
func partitionedTableWarnings(database, namespace string, definition statement.DesiredSchema, changes []engine.TableChange) []engine.LintViolation {
	if !definition.Partitioned() {
		return nil
	}
	creates := slices.ContainsFunc(changes, func(change engine.TableChange) bool {
		return change.Operation == ddl.StatementCreateTable
	})
	if !creates {
		slog.Debug("PostgreSQL partitioned table warning skipped: the plan does not create the table",
			"database", database, "namespace", namespace, "table", definition.Table())
		return nil
	}
	return []engine.LintViolation{{
		Table:    definition.Table(),
		Linter:   linterPartitionedTableWithoutPartitions,
		Severity: "warning",
		Message: fmt.Sprintf("Table %s has no partitions, so every insert into it fails until one exists. Create its partitions outside SchemaBot, with CREATE TABLE ... PARTITION OF, before the application writes to it",
			findingName(definition.Table())),
	}}
}

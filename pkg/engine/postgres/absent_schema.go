package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/pg-sprite/pkg/preflight"
	pgstatement "github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
)

// schemaAbsent reports whether the target has no schema named namespace.
func schemaAbsent(ctx context.Context, pool *pgxpool.Pool, namespace string) (bool, error) {
	var exists bool
	if err := pool.QueryRow(ctx, postgresSchemaExists, namespace).Scan(&exists); err != nil {
		return false, fmt.Errorf("check whether schema %q exists: %w", namespace, err)
	}
	return !exists, nil
}

// absentSchemaChanges blocks every table and enum type the namespace's files
// declare, for a namespace whose schema the target does not have. Each names
// the schema to create in the words a create in a missing schema gets on
// its own, so a file reads the same whether or not it also reaches another
// new object in the schema, and shows the file's statements as the create
// the reviewer would get once the schema exists.
func absentSchemaChanges(parsed map[string]pgstatement.DesiredFile, sources map[string]string, files []string) []engine.TableChange {
	changes := make([]engine.TableChange, 0, len(files))
	for _, filename := range files {
		file := parsed[filename]
		var r *refusal
		name, operation := file.Table(), ddl.StatementCreateTable
		if enumType, ok := file.EnumType(); ok {
			name, operation = enumType.Name(), ddl.StatementCreateType
			r = enumTypeCreateRefusal(preflight.ErrSchemaNotFound, name)
			r.compose(preflight.ErrSchemaNotFound)
		} else {
			r = classifyRefusal(preflight.ErrSchemaNotFound, name)
		}
		changes = append(changes, engine.TableChange{
			Table:         name,
			Operation:     operation,
			DDL:           strings.TrimSpace(sources[filename]),
			ExecutionMode: engine.ExecutionModeBlocked,
			ModeReason:    engine.JoinBlockedCauses([]string{r.detail}),
		})
	}
	return changes
}

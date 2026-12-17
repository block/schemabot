// pending_drops_quarantine.go is how the PostgreSQL engine reaches a database
// for its quarantine: pendingdrops.ServerQuarantine decides everything else.
package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/schema"
)

var _ engine.PendingDropQuarantine = (*Engine)(nil)

// postgresServer reaches the PostgreSQL database behind a target's DSN.
type postgresServer struct{}

var _ pendingdrops.Server = postgresServer{}

// Open connects to the database behind credentials the way an apply's
// quarantine does: through the target's pool, so the session carries the
// same connection settings. Only a refused first session is classified as
// the target refusing it.
func (postgresServer) Open(ctx context.Context, credentials *engine.Credentials, target, operation string) (*sql.DB, func(), error) {
	pool, closePool, err := openTargetPool(ctx, credentials)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to %s to %s: %w", target, operation, err)
	}
	db := openLockDB(pool)
	return db, func() {
		utils.CloseAndLog(db)
		closePool()
	}, nil
}

// ServedSchemas returns every schema of the database a schema pull would
// read, in name order. Quarantine schemas are reserved, so a restore never
// writes into one.
func (postgresServer) ServedSchemas(ctx context.Context, db *sql.DB, _ *engine.Credentials) ([]string, error) {
	rows, err := db.QueryContext(ctx, listPostgresSchemas)
	if err != nil {
		return nil, fmt.Errorf("list schemas: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var schemas []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan schema name: %w", err)
		}
		if schema.IsReservedPullNamespaceForDialect(schema.DialectPostgres, name) {
			continue
		}
		schemas = append(schemas, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read schema names: %w", err)
	}
	return schemas, nil
}

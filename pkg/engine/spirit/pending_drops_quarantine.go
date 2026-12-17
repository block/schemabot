// pending_drops_quarantine.go is how the Spirit engine reaches a MySQL server
// for its quarantine: pendingdrops.ServerQuarantine decides everything else.
package spirit

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/targetauth"
)

var _ engine.PendingDropQuarantine = (*Engine)(nil)

// mysqlServer reaches the MySQL server behind a target's DSN.
type mysqlServer struct{}

var _ pendingdrops.Server = mysqlServer{}

// Open opens and pings the server behind credentials. It connects without a
// default schema, so a source schema dropped since the move does not fail
// the connect. Only a failed ping is classified as the target refusing the
// session.
func (mysqlServer) Open(ctx context.Context, credentials *engine.Credentials, target, operation string) (*sql.DB, func(), error) {
	cfg, err := mysql.ParseDSN(credentials.DSN)
	if err != nil {
		return nil, nil, fmt.Errorf("parse the DSN of %s to %s: %w", target, operation, err)
	}
	cfg.DBName = ""
	db, err := mysqlconn.Open(cfg.FormatDSN())
	if err != nil {
		return nil, nil, fmt.Errorf("open %s to %s: %w", target, operation, err)
	}
	if err := db.PingContext(ctx); err != nil {
		utils.CloseAndLog(db)
		return nil, nil, fmt.Errorf("connect to %s to %s: %w", target, operation, targetauth.Wrap(err))
	}
	return db, func() { utils.CloseAndLog(db) }, nil
}

// ServedSchemas returns the schema the target's DSN is bound to, or else
// every schema its session can see that a schema pull would read, in name
// order.
func (mysqlServer) ServedSchemas(ctx context.Context, db *sql.DB, credentials *engine.Credentials) ([]string, error) {
	cfg, err := mysql.ParseDSN(credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse the DSN: %w", err)
	}
	if cfg.DBName != "" {
		return []string{cfg.DBName}, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT schema_name FROM information_schema.schemata ORDER BY schema_name`)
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
		if schema.IsReservedPullNamespaceForDialect(schema.DialectMySQL, name) {
			continue
		}
		schemas = append(schemas, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read schema names: %w", err)
	}
	return schemas, nil
}

package api

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/mysql"
	"github.com/jackc/pgx/v5"

	"github.com/block/schemabot/pkg/schema"
)

// ValidateStorageIsolation requires a distinct database name for state and each
// directly connected target in the same database family. Hostnames cannot prove
// separation because aliases and tunnels can reach the same server. Targets without a
// locally configured DSN need isolation checks where their concrete connection
// and namespace are resolved; this name comparison cannot verify them.
func (c *ServerConfig) ValidateStorageIsolation() error {
	dialect, err := c.Storage.ResolveDialect()
	if err != nil {
		return fmt.Errorf("resolve storage dialect: %w", err)
	}
	if c.Storage.DSNFrom == nil {
		resolved, err := c.resolveStorageDSN()
		if err != nil {
			return fmt.Errorf("resolve storage: %w", err)
		}
		if name, unset := unsetEnvReference(c.Storage.DSN, resolved); unset {
			return fmt.Errorf("storage: environment variable %s is not set", name)
		}
	}
	dsn, err := c.StorageDSN()
	if err != nil {
		return fmt.Errorf("resolve storage: %w", err)
	}
	storageName, err := connectionDatabaseName(dialect, dsn)
	if err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	for name, db := range c.Databases {
		targetDialect := schema.DialectForDatabaseType(db.Type)
		for environment, target := range db.Environments {
			if !target.HasLocalDSN() {
				slog.Debug("storage isolation requires a resolved target connection and namespace", "database", name, "environment", environment)
				continue
			}
			targetDSN, err := target.ResolveDSN(db.Type)
			if err != nil {
				return fmt.Errorf("resolve database %q environment %q: %w", name, environment, err)
			}
			if target.DSNFrom == nil {
				if variable, unset := unsetEnvReference(target.DSN, targetDSN); unset {
					return fmt.Errorf("database %q environment %q: environment variable %s is not set", name, environment, variable)
				}
			}
			targetName, err := connectionDatabaseName(targetDialect, targetDSN)
			if err != nil {
				return fmt.Errorf("database %q environment %q: %w", name, environment, err)
			}
			if dialect == targetDialect && strings.EqualFold(storageName, targetName) {
				return fmt.Errorf("storage database must have a different name from target %q", name)
			}
		}
	}
	return nil
}

// unsetEnvReference names the variable an env: connection reference reads when
// it resolved to nothing. An unset variable resolves to an empty connection
// string, which would otherwise surface as a connection that names no
// database, leaving the reader to work out that the variable is the cause.
// It judges the resolved value, so a resolver registered for the env prefix
// keeps its precedence over the process environment.
func unsetEnvReference(ref, resolved string) (string, bool) {
	name, ok := strings.CutPrefix(ref, "env:")
	if !ok || resolved != "" {
		return "", false
	}
	return name, true
}

// Parse failures deliberately omit connection material from operator errors.
func connectionDatabaseName(dialect schema.Dialect, dsn string) (string, error) {
	var name string
	switch dialect {
	case schema.DialectMySQL:
		cfg, err := mysql.ParseDSN(dsn)
		if err != nil {
			return "", fmt.Errorf("invalid MySQL DSN")
		}
		name = cfg.DBName
	case schema.DialectPostgres:
		cfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			return "", fmt.Errorf("invalid PostgreSQL DSN")
		}
		name = cfg.Database
	default:
		return "", fmt.Errorf("unsupported connection dialect %q", dialect)
	}
	if name == "" {
		return "", fmt.Errorf("DSN must name a database")
	}
	return name, nil
}

package presentation

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// StepStatement is one statement of an apply step that runs several
// statements as one transaction, which every surface lists as a row of its
// own.
type StepStatement struct {
	// Object is what the statement creates or alters: the index a CREATE
	// INDEX creates, and otherwise the type or table the statement names.
	Object string
	// DDL is the statement.
	DDL string
	// ChangeType is the statement's operation, as a stored task's DDLAction
	// reads.
	ChangeType string
	// CarriesStep marks the statement on the step's own table. The step's
	// progress, error and shards belong on its row, because the apply's
	// error names that table. Every other row continues the step and shows
	// only its state.
	CarriesStep bool
}

// StepStatements reads one apply step's DDL as the rows every surface shows
// for it. A set of new objects, which runs as one transaction, reads as one
// statement per row, each sharing the step's state since the statements
// commit or roll back together. It returns nil for any other step, which
// keeps its single row: one statement, a table created with its indexes
// (whose statements commit one at a time), or any step that is not on
// PostgreSQL. table is the step's own table, under which the set is stored.
//
// A step that starts like a set and cannot be read as one, or whose
// statements do not name their objects and the step's table, is an error.
// The caller logs it and shows the step as one row.
func StepStatements(databaseType, table, stepDDL string) ([]StepStatement, error) {
	set, isSet, err := storage.ReadNewObjectSet(databaseType, stepDDL)
	if err != nil {
		return nil, fmt.Errorf("read the step as a set of new objects: %w", err)
	}
	if !isSet {
		return nil, nil
	}
	parser, err := ddl.ParserForDialect(schema.DialectForDatabaseType(databaseType))
	if err != nil {
		return nil, fmt.Errorf("resolve the statement parser for %s: %w", databaseType, err)
	}
	out := make([]StepStatement, 0, len(set.Statements))
	carried := false
	for i, stmt := range set.Statements {
		stmtType := set.StatementType(i)
		name, err := statementObjectName(parser, stmt, stmtType)
		if err != nil {
			return nil, fmt.Errorf("statement %d of the set: %w", i, err)
		}
		carries := !carried && name == table && isTableStatement(stmtType)
		carried = carried || carries
		out = append(out, StepStatement{Object: name, DDL: stmt, ChangeType: ddl.StatementTypeToOp(stmtType), CarriesStep: carries})
	}
	if !carried {
		return nil, fmt.Errorf("no statement of the set creates or alters the step's table %s", table)
	}
	return out, nil
}

// isTableStatement reports whether a statement of a set creates or alters a
// table, so a type that happens to share the step's table name never takes
// the table's row.
func isTableStatement(stmtType ddl.StatementType) bool {
	return stmtType == ddl.StatementCreateTable || stmtType == ddl.StatementAlterTable
}

// statementObjectName returns the object a statement of a set creates or
// alters: the index a CREATE INDEX creates, whose classified name is its
// table, and otherwise the type or table the statement names.
func statementObjectName(parser ddl.StatementParser, stmt string, stmtType ddl.StatementType) (string, error) {
	if stmtType == ddl.StatementCreateIndex {
		index, _, _, err := parser.CreateIndex(stmt)
		if err != nil {
			return "", fmt.Errorf("read the index a CREATE INDEX creates: %w", err)
		}
		if index == "" {
			return "", errors.New("the CREATE INDEX names no index")
		}
		return index, nil
	}
	_, name, err := parser.Classify(stmt)
	if err != nil {
		return "", fmt.Errorf("classify the statement: %w", err)
	}
	if name == "" {
		return "", errors.New("the statement names no object")
	}
	return name, nil
}

// ProgressRowsPerStatement is the API's progress rows with each step that
// runs a set of new objects read as one row per statement (StepStatements),
// the rows the terminal view and the PR comment show, for the surfaces that
// print rows as data: JSON and log output. The row on the step's own table
// keeps the step's progress detail, error and shards. Every other row carries
// the step's identity, state and times, since the statements commit or roll
// back together, and once the step has completed its percent complete too. A
// step that has not completed reports its progress on its own table's row
// only, as the terminal view does. A step with shards keeps its row, and so
// does a step that cannot be read as a set, with the reason logged.
//
// These rows stand alone, so each one carries what a reader needs without the
// step's row beside it. The terminal view and the PR comment build their rows
// separately, under the step's own row, and leave the percent to that row.
func ProgressRowsPerStatement(databaseType, applyID string, tables []*apitypes.TableProgressResponse) []*apitypes.TableProgressResponse {
	out := make([]*apitypes.TableProgressResponse, 0, len(tables))
	for _, t := range tables {
		if t == nil || len(t.Shards) > 0 {
			out = append(out, t)
			continue
		}
		stmts, err := StepStatements(databaseType, t.TableName, t.DDL)
		if err != nil {
			slog.Warn("progress output shows a table as one row: its DDL could not be read as one row per statement",
				"apply_id", applyID, "table", t.TableName, "task_id", t.TaskID, "error", err)
			out = append(out, t)
			continue
		}
		if stmts == nil {
			out = append(out, t)
			continue
		}
		for _, stmt := range stmts {
			row := &apitypes.TableProgressResponse{
				Deployment:   t.Deployment,
				Target:       t.Target,
				OperationKey: t.OperationKey,
				Keyspace:     t.Keyspace,
				Status:       t.Status,
				IsInstant:    t.IsInstant,
				TaskID:       t.TaskID,
				StartedAt:    t.StartedAt,
				CompletedAt:  t.CompletedAt,
			}
			if state.IsState(t.Status, state.Apply.Completed) {
				row.PercentComplete = t.PercentComplete
			}
			if stmt.CarriesStep {
				copied := *t
				row = &copied
			}
			row.TableName, row.DDL, row.ChangeType = stmt.Object, stmt.DDL, stmt.ChangeType
			out = append(out, row)
		}
	}
	return out
}

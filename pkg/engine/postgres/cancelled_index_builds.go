// cancelled_index_builds.go removes the invalid index a stopped PostgreSQL
// schema change's concurrent index build left on a live table. A build that
// stops part-way, from a shutdown halt or a drive hand-over, leaves the entry
// it created in the catalog. PostgreSQL goes on maintaining it on every write,
// and a unique one goes on rejecting writes that duplicate its key, a rule the
// live schema never declared. The apply that ends without running that build
// again is not going to remove it, so the release does.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// indexBuildRelease is the release of the concurrent index builds a stopped
// apply began on one table, recording what it did on result.
type indexBuildRelease struct {
	pool      *pgxpool.Pool
	namespace string
	table     string
	// outcome names how the schema change ended, for the logs and errors.
	outcome string
	result  *engine.ReleaseArtifactsResult
}

// logAttrs names the release's table and outcome on a log line.
func (r indexBuildRelease) logAttrs(extra ...any) []any {
	return append([]any{"outcome", r.outcome, "schema", r.namespace, "table", r.table}, extra...)
}

// release drops, for each of statements that is a
// concurrent index build on the release's table, the invalid index the build
// left there. statements are the ones the stopped apply began to run.
//
// The drop is pg-sprite's proven one, the same the operator cancel of a
// running build makes: under the table's lock it proves no build is still
// running the entry, and it never removes a valid index or one on another
// table. It cannot tell an invalid index the apply's own build left from one
// of the same name that was already on the table, so the caller passes only
// the statements the apply began, never those of a build it did not reach.
func (r indexBuildRelease) release(ctx context.Context, statements []string) error {
	var errs []error
	for _, statement := range statements {
		index, ok := r.concurrentBuildIndex(statement)
		if !ok {
			continue
		}
		errs = append(errs, r.dropAbandonedIndexBuild(ctx, index, statement))
	}
	return errors.Join(errs...)
}

// concurrentBuildIndex returns the name of the index statement builds
// concurrently, and false for a statement that builds none. A statement that
// is not exactly one statement is one of a multi-statement change, which never
// runs a concurrent build.
func (r indexBuildRelease) concurrentBuildIndex(statement string) (string, bool) {
	concurrent, err := concurrentIndexStatement(statement)
	if err != nil {
		slog.Debug("no index build to release: the started statement is not a single statement",
			r.logAttrs("error", err)...)
		return "", false
	}
	if !concurrent {
		slog.Debug("no index build to release: the started statement builds no index concurrently", r.logAttrs()...)
		return "", false
	}
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	if err != nil {
		slog.Warn("no index build to release: no statement parser is available to name the index",
			r.logAttrs("error", err)...)
		return "", false
	}
	index, _, _, err := parser.CreateIndex(statement)
	if err != nil || index == "" {
		slog.Warn("no index build to release: the build statement names no index", r.logAttrs("error", err)...)
		return "", false
	}
	return index, true
}

// dropAbandonedIndexBuild drops the invalid index statement's build left under
// index on the release's table. An invalid index of that name that sits on
// another table is not this build's and stays. One the drop cannot remove is
// recorded as remaining, with the statement that drops it by hand, and
// returned.
func (r indexBuildRelease) dropAbandonedIndexBuild(ctx context.Context, index, statement string) error {
	dropCtx, cancel := context.WithTimeout(ctx, cancelledIndexCleanupBound)
	defer cancel()
	report, err := concurrentIndex.drop(dropCtx, r.pool, statement, executor.ConcurrentBudget{CallerOwned: true})
	if err != nil {
		return r.recordFailedIndexDrop(err, index)
	}
	if len(report.Dropped) == 0 && len(report.Skipped) == 0 {
		slog.Debug("no invalid index to release: the stopped schema change's build left none",
			r.logAttrs("index", index)...)
		return nil
	}
	if len(report.Dropped) > 0 {
		slog.Debug("dropped the invalid index the stopped schema change's build left on the table",
			r.logAttrs("index", index)...)
		r.result.RemovedIndexes = append(r.result.RemovedIndexes, quoteName(r.namespace, index))
	}
	// The server refuses to drop a skipped entry concurrently, so it stays
	// quarantined and goes on checking every write.
	for _, entry := range report.Skipped {
		slog.Warn("left an invalid index on the table: the server refuses to drop it concurrently",
			r.logAttrs("index", index, "quarantined", entry.Index)...)
		r.result.RemainingIndexes = append(r.result.RemainingIndexes, engine.EngineIndex{
			Name:    quoteName(entry.Schema, entry.Index),
			Removal: dropIndexStatement(entry.Schema, entry.Index),
		})
	}
	return nil
}

// recordFailedIndexDrop turns a drop pg-sprite refused or could not finish
// into the release's account of it. A verdict that names the index says where
// the entry still is, which is the name it was quarantined under when the drop
// failed after that step.
func (r indexBuildRelease) recordFailedIndexDrop(err error, index string) error {
	verdict, ok := errors.AsType[*executor.InvalidIndexError](err)
	if !ok {
		return fmt.Errorf("drop the invalid index %s a stopped schema change's build may have left on %s.%s: %w",
			quoteName(r.namespace, index), r.namespace, r.table, err)
	}
	if errors.Is(verdict.Cleanup, executor.ErrInvalidIndexOnOtherTable) {
		slog.Warn("left an invalid index in place: it sits on another table, so the schema change's build did not leave it",
			r.logAttrs("index", index, "index_table", verdict.Table)...)
		return nil
	}
	r.result.RemainingIndexes = append(r.result.RemainingIndexes, engine.EngineIndex{
		Name:    quoteName(verdict.Schema, verdict.Index),
		Removal: dropIndexStatement(verdict.Schema, verdict.Index),
	})
	return fmt.Errorf("drop the invalid index %s a stopped schema change's build left on %s.%s: %w",
		quoteName(verdict.Schema, verdict.Index), r.namespace, r.table, err)
}

// dropIndexStatement is the statement that drops index from namespace, with
// every identifier quoted.
func dropIndexStatement(namespace, index string) string {
	return "DROP INDEX CONCURRENTLY " + pgx.Identifier{namespace, index}.Sanitize()
}

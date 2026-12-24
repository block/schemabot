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

// Why the release did not drop an index, said in the apply log after naming
// the index. None offers a statement to run: the release drops only an index
// pg-sprite proves abandoned, so any other is the operator's to judge.
const (
	indexStillBuildingReason = "A backend is still building it. Wait for that build to finish or fail, then check pg_index.indisvalid for the index before you drop it."
	indexNotDroppableReason  = "PostgreSQL cannot drop it concurrently, because it is a partitioned table's index, an index partition, or the index of a constraint. Check what depends on it before you remove it."
	indexUnprovenReason      = "SchemaBot could not prove that no build is still using it. If it is still on the table and invalid, PostgreSQL maintains it on every write. Check pg_index.indisvalid and pg_stat_progress_create_index for the table before you drop it. It may now be named pgsprite_abandoned_ followed by its OID."
)

// dropAbandonedIndexBuild drops the invalid index statement's build left under
// index on the release's table. An invalid index of that name that sits on
// another table is not this build's and stays. Every entry the drop reports
// removed or skipped is recorded, even when it then fails, and an index it
// did not remove is recorded as remaining, with why, and returned.
func (r indexBuildRelease) dropAbandonedIndexBuild(ctx context.Context, index, statement string) error {
	dropCtx, cancel := context.WithTimeout(ctx, cancelledIndexCleanupBound)
	defer cancel()
	// The drop renames the build's entry to a quarantine name before it
	// removes it, and also sweeps entries an earlier recovery quarantined on
	// the table. Its identity, read first, tells the two apart in the report.
	build := r.readBuildIndex(dropCtx, index)
	report, err := concurrentIndex.drop(dropCtx, r.pool, statement, executor.ConcurrentBudget{CallerOwned: true})
	r.recordSweep(report, build)
	if err != nil {
		return r.recordFailedIndexDrop(err, index)
	}
	if len(report.Dropped) == 0 && len(report.Skipped) == 0 {
		slog.Debug("no invalid index to release: the stopped schema change's build left none",
			r.logAttrs("index", index)...)
	}
	return nil
}

// buildIndex is the index a build created, by the name the build gave it and
// its catalog identity. The identity is zero when there is no such index or
// it cannot be read, which only costs the report the build's own name for an
// entry it removed.
type buildIndex struct {
	name string
	oid  uint32
}

// readBuildIndex reads the identity of the index named index in the
// release's schema.
func (r indexBuildRelease) readBuildIndex(ctx context.Context, index string) buildIndex {
	build := buildIndex{name: index}
	err := r.pool.QueryRow(ctx, `
		SELECT c.oid FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('i', 'I')`, r.namespace, index).Scan(&build.oid)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		slog.Debug("could not read the build's index identity, so a removed entry is named by its quarantine name",
			r.logAttrs("index", index, "error", err)...)
	}
	return build
}

// recordSweep records each entry the drop removed and each it stepped over
// because the server refuses to drop it concurrently. The build's own entry,
// matched by identity, is named as the build named it, and any other by the
// quarantine name an earlier recovery gave it.
func (r indexBuildRelease) recordSweep(report executor.IndexRecoveryReport, build buildIndex) {
	name := func(entry executor.QuarantinedIndex) string {
		if build.oid != 0 && entry.IndexOID == build.oid {
			return quoteName(r.namespace, build.name)
		}
		return quoteName(entry.Schema, entry.Index)
	}
	for _, entry := range report.Dropped {
		slog.Debug("dropped an invalid index the release proved abandoned on the table",
			r.logAttrs("index", build.name, "dropped", entry.Index)...)
		dropped := executor.QuarantinedIndex{Schema: entry.Schema, Index: entry.Index, IndexOID: entry.IndexOID}
		r.result.RemovedIndexes = append(r.result.RemovedIndexes, name(dropped))
	}
	for _, entry := range report.Skipped {
		slog.Warn("left an invalid index on the table: the server refuses to drop it concurrently",
			r.logAttrs("index", build.name, "quarantined", entry.Index)...)
		r.result.RemainingIndexes = append(r.result.RemainingIndexes, engine.EngineIndex{
			Name: name(entry), Reason: indexNotDroppableReason,
		})
	}
}

// recordFailedIndexDrop turns a drop pg-sprite refused or could not finish
// into the release's account of it. Every outcome but an index on another
// table leaves an index this build may have left, so it is recorded as
// remaining, under the name the verdict gives when there is one.
func (r indexBuildRelease) recordFailedIndexDrop(err error, index string) error {
	verdict, ok := errors.AsType[*executor.InvalidIndexError](err)
	if !ok {
		r.result.RemainingIndexes = append(r.result.RemainingIndexes, engine.EngineIndex{
			Name: quoteName(r.namespace, index), Reason: indexUnprovenReason,
		})
		return fmt.Errorf("drop the invalid index %s a stopped schema change's build may have left on %s.%s: %w",
			quoteName(r.namespace, index), r.namespace, r.table, err)
	}
	if errors.Is(verdict.Cleanup, executor.ErrInvalidIndexOnOtherTable) {
		slog.Warn("left an invalid index in place: it sits on another table, so the schema change's build did not leave it",
			r.logAttrs("index", index, "index_table", verdict.Table)...)
		return nil
	}
	r.result.RemainingIndexes = append(r.result.RemainingIndexes, engine.EngineIndex{
		Name: quoteName(verdict.Schema, verdict.Index), Reason: refusedDropReason(verdict),
	})
	return fmt.Errorf("drop the invalid index %s a stopped schema change's build may have left on %s.%s: %w",
		quoteName(verdict.Schema, verdict.Index), r.namespace, r.table, err)
}

// refusedDropReason says why pg-sprite refused to drop an index.
func refusedDropReason(verdict *executor.InvalidIndexError) string {
	switch {
	case errors.Is(verdict.Cleanup, executor.ErrInvalidIndexBuildInFlight):
		return indexStillBuildingReason
	case errors.Is(verdict.Cleanup, executor.ErrInvalidIndexNotDroppable):
		return indexNotDroppableReason
	default:
		return indexUnprovenReason
	}
}

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgxpool"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// readInvalidIndexes reads the namespace's invalid indexes. It leaves out the
// ones pg-sprite set aside after an abandoned build, since pg-sprite drops
// those itself and the operator has nothing to do about them.
func readInvalidIndexes(ctx context.Context, pool *pgxpool.Pool, namespace string) ([]schemadiff.InvalidIndex, error) {
	all, err := schemadiff.ListInvalidIndexes(ctx, pool, namespace)
	if err != nil {
		return nil, fmt.Errorf("read PostgreSQL invalid indexes in schema %q: %w", namespace, err)
	}
	invalid := make([]schemadiff.InvalidIndex, 0, len(all))
	for _, ix := range all {
		if executor.IsQuarantinedIndex(ix.Name) {
			continue
		}
		invalid = append(invalid, ix)
	}
	return invalid, nil
}

// leftOutIndexes lists the invalid indexes on the namespace's plain tables
// and partitions that the baseline manages, each with its fix. A table's file
// leaves such an index out because the table does not deliver it, and a
// partition has no file at all, so this list is where the operator learns of
// them. A partitioned parent's invalid index is not listed: its table is
// refused instead, with the fix in the refusal.
func leftOutIndexes(namespace string, invalid []schemadiff.InvalidIndex, policy baselinePolicy) []*ternv1.LeftOutIndex {
	var leftOut []*ternv1.LeftOutIndex
	for _, ix := range invalid {
		if ix.Partitioned || policy.exclusionReason(ix.Table) != "" {
			continue
		}
		leftOut = append(leftOut, &ternv1.LeftOutIndex{Table: ix.Table, Index: ix.Name, Reason: leftOutIndexReason(namespace, ix)})
	}
	return leftOut
}

// leftOutIndexReason says why an invalid index is left out and how to clear
// it. A build still running on the index is waited for: dropping, declaring,
// or rebuilding the index then races that build. Otherwise a plain table's
// index is kept by declaring it, since the apply drops the invalid copy and
// builds it again. A partition has no schema file, and its parent's file
// cannot declare an index on another table, so a partition's index is kept by
// rebuilding it in place. Either build fails while a unique index's duplicate
// keys exist, so a unique index's fix starts with them. A ready unique index
// still rejects writes that repeat its key, which the operator hears before
// anything else. The rebuild and the drop are offered outright only when
// SchemaBot's role can see every index build in the database.
func leftOutIndexReason(namespace string, ix schemadiff.InvalidIndex) string {
	if ix.BuilderPID != 0 {
		return fmt.Sprintf("invalid while a concurrent build is still running on it (backend %d). Wait for the build to finish, then pull again.", ix.BuilderPID)
	}
	name := qualifiedName(namespace, ix.Name)
	var b strings.Builder
	if ix.Unique {
		b.WriteString("invalid, a unique index whose concurrent build did not finish.")
		if ix.Ready {
			b.WriteString(" It still rejects writes that repeat its key.")
		}
		b.WriteString(" To keep it, resolve the rows with duplicate keys, then ")
	} else {
		b.WriteString("invalid, a concurrent build that did not finish. To keep it, ")
	}
	if ix.Partition {
		fmt.Fprintf(&b, "rebuild it with REINDEX INDEX CONCURRENTLY %s", name)
		if !ix.BuilderObservable {
			b.WriteString(" once no build is running on it")
		}
		b.WriteString(", since a schema file cannot declare an index on a partition.")
	} else {
		b.WriteString("declare it in the table's schema file and the apply builds it again.")
	}
	if ix.BuilderObservable {
		fmt.Fprintf(&b, " Otherwise drop it with DROP INDEX CONCURRENTLY %s.", name)
	} else {
		fmt.Fprintf(&b, " Otherwise drop it with DROP INDEX CONCURRENTLY %s once no build is running on it. SchemaBot's role cannot see every index build here, so check pg_stat_progress_create_index as a role with pg_read_all_stats first.", name)
	}
	return b.String()
}

// explainUnattachedIndexRefusals replaces the renderer's reason for refusing
// a partitioned parent whose index is not attached on every partition with
// one that names each partition missing it and the statements that attach
// it there.
func explainUnattachedIndexRefusals(namespace string, refusals []error, invalid []schemadiff.InvalidIndex) {
	for _, err := range refusals {
		var refusal *tableRefusal
		if !errors.As(err, &refusal) || !errors.Is(refusal.cause, schemadiff.ErrUnrenderableUnattachedIndex) {
			continue
		}
		var reasons []string
		for _, ix := range invalid {
			if ix.Partitioned && ix.Table == refusal.table {
				reasons = append(reasons, unattachedIndexReason(namespace, ix, invalid))
			}
		}
		if len(reasons) == 0 {
			continue
		}
		refusal.reason = strings.Join(reasons, " ")
		refusal.detail = "render: " + refusal.reason
	}
}

// unattachedIndexReason names a partitioned parent's index that is not
// attached on every partition, and for each partition missing it, the
// statements that attach one. An index attaches only when its definition
// matches the parent's, which the invalid index list does not carry, so a
// partition holding exactly one invalid index is told to rebuild and attach
// that one if its definition matches, and to create a matching index
// otherwise. An invalid index cannot be attached until it is rebuilt. Any
// other partition is told to create the index first.
func unattachedIndexReason(namespace string, parent schemadiff.InvalidIndex, invalid []schemadiff.InvalidIndex) string {
	parentName := qualifiedName(namespace, parent.Name)
	var b strings.Builder
	fmt.Fprintf(&b, "index %s is not attached on every partition, so a schema file cannot declare it.", parent.Name)
	if len(parent.Unattached) == 0 {
		fmt.Fprintf(&b, " Attach an index on each partition with ALTER INDEX %s ATTACH PARTITION.", parentName)
		return b.String()
	}
	for _, partition := range parent.Unattached {
		candidates := invalidIndexesOn(partition, invalid)
		if len(candidates) != 1 {
			fmt.Fprintf(&b, " On %s, create the index with CREATE INDEX CONCURRENTLY, then run ALTER INDEX %s ATTACH PARTITION with its name.", partition, parentName)
			continue
		}
		child := qualifiedName(namespace, candidates[0].Name)
		fmt.Fprintf(&b, " On %s, if its invalid index %s has the same definition, ", partition, child)
		if candidates[0].Unique {
			b.WriteString("resolve the rows with duplicate keys first, since a rebuild fails while they exist, then ")
		}
		fmt.Fprintf(&b, "run REINDEX INDEX CONCURRENTLY %s and ALTER INDEX %s ATTACH PARTITION %s. Otherwise create a matching index with CREATE INDEX CONCURRENTLY and attach that one.", child, parentName, child)
	}
	return b.String()
}

// invalidIndexesOn returns the invalid indexes on one table.
func invalidIndexesOn(table string, invalid []schemadiff.InvalidIndex) []schemadiff.InvalidIndex {
	var on []schemadiff.InvalidIndex
	for _, ix := range invalid {
		if ix.Table == table {
			on = append(on, ix)
		}
	}
	return on
}

// qualifiedName is a schema-qualified name an operator can paste into psql.
func qualifiedName(namespace, name string) string {
	return statement.QuoteIdent(namespace) + "." + statement.QuoteIdent(name)
}

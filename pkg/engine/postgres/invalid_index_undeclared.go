package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
)

// linterInvalidIndexUndeclared names the warning for an invalid index on a
// planned table that no schema file declares.
const linterInvalidIndexUndeclared = presentation.LinterInvalidIndexUndeclared

// namespaceInvalidIndexes reads a namespace's invalid indexes once, the first
// time a table's plan reports one no schema file declares, so a plan of a
// namespace with none costs no extra catalog read.
type namespaceInvalidIndexes struct {
	pool      *pgxpool.Pool
	namespace string
	read      bool
	byName    map[string]schemadiff.InvalidIndex
}

func (n *namespaceInvalidIndexes) lookup(ctx context.Context, table, index string) (schemadiff.InvalidIndex, bool, error) {
	if !n.read {
		invalid, err := readInvalidIndexes(ctx, n.pool, n.namespace)
		if err != nil {
			return schemadiff.InvalidIndex{}, false, err
		}
		n.byName = make(map[string]schemadiff.InvalidIndex, len(invalid))
		for _, ix := range invalid {
			n.byName[ix.Table+"\x00"+ix.Name] = ix
		}
		n.read = true
	}
	ix, ok := n.byName[table+"\x00"+index]
	return ix, ok, nil
}

// invalidIndexUndeclaredWarnings warns for each invalid index on the table
// that no schema file declares, as the table's diff advisories report them. The diff neither builds nor drops such an
// index, so without the warning a plan that leaves one in place reads as a
// clean table, even when every write still pays to update it. The warning
// says whether writes still update it and how the operator keeps or drops it.
// An index pg-sprite set aside after an abandoned build is left out, since
// pg-sprite drops it itself.
func invalidIndexUndeclaredWarnings(ctx context.Context, database string, invalid *namespaceInvalidIndexes, advisories []schemadiff.Advisory, table string) ([]engine.LintViolation, error) {
	var warnings []engine.LintViolation
	for _, advisory := range advisories {
		if advisory.Kind != schemadiff.AdvisoryInvalidIndexUndeclared {
			continue
		}
		if executor.IsQuarantinedIndex(advisory.Index) {
			slog.Debug("PostgreSQL plan does not warn about an index pg-sprite set aside after an abandoned build; pg-sprite drops it itself",
				"database", database, "namespace", invalid.namespace, "table", table, "index", advisory.Index)
			continue
		}
		ix, ok, err := invalid.lookup(ctx, table, advisory.Index)
		if err != nil {
			return nil, fmt.Errorf("read the invalid index %q on table %q: %w", advisory.Index, table, err)
		}
		if !ok {
			slog.Info("PostgreSQL plan does not warn about an undeclared invalid index that is no longer invalid; its build finished or it was dropped after the diff read it",
				"database", database, "namespace", invalid.namespace, "table", table, "index", advisory.Index)
			continue
		}
		slog.Info("PostgreSQL plan leaves in place an invalid index no schema file declares",
			"database", database, "namespace", invalid.namespace, "table", table, "index", ix.Name,
			"ready", ix.Ready, "builder_pid", ix.BuilderPID)
		warnings = append(warnings, engine.LintViolation{
			Table:    table,
			Linter:   linterInvalidIndexUndeclared,
			Severity: "warning",
			Message:  invalidIndexUndeclaredMessage(invalid.namespace, ix),
		})
	}
	return warnings, nil
}

// invalidIndexUndeclaredMessage names the index, says whether
// writes still update it, and ends in what keeps or drops it. A build still
// running on the index finishes on its own, after which the next plan drops
// it unless a schema file declares it, so that case asks only for the
// declaration. The warning carries the table, which both the CLI and the PR
// comment lead the line with, so the message does not repeat it.
func invalidIndexUndeclaredMessage(namespace string, ix schemadiff.InvalidIndex) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Invalid index %s is not in any schema file, so this plan leaves it in place.", qualifiedIndexName(namespace, ix.Name))
	if ix.BuilderPID != 0 {
		fmt.Fprintf(&b, " A build is running on it now (backend %d). Once it finishes, the next plan drops the index unless the table's schema file declares it.", ix.BuilderPID)
		return b.String()
	}
	switch {
	case ix.Ready && ix.Unique:
		b.WriteString(" Its concurrent build did not finish, but every write to the table still updates it, and it rejects writes that repeat its key. No query uses it.")
	case ix.Ready:
		b.WriteString(" Its concurrent build did not finish, but every write to the table still updates it. No query uses it.")
	default:
		b.WriteString(" Its concurrent build did not finish, so no write updates it and no query uses it.")
	}
	b.WriteString(" ")
	b.WriteString(invalidIndexFix(namespace, ix))
	return b.String()
}

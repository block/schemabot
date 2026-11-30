package postgres

import (
	"fmt"
	"strings"

	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/ddl"
)

// invalidIndexRebuilds names the live indexes the plan's creates rebuild: an
// index the desired schema declares whose live copy an unfinished concurrent
// build left invalid. pg-sprite plans such an index as a plain create and
// marks it with an invalid-index-rebuild advisory, and the apply recovers
// the name before it builds (see buildIndexConcurrently), so the reviewer is
// told that the create replaces an entry rather than adding a new index.
func invalidIndexRebuilds(report pgplan.Report) map[string]bool {
	var rebuilds map[string]bool
	for _, advisory := range report.Advisories {
		if advisory.Kind != schemadiff.AdvisoryInvalidIndexRebuild {
			continue
		}
		if rebuilds == nil {
			rebuilds = make(map[string]bool)
		}
		rebuilds[advisory.Index] = true
	}
	return rebuilds
}

// invalidIndexRebuildNotes returns the notes for a planned statement that
// rebuilds one of rebuilds, and nil for every other statement. A unique
// index also says that its build fails while rows repeat its key, since
// the duplicate rows that left the old build invalid fail the rebuild the
// same way.
func invalidIndexRebuildNotes(rebuilds map[string]bool, schema, sql string, parser ddl.StatementParser) ([]string, error) {
	if len(rebuilds) == 0 {
		return nil, nil
	}
	index, _, unique, err := parser.CreateIndex(sql)
	if err != nil {
		return nil, fmt.Errorf("read the index a planned statement creates: %w", err)
	}
	if index == "" || !rebuilds[index] {
		return nil, nil
	}
	notes := []string{fmt.Sprintf("Rebuilds invalid index %s: once no build is running on it, the apply drops the invalid copy and builds it again.", qualifiedIndexName(schema, index))}
	if !unique {
		return notes, nil
	}
	key, err := pgstatement.ParseUniqueIndex(sql)
	if err != nil {
		return nil, fmt.Errorf("read the key of rebuilt unique index %s: %w", qualifiedIndexName(schema, index), err)
	}
	return append(notes, "The build fails while rows repeat its key"+uniqueKeyColumns(key)+"."), nil
}

// qualifiedIndexName quotes index under schema, or alone when the plan has
// no schema to qualify it with.
func qualifiedIndexName(schema, index string) string {
	if schema == "" {
		return quoteName(index)
	}
	return quoteName(schema, index)
}

// uniqueKeyColumns renders a unique key's columns as " (a, b)" for the
// rebuild note, or nothing when an element is an expression, which has no
// column name to show.
func uniqueKeyColumns(key pgstatement.UniqueKey) string {
	columns := make([]string, 0, len(key.Columns))
	for _, c := range key.Columns {
		if c.Column == "" {
			return ""
		}
		columns = append(columns, quoteName(c.Column))
	}
	return " (" + strings.Join(columns, ", ") + ")"
}

package postgres

import (
	"fmt"
	"strings"

	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/ui"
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

// invalidIndexRebuildNotes returns the note for a planned statement that
// rebuilds one of rebuilds, and nil for every other statement. The note's
// first line names the index and each later line says what the apply does
// with it, so it renders as one callout with a bullet per detail
// (presentation StatementCallouts). A unique index also says that its build
// fails while rows repeat its key, since the duplicate rows that left the old
// build invalid fail the rebuild the same way.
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
	lines := []string{
		engine.InvalidIndexRebuildNoteHeading(qualifiedIndexName(schema, index)),
		"Once no build is running on it, the apply drops the invalid copy and builds it again.",
	}
	if unique {
		key, err := pgstatement.ParseUniqueIndex(sql)
		if err != nil {
			return nil, fmt.Errorf("read the key of rebuilt unique index %s: %w", quoteName(schema, index), err)
		}
		lines = append(lines, "The build fails while rows repeat its key"+uniqueKeyColumns(key)+".")
	}
	return []string{strings.Join(lines, "\n")}, nil
}

// qualifiedIndexName renders index under schema as code, or alone when the
// plan has no schema to qualify it with.
func qualifiedIndexName(schema, index string) string {
	if schema == "" {
		return codeName(index)
	}
	return codeName(schema, index)
}

// uniqueKeyColumns renders a unique key's columns as code, " (`a`, `b`)", for
// the rebuild note, or nothing when an element is an expression, which has
// no column name to show.
func uniqueKeyColumns(key pgstatement.UniqueKey) string {
	columns := make([]string, 0, len(key.Columns))
	for _, c := range key.Columns {
		if c.Column == "" {
			return ""
		}
		columns = append(columns, codeName(c.Column))
	}
	return " (" + strings.Join(columns, ", ") + ")"
}

// codeName renders a name as a markdown code span, written as it would be
// pasted into SQL: each part bare unless PostgreSQL needs it quoted
// (pgstatement.QuoteIdent), joined by a dot. A part holding a character that
// does not print takes quoteName's Unicode escape form instead, so the name
// stays on one visible line and still names that exact object. So does a part
// holding a run of spaces, with its spaces escaped as well, because the code
// span collapses a run of spaces to one and would name a different object.
func codeName(parts ...string) string {
	rendered := make([]string, 0, len(parts))
	for _, part := range parts {
		spaceRun := strings.Contains(part, "  ")
		if hasUnprintable(part) || spaceRun {
			var b strings.Builder
			writeUnicodeEscapedName(&b, part, spaceRun)
			rendered = append(rendered, b.String())
			continue
		}
		rendered = append(rendered, pgstatement.QuoteIdent(part))
	}
	return ui.CodeSpan(strings.Join(rendered, "."))
}

// partitionedIndexBuildNotes explains, beneath a partitioned table's
// CREATE INDEX ... ON ONLY, the builds the statement stands for: the step
// shows only the parent's index, and the apply builds one on each partition.
// A failure names the partition it stopped on, so the plan says where those
// builds happen.
func partitionedIndexBuildNotes(schema, sql string, parser ddl.StatementParser) ([]string, error) {
	index, _, _, err := parser.CreateIndex(sql)
	if err != nil {
		return nil, fmt.Errorf("read the index a partitioned build creates: %w", err)
	}
	if index == "" {
		return nil, nil
	}
	return []string{
		"Builds " + qualifiedIndexName(schema, index) + " on each partition:",
		"The apply builds each partition's index concurrently and attaches it. The index is valid once every partition has one.",
	}, nil
}

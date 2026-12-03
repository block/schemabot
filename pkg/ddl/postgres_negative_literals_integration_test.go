//go:build integration

package ddl

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/testutil"
)

// checkDefinition adds CHECK (expr) to a fresh table with an integer column i
// and a numeric column n, and returns the definition PostgreSQL reads back.
func checkDefinition(t *testing.T, db *sql.DB, table, expr string) string {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE %s (i integer, n numeric)", table))
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT c CHECK (%s)", table, expr))
	require.NoError(t, err, expr)
	var definition string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = $1::regclass AND conname = 'c'", table).Scan(&definition))
	return definition
}

// A CHECK's negative constant comes back from the catalog as a cast literal,
// and the canonical statement writes it as the plain number. Applied again,
// that plain number must read back as the same constant of the same type, so
// the plan and the target agree. PostgreSQL reads the smallest integer as an
// integer, not a bigint, and keeps a decimal's scale, so the fold holds at the
// integer boundary and for a decimal with trailing zeros.
func TestCanonicalNegativeConstantReadsBackAsTheCatalogConstant(t *testing.T) {
	_, db := testutil.StartPostgres(t, "negative_literal_test")
	p := postgresStatementParser{}
	for i, expr := range []string{
		"i >= -2147483648",
		"i >= -1",
		"i BETWEEN -10 AND 10",
		"i IN (-1, 0)",
		"n >= -1.50",
		"n >= -0.001",
	} {
		original := checkDefinition(t, db, fmt.Sprintf("original_%d", i), expr)
		require.Contains(t, original, "'-", "the catalog writes the negative constant as a cast literal: %s", original)

		canonical := p.Canonicalize("ALTER TABLE t ADD CONSTRAINT c " + original)
		assert.NotContains(t, canonical, "'-", "the canonical statement writes the plain number: %s", canonical)
		folded := canonical[len("ALTER TABLE t ADD CONSTRAINT c CHECK ("):]
		folded = folded[:len(folded)-1]

		reread := checkDefinition(t, db, fmt.Sprintf("folded_%d", i), folded)
		assert.Equal(t, original, reread, "the folded constant %q reads back as the catalog's constant", folded)
	}
}

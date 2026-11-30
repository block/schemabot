//go:build integration

package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/testutil"
)

// A name pasted from a reason into SQL names the same object: the server
// reads each rendering, plain or in the U& escape form, back as the exact
// column it was rendered from, and a column holding a newline stays apart
// from one holding a backslash and an n.
func TestQuoteNameReadsBackAsTheSameName(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "quote_name_read_back_test")
	names := []string{"plain", `a"b`, `a\nb`, "a\nb", "a\\b\n", "zw\u200bcol", "rtl\u202ename", "a\u2028b", "tag\U000e0001"}
	columns := make([]string, 0, len(names))
	for _, name := range names {
		columns = append(columns, quoteName(name)+" int")
	}
	_, err := db.ExecContext(t.Context(), "CREATE TABLE public.quoted ("+strings.Join(columns, ", ")+")")
	require.NoError(t, err)

	rows, err := db.QueryContext(t.Context(),
		`SELECT attname FROM pg_attribute WHERE attrelid = 'public.quoted'::regclass AND attnum > 0 ORDER BY attnum`)
	require.NoError(t, err)
	var got []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		got = append(got, name)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	assert.Equal(t, names, got)
}

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The step that validates a constraint, and a concurrent index build, each
// carry the note that says what they do to the table's rows; a step that only
// touches the catalog carries none.
func TestStepWorkNotes(t *testing.T) {
	cases := []struct {
		sql  string
		want []string
	}{
		{`ALTER TABLE public.users VALIDATE CONSTRAINT users_name_not_null_check`, []string{validationStepNote}},
		{`CREATE INDEX CONCURRENTLY users_name_idx ON public.users (name)`, []string{concurrentIndexNote}},
		{`ALTER TABLE public.users ADD CONSTRAINT users_name_not_null_check CHECK (name IS NOT NULL) NOT VALID`, nil},
		{`ALTER TABLE public.users ALTER COLUMN name SET NOT NULL`, nil},
	}
	for _, tc := range cases {
		notes, err := stepWorkNotes(tc.sql)
		require.NoError(t, err, tc.sql)
		assert.Equal(t, tc.want, notes, tc.sql)
	}
}

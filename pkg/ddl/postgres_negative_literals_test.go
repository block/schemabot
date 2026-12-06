package ddl

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/schema"
)

// PostgreSQL reads `CHECK (v >= -1)` back from the catalog as
// `'-1'::integer`. The canonical statement shows the number the schema file
// wrote wherever the plain number means the same constant, and keeps the cast
// where it would not.
func TestCanonicalizeWritesACastNegativeConstantAsTheNumber(t *testing.T) {
	p := postgresStatementParser{}
	cases := map[string]string{
		"ALTER TABLE t ADD CONSTRAINT c CHECK ((v >= '-1'::integer))":                "ALTER TABLE t ADD CONSTRAINT c CHECK (v >= -1)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (('-5'::integer < v))":                 "ALTER TABLE t ADD CONSTRAINT c CHECK (-5 < v)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK ((v >= '-1.5'::numeric))":              "ALTER TABLE t ADD CONSTRAINT c CHECK (v >= -1.5)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v BETWEEN '-10'::integer AND 10)":     "ALTER TABLE t ADD CONSTRAINT c CHECK (v BETWEEN -10 AND 10)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v IN ('-1'::integer, 0))":             "ALTER TABLE t ADD CONSTRAINT c CHECK (v IN (-1, 0))",
		"ALTER TABLE t ADD CONSTRAINT c CHECK ((v = ANY (ARRAY['-1'::integer, 0])))": "ALTER TABLE t ADD CONSTRAINT c CHECK (v = ANY(ARRAY[-1, 0]))",
		"CREATE TABLE t (v bigint CHECK (v >= -1))":                                  "CREATE TABLE t (v bigint CHECK (v >= -1))",
	}
	for input, want := range cases {
		assert.Equal(t, want, p.Canonicalize(input), input)
	}
}

// A cast whose plain number would read back as another constant keeps its
// spelling: a bigint or a numeric without a decimal point would read back as
// an integer, a numeric with a modifier would lose it, and a constant beneath
// an operator that binds tighter than unary minus would change its value.
func TestCanonicalizeKeepsACastWhereTheNumberMeansSomethingElse(t *testing.T) {
	p := postgresStatementParser{}
	for _, input := range []string{
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v >= '-1'::bigint)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v >= '-1'::numeric)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v >= '-1.5'::numeric(10,2))",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v >= '-1'::smallint)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v >= '-3000000000'::integer)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v >= '-1'::integer ^ 2)",
		"ALTER TABLE t ADD CONSTRAINT c CHECK (v = ANY (ARRAY['-1'::bigint, 0]))",
	} {
		assert.Contains(t, p.Canonicalize(input), "'-", input)
	}
}

// A plan's CHECK built from the catalog's definition shows in the plan and
// apply comments with the number the schema file wrote.
func TestFormatDDLShowsAPlannedCheckWithItsNegativeNumber(t *testing.T) {
	assert.Equal(t,
		"ALTER TABLE app.readings\n    ADD CONSTRAINT readings_v_check CHECK (v >= -1) NOT VALID;",
		FormatDDLForDialect(schema.DialectPostgres, "ALTER TABLE app.readings ADD CONSTRAINT readings_v_check CHECK ((v >= '-1'::integer)) NOT VALID"))
}

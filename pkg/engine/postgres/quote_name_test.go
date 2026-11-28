package postgres

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A name in a reason reads the way PostgreSQL quotes it in SQL, so an
// operator can paste it into a statement: an embedded double quote is
// doubled and a backslash stays a backslash. A control character or a byte
// that is not UTF-8 is escaped so the reason stays one readable line.
func TestQuoteNameMatchesPostgreSQLQuoting(t *testing.T) {
	for name, tc := range map[string]struct {
		parts []string
		want  string
	}{
		"plain":                  {parts: []string{"users"}, want: `"users"`},
		"mixed case and spaces":  {parts: []string{"Order Items"}, want: `"Order Items"`},
		"embedded double quote":  {parts: []string{`a"b`}, want: `"a""b"`},
		"backslash":              {parts: []string{`back\slash`}, want: `"back\slash"`},
		"dotted name":            {parts: []string{"a.b"}, want: `"a.b"`},
		"qualified":              {parts: []string{"public", "users"}, want: `"public"."users"`},
		"unicode":                {parts: []string{"café"}, want: `"café"`},
		"newline":                {parts: []string{"a\nb"}, want: `"a\nb"`},
		"zero-width space":       {parts: []string{"a\u200bb"}, want: `"a\u200bb"`},
		"bidi override":          {parts: []string{"a\u202eb"}, want: `"a\u202eb"`},
		"line separator":         {parts: []string{"a\u2028b"}, want: `"a\u2028b"`},
		"paragraph separator":    {parts: []string{"a\u2029b"}, want: `"a\u2029b"`},
		"no-break space":         {parts: []string{"a\u00a0b"}, want: `"a\u00a0b"`},
		"byte that is not UTF-8": {parts: []string{"caf\xe9"}, want: `"caf\xe9"`},
		"empty":                  {parts: []string{""}, want: `""`},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, quoteName(tc.parts...))
		})
	}
}

// The byte budgets that bound a quoted name were sized for strconv.Quote,
// so no name renders wider under quoteName.
func TestQuoteNameIsNeverWiderThanStrconvQuote(t *testing.T) {
	for _, name := range []string{
		"users", `"`, strings.Repeat(`"`, maxIdentifierLength), `\`, "\x01", "\x7f", "\u0085", "\xff", "é", "\u200b", "a\tb",
	} {
		assert.LessOrEqual(t, len(quoteName(name)), len(strconv.Quote(name)), "%q", name)
	}
}

// identifierFixture is a legal identifier the width sweeps render, with
// what tells a quoted rendering of it from a raw one.
type identifierFixture struct {
	name    string
	ident   string
	rawMark string
}

// identifierFixtures returns the two spellings the width sweeps run. The
// widest is all double quotes, each of which quoting doubles, so its quoted
// form is the widest a legal name has. The raw probe alternates a letter
// and a double quote: quoting doubles every quote, so a quoted rendering,
// whole or cut, never holds a letter, one quote, and a letter in a row, and
// a raw rendering always does.
func identifierFixtures() []identifierFixture {
	return []identifierFixture{
		{name: "widest spelling", ident: strings.Repeat(`"`, maxIdentifierLength)},
		{name: "raw probe", ident: strings.Repeat(`x"`, maxIdentifierLength/2), rawMark: `x"x`},
	}
}

// assertNotRaw fails when detail renders the fixture raw.
func (f identifierFixture) assertNotRaw(t *testing.T, detail string) {
	t.Helper()
	if f.rawMark != "" {
		assert.NotContains(t, detail, f.rawMark, "no reason renders an identifier raw")
	}
}

// unquoteName reverses quoteName for one name without escapes, the way
// PostgreSQL reads a quoted identifier.
func unquoteName(quoted string) (string, error) {
	inner, ok := strings.CutPrefix(quoted, `"`)
	if !ok {
		return "", errors.New("no opening quote")
	}
	inner, ok = strings.CutSuffix(inner, `"`)
	if !ok {
		return "", errors.New("no closing quote")
	}
	if strings.Contains(strings.ReplaceAll(inner, `""`, ""), `"`) {
		return "", errors.New("an embedded quote is not doubled")
	}
	return strings.ReplaceAll(inner, `""`, `"`), nil
}

func TestUnquoteNameRoundTrips(t *testing.T) {
	for _, name := range []string{"users", `a"b`, `""`, `back\slash`} {
		got, err := unquoteName(quoteName(name))
		require.NoError(t, err)
		assert.Equal(t, name, got)
	}
	_, err := unquoteName(`"a"b"`)
	require.Error(t, err)
}

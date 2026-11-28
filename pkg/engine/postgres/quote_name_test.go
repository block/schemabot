package postgres

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A name in a reason reads the way PostgreSQL quotes it in SQL, so an
// operator can paste it into a statement: an embedded double quote is
// doubled and a backslash stays a backslash. A name holding a character that
// does not print renders in the U& escape form, so the reason stays one
// readable line and the name still reads back as itself.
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
		"qualified with escape":  {parts: []string{"public", "a\nb"}, want: `"public".U&"a\000ab"`},
		"unicode":                {parts: []string{"café"}, want: `"café"`},
		"newline":                {parts: []string{"a\nb"}, want: `U&"a\000ab"`},
		"newline and backslash":  {parts: []string{"a\\b\n"}, want: `U&"a\\b\000a"`},
		"newline and quote":      {parts: []string{"a\"\n"}, want: `U&"a""\000a"`},
		"zero-width space":       {parts: []string{"a\u200bb"}, want: `U&"a\200bb"`},
		"bidi override":          {parts: []string{"a\u202eb"}, want: `U&"a\202eb"`},
		"line separator":         {parts: []string{"a\u2028b"}, want: `U&"a\2028b"`},
		"paragraph separator":    {parts: []string{"a\u2029b"}, want: `U&"a\2029b"`},
		"no-break space":         {parts: []string{"a\u00a0b"}, want: `U&"a\00a0b"`},
		"beyond U+FFFF":          {parts: []string{"a\U000e0001b"}, want: `U&"a\+0e0001b"`},
		"byte that is not UTF-8": {parts: []string{"caf\xe9"}, want: `U&"caf\xe9"`},
		"empty":                  {parts: []string{""}, want: `""`},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, quoteName(tc.parts...))
		})
	}
}

// A name holding a character that does not print never renders the same as
// a name holding the backslash text of its escape, so a reason cannot show
// the reviewer a different object from the one the statement touches.
func TestQuoteNameKeepsEscapedNamesApartFromBackslashNames(t *testing.T) {
	for printing, unprintable := range map[string]string{
		`a\nb`:     "a\nb",
		`a\000ab`:  "a\nb",
		`a\u200bb`: "a\u200bb",
		`caf\xe9`:  "caf\xe9",
	} {
		assert.NotEqual(t, quoteName(printing), quoteName(unprintable), "%q and %q", printing, unprintable)
	}
}

// The escape form takes at most five bytes per byte of the name, so the
// widest legal name is one made only of single-byte control characters.
func TestQuoteNameWidthBound(t *testing.T) {
	for _, name := range []string{
		"users", `"`, strings.Repeat(`"`, maxIdentifierLength), `\`, "\x01", "\x7f", "\u0085", "\xff", "é", "\u200b", "a\tb", "\U000e0001",
	} {
		assert.LessOrEqual(t, len(quoteName(name)), len(widestIdentifierRendering(len(name))), "%q", name)
	}
	assert.Equal(t, widestIdentifierRendering(maxIdentifierLength), quoteName(strings.Repeat("\x01", maxIdentifierLength)))
}

// widestIdentifierRendering is the rendering of a name of n control
// characters, the widest a name of n bytes has.
func widestIdentifierRendering(n int) string {
	return `U&"` + strings.Repeat(`\0001`, n) + `"`
}

// identifierFixture is a legal identifier the width sweeps render, with
// what tells a quoted rendering of it from a raw one.
type identifierFixture struct {
	name    string
	ident   string
	rawMark string
}

// identifierFixtures returns the spellings the width sweeps run. The widest
// is all control characters, each of which the escape form writes as five
// bytes, so its quoted form is the widest a legal name has. The doubling
// spelling is all double quotes, the widest a name renders without the
// escape form. The raw probe alternates a letter
// and a double quote: quoting doubles every quote, so a quoted rendering,
// whole or cut, never holds a letter, one quote, and a letter in a row, and
// a raw rendering always does.
func identifierFixtures() []identifierFixture {
	return []identifierFixture{
		{name: "widest spelling", ident: strings.Repeat("\x01", maxIdentifierLength), rawMark: "\x01"},
		{name: "doubling spelling", ident: strings.Repeat(`"`, maxIdentifierLength)},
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

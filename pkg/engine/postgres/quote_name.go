package postgres

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// quoteName renders an identifier the way PostgreSQL quotes one, so a name
// in a reason reads as it would in SQL and pastes back as the same name:
// wrapped in double quotes, with an embedded double quote doubled and a
// backslash left as written. Several parts render as a qualified name, each
// part quoted and joined by a dot.
//
// A part holding a character that does not print, such as a control
// character, a line separator, a zero-width space or a bidi override,
// renders in PostgreSQL's Unicode escape form instead, so the reason stays
// on one visible line and still names that exact identifier: U& before the
// opening quote, each such character as a backslash and four hex digits, or
// a backslash, a plus and six for one beyond U+FFFF, and a literal
// backslash doubled. The column a<LF>b renders U&"a\000ab", which never
// reads the same as the column holding a backslash and an n, "a\nb". A byte
// that is not valid UTF-8 has no Unicode escape and renders as \x and its
// two hex digits, which PostgreSQL refuses instead of reading it as another
// name.
//
// The escape form takes up to five bytes per byte of the name. Every
// rendering that must fit a byte budget either measures the rendered names
// against its room or cuts them with boundedQuote, so no budget relies on a
// fixed widening.
func quoteName(parts ...string) string {
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte('.')
		}
		if hasUnprintable(part) {
			writeUnicodeEscapedName(&b, part, false)
			continue
		}
		b.WriteByte('"')
		b.WriteString(strings.ReplaceAll(part, `"`, `""`))
		b.WriteByte('"')
	}
	return b.String()
}

// writeUnicodeEscapedName writes part as a U&"..." quoted identifier. With
// escapeSpaces, each space is written as \0020 too, for a surface that
// collapses a run of spaces and would otherwise name a different object.
func writeUnicodeEscapedName(b *strings.Builder, part string, escapeSpaces bool) {
	b.WriteString(`U&"`)
	for len(part) > 0 {
		r, size := utf8.DecodeRuneInString(part)
		switch {
		case r == utf8.RuneError && size == 1:
			fmt.Fprintf(b, `\x%02x`, part[0])
		case r == '"':
			b.WriteString(`""`)
		case r == '\\':
			b.WriteString(`\\`)
		case escapeSpaces && r == ' ':
			b.WriteString(`\0020`)
		case !strconv.IsPrint(r) && r <= 0xFFFF:
			fmt.Fprintf(b, `\%04x`, r)
		case !strconv.IsPrint(r):
			fmt.Fprintf(b, `\+%06x`, r)
		default:
			b.WriteString(part[:size])
		}
		part = part[size:]
	}
	b.WriteByte('"')
}

// hasUnprintable reports whether s holds a character that does not print or
// a byte that is not valid UTF-8, which a plain quoted name or a standard
// string constant could only carry raw.
func hasUnprintable(s string) bool {
	for len(s) > 0 {
		r, size := utf8.DecodeRuneInString(s)
		if r == utf8.RuneError && size == 1 || !strconv.IsPrint(r) {
			return true
		}
		s = s[size:]
	}
	return false
}

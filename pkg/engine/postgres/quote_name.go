package postgres

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// quoteName renders an identifier the way PostgreSQL quotes one, so a name
// in a reason reads exactly as it would in SQL: wrapped in double quotes,
// with an embedded double quote doubled and a backslash left as written.
// Several parts render as a qualified name, each part quoted and joined by
// a dot.
//
// Two departures keep the reason on one visible line: a character that
// does not print, such as a control character, a line separator, a
// zero-width space or a bidi override, renders as its Go escape, such as
// \n, \u2028, \u200b or \u202e, and a byte that is not valid UTF-8 renders as \x and its two hex
// digits. With them a rendering is never wider than strconv.Quote's, so the
// byte budgets that bound a quoted name still hold.
func quoteName(parts ...string) string {
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteByte('"')
		for len(part) > 0 {
			r, size := utf8.DecodeRuneInString(part)
			switch {
			case r == utf8.RuneError && size == 1:
				fmt.Fprintf(&b, `\x%02x`, part[0])
			case r == '"':
				b.WriteString(`""`)
			case !strconv.IsPrint(r):
				quoted := fmt.Sprintf("%q", string(r))
				b.WriteString(quoted[1 : len(quoted)-1])
			default:
				b.WriteString(part[:size])
			}
			part = part[size:]
		}
		b.WriteByte('"')
	}
	return b.String()
}

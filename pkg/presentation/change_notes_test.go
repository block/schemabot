package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestChangeNoteLineKeepsTheSpacesOfAQuotedIdentifier(t *testing.T) {
	assert.Equal(t, `-- rebuilds invalid index "app"."events  name_key": once no build is running on it, drops the invalid copy and builds it again`,
		ChangeNoteLine(`rebuilds invalid index "app"."events  name_key": once no build is running on it, drops the invalid copy and builds it again`))
}

func TestChangeNoteLineKeepsANoteOnOneLine(t *testing.T) {
	for _, lineBreak := range []string{"\n", "\r\n", "\r", "\v", "\f", "\u0085", "\u2028", "\u2029"} {
		assert.Equal(t, `-- the build fails while rows repeat its key ("a b")`,
			ChangeNoteLine(`the build fails while rows repeat its key ("a`+lineBreak+`b")`), "%q", lineBreak)
	}
}

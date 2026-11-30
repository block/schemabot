package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/glyph"
)

func TestStatementCalloutsPutTheCatalogOnlyLabelBeforeTheNotes(t *testing.T) {
	assert.Equal(t, []string{
		glyph.Info + " Changes the catalog only; no table rewrite.",
		glyph.Info + " The build fails while rows repeat its key (`name`).",
	}, StatementCallouts(true, []string{"The build fails while rows repeat its key (`name`)."}))
	assert.Empty(t, StatementCallouts(false, nil))
}

// A statement's first note leads the callout and each later note is a
// bullet beneath it, so one statement's notes read as one callout.
func TestStatementCalloutsListLaterNotesBeneathTheFirst(t *testing.T) {
	assert.Equal(t, []string{
		glyph.Info + " Rebuilds invalid index `app.events_name_key`:",
		"- Once no build is running on it, the apply drops the invalid copy and builds it again.",
		"- The build fails while rows repeat its key (`name`).",
	}, StatementCallouts(false, []string{
		"Rebuilds invalid index `app.events_name_key`:",
		"Once no build is running on it, the apply drops the invalid copy and builds it again.",
		"The build fails while rows repeat its key (`name`).",
	}))
}

func TestStatementCalloutsKeepTheSpacesOfAQuotedIdentifier(t *testing.T) {
	note := "Rebuilds invalid index `app.\"events  name_key\"`:"
	assert.Equal(t, []string{glyph.Info + " " + note}, StatementCallouts(false, []string{note}))
}

func TestStatementCalloutsKeepANoteOnOneLine(t *testing.T) {
	for _, lineBreak := range []string{"\n", "\r\n", "\r", "\v", "\f", "\u0085", " ", " "} {
		assert.Equal(t, []string{glyph.Info + " The build fails while rows repeat its key (`a b`)."},
			StatementCallouts(false, []string{"The build fails while rows repeat its key (`a" + lineBreak + "b`)."}), "%q", lineBreak)
	}
}

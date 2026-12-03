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

// A note's first line leads its callout and each later line is a bullet
// beneath it.
func TestStatementCalloutsListANotesDetailsBeneathItsHeading(t *testing.T) {
	assert.Equal(t, []string{
		glyph.Info + " Rebuilds invalid index `app.events_name_key`:",
		"- Once no build is running on it, the apply drops the invalid copy and builds it again.",
		"- The build fails while rows repeat its key (`name`).",
	}, StatementCallouts(false, []string{
		"Rebuilds invalid index `app.events_name_key`:\n" +
			"Once no build is running on it, the apply drops the invalid copy and builds it again.\r\n" +
			"The build fails while rows repeat its key (`name`).\n",
	}))
}

// Each note is a callout of its own, so a second note about the statement
// leads its own line rather than reading as a detail of the first.
func TestStatementCalloutsKeepEachNoteItsOwnCallout(t *testing.T) {
	assert.Equal(t, []string{
		glyph.Info + " Rebuilds invalid index `app.events_name_key`:",
		"- Once no build is running on it, the apply drops the invalid copy and builds it again.",
		glyph.Info + " Takes a lock on `app.events` while it swaps the index in.",
	}, StatementCallouts(false, []string{
		"Rebuilds invalid index `app.events_name_key`:\nOnce no build is running on it, the apply drops the invalid copy and builds it again.",
		"Takes a lock on `app.events` while it swaps the index in.",
	}))
}

func TestStatementCalloutsKeepTheSpacesOfAQuotedIdentifier(t *testing.T) {
	note := "Rebuilds invalid index `app.\"events  name_key\"`:"
	assert.Equal(t, []string{glyph.Info + " " + note}, StatementCallouts(false, []string{note}))
}

// A character other than a line feed that ends a line becomes a space, so
// each line of a note stays on its one line.
func TestStatementCalloutsKeepEachLineOnOneLine(t *testing.T) {
	for _, lineBreak := range []string{"\r", "\v", "\f", "\u0085", " ", " "} {
		assert.Equal(t, []string{glyph.Info + " The build fails while rows repeat its key (`a b`)."},
			StatementCallouts(false, []string{"The build fails while rows repeat its key (`a" + lineBreak + "b`)."}), "%q", lineBreak)
	}
}

// A change whose steps all touch only the catalog is labelled once. A change
// with a step that does not is not labelled, and a note several steps report
// shows once.
func TestChangeCalloutsLabelAndNoteAChangeOnce(t *testing.T) {
	assert.Equal(t, []string{glyph.Info + " Changes the catalog only; no table rewrite."},
		ChangeCallouts([]ChangeStep{{CatalogOnly: true}, {CatalogOnly: true}}))

	scan := "Scans the table once to check its existing rows."
	assert.Equal(t, []string{glyph.Info + " " + scan}, ChangeCallouts([]ChangeStep{
		{CatalogOnly: true},
		{Notes: []string{scan}},
		{CatalogOnly: true, Notes: []string{scan}},
	}))

	assert.Empty(t, ChangeCallouts(nil))
}

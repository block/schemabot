package engine

import "strings"

// invalidIndexRebuildNotePrefix starts the first line of the note an engine
// attaches to a statement that rebuilds an invalid index.
const invalidIndexRebuildNotePrefix = "Rebuilds invalid index "

// InvalidIndexRebuildNoteHeading is the first line of the note an engine
// attaches to a statement that rebuilds an invalid index, which tells the
// reviewer the create replaces an index an unfinished build left behind. index
// is the index's name as the note shows it. The note's author builds the line
// with this, and the control plane finds the note with IsInvalidIndexRebuildNote,
// so the text that names the note and the test for it change together.
func InvalidIndexRebuildNoteHeading(index string) string {
	return invalidIndexRebuildNotePrefix + index + ":"
}

// IsInvalidIndexRebuildNote reports whether note is the invalid-index rebuild
// note an engine attached to a statement. The control plane withholds it while
// an apply runs on the database, since that apply may be the one building the
// index.
func IsInvalidIndexRebuildNote(note string) bool {
	return strings.HasPrefix(note, invalidIndexRebuildNotePrefix)
}

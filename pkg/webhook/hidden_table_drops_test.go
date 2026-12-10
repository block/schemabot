package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
)

func TestParseHiddenTableDropCommand(t *testing.T) {
	parser := NewCommandParser()
	got := parser.ParseCommand("schemabot apply -d commerce -e staging --target eu --drop-hidden-tables=_old,_OLD,_old --allow-unsafe")
	assert.True(t, got.Found)
	assert.True(t, got.AllowUnsafe)
	assert.Equal(t, "eu", got.Target)
	assert.Equal(t, []string{"_OLD", "_old"}, got.DropHiddenTables)
}

func TestParseHiddenTableDropRejectsMalformedOrUnscopedCommands(t *testing.T) {
	parser := NewCommandParser()
	for _, command := range []string{
		"plan -e staging --drop-hidden-tables _old",
		"plan -d commerce --drop-hidden-tables _old",
		"plan -e staging -d commerce --drop-hidden-tables",
		"plan -e staging -d commerce --drop-hidden-tables _old,",
		"plan -e staging -d commerce --drop-hidden-tables _old.*",
		"plan -e staging -d commerce --drop-hidden-tables orders._old",
		"plan -e staging -d commerce --drop-hidden-tables _old --drop-hidden-tables _older",
		"apply-confirm -e staging -d commerce --drop-hidden-tables _old",
	} {
		t.Run(command, func(t *testing.T) {
			result := parser.ParseCommand("schemabot " + command)
			assert.False(t, result.Found)
			assert.False(t, result.MissingEnv)
		})
	}
}

func TestHiddenTableDropPreviewMatchesOnlyTheReviewedScope(t *testing.T) {
	posted := time.Now()
	shown := &storage.Plan{ID: 1, PlanIdentifier: "shown", PostingAt: &posted, HeadSHA: "head"}
	shown.Namespaces = map[string]*storage.NamespacePlanData{"commerce": {DropHiddenTables: []string{"_old"}}}
	apply := *shown
	apply.ID, apply.PlanIdentifier = 2, "apply"
	assert.True(t, showsTheSameChangeAs(shown, &apply))

	apply.HeadSHA = "new-head"
	assert.False(t, showsTheSameChangeAs(shown, &apply))
	apply.HeadSHA = shown.HeadSHA
	apply.NarrowedTo = "east/commerce"
	assert.False(t, showsTheSameChangeAs(shown, &apply))
	apply.NarrowedTo = ""
	apply.Namespaces = map[string]*storage.NamespacePlanData{"commerce": {DropHiddenTables: []string{"_new"}}}
	assert.False(t, showsTheSameChangeAs(shown, &apply))
	apply.Namespaces = nil
	assert.False(t, showsTheSameChangeAs(shown, &apply))
}

func TestParseHiddenTableDropWithQuotedName(t *testing.T) {
	parser := NewCommandParser()
	for _, command := range []string{
		`schemabot plan -d commerce -e staging --drop-hidden-tables "_first name,_with \"quotes\""`,
		`schemabot plan -d commerce -e staging --drop-hidden-tables="_first name,_with \"quotes\""`,
	} {
		result := parser.ParseCommand(command)
		assert.True(t, result.Found)
		assert.Equal(t, []string{"_first name", `_with "quotes"`}, result.DropHiddenTables)
	}
}

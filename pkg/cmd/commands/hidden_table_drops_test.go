package commands

import (
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHiddenTableDropFlag(t *testing.T) {
	var cli struct {
		Plan PlanCmd `cmd:""`
	}
	parser, err := kong.New(&cli)
	require.NoError(t, err)
	_, err = parser.Parse([]string{"plan", "-e", "staging", "--drop-hidden-tables", "_old,_OLD,_old"})
	require.NoError(t, err)
	assert.Equal(t, hiddenTableDropList{"_OLD", "_old"}, cli.Plan.DropHiddenTables)
}

func TestHiddenTableDropFlagRejectsEmptyAndRepeatedLists(t *testing.T) {
	for _, flags := range [][]string{
		{"--drop-hidden-tables", ""},
		{"--drop-hidden-tables", "_old,"},
		{"--drop-hidden-tables", "_old", "--drop-hidden-tables", "_older"},
	} {
		var cli struct {
			Plan PlanCmd `cmd:""`
		}
		parser, err := kong.New(&cli)
		require.NoError(t, err)
		_, err = parser.Parse(append([]string{"plan", "-e", "staging"}, flags...))
		require.Error(t, err)
	}
}

package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A namespace an entry removed by directory, one the primary target reports,
// and one another target reports are each listed once, in name order.
func TestExcludedNamespaces(t *testing.T) {
	assert.Equal(t, []string{"ns58", "ns85", "scratch"},
		ExcludedNamespaces([]string{"scratch"}, []string{"ns85"}, []string{"ns58", "ns85"}))
	assert.Equal(t, []string{"scratch"}, ExcludedNamespaces([]string{"scratch"}))
	assert.Empty(t, ExcludedNamespaces(nil, nil))
}

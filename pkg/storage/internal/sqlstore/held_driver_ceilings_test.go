package sqlstore

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The ceilings a claim tries before the server's cap: one above each number of
// drivers an apply holds, starting from none, and each below the cap.
func TestHeldDriverCeilings(t *testing.T) {
	for _, tc := range []struct {
		name   string
		levels []int
		max    int
		want   []int
	}{
		{name: "no apply holds a driver", levels: nil, max: 4, want: nil},
		{name: "one apply holds some", levels: []int{3}, max: 4, want: []int{1}},
		{name: "several levels below the cap", levels: []int{1, 2, 5}, max: 16, want: []int{1, 2, 3, 6}},
		{name: "levels at or above the cap", levels: []int{3, 4, 6}, max: 4, want: []int{1}},
		{name: "a cap of one", levels: []int{1}, max: 1, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, heldDriverCeilings(tc.levels, tc.max))
		})
	}
}

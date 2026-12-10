package tern

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A plan is cancelled only when its caller cancelled it and the failure is
// that cancellation. A plan that ran out of time, or that failed on its own
// after its context ended, is a failure the data plane logs at error.
func TestPlanCancelled(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithTimeout(t.Context(), 0)
	defer cancelExpired()
	<-expired.Done()

	cases := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{"the caller cancelled the plan", cancelled, fmt.Errorf("load schema: %w", context.Canceled), true},
		{"the plan ran out of time", expired, fmt.Errorf("load schema: %w", context.DeadlineExceeded), false},
		{"the engine failed after the caller cancelled", cancelled, errors.New("Error 1146: Table 'users' doesn't exist"), false},
		{"a cancellation error on a live plan", t.Context(), fmt.Errorf("load schema: %w", context.Canceled), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, planCancelled(tc.ctx, tc.err))
		})
	}
}

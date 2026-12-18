package api

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
)

// Shutdown cancels the driver context, which also fails the write of a
// finished drive's result to its apply_operation. The claim is handed back and
// the next driver records it, so that write logs at info. A write that fails
// while the driver is still running is a real failure and logs at error.
func TestLogOperationResultNotRecorded(t *testing.T) {
	shutDown, cancel := context.WithCancel(t.Context())
	cancel()

	cases := []struct {
		name      string
		ctx       context.Context
		wantLevel string
	}{
		{"shutdown cancelled the driver", shutDown, "level=INFO"},
		{"storage failed while the driver runs", t.Context(), "level=ERROR"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &Service{}
			logs := captureLogs(svc)
			attrs := append((&storage.Apply{ApplyIdentifier: "apply-3703"}).LogAttrs(), "operation_deployment", "cake")
			svc.logOperationResultNotRecorded(tc.ctx, attrs, fmt.Errorf("mark apply_operation: %w", context.Canceled))
			assert.Contains(t, logs.String(), tc.wantLevel)
			assert.Contains(t, logs.String(), "operation_deployment=cake")
		})
	}
}

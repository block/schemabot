package api

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
)

// failingTaskStore fails the task read that records a drive's result on its
// apply_operation, with the context's error once the context is cancelled.
type failingTaskStore struct {
	storage.TaskStore
}

func (s *failingTaskStore) GetByApplyOperationID(ctx context.Context, _ int64) ([]*storage.Task, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, errors.New("storage unavailable")
}

// A finished drive cannot write its result to its apply_operation row. When
// shutdown cancelled the driver, the claim is handed back and the next driver
// records the result, so the write logs at warn. When storage failed while the
// driver runs, it logs at error. Either way the drive stops before deriving
// the parent apply from an unrecorded operation.
func TestRecordOperationResultWhenTheWriteFails(t *testing.T) {
	shutDown, cancel := context.WithCancel(t.Context())
	cancel()

	cases := []struct {
		name      string
		ctx       context.Context
		wantLevel string
	}{
		{"shutdown cancelled the driver", shutDown, "level=WARN"},
		{"storage failed while the driver runs", t.Context(), "level=ERROR"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := New(&mockStorageWithTasksAndOperations{tasks: &failingTaskStore{}, applyOps: &markFailedRecordingApplyOperationStore{}}, testServerConfig(), nil, slog.Default())
			logs := captureLogs(svc)
			apply := &storage.Apply{ApplyIdentifier: "apply-3703"}
			op := &storage.ApplyOperation{ID: 9, Deployment: "cake"}

			assert.False(t, svc.recordOperationResult(tc.ctx, 1, apply, op))
			assert.Contains(t, logs.String(), tc.wantLevel)
			assert.Contains(t, logs.String(), "apply_id=apply-3703")
			assert.Contains(t, logs.String(), "operation_deployment=cake")
		})
	}
}

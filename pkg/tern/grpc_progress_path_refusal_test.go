package tern

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

func TestIsTerminalRemoteProgressError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "not a status error", err: errors.New("connection reset"), want: false},
		{name: "invalid argument", err: status.Error(codes.InvalidArgument, "bad apply id"), want: true},
		{name: "already exists", err: status.Error(codes.AlreadyExists, "exists"), want: true},
		{name: "failed precondition", err: status.Error(codes.FailedPrecondition, "precondition"), want: true},
		{name: "out of range", err: status.Error(codes.OutOfRange, "range"), want: true},
		{name: "data loss", err: status.Error(codes.DataLoss, "lost"), want: true},
		{name: "permission denied", err: status.Error(codes.PermissionDenied, "rbac"), want: false},
		{name: "unauthenticated", err: status.Error(codes.Unauthenticated, "certificate expired"), want: false},
		{name: "unimplemented", err: status.Error(codes.Unimplemented, "unknown service"), want: false},
		{name: "unavailable", err: status.Error(codes.Unavailable, "restarting"), want: false},
		{name: "not found", err: status.Error(codes.NotFound, "missing"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, isTerminalRemoteProgressError(tt.err))
		})
	}
}

// One progress answer is refused by the path to the data plane, such as an expired
// certificate or a mesh policy change, and the next answer is healthy. The refusal
// says nothing about the remote apply, so the apply keeps being driven and completes.
func TestGRPCClient_ProgressPollRidesOutPathRefusals(t *testing.T) {
	for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented} {
		t.Run(code.String(), func(t *testing.T) {
			server := &capturingTernServer{
				progressErrSequence: []error{status.Error(code, "refused on the way to the data plane")},
				progressTables: []*ternv1.TableProgress{{
					Namespace:       "default",
					TableName:       "users",
					Status:          state.Task.Completed,
					PercentComplete: 100,
				}},
			}
			client, cleanup := testCapturingGRPCClient(t, server)
			defer cleanup()

			apply := &storage.Apply{
				ID:              28,
				ApplyIdentifier: "apply-path-refusal-blip",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Deployment:      "us-west",
				Environment:     "staging",
				ExternalID:      "remote-path-refusal-blip",
				State:           state.Apply.Running,
			}
			storedApply := *apply
			task := &storage.Task{
				ID:             34,
				TaskIdentifier: "task-path-refusal-blip",
				ApplyID:        apply.ID,
				Namespace:      "default",
				TableName:      "users",
				State:          state.Task.Running,
			}
			client.storage = &mockStorage{
				applies: &mockApplyStore{apply: &storedApply},
				tasks:   &mockTaskStore{tasks: []*storage.Task{task}},
				logs:    &mockApplyLogStore{},
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.NoError(t, client.pollForCompletion(ctx, apply, false, wholeApplyTaskScope(), false))

			assert.Equal(t, state.Apply.Completed, apply.State)
			assert.Equal(t, state.Task.Completed, task.State)
		})
	}
}

// Every progress answer is refused as unauthenticated, as when a certificate has
// expired. The drive counts the refusals toward the consecutive error limit and
// settles the apply as failed_retryable so an operator can retry it, instead of
// recording a permanent failure while the remote apply keeps running.
func TestGRPCClient_ProgressPollRepeatedPathRefusalsPauseApply(t *testing.T) {
	server := &capturingTernServer{
		progressErr: status.Error(codes.Unauthenticated, "certificate expired"),
	}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()

	apply := &storage.Apply{
		ID:              29,
		ApplyIdentifier: "apply-path-refusal-streak",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Deployment:      "us-west",
		Environment:     "staging",
		ExternalID:      "remote-path-refusal-streak",
		State:           state.Apply.Running,
	}
	task := &storage.Task{
		ID:             35,
		TaskIdentifier: "task-path-refusal-streak",
		ApplyID:        apply.ID,
		TableName:      "users",
		State:          state.Task.Running,
	}
	client.storage = &mockStorage{
		applies: &mockApplyStore{apply: apply},
		tasks:   &mockTaskStore{tasks: []*storage.Task{task}},
		logs:    &mockApplyLogStore{},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	err := client.pollForCompletion(ctx, apply, false, wholeApplyTaskScope(), false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "certificate expired")

	assert.Equal(t, state.Apply.FailedRetryable, apply.State)
	assert.Contains(t, apply.ErrorMessage, "remote progress polling failed after 10 consecutive errors")
	assert.Equal(t, state.Task.FailedRetryable, task.State)
	assert.Nil(t, apply.CompletedAt)
}

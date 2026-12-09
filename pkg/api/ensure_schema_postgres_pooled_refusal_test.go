package api

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/block/pg-sprite/pkg/dbconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	postgresengine "github.com/block/schemabot/pkg/engine/postgres"
	"github.com/block/schemabot/pkg/namedlock"
)

// The engine finds a transaction-mode pooler in two ways, a lock or a session
// setting that does not survive. Either one, reported while planning or
// applying the storage schema, gives the operator the same storage refusal the
// bootstrap's own probe gives, so the refusal does not depend on which check
// happened to see the pooler first.
func TestPooledStorageErrorReadsAsTheStorageRefusal(t *testing.T) {
	for _, sentinel := range []error{dbconn.ErrNoSessionAffinity, dbconn.ErrSessionSettingsDiscarded} {
		t.Run(sentinel.Error(), func(t *testing.T) {
			cause := fmt.Errorf("plan PostgreSQL database %q: %w", "schemabot", sentinel)
			require.True(t, postgresengine.IsPooledTargetRefusal(cause))

			err := pooledStorageError("schemabot", cause)
			assert.ErrorIs(t, err, namedlock.ErrNoSessionAffinity)
			assert.ErrorIs(t, err, sentinel, "the engine's finding stays in the chain for the logs")
			assert.Contains(t, err.Error(), `refusing to bootstrap storage database "schemabot"`)
			assert.Contains(t, err.Error(), "direct session endpoint")
		})
	}
	assert.False(t, postgresengine.IsPooledTargetRefusal(fmt.Errorf("plan: %w", dbconn.ErrStartupParameterRefused)),
		"a pooler that refuses a startup parameter is a different fault")
}

// pooledProgressEngine accepts every run and then reports it failed because
// its connection did not keep one session, as the engine does when its
// executor finds a pooler after the plan passed.
type pooledProgressEngine struct {
	engine.Engine
}

func (e *pooledProgressEngine) Apply(context.Context, *engine.ApplyRequest) (*engine.ApplyResult, error) {
	return &engine.ApplyResult{Accepted: true}, nil
}

func (e *pooledProgressEngine) Progress(context.Context, *engine.ProgressRequest) (*engine.ProgressResult, error) {
	return &engine.ProgressResult{
		State:             engine.StateFailed,
		ErrorMessage:      "the target connection does not keep one session",
		NoSessionAffinity: true,
	}, nil
}

// A pooler the engine finds only while it applies a storage run reaches the
// bootstrap as a progress result, not as an error from a call. The apply step
// keeps that classification in the error it returns, so the bootstrap gives
// the same storage refusal it gives for a pooler found any other way.
func TestApplyStorageConvergenceRunKeepsAPoolerFoundDuringTheRun(t *testing.T) {
	runs := storageConvergenceRuns([]engine.SchemaChange{{
		Namespace: "schemabot",
		TableChanges: []engine.TableChange{{
			Table: "tasks", Operation: ddl.StatementCreateTable,
			DDL: "CREATE TABLE tasks (id bigint PRIMARY KEY)",
		}},
	}})
	require.Len(t, runs, 1)

	err := applyStorageConvergenceRun(t.Context(), &pooledProgressEngine{}, closedPortDSN, runs[0],
		ensureSchemaOptions{convergenceTimeout: time.Minute}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.Error(t, err)
	assert.ErrorIs(t, err, engine.ErrNoSessionAffinity)
	require.True(t, postgresengine.IsPooledTargetRefusal(err))

	refusal := pooledStorageError("schemabot", err)
	assert.ErrorIs(t, refusal, namedlock.ErrNoSessionAffinity)
	assert.Contains(t, refusal.Error(), "direct session endpoint")
}

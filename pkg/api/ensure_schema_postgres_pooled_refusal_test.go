package api

import (
	"fmt"
	"testing"

	"github.com/block/pg-sprite/pkg/dbconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

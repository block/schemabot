//go:build integration

package postgres

import (
	"errors"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A target DSN that reaches PostgreSQL through a transaction-mode PgBouncer
// cannot keep the session SchemaBot sets its lock and statement timeouts on.
// Plan and pull both refuse it before reading the schema, with a refusal that
// names the endpoint to use instead and carries nothing from the connection
// error, so the pooler's host stays out of what the owner reads. The same
// database reached directly plans and pulls.
func TestEngineRefusesATargetBehindATransactionPooler(t *testing.T) {
	const database = "pooled_target"
	pooledDSN, directDSN := testutil.StartPostgresBehindPgBouncerIgnoring(t, database, testutil.PgBouncerTransactionPooling,
		"extra_float_digits,lock_timeout,statement_timeout")
	pooled, err := url.Parse(pooledDSN)
	require.NoError(t, err)
	files := schema.SchemaFiles{"public": {Files: map[string]string{"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);"}}}

	assertRefused := func(t *testing.T, err error) {
		t.Helper()
		refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
		require.True(t, ok, "want a refusal, got %v", err)
		text, quotesRepository := refusal.AuthoredText()
		assert.Equal(t, pooledTargetRefusal, text)
		assert.False(t, quotesRepository)
		assert.NotContains(t, text, pooled.Hostname())
	}

	t.Run("plan", func(t *testing.T) {
		_, err := New().Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: pooledDSN}})
		assertRefused(t, err)

		_, err = New().Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: directDSN}})
		require.NoError(t, err)
	})
	t.Run("pull", func(t *testing.T) {
		pull := &ternv1.PullSchemaRequest{Database: database, Type: "postgres", Environment: "test", Namespace: "public"}
		_, err := NewForTarget(0, 0, database, &engine.Credentials{DSN: pooledDSN}).PullSchema(t.Context(), pull)
		assertRefused(t, err)

		_, err = NewForTarget(0, 0, database, &engine.Credentials{DSN: directDSN}).PullSchema(t.Context(), pull)
		require.NoError(t, err)
	})
}

// A session-mode PgBouncer gives each client connection one backend for its
// lifetime, so the session settings stay where SchemaBot set them. Once its
// ignore_startup_parameters lists the settings SchemaBot sends at login, a
// target reached through it plans and pulls like a direct connection.
func TestEnginePlansAndPullsATargetBehindASessionPooler(t *testing.T) {
	const database = "session_pooled_target"
	pooledDSN, _ := testutil.StartPostgresBehindPgBouncerIgnoring(t, database, testutil.PgBouncerSessionPooling,
		"extra_float_digits,lock_timeout,statement_timeout")
	files := schema.SchemaFiles{"public": {Files: map[string]string{"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);"}}}

	plan, err := New().Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: pooledDSN}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	assert.Equal(t, "accounts", plan.Changes[0].TableChanges[0].Table)

	_, err = NewForTarget(0, 0, database, &engine.Credentials{DSN: pooledDSN}).PullSchema(t.Context(),
		&ternv1.PullSchemaRequest{Database: database, Type: "postgres", Environment: "test", Namespace: "public"})
	require.NoError(t, err)
}

// A PgBouncer with its default ignore_startup_parameters refuses the lock and
// statement timeouts SchemaBot sends at login, in session mode and in
// transaction mode alike, before SchemaBot can tell the two apart. Plan and
// pull both refuse the target with text that names the settings a
// session-mode pooler needs and the endpoint a transaction-mode one needs, so
// the owner behind a transaction-mode pooler is not sent to edit the list
// only to meet the next refusal. Nothing from the connection error is shown,
// so the pooler's host stays out of what the owner reads.
func TestEngineNamesTheSettingsASessionPoolerRefuses(t *testing.T) {
	for _, tc := range []struct {
		name     string
		database string
		mode     testutil.PgBouncerPoolMode
	}{
		{name: "session mode", database: "session_pooled_default_target", mode: testutil.PgBouncerSessionPooling},
		{name: "transaction mode", database: "transaction_pooled_default_target", mode: testutil.PgBouncerTransactionPooling},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pooledDSN, _ := testutil.StartPostgresBehindPgBouncerIgnoring(t, tc.database, tc.mode, "extra_float_digits")
			pooled, err := url.Parse(pooledDSN)
			require.NoError(t, err)
			files := schema.SchemaFiles{"public": {Files: map[string]string{"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);"}}}

			assertRefused := func(t *testing.T, err error) {
				t.Helper()
				refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
				require.True(t, ok, "want a refusal, got %v", err)
				text, _ := refusal.AuthoredText()
				assert.Equal(t, refusedStartupParameterRefusal, text)
				assert.NotContains(t, text, pooled.Hostname())
			}

			_, err = New().Plan(t.Context(), &engine.PlanRequest{Database: tc.database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: pooledDSN}})
			assertRefused(t, err)

			_, err = NewForTarget(0, 0, tc.database, &engine.Credentials{DSN: pooledDSN}).PullSchema(t.Context(),
				&ternv1.PullSchemaRequest{Database: tc.database, Type: "postgres", Environment: "test", Namespace: "public"})
			assertRefused(t, err)
		})
	}
}

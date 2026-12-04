//go:build integration

package tern

import (
	"log/slog"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/testutil"
)

// A Supabase-shaped database keeps its users in the platform's auth schema,
// and public.profiles references them. The profiles schema file leaves the key
// out. The plan drops the key as an unsafe change that names the key and the
// table it references, says what stops being checked, and says how to keep it.
// An apply without the unsafe opt-in is refused, and the key stays on the
// table.
func TestLocalClientPostgresDropOfAKeyIntoAnUnmanagedSchemaNeedsTheUnsafeOptIn(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	const database = "drop_unmanaged_fk"
	_, storageDSN := setupMySQLContainer(t)
	setupStorageSchema(t, storageDSN)
	cleanupTasks(t, storageDSN)
	targetDSN, targetDB := testutil.StartSharedPostgres(t, database)
	_, err := targetDB.ExecContext(t.Context(), `
		CREATE SCHEMA auth;
		CREATE TABLE auth.users (id uuid PRIMARY KEY);
		CREATE TABLE public.profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL REFERENCES auth.users (id))`)
	require.NoError(t, err)

	stor := createStorage(t, storageDSN)
	defer utils.CloseAndLog(stor)
	client, err := NewLocalClient(LocalConfig{
		Database:  database,
		Type:      storage.DatabaseTypePostgres,
		TargetDSN: targetDSN,
	}, stor, slog.Default())
	require.NoError(t, err)
	defer utils.CloseAndLog(client)

	plan, err := client.Plan(t.Context(), &ternv1.PlanRequest{
		Database:    database,
		Type:        storage.DatabaseTypePostgres,
		Environment: localClientTestEnvironment,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"public": {Files: map[string]string{
			"profiles.sql": `CREATE TABLE profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL)`,
		}}},
	})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	drop := plan.Changes[0].TableChanges[0]
	assert.Equal(t, "ALTER TABLE public.profiles DROP CONSTRAINT profiles_user_id_fkey", drop.Ddl)
	assert.True(t, drop.IsUnsafe, "dropping a foreign key needs the unsafe opt-in")
	assert.Equal(t, `statement drops foreign key "profiles_user_id_fkey" from table "profiles": rows written after the drop are not checked against FOREIGN KEY (user_id) REFERENCES auth.users(id), so they can point at rows that do not exist. To keep the key, declare it in the table's schema file, or run pull to write the file with it`, drop.UnsafeReason)

	refused, err := client.Apply(t.Context(), &ternv1.ApplyRequest{
		PlanId:      plan.PlanId,
		Environment: localClientTestEnvironment,
		DdlChanges:  plan.Changes[0].TableChanges,
	})
	require.NoError(t, err)
	assert.False(t, refused.Accepted, "an apply without the unsafe opt-in is refused")
	assert.Contains(t, refused.ErrorMessage, `contains unsafe change for table "profiles"`)
	assert.Contains(t, refused.ErrorMessage, `"profiles_user_id_fkey"`)

	var keys int
	require.NoError(t, targetDB.QueryRowContext(t.Context(), `
		SELECT count(*) FROM pg_catalog.pg_constraint
		WHERE conrelid = 'public.profiles'::regclass AND contype = 'f'`).Scan(&keys))
	assert.Equal(t, 1, keys, "the refused apply leaves the key on the table")
}

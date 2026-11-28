package tern

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
)

// A target whose schema override plans the "app" namespace against the
// physical schema "app_staging" refuses a statement in app/orders.sql. The
// refusal names app/orders.sql, the file the author edits, in its problems
// and in its text, and a caller can still match the engine's error behind it.
func TestPlanRefusalUnderASchemaOverrideNamesTheRepositoryFile(t *testing.T) {
	parseErr := errors.New("statement kind not allowed in a desired schema")
	eng := fakePlanEngine{planFn: func(_ context.Context, req *engine.PlanRequest) (*engine.PlanResult, error) {
		require.Contains(t, req.SchemaFiles, "app_staging", "the engine plans the physical namespace")
		problems := []engine.PlanProblem{{
			File:      "app_staging/orders.sql",
			Line:      2,
			Message:   "SchemaBot doesn't manage this comment.",
			Statement: "COMMENT ON TABLE orders IS 'orders'",
		}}
		return nil, &engine.PlanRefusedError{
			Err:      &engine.PlanProblemsError{Problems: problems, Causes: []error{parseErr}},
			Problems: problems,
		}
	}}
	client := &LocalClient{
		config: LocalConfig{
			Database:        "testapp",
			Type:            storage.DatabaseTypePostgres,
			SchemaOverrides: map[string]string{"app": "app_staging"},
		},
		postgresEngine: eng,
		logger:         slog.Default(),
	}
	files := schema.SchemaFiles{"app": {Files: map[string]string{
		"orders.sql": "CREATE TABLE orders (id bigint);\nCOMMENT ON TABLE orders IS 'orders';",
	}}}

	_, err := client.planWithEngine(t.Context(), &ternv1.PlanRequest{}, "testapp", files)

	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	require.True(t, ok, "the plan is still refused: %v", err)
	require.Len(t, refusal.Problems, 1)
	assert.Equal(t, "app/orders.sql", refusal.Problems[0].File)
	assert.Equal(t, 2, refusal.Problems[0].Line)
	assert.Equal(t, "COMMENT ON TABLE orders IS 'orders'", refusal.Problems[0].Statement)
	text, quotesRepository := refusal.AuthoredText()
	assert.True(t, quotesRepository)
	assert.Contains(t, text, "- app/orders.sql, line 2: SchemaBot doesn't manage this comment.")
	assert.NotContains(t, text, "app_staging")
	assert.ErrorIs(t, err, parseErr, "the engine's error stays matchable")
}

// A refusal that names a namespace the override does not map is an engine
// fault, not a refusal the author can fix, so the plan fails rather than
// pointing the author at a file that is not in the repository.
func TestPlanRefusalNamingAnUnmappedNamespaceFails(t *testing.T) {
	eng := fakePlanEngine{planFn: func(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
		problems := []engine.PlanProblem{{File: "other_schema/orders.sql", Line: 1, Message: "Fix it."}}
		return nil, &engine.PlanRefusedError{Err: &engine.PlanProblemsError{Problems: problems}, Problems: problems}
	}}
	client := &LocalClient{
		config: LocalConfig{
			Database:        "testapp",
			Type:            storage.DatabaseTypePostgres,
			SchemaOverrides: map[string]string{"app": "app_staging"},
		},
		postgresEngine: eng,
		logger:         slog.Default(),
	}
	files := schema.SchemaFiles{"app": {Files: map[string]string{"orders.sql": "CREATE TABLE orders (id bigint);"}}}

	_, err := client.planWithEngine(t.Context(), &ternv1.PlanRequest{}, "testapp", files)

	require.ErrorContains(t, err, `canonicalize refused statement location "other_schema/orders.sql"`)
	assert.Contains(t, err.Error(), "the refusal was: SchemaBot can't plan the schema files. Fix this problem", "the error quotes the refusal it could not relocate")
	assert.False(t, engine.IsPlanRefused(err))
}

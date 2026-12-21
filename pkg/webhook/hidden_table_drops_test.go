package webhook

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

func TestParseHiddenTableDropCommand(t *testing.T) {
	parser := NewCommandParser()
	got := parser.ParseCommand("schemabot apply -d commerce -e staging --target eu --drop-hidden-tables=_old,_OLD,_old --allow-unsafe")
	assert.True(t, got.Found)
	assert.True(t, got.AllowUnsafe)
	assert.Equal(t, "eu", got.Target)
	assert.Equal(t, []string{"_OLD", "_old"}, got.DropHiddenTables)
}

func TestParseHiddenTableDropRejectsMalformedOrUnscopedCommands(t *testing.T) {
	parser := NewCommandParser()
	for _, command := range []string{
		"plan -e staging --drop-hidden-tables _old",
		"plan -d commerce --drop-hidden-tables _old",
		"plan -e staging -d commerce --drop-hidden-tables",
		"plan -e staging -d commerce --drop-hidden-tables _old,",
		"plan -e staging -d commerce --drop-hidden-tables _old.*",
		"plan -e staging -d commerce --drop-hidden-tables orders._old",
		"plan -e staging -d commerce --drop-hidden-tables _old --drop-hidden-tables _older",
		"apply-confirm -e staging -d commerce --drop-hidden-tables _old",
	} {
		t.Run(command, func(t *testing.T) {
			result := parser.ParseCommand("schemabot " + command)
			assert.False(t, result.Found)
			assert.False(t, result.MissingEnv)
		})
	}
}

func TestHiddenTableDropPreviewMatchesOnlyTheReviewedScope(t *testing.T) {
	posted := time.Now()
	shown := &storage.Plan{ID: 1, PlanIdentifier: "shown", PostingAt: &posted, HeadSHA: "head"}
	shown.Namespaces = map[string]*storage.NamespacePlanData{"commerce": {DropHiddenTables: []string{"_old"}}}
	apply := *shown
	apply.ID, apply.PlanIdentifier = 2, "apply"
	assert.True(t, showsTheSameChangeAtHead(shown, &apply, apply.HeadSHA))

	apply.HeadSHA = "new-head"
	assert.False(t, showsTheSameChangeAtHead(shown, &apply, apply.HeadSHA))
	apply.HeadSHA = shown.HeadSHA
	apply.NarrowedTo = "east/commerce"
	assert.False(t, showsTheSameChangeAtHead(shown, &apply, apply.HeadSHA))
	apply.NarrowedTo = ""
	apply.Namespaces = map[string]*storage.NamespacePlanData{"commerce": {DropHiddenTables: []string{"_new"}}}
	assert.False(t, showsTheSameChangeAtHead(shown, &apply, apply.HeadSHA))
	apply.Namespaces = nil
	assert.False(t, showsTheSameChangeAtHead(shown, &apply, apply.HeadSHA))
}

func TestParseHiddenTableDropWithQuotedName(t *testing.T) {
	parser := NewCommandParser()
	for _, command := range []string{
		`schemabot plan -d commerce -e staging --drop-hidden-tables "_first name,_with \"quotes\""`,
		`schemabot plan -d commerce -e staging --drop-hidden-tables="_first name,_with \"quotes\""`,
	} {
		result := parser.ParseCommand(command)
		assert.True(t, result.Found)
		assert.Equal(t, []string{"_first name", `_with "quotes"`}, result.DropHiddenTables)
	}
}

func TestHiddenDropRollupFailureIsLogged(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
	h := &Handler{service: api.New(&emptyStorage{}, &api.ServerConfig{}, nil, logger), logger: logger}
	req := api.PlanRequest{
		Database:         "orders",
		Environment:      "production",
		Type:             storage.DatabaseTypeMySQL,
		DropHiddenTables: []string{"_orders_old"},
	}

	outcome, _ := h.reviewTimeDrift(t.Context(), req, &ternv1.PlanResponse{}, &apitypes.PlanResponse{PlanID: "p"}, "octocat/orders", 7)
	require.ErrorContains(t, outcome.hiddenDropErr, "resolve deployment targets")

	var record map[string]any
	require.NoError(t, json.Unmarshal(logs.Bytes(), &record), "expected an error log for the failed rollup")
	assert.Subset(t, record, map[string]any{
		"repo":        "octocat/orders",
		"pr":          float64(7),
		"database":    "orders",
		"environment": "production",
		"error":       outcome.hiddenDropErr.Error(),
	})
}

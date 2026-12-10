package webhook

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const rebuildNoteIndexDDL = "ALTER TABLE `orders` ADD INDEX `idx_email` (`email`)"

// rebuildNoteTernClient plans the same index change, carrying the
// invalid-index rebuild note, for the primary's plan and for every member's
// diff.
type rebuildNoteTernClient struct {
	tern.Client
	note string
}

func (c *rebuildNoteTernClient) changes() []*ternv1.SchemaChange {
	return []*ternv1.SchemaChange{{
		Namespace: "orders",
		TableChanges: []*ternv1.TableChange{{
			TableName: "orders",
			Ddl:       rebuildNoteIndexDDL,
			Notes:     []string{c.note},
		}},
	}}
}

func (c *rebuildNoteTernClient) Plan(_ context.Context, _ *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	return &ternv1.PlanResponse{PlanId: "plan-primary", Engine: ternv1.Engine_ENGINE_SPIRIT, Changes: c.changes()}, nil
}

func (c *rebuildNoteTernClient) PlanDiff(_ context.Context, _ *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	return &ternv1.PlanDiffResponse{Engine: ternv1.Engine_ENGINE_SPIRIT, Changes: c.changes()}, nil
}

func (c *rebuildNoteTernClient) ResolveNamespaces(_ context.Context, req *ternv1.ResolveNamespacesRequest) (*ternv1.ResolveNamespacesResponse, error) {
	schemas := make(map[string]string, len(req.GetNamespaces()))
	for _, namespace := range req.GetNamespaces() {
		schemas[namespace] = namespace
	}
	return &ternv1.ResolveNamespacesResponse{Schemas: schemas}, nil
}

func (c *rebuildNoteTernClient) IsRemote() bool   { return true }
func (c *rebuildNoteTernClient) Endpoint() string { return "tern-eu:9090" }
func (c *rebuildNoteTernClient) Close() error     { return nil }

// previewChangeNotes lists every note the drift preview carries on any plan
// group's changes, across all members.
func previewChangeNotes(preview *templates.DeploymentDriftData) []string {
	var notes []string
	for _, group := range preview.Plans {
		for _, ks := range group.Changes {
			for _, statementNotes := range ks.Notes {
				notes = append(notes, statementNotes...)
			}
		}
	}
	return notes
}

// A two-target rollout plans an index change whose engine note says the index
// is invalid and will be rebuilt. When another apply already holds the
// database, that apply may be the one building the index, so the review-time
// preview of every member's plan must not repeat the note the primary plan was
// cleared of. Without a running apply the same rollout shows the note on the
// members' plans.
func TestReviewTimeDrift_RunningApplyWithholdsRebuildNoteFromPreview(t *testing.T) {
	note := engine.InvalidIndexRebuildNoteHeading("idx_email") + " dropped and recreated."

	for _, tc := range []struct {
		name         string
		runningApply *apitypes.RunningApplyResponse
		wantNote     bool
	}{
		{name: "no running apply keeps the note", wantNote: true},
		{
			name:         "running apply withholds the note",
			runningApply: &apitypes.RunningApplyResponse{ApplyID: "apply-running", State: "running"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &rebuildNoteTernClient{note: note}
			cfg := &api.ServerConfig{
				Databases: map[string]api.DatabaseConfig{
					"orders": {Type: storage.DatabaseTypeMySQL, Environments: map[string]api.EnvironmentConfig{
						"production": {Deployment: "eu", Targets: []api.TargetEntry{
							{Target: "orders-001"},
							{Target: "orders-002"},
						}},
					}},
				},
				TernDeployments: api.TernConfig{"eu": {"production": "tern-eu:9090"}},
			}
			h := &Handler{
				service: api.New(&planRetryStorage{}, cfg, map[string]tern.Client{"eu/production": client}, testLogger()),
				logger:  testLogger(),
			}
			planReq := api.PlanRequest{
				Database:    "orders",
				Environment: "production",
				Type:        storage.DatabaseTypeMySQL,
				SchemaFiles: map[string]*ternv1.SchemaFiles{
					"orders": {Files: map[string]string{"orders.sql": "CREATE TABLE `orders` (id bigint primary key, email varchar(255), KEY idx_email (email))"}},
				},
			}

			planProto, planResp, _, err := h.executePlanProtoWithTransientRetry(t.Context(), planReq, "octocat/orders", 7)
			require.NoError(t, err)
			planResp.RunningApply = tc.runningApply

			outcome, preview := h.reviewTimeDrift(t.Context(), planReq, planProto, planResp, "octocat/orders", 7)

			require.Equal(t, driftClean, outcome.state)
			require.NotNil(t, preview)
			require.Len(t, preview.Deployments, 2, "the rollout has two members")
			require.NotEmpty(t, preview.Plans, "an independent clean rollout previews each plan group's changes")
			if tc.wantNote {
				assert.Contains(t, previewChangeNotes(preview), note)
			} else {
				assert.Empty(t, previewChangeNotes(preview), "no member's plan carries the rebuild note")
			}
		})
	}
}

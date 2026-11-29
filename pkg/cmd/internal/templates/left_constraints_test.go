package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A cancelled apply that ran on two deployments prints each constraint it
// left below the per-deployment sections, naming the deployment that holds
// it, with the drop to run.
func TestWriteProgressMultiDeploymentNamesLeftConstraints(t *testing.T) {
	output := captureStdout(t, func() {
		WriteProgress(ProgressData{
			ApplyID:     "apply-test",
			Environment: "staging",
			State:       state.Apply.Cancelled,
			Operations: []ProgressOperation{
				{Deployment: "us-west", Target: "users-us", State: state.ApplyOperation.Cancelled, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
				{Deployment: "eu-west", Target: "users-eu", State: state.ApplyOperation.Cancelled, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
			},
			Tables: []TableProgress{
				{Deployment: "us-west", Target: "users-us", TableName: "users", ChangeType: "alter", DDL: `ALTER TABLE "users" ALTER COLUMN "name" SET NOT NULL`, Status: state.Task.Cancelled},
				{Deployment: "eu-west", Target: "users-eu", TableName: "users", ChangeType: "alter", DDL: `ALTER TABLE "users" ALTER COLUMN "name" SET NOT NULL`, Status: state.Task.Cancelled},
			},
			LeftConstraints: []apitypes.LeftConstraint{{
				Deployment: "eu-west", Table: "public.users", Name: "users_name_not_null_check",
				Effect:   "rejects writes that break CHECK (name IS NOT NULL)",
				Removal:  `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`,
				Retrying: true, NextAttemptAt: "2026-11-29T14:05:00Z",
			}},
		})
	})
	assert.Contains(t, output, "\n  ⚠️ Constraint users_name_not_null_check is still on public.users on deployment eu-west and rejects writes that break CHECK (name IS NOT NULL). The cancelled schema change added it.\n"+
		"     SchemaBot retries dropping it until the drop succeeds, next at 14:05 UTC. To drop it now:\n"+
		`     ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`+"\n")
}

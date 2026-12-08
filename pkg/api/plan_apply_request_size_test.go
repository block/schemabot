package api

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// An apply request carries the plan's schema files and its changes, and a
// remote data plane refuses a request over its message size limit every time
// it is sent. A plan whose apply would be refused that way is refused while it
// is under review, with the request's size, the limit and what to do, and is
// never stored, so nobody approves an apply that cannot start. A plan whose
// request fits, even with no byte to spare, is stored as usual, and a plan from
// a local data plane, whose apply never crosses gRPC, is not held to the limit.
func TestExecutePlan_RefusesPlanWhoseApplyRequestIsOverTheLimit(t *testing.T) {
	const ddl = "ALTER TABLE `orders` ADD COLUMN `notes` varchar(255)"
	request := PlanRequest{
		Database:    "orders",
		Environment: "production",
		Type:        storage.DatabaseTypeMySQL,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"app": {Files: map[string]string{
			"orders.sql": "CREATE TABLE `orders` (`id` bigint NOT NULL, `notes` varchar(255), PRIMARY KEY (`id`))",
		}}},
	}
	plan := func(t *testing.T, remote bool, limit int) (*capturingPlanStore, error) {
		t.Helper()
		client := &mockTernClient{isRemote: remote, planResp: &ternv1.PlanResponse{
			PlanId: "plan-orders",
			Changes: []*ternv1.SchemaChange{{Namespace: "app", TableChanges: []*ternv1.TableChange{
				{TableName: "orders", Ddl: ddl, ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER},
			}}},
		}}
		plans := &capturingPlanStore{}
		svc := namespaceSelectionServiceWith(t, client, plans, []TargetEntry{{Target: "orders-001"}})
		svc.maxApplyRequestBytes = limit
		_, err := svc.ExecutePlan(t.Context(), request)
		return plans, err
	}

	// The size the stored plan's apply request comes to, measured the way the
	// check measures it, so each case sits exactly on one side of the limit.
	calibration, err := plan(t, true, 0)
	require.NoError(t, err, "the plan is far below the default limit")
	require.NotNil(t, calibration.created)
	size := tern.ApplyRequestSize(calibration.created)
	require.Greater(t, size, len(ddl)+len(request.SchemaFiles["app"].Files["orders.sql"]), "the request carries the schema files and the change")
	fits := size + tern.ApplyDispatchReserveBytes

	t.Run("one byte over the limit", func(t *testing.T) {
		plans, err := plan(t, true, fits-1)
		require.Error(t, err)
		assert.True(t, engine.IsPlanRefused(err), "the refusal is a plan refusal, so every surface renders and logs it like one")
		assert.True(t, isPlanRefusal(err), "a refused plan is logged as a warning, not an error")
		text, quotesRepository, ok := AuthoredTextOf(err)
		require.True(t, ok, "the pull request shows the refusal's own text")
		assert.False(t, quotesRepository, "SchemaBot wrote the refusal")
		assert.Equal(t, fmt.Sprintf(
			"An apply of this plan would be refused: its schema files and changes come to %d bytes, and the data plane accepts at most %d bytes per apply request, %d of them kept for what the apply adds when it is sent. "+
				"Every apply carries the schema files of every namespace it plans, not only the ones this pull request changes. "+
				"The gRPC server SchemaBot starts for its data plane has no setting for that limit, "+
				"so ask whoever runs SchemaBot to host the data plane's Tern service in a gRPC server with a higher `grpc.MaxRecvMsgSize`.",
			size, fits-1, tern.ApplyDispatchReserveBytes), text, "the refusal ends in the remedy")
		refusal, refused := schemaRefusalText(err)
		require.True(t, refused, "the API answers it as a refused schema")
		assert.Equal(t, text, refusal)
		assert.Nil(t, plans.created, "a refused plan is never stored")
	})

	t.Run("exactly at the limit", func(t *testing.T) {
		plans, err := plan(t, true, fits)
		require.NoError(t, err)
		require.NotNil(t, plans.created, "a plan whose apply request fits is stored")
		assert.Equal(t, "plan-orders", plans.created.PlanIdentifier)
	})

	t.Run("local data plane", func(t *testing.T) {
		plans, err := plan(t, false, fits-1)
		require.NoError(t, err, "a local apply is never sent over gRPC")
		require.NotNil(t, plans.created)
	})
}

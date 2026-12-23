package api

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/auth"
	"github.com/block/schemabot/pkg/storage"
)

// controlOverrideService is a control test service for the testdb database in
// a frozen staging environment, under the default reason override policy. The
// oncall group holds only a control grant, testdb-team is an operator group in
// staging, and schema-admins is a write group.
func controlOverrideService(t *testing.T, apply *storage.Apply) (*Service, *memoryFreezeOverrideStore) {
	t.Helper()
	svc := newControlTestServiceWithTasks(&mockTernClient{}, apply, nil)
	svc.config.Auth = AuthConfig{
		Type: "forward_auth",
		ForwardAuth: ForwardAuthSettings{
			WriteGroups:          []string{"schema-admins"},
			OperatorEnvironments: []string{"staging"},
		},
	}
	db := svc.config.Databases["testdb"]
	db.OperatorGroups = []string{"testdb-team"}
	db.ControlGroups = []string{"oncall"}
	svc.config.Databases["testdb"] = db
	mock := svc.storage.(*mockStorageWithApplyStores)
	mock.freezes = newGateFreezeStore(t, gateTestFreeze("freeze-incident"))
	store := withOverrides(svc)
	svc.config.Freeze.OverridePolicy = ""
	return svc, store
}

// A member of the database's control group only can stop, start and cutover,
// but a freeze override on a start or cutover is the right to apply through a
// freeze. SchemaBot refuses it with a 403 and records neither an override
// nor the command. A write group member and an operator group member in the
// environment are admitted on the same override.
func TestControlGroupCannotAskForAFreezeOverrideOnStartOrCutover(t *testing.T) {
	controller := &auth.User{Subject: "carol", Groups: []string{"oncall"}}
	operator := &auth.User{Subject: "bob", Groups: []string{"testdb-team"}}
	admin := &auth.User{Subject: "rita", Groups: []string{"schema-admins"}}
	for _, tc := range overrideControlCases()[:2] {
		t.Run(tc.name, func(t *testing.T) {
			_, apply, _ := tc.build()
			svc, store := controlOverrideService(t, apply)
			mux := serveRoutes(svc)

			rec := postAs(t, mux, controller, tc.path, overrideControl)
			require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), "needs membership in a deployment write group (schema-admins)")
			assert.Contains(t, rec.Body.String(), "testdb-team")
			assert.Zero(t, store.count(), "a refused override must not be recorded")
			pending, err := svc.storage.ControlRequests().GetPending(t.Context(), apply.ID, tc.operation)
			require.NoError(t, err)
			assert.Nil(t, pending, "a refused command must not be queued")

			for _, admitted := range []*auth.User{operator, admin} {
				_, apply, _ := tc.build()
				svc, store := controlOverrideService(t, apply)
				rec = postAs(t, serveRoutes(svc), admitted, tc.path, overrideControl)
				require.Equal(t, http.StatusOK, rec.Code, admitted.Subject+": "+rec.Body.String())
				assert.Equal(t, 1, store.count(), admitted.Subject+" records the override")
			}
		})
	}
}

// A control group member who gives no override is unchanged: inside a freeze
// the gate refuses the command as it does for anyone, and the refusal offers
// the reason that would let it through.
func TestControlGroupWithoutAnOverrideIsRefusedByTheFreezeAsBefore(t *testing.T) {
	controller := &auth.User{Subject: "carol", Groups: []string{"oncall"}}
	_, apply, _ := overrideControlCases()[0].build()
	svc, _ := controlOverrideService(t, apply)
	noReason := strings.Replace(overrideControl, `,"override":"fix for incident 42"`, "", 1)

	rec := postAs(t, serveRoutes(svc), controller, "/api/start", noReason)

	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	assert.True(t, decodeGateError(t, rec).OverrideOnReason)
}

// With no freeze in effect, a control group member stops being a special case:
// a start with no override goes through.
func TestControlGroupStartsOutsideAFreeze(t *testing.T) {
	controller := &auth.User{Subject: "carol", Groups: []string{"oncall"}}
	_, apply, _ := overrideControlCases()[0].build()
	svc, _ := controlOverrideService(t, apply)
	svc.storage.(*mockStorageWithApplyStores).freezes = newGateFreezeStore(t)
	noReason := strings.Replace(overrideControl, `,"override":"fix for incident 42"`, "", 1)

	rec := postAs(t, serveRoutes(svc), controller, "/api/start", noReason)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

// Under the approval policy a second person decides the override, so a control
// group member may ask for one and the request waits for an approver.
func TestControlGroupMayRequestAnOverrideUnderTheApprovalPolicy(t *testing.T) {
	controller := &auth.User{Subject: "carol", Groups: []string{"oncall"}}
	_, apply, _ := overrideControlCases()[0].build()
	svc, store := controlOverrideService(t, apply)
	svc.config.Freeze.OverridePolicy = FreezeOverridePolicyApproval

	rec := postAs(t, serveRoutes(svc), controller, "/api/start", overrideControl)

	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	assert.Equal(t, 1, store.count())
	assert.False(t, store.requests[0].OnReason(), "the request waits for a second person")
}

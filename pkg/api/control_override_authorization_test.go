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

// A control group member who gives no override is refused by the freeze as
// anyone is, and the refusal says they may not override, so it does not send
// them to a command that is refused too. An operator group member in the
// environment gets the same refusal with the override still on offer.
func TestControlGroupWithoutAnOverrideIsRefusedByTheFreezeWithNoOverrideOffered(t *testing.T) {
	noReason := strings.Replace(overrideControl, `,"override":"fix for incident 42"`, "", 1)
	for _, tc := range []struct {
		caller           *auth.User
		wantNotPermitted bool
	}{
		{&auth.User{Subject: "carol", Groups: []string{"oncall"}}, true},
		{&auth.User{Subject: "bob", Groups: []string{"testdb-team"}}, false},
	} {
		t.Run(tc.caller.Subject, func(t *testing.T) {
			_, apply, _ := overrideControlCases()[0].build()
			svc, _ := controlOverrideService(t, apply)

			rec := postAs(t, serveRoutes(svc), tc.caller, "/api/start", noReason)

			require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
			resp := decodeGateError(t, rec)
			assert.True(t, resp.OverrideOnReason, "the server's policy is unchanged")
			assert.Equal(t, tc.wantNotPermitted, resp.OverrideNotPermitted)
		})
	}
}

// operator_environments bounds the operator group's override as it bounds its
// apply. In staging, made not an operator environment here, an operator
// group member and a caller in both the operator and the control group are
// refused an override with a 403, nothing is recorded or queued, and the
// message does not name the operator group, which would not help there. With
// staging an operator environment again, the caller in both groups is
// admitted on the same override.
func TestControlOverrideFollowsTheOperatorEnvironments(t *testing.T) {
	operator := &auth.User{Subject: "bob", Groups: []string{"testdb-team"}}
	both := &auth.User{Subject: "dana", Groups: []string{"testdb-team", "oncall"}}
	for _, tc := range overrideControlCases()[:2] {
		t.Run(tc.name, func(t *testing.T) {
			for _, caller := range []*auth.User{operator, both} {
				_, apply, _ := tc.build()
				svc, store := controlOverrideService(t, apply)
				svc.config.Auth.ForwardAuth.OperatorEnvironments = []string{"production"}

				rec := postAs(t, serveRoutes(svc), caller, tc.path, overrideControl)

				if caller == operator {
					// Without a control grant the operator group member is
					// refused the command itself in staging.
					require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
				} else {
					require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
					assert.Contains(t, rec.Body.String(), `in environment \"staging\" needs membership in a deployment write group (schema-admins).`)
					assert.NotContains(t, rec.Body.String(), "testdb-team", "an operator group does not admit an override outside its environments")
				}
				assert.Zero(t, store.count(), caller.Subject+": a refused override must not be recorded")
				pending, err := svc.storage.ControlRequests().GetPending(t.Context(), apply.ID, tc.operation)
				require.NoError(t, err)
				assert.Nil(t, pending, caller.Subject+": a refused command must not be queued")
			}

			_, apply, _ := tc.build()
			svc, store := controlOverrideService(t, apply)
			rec := postAs(t, serveRoutes(svc), both, tc.path, overrideControl)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.Equal(t, 1, store.count(), "in staging the operator group admits the override")
		})
	}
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

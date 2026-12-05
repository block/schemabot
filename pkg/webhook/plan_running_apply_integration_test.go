//go:build integration

package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

const (
	runningApplyID = "apply-webhook-running"
	// runningApplyOtherDDL is a statement the PR's plan does not contain.
	runningApplyOtherDDL = "ALTER TABLE `users` ADD COLUMN `nickname` varchar(64)"
)

// newRunningApplyPlanFlow serves a PR proposing a users table, with an apply in
// staging that holds dbName and was created from a stored plan making the one
// statement applyDDL. The operator stays stopped so the seeded apply keeps the
// state it is given.
func newRunningApplyPlanFlow(t *testing.T, dbName, applyDDL string, wrapStorage func(storage.Storage) storage.Storage, environments ...string) (*Handler, *planFlowResult) {
	t.Helper()
	svc := setupE2EServiceOpts(t, dbName, e2eServiceOpts{skipOperator: true, wrapStorage: wrapStorage})
	configureE2EServiceEnvironments(t, svc, dbName, environments...)
	seedRunningApply(t, svc, dbName, applyDDL)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": baseSchemaUsersTable}, schemabotConfig, dbName)
	return newE2EHandler(t, svc, client), result
}

// seedRunningApply stores a running apply of dbName in staging, created from a
// plan whose one statement is applyDDL on users, made for the environment's
// one member and started from the CLI so it belongs to no PR. It is ended when the test ends, because the storage is
// shared with other tests.
func seedRunningApply(t *testing.T, svc *api.Service, dbName, applyDDL string) {
	t.Helper()
	ctx := t.Context()
	st := svc.Storage()
	member, err := svc.Config().ResolvePrimaryDatabaseTarget(dbName, "staging")
	require.NoError(t, err)
	planID, err := st.Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: "plan-" + dbName,
		Database:       dbName,
		DatabaseType:   storage.DatabaseTypeMySQL,
		Deployment:     member.Deployment,
		Target:         member.Target,
		Environment:    "staging",
		Namespaces: map[string]*storage.NamespacePlanData{dbName: {Tables: []storage.TableChange{
			{Namespace: dbName, Table: "users", Operation: "create", DDL: applyDDL},
		}}},
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)
	apply := &storage.Apply{
		ApplyIdentifier: runningApplyID + "-" + dbName,
		PlanID:          planID,
		Database:        dbName,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		Deployment:      member.Deployment,
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Running,
		Options:         storage.MarshalApplyOptions(storage.ApplyOptions{}),
	}
	apply.ID, err = st.Applies().Create(ctx, apply)
	require.NoError(t, err)
	t.Cleanup(func() {
		apply.State = state.Apply.Completed
		_ = st.Applies().Update(context.WithoutCancel(ctx), apply)
	})
}

// A plan comment made while an apply holds the database says which apply it is
// and that an apply of the plan is refused until it ends, and marks the
// statement that apply is already making, so the author reading the plan knows
// the change is in flight and does not apply it again.
func TestE2EPlanCommandNamesTheRunningApplyAndMarksWhatItCovers(t *testing.T) {
	dbName := "webhook_plan_running_apply"
	h, result := newRunningApplyPlanFlow(t, dbName, baseSchemaUsersTable, nil)

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	assert.Contains(t, body, "⏳ **`"+runningApplyID+"-"+dbName+"` is running on this database.**")
	assert.Contains(t, body, "Applying this plan is refused until it finishes. Once it ends, run `schemabot plan -e staging` again.")
	assert.Contains(t, body, "CREATE TABLE `users`", "the plan itself still posts")
	assert.Contains(t, body, "⏳ Being applied by `"+runningApplyID+"-"+dbName+"`", "the statement the apply is making is marked")
	assert.Contains(t, body, "(1 of 1 table change being applied by `"+runningApplyID+"-"+dbName+"`)", "the summary counts the table changes the apply is making")
}

// The plan for every environment, which a bare `schemabot plan` and a push
// post, shows the notice in the environment whose database the apply holds,
// and only there.
func TestE2EMultiEnvPlanNamesTheRunningApplyInItsEnvironment(t *testing.T) {
	dbName := "webhook_multienv_plan_running_apply"
	h, result := newRunningApplyPlanFlow(t, dbName, baseSchemaUsersTable, nil, "production")

	body := requestPlan(t, h, result, "schemabot plan")

	apply := "`" + runningApplyID + "-" + dbName + "`"
	assert.Equal(t, 1, strings.Count(body, "⏳ **"+apply+" is running on this database.**"), "only the staging section names the apply")
	assert.Equal(t, 1, strings.Count(body, "⏳ Being applied by "+apply), "only staging's statement is marked")
	assert.Contains(t, body, "run `schemabot plan -e staging` again.")
	assert.NotContains(t, body, "run `schemabot plan -e production` again.")
}

// A running apply that makes some other change is still named, since the plan's
// apply is refused while it holds the database, but no statement of the plan is
// marked as being applied by it.
func TestE2EPlanCommandNamesTheRunningApplyWithoutMarkingAnotherChange(t *testing.T) {
	dbName := "webhook_plan_running_apply_other"
	h, result := newRunningApplyPlanFlow(t, dbName, runningApplyOtherDDL, nil)

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	assert.Contains(t, body, "is running on this database.**")
	assert.NotContains(t, body, "Being applied by")
	assert.NotContains(t, body, "table change being applied by", "the summary counts none")
	assert.Contains(t, body, "CREATE TABLE `users`")
}

// An apply that has ended no longer holds the database, so the plan names none.
func TestE2EPlanCommandNamesNoApplyThatHasEnded(t *testing.T) {
	dbName := "webhook_plan_running_apply_ended"
	h, result := newRunningApplyPlanFlow(t, dbName, baseSchemaUsersTable, nil)
	apply, err := h.service.Storage().Applies().GetByApplyIdentifier(t.Context(), runningApplyID+"-"+dbName)
	require.NoError(t, err)
	apply.State = state.Apply.Completed
	require.NoError(t, h.service.Storage().Applies().Update(t.Context(), apply))

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	assert.NotContains(t, body, "is running on this database")
	assert.NotContains(t, body, "Being applied by")
	assert.Contains(t, body, "CREATE TABLE `users`")
}

// When the applies on the database cannot be read, the plan still posts, with no
// notice: the apply reads them again and is the one that refuses.
func TestE2EPlanCommandPostsWithoutTheNoticeWhenTheRunningApplyReadFails(t *testing.T) {
	dbName := "webhook_plan_running_apply_unreadable"
	h, result := newRunningApplyPlanFlow(t, dbName, baseSchemaUsersTable, func(st storage.Storage) storage.Storage {
		return &activeAppliesFailingStorage{Storage: st}
	})

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	assert.NotContains(t, body, "is running on this database")
	assert.NotContains(t, body, "Being applied by")
	assert.Contains(t, body, "CREATE TABLE `users`", "the plan itself still posts")
}

// activeAppliesFailingStorage fails the read of the applies on a database that
// the plan response names the running apply from.
type activeAppliesFailingStorage struct {
	storage.Storage
}

func (s *activeAppliesFailingStorage) Applies() storage.ApplyStore {
	return &activeAppliesFailingApplyStore{ApplyStore: s.Storage.Applies()}
}

type activeAppliesFailingApplyStore struct {
	storage.ApplyStore
}

func (s *activeAppliesFailingApplyStore) GetRecent(context.Context, storage.RecentAppliesFilter) ([]*storage.Apply, error) {
	return nil, errors.New("read recent applies: injected failure")
}

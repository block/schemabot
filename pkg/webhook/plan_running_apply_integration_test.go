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

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

const runningApplyID = "apply-webhook-running"

// newRunningApplyPlanFlow serves a PR proposing a users table, with an apply in
// staging that holds dbName. The operator stays stopped so the seeded apply
// keeps the state it is given.
func newRunningApplyPlanFlow(t *testing.T, dbName string, wrapStorage func(storage.Storage) storage.Storage, environments ...string) (*Handler, *planFlowResult) {
	t.Helper()
	svc := setupE2EServiceOpts(t, dbName, e2eServiceOpts{skipOperator: true, wrapStorage: wrapStorage})
	configureE2EServiceEnvironments(t, svc, dbName, environments...)
	seedRunningApply(t, svc, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": baseSchemaUsersTable}, schemabotConfig, dbName)
	return newE2EHandler(t, svc, client), result
}

// seedRunningApply stores a running apply of dbName in staging that came from
// pull request 482 of the repository the plan is requested in. It is ended when
// the test ends, because the storage is shared with other tests.
func seedRunningApply(t *testing.T, svc *api.Service, dbName string) {
	t.Helper()
	ctx := t.Context()
	st := svc.Storage()
	member, err := svc.Config().ResolvePrimaryDatabaseTarget(dbName, "staging")
	require.NoError(t, err)
	apply := &storage.Apply{
		ApplyIdentifier: runningApplyID + "-" + dbName,
		Database:        dbName,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		Deployment:      member.Deployment,
		Engine:          storage.EngineSpirit,
		Repository:      "octocat/hello-world",
		PullRequest:     482,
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

// A plan comment made while an apply from another PR holds the database says,
// once and below the plan summary, which apply it is, the PR it came from, and
// that an apply of the plan is refused until it ends.
func TestE2EPlanCommandNamesTheRunningApplyBelowThePlan(t *testing.T) {
	dbName := "webhook_plan_running_apply"
	h, result := newRunningApplyPlanFlow(t, dbName, nil)

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	notice := "⏳ `" + runningApplyID + "-" + dbName + "` from [#482](https://github.com/octocat/hello-world/pull/482) is still running on this database. Applying this plan is refused until it finishes. Once it ends, run `schemabot plan -e staging` again."
	require.Equal(t, 1, strings.Count(body, notice))
	assert.Contains(t, body, "CREATE TABLE `users`", "the plan itself still posts")
	assert.Greater(t, strings.Index(body, notice), strings.Index(body, "📋 **Plan**"), "the notice follows the plan summary")
}

// The plan for every environment, which a bare `schemabot plan` and a push
// post, shows the notice in the environment whose database the apply holds,
// and only there.
func TestE2EMultiEnvPlanNamesTheRunningApplyInItsEnvironment(t *testing.T) {
	dbName := "webhook_multienv_plan_running_apply"
	h, result := newRunningApplyPlanFlow(t, dbName, nil, "production")

	body := requestPlan(t, h, result, "schemabot plan")

	assert.Equal(t, 1, strings.Count(body, "is still running on this database"), "only the staging section names the apply")
	assert.Contains(t, body, "run `schemabot plan -e staging` again.")
	assert.NotContains(t, body, "run `schemabot plan -e production` again.")
}

// When the applies on the database cannot be read, the plan still posts, with no
// notice: the apply reads them again and is the one that refuses.
func TestE2EPlanCommandPostsWithoutTheNoticeWhenTheRunningApplyReadFails(t *testing.T) {
	dbName := "webhook_plan_running_apply_unreadable"
	h, result := newRunningApplyPlanFlow(t, dbName, func(st storage.Storage) storage.Storage {
		return &activeAppliesFailingStorage{Storage: st}
	})

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	assert.NotContains(t, body, "is still running on this database")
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

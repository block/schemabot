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
// staging that holds dbName. The operator stays stopped so it keeps its state.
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

// seedRunningApply stores a running apply of dbName in staging from PR 482 of
// the repository the plan is requested in, and ends it when the test ends.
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

// A plan comment made while an apply from another PR holds the database ends,
// once, in a notice naming that apply and the PR it came from, in place of the
// apply instruction.
func TestE2EPlanCommandEndsInTheRunningApplyNotice(t *testing.T) {
	dbName := "webhook_plan_running_apply"
	h, result := newRunningApplyPlanFlow(t, dbName, nil)

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	notice := "🚧 **Waiting on** `" + runningApplyID + "-" + dbName + "` from [#482](https://github.com/octocat/hello-world/pull/482), which is still running on this database.\nOnce it finishes, comment:\n```\nschemabot plan -e staging\n```"
	require.Equal(t, 1, strings.Count(body, notice))
	assert.Contains(t, body, "CREATE TABLE `users`", "the plan itself still posts")
	assert.Greater(t, strings.Index(body, notice), strings.LastIndex(body, "\n---\n"), "the notice is the footer")
	assert.NotContains(t, body, "▶️ **To apply**")
}

// The plan for every environment, which a bare `schemabot plan` and a push
// post, ends in the notice for the environment whose database the apply holds,
// and offers no apply for the environment after it.
func TestE2EMultiEnvPlanEndsInTheRunningApplyNoticeOfItsEnvironment(t *testing.T) {
	dbName := "webhook_multienv_plan_running_apply"
	h, result := newRunningApplyPlanFlow(t, dbName, nil, "production")

	body := requestPlan(t, h, result, "schemabot plan")

	assert.Equal(t, 1, strings.Count(body, "is still running on this database in staging."), "only staging names the apply")
	assert.Contains(t, body, "```\nschemabot plan -e staging\n```")
	assert.NotContains(t, body, "schemabot apply -e production")
	assert.NotContains(t, body, "▶️ **To apply**")
}

// When the applies on the database cannot be read, the plan still posts, with no
// notice and with its apply instruction: the apply reads them again and is the
// one that refuses.
func TestE2EPlanCommandPostsWithoutTheNoticeWhenTheRunningApplyReadFails(t *testing.T) {
	dbName := "webhook_plan_running_apply_unreadable"
	h, result := newRunningApplyPlanFlow(t, dbName, func(st storage.Storage) storage.Storage {
		return &activeAppliesFailingStorage{Storage: st}
	})

	body := requestPlan(t, h, result, "schemabot plan -e staging")

	assert.NotContains(t, body, "Waiting on")
	assert.Contains(t, body, "▶️ **To apply**, comment:\n```\nschemabot apply -e staging\n```")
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

package planetscale

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	ps "github.com/planetscale/planetscale-go/planetscale"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/psclient"
)

const branchNameTakenMessage = "Name has already been taken"

// createBranchErrorFromAPI returns the error the PlanetScale SDK builds from a
// branch create the API answered with status and body. Its message cannot be
// set on a hand-built *ps.Error, so the test goes through the real SDK parser.
func createBranchErrorFromAPI(t *testing.T, status int, body string) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	client, err := psclient.NewPSClientWithBaseURL("token-name", "token-value", srv.URL)
	require.NoError(t, err)
	_, err = client.CreateBranch(t.Context(), &ps.CreateDatabaseBranchRequest{
		Organization: "org", Database: "commerce", Name: "schemabot-commerce-1a2b", ParentBranch: "main",
	})
	require.Error(t, err)
	return err
}

// createBranchClient serves a parent branch with safe schema changes on, fails
// every branch create with createErr, and serves existing as the branch that
// already carries the name. Creates and reads of the named branch are counted.
type createBranchClient struct {
	psclient.PSClient
	createErr   error
	existing    *ps.DatabaseBranch
	getErr      error
	createCalls int
	getCalls    int
}

func (c *createBranchClient) GetBranch(_ context.Context, req *ps.GetDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	if req.Branch == "main" {
		return &ps.DatabaseBranch{Name: "main", SafeMigrations: true, Region: ps.Region{Slug: "us-east"}}, nil
	}
	c.getCalls++
	return c.existing, c.getErr
}

func (c *createBranchClient) CreateBranch(context.Context, *ps.CreateDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	c.createCalls++
	return nil, c.createErr
}

// A branch create that PlanetScale refuses because the name is taken means an
// earlier attempt already made the branch, so the existing branch is read and
// reused instead of failing the apply. PlanetScale answers a taken name as an
// unprocessable request; a bad request with the same message also counts.
func TestCreateBranch_NameTakenReusesTheExistingBranch(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
	}{
		{name: "an unprocessable request", status: http.StatusUnprocessableEntity, body: `{"code":"unprocessable","message":"Name has already been taken"}`},
		{name: "a bad request", status: http.StatusBadRequest, body: `{"code":"bad_request","message":"Name has already been taken"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			existing := &ps.DatabaseBranch{Name: "schemabot-commerce-1a2b", Ready: true}
			client := &createBranchClient{
				createErr: createBranchErrorFromAPI(t, tt.status, tt.body),
				existing:  existing,
			}

			branch, reused, err := e.createBranch(t.Context(), client, "org", "commerce", "schemabot-commerce-1a2b", "main")

			require.NoError(t, err)
			assert.True(t, reused, "a branch read back after its name was reported taken is a reused one")
			assert.Same(t, existing, branch)
			assert.Equal(t, 1, client.createCalls)
			assert.Equal(t, 1, client.getCalls)
		})
	}
}

// Only an API refusal that says the name is taken proves the branch exists.
// The phrase inside an error that is not an answer from the API, or inside a
// permission or not found answer, is not that proof, and a refusal with a
// different message says nothing about the name. Each fails the create with
// the original error and never reads or reuses a branch.
func TestCreateBranch_OtherFailuresAreReturnedAndNeverReuseABranch(t *testing.T) {
	tests := []struct {
		name      string
		createErr error
	}{
		{name: "a transport failure whose text has the phrase", createErr: errors.New("read tcp: connection reset: " + branchNameTakenMessage)},
		{name: "a wrapped failure that is not from the API", createErr: errors.New("proxy rejected the request: " + branchNameTakenMessage)},
		{name: "a permission refusal with the phrase", createErr: createBranchErrorFromAPI(t, http.StatusForbidden, `{"code":"unauthorized","message":"Name has already been taken"}`)},
		{name: "a not found answer with the phrase", createErr: createBranchErrorFromAPI(t, http.StatusNotFound, `{"code":"not_found","message":"Name has already been taken"}`)},
		{name: "an unprocessable request with a different message", createErr: createBranchErrorFromAPI(t, http.StatusUnprocessableEntity, `{"code":"unprocessable","message":"Branch limit reached"}`)},
		{name: "a bad request with a different message", createErr: createBranchErrorFromAPI(t, http.StatusBadRequest, `{"code":"bad_request","message":"Parent branch is not ready"}`)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			client := &createBranchClient{
				createErr: tt.createErr,
				existing:  &ps.DatabaseBranch{Name: "schemabot-commerce-1a2b", Ready: true},
			}

			branch, reused, err := e.createBranch(t.Context(), client, "org", "commerce", "schemabot-commerce-1a2b", "main")

			require.Error(t, err)
			assert.False(t, reused)
			assert.Nil(t, branch)
			assert.ErrorIs(t, err, tt.createErr)
			assert.Contains(t, err.Error(), "create branch schemabot-commerce-1a2b: ")
			assert.Equal(t, 1, client.createCalls)
			assert.Zero(t, client.getCalls)
		})
	}
}

// An API answer whose code the SDK does not map, such as a server error or a
// conflict, says nothing reliable about the name even when its message carries
// the phrase. PlanetScale answers a taken name as an unprocessable request, so
// these fail the create with the original error and never read or reuse a
// branch.
func TestCreateBranch_UnmappedAPIErrorWithThePhraseFailsTheCreate(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
	}{
		{name: "an internal server error", status: http.StatusInternalServerError, body: `{"code":"internal_server_error","message":"Name has already been taken"}`},
		{name: "an unavailable service", status: http.StatusServiceUnavailable, body: `{"code":"service_unavailable","message":"Name has already been taken"}`},
		{name: "a conflict", status: http.StatusConflict, body: `{"code":"conflict","message":"Name has already been taken"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
			createErr := createBranchErrorFromAPI(t, tt.status, tt.body)
			psErr, ok := errors.AsType[*ps.Error](createErr)
			require.True(t, ok, "the SDK returns an API error")
			require.Empty(t, psErr.Code, "the SDK leaves this API code unmapped")
			client := &createBranchClient{
				createErr: createErr,
				existing:  &ps.DatabaseBranch{Name: "schemabot-commerce-1a2b", Ready: true},
			}

			branch, reused, err := e.createBranch(t.Context(), client, "org", "commerce", "schemabot-commerce-1a2b", "main")

			require.Error(t, err)
			assert.False(t, reused)
			assert.Nil(t, branch)
			assert.ErrorIs(t, err, createErr)
			assert.Equal(t, "create branch schemabot-commerce-1a2b: Name has already been taken", err.Error())
			assert.Equal(t, 1, client.createCalls)
			assert.Zero(t, client.getCalls)
		})
	}
}

// When the name is taken but the existing branch cannot be read, the create
// fails with an error that says the read was for reusing that branch, so the
// operator does not mistake it for the create itself failing.
func TestCreateBranch_NameTakenButTheReadFailsSaysItWasReusingTheBranch(t *testing.T) {
	e := New(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	client := &createBranchClient{
		createErr: createBranchErrorFromAPI(t, http.StatusUnprocessableEntity, `{"code":"unprocessable","message":"Name has already been taken"}`),
		getErr:    errors.New("service unavailable"),
	}

	branch, reused, err := e.createBranch(t.Context(), client, "org", "commerce", "schemabot-commerce-1a2b", "main")

	require.EqualError(t, err, "read branch schemabot-commerce-1a2b of database commerce to reuse it after its name was reported taken: service unavailable")
	assert.False(t, reused)
	assert.Nil(t, branch)
	assert.Equal(t, 1, client.getCalls)
}

// nameTakenBranchClient serves an apply whose generated branch name is already
// taken: the branch create is refused with the name-taken answer, and the
// existing branch is ready. The deploy requests open on that branch are
// openDeployRequests, or the listing fails with listErr.
type nameTakenBranchClient struct {
	branchHandoverClient
	createErr error
}

func (c *nameTakenBranchClient) CreateBranch(context.Context, *ps.CreateDatabaseBranchRequest) (*ps.DatabaseBranch, error) {
	return nil, c.createErr
}

// deployingNameTakenClient is a nameTakenBranchClient whose deploy request
// reads fail with getErr, as when PlanetScale is briefly unavailable.
type deployingNameTakenClient struct {
	nameTakenBranchClient
	getErr error
}

func (c *deployingNameTakenClient) GetDeployRequest(context.Context, *ps.GetDeployRequestRequest) (*ps.DeployRequest, error) {
	return nil, c.getErr
}

// An earlier drive of an apply can create the branch and its deploy request and
// lose every save naming them. The drive that starts the apply again generates
// the same branch name and finds it taken, so it lists the branch's open deploy
// requests before it touches the branch. One open deploy request is adopted
// instead of joined by a second. Several are refused, and a listing that fails
// pauses the apply, and in both of those the branch is kept, since a deploy
// request on it may be deploying. A branch with no open deploy request is
// carried on as the apply's own, as before.
func TestApply_ReusedBranchWithOpenDeployRequests(t *testing.T) {
	shortenEngineWaits(t)
	const branch = "schemabot-commerce-89abcdef"
	openFrom := func(number uint64) *ps.DeployRequest {
		return &ps.DeployRequest{Number: number, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.Ready, HtmlURL: "https://app/dr/58"}
	}
	newClient := func(t *testing.T) *nameTakenBranchClient {
		return &nameTakenBranchClient{
			createErr: createBranchErrorFromAPI(t, http.StatusUnprocessableEntity, `{"code":"unprocessable","message":"Name has already been taken"}`),
		}
	}
	applyRequest := func() *engine.ApplyRequest {
		return &engine.ApplyRequest{
			PlanID:      "plan-0123456789abcdef",
			Database:    "commerce",
			Credentials: conformanceCredentials(),
			ResumeState: &engine.ResumeState{MigrationContext: "apply-1a2b3c4d5e6f7890"},
			Options:     map[string]string{"defer_deploy": "true"},
		}
	}

	t.Run("one open deploy request is adopted and no second one is created", func(t *testing.T) {
		client := newClient(t)
		client.openDeployRequests = []*ps.DeployRequest{openFrom(58)}

		result, err := conformanceEngine(client).Apply(t.Context(), applyRequest())

		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.Accepted)
		assert.Nil(t, client.lastCreate, "the open deploy request on the branch is adopted, not joined by another")
		assert.Empty(t, client.deleteAttempts())
		stored, decodeErr := decodePSMetadata(result.ResumeState.Metadata)
		require.NoError(t, decodeErr)
		assert.Equal(t, uint64(58), stored.DeployRequestID)
		assert.Equal(t, branch, stored.BranchName)
		assert.True(t, stored.DeployRequestAdopted)
		assert.Equal(t, "apply-1a2b3c4d5e6f7890", result.ResumeState.MigrationContext, "the resume keeps the apply's schema change context")
	})

	t.Run("a deploying request that cannot be re-read pauses the apply and keeps the branch", func(t *testing.T) {
		started := time.Now()
		client := &deployingNameTakenClient{nameTakenBranchClient: *newClient(t), getErr: errors.New("planetscale unavailable")}
		client.openDeployRequests = []*ps.DeployRequest{{Number: 58, Branch: branch, IntoBranch: "main", State: deployRequestOpen, DeploymentState: deployState.InProgress, DeployedAt: &started}}

		_, err := conformanceEngine(client).Apply(t.Context(), applyRequest())

		require.Error(t, err)
		assert.True(t, engine.IsOutcomeUnknown(err), "a first dispatch pauses only on an unknown outcome, and the deploy request keeps deploying")
		assert.True(t, engine.IsRetryable(err))
		assert.ErrorIs(t, err, engine.ErrReattachFailed)
		assert.Nil(t, client.lastCreate)
		assert.Empty(t, client.deleteAttempts(), "the branch carries the deploying request, so it is not deleted")
	})

	t.Run("several open deploy requests are refused and the branch is kept", func(t *testing.T) {
		client := newClient(t)
		client.openDeployRequests = []*ps.DeployRequest{openFrom(58), openFrom(59)}

		_, err := conformanceEngine(client).Apply(t.Context(), applyRequest())

		require.Error(t, err)
		assert.False(t, engine.IsRetryable(err), "SchemaBot will not choose between deploy requests, however often it is retried")
		assert.Contains(t, err.Error(), "has 2 open deploy requests")
		assert.Nil(t, client.lastCreate)
		assert.Empty(t, client.deleteAttempts(), "the branch carries the deploy requests, so it is not deleted")
	})

	t.Run("a failed listing pauses the apply and keeps the branch", func(t *testing.T) {
		client := newClient(t)
		client.listErr = errors.New("planetscale unavailable")

		_, err := conformanceEngine(client).Apply(t.Context(), applyRequest())

		require.Error(t, err)
		assert.True(t, engine.IsOutcomeUnknown(err))
		assert.True(t, engine.IsRetryable(err))
		assert.ErrorContains(t, err, "planetscale unavailable")
		assert.Nil(t, client.lastCreate)
		assert.Empty(t, client.deleteAttempts(), "a deploy request that could not be read may be deploying from the branch")
	})

	t.Run("a branch with no open deploy request is carried on as the apply's own", func(t *testing.T) {
		client := newClient(t)
		req := applyRequest()
		req.Options = nil

		result, err := conformanceEngine(client).Apply(t.Context(), req)

		require.NoError(t, err)
		assert.True(t, result.Accepted)
		require.NotNil(t, client.lastCreate)
		assert.Equal(t, branch, client.lastCreate.Branch)
		assert.True(t, client.lastCreate.AutoDeleteBranch)
	})
}

package github

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateCheckRunRetriesSecondaryRateLimitedWrite(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	var attempts atomic.Int64
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.Contains(t, string(body), "schemabot/staging")
		if attempts.Add(1) == 1 {
			writeGitHubSecondaryRateLimitError(t, w, http.StatusTooManyRequests)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(gh.CheckRun{ID: new(int64(1234))}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	checkRunID, err := ic.CreateCheckRun(t.Context(), "octocat/hello-world", "abc123", CheckRunOptions{
		Name:   "schemabot/staging",
		Status: "in_progress",
	})

	require.NoError(t, err)
	assert.Equal(t, int64(1234), checkRunID)
	assert.Equal(t, int64(2), attempts.Load())
}

func TestUpdateCheckRunRetriesSecondaryRateLimitWrite(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	var attempts atomic.Int64
	mux.HandleFunc("PATCH /repos/octocat/hello-world/check-runs/1234", func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			writeGitHubSecondaryRateLimitError(t, w, http.StatusForbidden)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(gh.CheckRun{ID: new(int64(1234))}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	err := ic.UpdateCheckRun(t.Context(), "octocat/hello-world", 1234, CheckRunOptions{
		Name:   "schemabot/staging",
		Status: "completed",
	})

	require.NoError(t, err)
	assert.Equal(t, int64(2), attempts.Load())
}

func TestCreateIssueCommentRetriesSecondaryRateLimitedWrite(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	var attempts atomic.Int64
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			writeGitHubSecondaryRateLimitError(t, w, http.StatusTooManyRequests)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(gh.IssueComment{ID: new(int64(5678)), NodeID: new("IC_node5678")}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	commentID, nodeID, err := ic.CreateIssueComment(t.Context(), "octocat/hello-world", 1, "hello")

	require.NoError(t, err)
	assert.Equal(t, int64(5678), commentID)
	assert.Equal(t, "IC_node5678", nodeID)
	assert.Equal(t, int64(2), attempts.Load())
}

func TestAddReactionToCommentRetriesSecondaryRateLimitedWrite(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	var attempts atomic.Int64
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/5678/reactions", func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			writeGitHubSecondaryRateLimitError(t, w, http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusCreated)
		require.NoError(t, json.NewEncoder(w).Encode(gh.Reaction{ID: new(int64(9012))}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	err := ic.AddReactionToComment(t.Context(), "octocat/hello-world", 5678, "eyes")

	require.NoError(t, err)
	assert.Equal(t, int64(2), attempts.Load())
}

func TestFetchChangedFilesBetweenRequiresLinearHistory(t *testing.T) {
	tests := []struct {
		status  string
		wantErr bool
	}{
		{status: "ahead"},
		{status: "identical"},
		{status: "behind", wantErr: true},
		{status: "diverged", wantErr: true},
		{wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.status, func(t *testing.T) {
			client, mux := setupRateLimitedTestGitHubServer(t)
			mux.HandleFunc("GET /repos/octocat/hello-world/compare/base...head", func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
					Status: &tt.status,
					Files: []*gh.CommitFile{{
						Filename:  new("app/service.go"),
						Status:    new("modified"),
						Additions: new(4),
						Deletions: new(2),
					}},
				}))
			})

			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			files, err := ic.FetchChangedFilesBetween(t.Context(), "octocat/hello-world", "base", "head")
			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "cannot prove linear history")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "app/service.go", files[0].Filename)
		})
	}
}

func TestEditIssueCommentDoesNotRetryNonRateLimitWriteError(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	var attempts atomic.Int64
	mux.HandleFunc("PATCH /repos/octocat/hello-world/issues/comments/5678", func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		require.NoError(t, json.NewEncoder(w).Encode(gh.ErrorResponse{Message: "bad credentials"}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.EditIssueComment(t.Context(), "octocat/hello-world", 5678, "hello")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "401")
	assert.Equal(t, int64(1), attempts.Load())
}

// An edit returns when GitHub created the comment, so a caller can age the
// comment without spending a separate read on it.
func TestEditIssueCommentReturnsCommentCreatedAt(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("PATCH /repos/octocat/hello-world/issues/comments/5678", func(w http.ResponseWriter, _ *http.Request) {
		_, err := w.Write([]byte(`{"id":5678,"body":"hello","created_at":"2026-06-16T19:42:00Z"}`))
		require.NoError(t, err)
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	createdAt, err := ic.EditIssueComment(t.Context(), "octocat/hello-world", 5678, "hello")

	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 6, 16, 19, 42, 0, 0, time.UTC), createdAt.UTC())
}

// TestFindCheckRunByNameIgnoresForeignAppCheckRuns covers a PR commit that
// carries two completed check runs with the same name: a passing run created
// by another GitHub App and SchemaBot's own run, which has not passed. The
// lookup must return SchemaBot's own run so a same-named foreign run can
// never satisfy a gate that relies on this lookup.
func TestFindCheckRunByNameIgnoresForeignAppCheckRuns(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "SchemaBot (staging)", r.URL.Query().Get("check_name"))
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"total_count": 2,
			"check_runs": []map[string]any{
				{"id": 7, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "github-actions"}},
				{"id": 3, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "action_required", "app": map[string]any{"slug": "schemabot"}},
			},
		}))
	})

	ic := NewInstallationClientWithSlug(client, slog.New(slog.NewTextHandler(io.Discard, nil)), "schemabot")
	result, untrustedApps, err := ic.FindCheckRunByName(t.Context(), "octocat/hello-world", "abc123", "SchemaBot (staging)")

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, int64(3), result.ID)
	assert.Equal(t, "SchemaBot (staging)", result.Name)
	assert.Equal(t, "completed", result.Status)
	assert.Equal(t, "action_required", result.Conclusion)
	assert.Equal(t, []string{"github-actions"}, untrustedApps, "the ignored foreign app is reported for triage")
}

// TestFindCheckRunByNameReturnsNilWhenOnlyForeignAppRunsExist covers a PR
// commit where the only check run with the requested name was created by
// another GitHub App. The lookup must report the check run as missing so
// callers treat the gate as unsatisfied.
func TestFindCheckRunByNameReturnsNilWhenOnlyForeignAppRunsExist(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"total_count": 1,
			"check_runs": []map[string]any{
				{"id": 7, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "github-actions"}},
			},
		}))
	})

	ic := NewInstallationClientWithSlug(client, slog.New(slog.NewTextHandler(io.Discard, nil)), "schemabot")
	result, untrustedApps, err := ic.FindCheckRunByName(t.Context(), "octocat/hello-world", "abc123", "SchemaBot (staging)")

	require.NoError(t, err)
	assert.Nil(t, result)
	assert.Equal(t, []string{"github-actions"}, untrustedApps, "callers can distinguish an untrusted check from a missing one")
}

// TestFindCheckRunByNameReturnsMostRecentOwnAppRun covers a PR commit with
// several own-app check runs sharing the same name. The lookup must return
// the most recently created run (highest check run ID) regardless of the
// order GitHub lists them in, so a stale earlier run cannot mask the current
// gate state.
func TestFindCheckRunByNameReturnsMostRecentOwnAppRun(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"total_count": 2,
			"check_runs": []map[string]any{
				{"id": 3, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "failure", "app": map[string]any{"slug": "schemabot"}},
				{"id": 9, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
			},
		}))
	})

	ic := NewInstallationClientWithSlug(client, slog.New(slog.NewTextHandler(io.Discard, nil)), "schemabot")
	result, untrustedApps, err := ic.FindCheckRunByName(t.Context(), "octocat/hello-world", "abc123", "SchemaBot (staging)")

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, int64(9), result.ID)
	assert.Equal(t, "success", result.Conclusion)
	assert.Empty(t, untrustedApps)
}

// TestFindCheckRunByNameErrorsWhenOwnAppSlugUnknown covers the case where the
// client does not know its own GitHub App slug, so check run ownership cannot
// be verified. The lookup must return an error without querying GitHub —
// ownership ambiguity must never be converted into a result a gate could
// trust.
func TestFindCheckRunByNameErrorsWhenOwnAppSlugUnknown(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	var requests atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"total_count": 1,
			"check_runs": []map[string]any{
				{"id": 7, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
			},
		}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, untrustedApps, err := ic.FindCheckRunByName(t.Context(), "octocat/hello-world", "abc123", "SchemaBot (staging)")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "check run ownership cannot be verified")
	assert.Contains(t, err.Error(), "octocat/hello-world")
	assert.Contains(t, err.Error(), "abc123")
	assert.Nil(t, result)
	assert.Empty(t, untrustedApps)
	assert.Equal(t, int64(0), requests.Load())
}

// A schema directory listed via the GitHub Contents API at the documented
// 1000-entry cap is treated as truncated: schema discovery fails closed with an
// error naming the directory rather than proceeding with a possibly-incomplete
// list, which would otherwise surface as spurious DROP TABLE proposals or missed
// changes in the declarative differ.
func TestFetchSchemaFilesOptimizedFailsClosedWhenDirectoryAtCap(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)

	entries := make([]gh.RepositoryContent, 0, maxGitHubDirEntries)
	for i := range maxGitHubDirEntries {
		entries = append(entries, gh.RepositoryContent{
			Type: new("file"),
			Name: new("t" + strconv.Itoa(i) + ".sql"),
			Path: new("schema/t" + strconv.Itoa(i) + ".sql"),
		})
	}
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(entries))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	files, err := ic.FetchSchemaFilesOptimized(t.Context(), "octocat/hello-world", "abc123", "schema", "mysql")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrDirListingCapped)
	assert.Contains(t, err.Error(), "schema")
	assert.Nil(t, files)
}

// A schema directory below the Contents API cap is listed and its managed
// schema files are fetched unchanged.
func TestFetchSchemaFilesOptimizedSmallDirectory(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)

	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema", func(w http.ResponseWriter, _ *http.Request) {
		entries := []gh.RepositoryContent{
			{Type: new("file"), Name: new("users.sql"), Path: new("schema/users.sql")},
			{Type: new("file"), Name: new("README.md"), Path: new("schema/README.md")},
		}
		require.NoError(t, json.NewEncoder(w).Encode(entries))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema/users.sql", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:     new("file"),
			Name:     new("users.sql"),
			Path:     new("schema/users.sql"),
			Encoding: new("base64"),
			Content:  new(base64.StdEncoding.EncodeToString([]byte("CREATE TABLE users (id INT);"))),
		}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	files, err := ic.FetchSchemaFilesOptimized(t.Context(), "octocat/hello-world", "abc123", "schema", "mysql")

	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.Equal(t, "users.sql", files[0].Name)
	assert.Equal(t, "schema/users.sql", files[0].Path)
	assert.Equal(t, "CREATE TABLE users (id INT);", files[0].Content)
}

// A namespace directory under the schema root may be a symlink to a directory
// elsewhere in the repository (the layout some services use to share one
// canonical table set across many keyspaces). The server-side discovery follows
// the symlink, fetches the target's files, and presents them under the symlink's
// name so each symlinked keyspace becomes its own namespace — even when several
// symlinks point at the same target.
func TestFetchSchemaFilesOptimizedFollowsSymlinkedNamespaces(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)

	// The Contents API directory listing returns symlink entries WITHOUT a
	// target; the target is only populated when the symlink path is fetched
	// directly (mirrored by the per-symlink handlers below).
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema", func(w http.ResponseWriter, _ *http.Request) {
		entries := []gh.RepositoryContent{
			{Type: new("file"), Name: new("schemabot.yaml"), Path: new("schema/schemabot.yaml")},
			{Type: new("symlink"), Name: new("shard_001"), Path: new("schema/shard_001")},
			{Type: new("symlink"), Name: new("shard_002"), Path: new("schema/shard_002")},
		}
		require.NoError(t, json.NewEncoder(w).Encode(entries))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema/shard_001", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type: new("symlink"), Name: new("shard_001"), Path: new("schema/shard_001"), Target: new("../canonical/shard"),
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema/shard_002", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type: new("symlink"), Name: new("shard_002"), Path: new("schema/shard_002"), Target: new("../canonical/shard"),
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/canonical/shard", func(w http.ResponseWriter, _ *http.Request) {
		entries := []gh.RepositoryContent{
			{Type: new("file"), Name: new("orders.sql"), Path: new("canonical/shard/orders.sql")},
		}
		require.NoError(t, json.NewEncoder(w).Encode(entries))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/canonical/shard/orders.sql", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:     new("file"),
			Name:     new("orders.sql"),
			Path:     new("canonical/shard/orders.sql"),
			Encoding: new("base64"),
			Content:  new(base64.StdEncoding.EncodeToString([]byte("CREATE TABLE orders (id INT);"))),
		}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	files, err := ic.FetchSchemaFilesOptimized(t.Context(), "octocat/hello-world", "abc123", "schema", "vitess")
	require.NoError(t, err)

	// Both symlinked keyspaces are discovered, each carrying the shared target's
	// content but labeled under its own namespace path.
	require.Len(t, files, 2)
	assert.Equal(t, "schema/shard_001/orders.sql", files[0].Path)
	assert.Equal(t, "schema/shard_002/orders.sql", files[1].Path)
	for _, f := range files {
		assert.Equal(t, "orders.sql", f.Name)
		assert.Equal(t, "CREATE TABLE orders (id INT);", f.Content)
	}

	// Grouping keys each file under its symlink (keyspace) name.
	grouped, _, err := groupFilesByNamespace(files, "schema", "", nil)
	require.NoError(t, err)
	require.Contains(t, grouped, "shard_001")
	require.Contains(t, grouped, "shard_002")
}

// A symlinked namespace whose target escapes the repository root is rejected
// rather than followed, so a crafted schema layout cannot read files outside the
// repository.
func TestFetchSchemaFilesOptimizedRejectsEscapingSymlink(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)

	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema", func(w http.ResponseWriter, _ *http.Request) {
		entries := []gh.RepositoryContent{
			{Type: new("symlink"), Name: new("evil"), Path: new("schema/evil"), Target: new("../../../../etc")},
		}
		require.NoError(t, json.NewEncoder(w).Encode(entries))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FetchSchemaFilesOptimized(t.Context(), "octocat/hello-world", "abc123", "schema", "mysql")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "outside the repository")
}

// A namespace symlink that resolves back to its own path is rejected rather than
// re-fetched, which would otherwise loop or surface a confusing "not a directory"
// error from the directory listing.
func TestFetchSchemaFilesOptimizedRejectsSelfReferentialSymlink(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)

	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema", func(w http.ResponseWriter, _ *http.Request) {
		entries := []gh.RepositoryContent{
			{Type: new("symlink"), Name: new("shard_001"), Path: new("schema/shard_001"), Target: new("shard_001")},
		}
		require.NoError(t, json.NewEncoder(w).Encode(entries))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FetchSchemaFilesOptimized(t.Context(), "octocat/hello-world", "abc123", "schema", "mysql")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "distinct directory")
}

// When the Contents API cannot list the schema root, discovery falls back to the
// git tree. A symlinked namespace there is a mode-120000 blob whose target's
// files live outside the schema root, so the fallback cannot resolve it and must
// fail closed rather than silently dropping the symlinked schema (which would
// otherwise surface as a missing keyspace / spurious DROP proposals).
func TestFetchSchemaFilesFromTreeFailsClosedOnSymlink(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)

	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"truncated": false,
			"tree": []map[string]any{
				{"path": "schema/shard_001", "mode": "120000", "type": "blob", "sha": "deadbeef"},
			},
		}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FetchSchemaFilesOptimized(t.Context(), "octocat/hello-world", "abc123", "schema", "mysql")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "symlink")
}

// TestFindCheckRunByNameAcceptsTrustedSiblingAppCheckRun covers the
// split-deployment topology where the looked-up check run was created by a
// sibling SchemaBot deployment's GitHub App. The lookup must return the
// sibling App's run when its slug is configured as trusted, while a
// same-named run from an unconfigured app is still ignored.
func TestFindCheckRunByNameAcceptsTrustedSiblingAppCheckRun(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"total_count": 2,
			"check_runs": []map[string]any{
				{"id": 9, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "failure", "app": map[string]any{"slug": "github-actions"}},
				{"id": 3, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot-staging"}},
			},
		}))
	})

	ic := NewInstallationClientWithSlug(client, slog.New(slog.NewTextHandler(io.Discard, nil)), "schemabot-production", "schemabot-staging")
	result, untrustedApps, err := ic.FindCheckRunByName(t.Context(), "octocat/hello-world", "abc123", "SchemaBot (staging)")

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, int64(3), result.ID)
	assert.Equal(t, "completed", result.Status)
	assert.Equal(t, "success", result.Conclusion)
	assert.Equal(t, []string{"github-actions"}, untrustedApps)
}

// TestFindCheckRunByNameProceedsWithTrustedSlugsWhenOwnSlugUnknown covers a
// client that failed to fetch its own App slug but has trusted sibling slugs
// configured. The configured slugs are statically verifiable, so the lookup
// proceeds and matches the sibling App's run instead of failing closed on the
// missing own slug.
func TestFindCheckRunByNameProceedsWithTrustedSlugsWhenOwnSlugUnknown(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"total_count": 1,
			"check_runs": []map[string]any{
				{"id": 4, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot-staging"}},
			},
		}))
	})

	ic := NewInstallationClientWithSlug(client, slog.New(slog.NewTextHandler(io.Discard, nil)), "", "schemabot-staging")
	result, untrustedApps, err := ic.FindCheckRunByName(t.Context(), "octocat/hello-world", "abc123", "SchemaBot (staging)")

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, int64(4), result.ID)
	assert.Equal(t, "success", result.Conclusion)
	assert.Empty(t, untrustedApps)
}

// TestGetPRCheckStatusesClassifiesTrustedSiblingAppAsSchemaBot verifies that
// aggregate checks created by a trusted sibling SchemaBot deployment's App are
// classified as SchemaBot checks. Sibling aggregate checks are governed by
// SchemaBot's own promotion and merge gates, so the passing-checks gate must
// not treat them as external CI that can block apply.
func TestGetPRCheckStatusesClassifiesTrustedSiblingAppAsSchemaBot(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/status", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"state": "pending", "statuses": []map[string]any{}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"total_count": 3,
			"check_runs": []map[string]any{
				{"id": 1, "name": "SchemaBot (production)", "status": "completed", "conclusion": "action_required", "app": map[string]any{"slug": "schemabot-production"}},
				{"id": 2, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "action_required", "app": map[string]any{"slug": "schemabot-staging"}},
				{"id": 3, "name": "ci/build", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "github-actions"}},
			},
		}))
	})

	ic := NewInstallationClientWithSlug(client, slog.New(slog.NewTextHandler(io.Discard, nil)), "schemabot-production", "schemabot-staging")
	statuses, err := ic.GetPRCheckStatuses(t.Context(), "octocat/hello-world", "abc123", nil)

	require.NoError(t, err)
	require.Len(t, statuses, 3)
	byName := make(map[string]PRCheckStatus, len(statuses))
	for _, s := range statuses {
		byName[s.Name] = s
	}
	assert.True(t, byName["SchemaBot (production)"].IsSchemaBot, "own App check must be classified as SchemaBot")
	assert.True(t, byName["SchemaBot (staging)"].IsSchemaBot, "trusted sibling App check must be classified as SchemaBot")
	assert.False(t, byName["ci/build"].IsSchemaBot, "unrelated app check must remain external CI")
}

// registerBaseTipRef serves the base-branch ref resolution the freshness
// comparison performs before comparing commits. The tip SHA is deliberately
// distinct from any PR-object base snapshot: the comparison must observe the
// branch's current tip, which GitHub only exposes via the ref.
func registerBaseTipRef(t *testing.T, mux *http.ServeMux, tipSHA string) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Reference{
			Ref:    new("refs/heads/main"),
			Object: &gh.GitObject{Type: new("commit"), SHA: &tipSHA},
		}))
	})
}

func TestSchemaPathsChangedSinceMergeBase(t *testing.T) {
	tests := []struct {
		name         string
		mergeTreeSHA string
		tipTreeSHA   string
		mergeHasPath bool
		tipHasPath   bool
		wantChanged  []string
	}{
		{
			name:         "same schema tree ignores unrelated base commits",
			mergeTreeSHA: "schema-tree",
			tipTreeSHA:   "schema-tree",
			mergeHasPath: true,
			tipHasPath:   true,
		},
		{
			name:         "schema tree changed on base tip is stale",
			mergeTreeSHA: "schema-tree-old",
			tipTreeSHA:   "schema-tree-new",
			mergeHasPath: true,
			tipHasPath:   true,
			wantChanged:  []string{"schema"},
		},
		{
			name:        "schema path added on base is stale",
			tipTreeSHA:  "schema-tree-new",
			tipHasPath:  true,
			wantChanged: []string{"schema"},
		},
		{
			name:         "schema path removed on base is stale",
			mergeTreeSHA: "schema-tree-old",
			mergeHasPath: true,
			wantChanged:  []string{"schema"},
		},
		{
			name: "path absent at both commits is unchanged",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupRateLimitedTestGitHubServer(t)
			registerBaseTipRef(t, mux, "base-tip-sha")
			mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...head-sha", func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
					MergeBaseCommit: &gh.RepositoryCommit{SHA: new("merge-base-sha")},
				}))
			})
			registerRootTree := func(pattern string, hasPath bool, schemaTreeSHA string) {
				mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) {
					entries := []*gh.TreeEntry{}
					if hasPath {
						entries = append(entries, &gh.TreeEntry{Path: new("schema"), Type: new("tree"), SHA: &schemaTreeSHA})
					}
					require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: entries}))
				})
			}
			registerRootTree("GET /repos/octocat/hello-world/git/trees/merge-base-sha", tt.mergeHasPath, tt.mergeTreeSHA)
			registerRootTree("GET /repos/octocat/hello-world/git/trees/base-tip-sha", tt.tipHasPath, tt.tipTreeSHA)
			registerRootTree("GET /repos/octocat/hello-world/git/trees/head-sha", true, "schema-tree")
			registerEmptyTree(t, mux, "schema-tree")

			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			changed, linkTargets, baseTipSHA, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", []string{"schema"})

			require.NoError(t, err)
			assert.Equal(t, tt.wantChanged, changed)
			assert.Nil(t, linkTargets, "a change to the path itself names no link target")
			assert.Equal(t, "base-tip-sha", baseTipSHA)
		})
	}
}

// A read that fails on a later path still returns the path already found
// changed, so the caller can answer "stale" rather than "could not check" for a
// branch already proven to be missing a newer base change.
func TestSchemaPathsChangedSinceMergeBaseKeepsChangedPathsBesideReadError(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	registerBaseTipRef(t, mux, "base-tip-sha")
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...head-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
			MergeBaseCommit: &gh.RepositoryCommit{SHA: new("merge-base-sha")},
		}))
	})
	for commit, schemaTree := range map[string]string{"merge-base-sha": "schema-tree-old", "base-tip-sha": "schema-tree-new"} {
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+commit, func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
				{Path: new("schema"), Type: new("tree"), SHA: new(schemaTree)},
				{Path: new("links"), Type: new("tree"), SHA: new("links-tree")},
			}}))
		})
	}
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/links-tree", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	changed, _, baseTipSHA, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", []string{"schema", "links/staging"})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "resolve schema path links/staging")
	assert.Equal(t, []string{"schema"}, changed)
	assert.Equal(t, "base-tip-sha", baseTipSHA)
}

func TestSchemaPathsChangedSinceMergeBaseFailsWithoutMergeBase(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	registerBaseTipRef(t, mux, "base-tip-sha")
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...head-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, _, _, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", []string{"schema"})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "returned no merge base")
}

// The base branch is compared by resolving its ref to the current tip; if the
// ref cannot be resolved the comparison must fail (the caller rejects the
// apply) rather than report the schema paths as unchanged.
func TestSchemaPathsChangedSinceMergeBaseFailsWhenBaseRefUnresolvable(t *testing.T) {
	client, _ := setupRateLimitedTestGitHubServer(t)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, _, _, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", []string{"schema"})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "get ref heads/main")
}

func TestSchemaPathsChangedSinceMergeBaseFailsWhenBaseRefHasNoCommit(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Reference{Ref: new("refs/heads/main")}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, _, _, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", []string{"schema"})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "resolved to no commit")
}

func TestSchemaPathsChangedSinceMergeBaseDetectsSymlinkRetarget(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	var mergeRootRequests, baseRootRequests, headRootRequests atomic.Int32
	var mergeSchemaRequests, baseSchemaRequests atomic.Int32
	registerBaseTipRef(t, mux, "base-tip-sha")
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...head-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
			MergeBaseCommit: &gh.RepositoryCommit{SHA: new("merge-base-sha")},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/merge-base-sha", func(w http.ResponseWriter, _ *http.Request) {
		mergeRootRequests.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
			{Path: new("schema"), Type: new("tree"), SHA: new("merge-schema-tree")},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/base-tip-sha", func(w http.ResponseWriter, _ *http.Request) {
		baseRootRequests.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
			{Path: new("schema"), Type: new("tree"), SHA: new("base-schema-tree")},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/head-sha", func(w http.ResponseWriter, _ *http.Request) {
		headRootRequests.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
			{Path: new("schema"), Type: new("tree"), SHA: new("base-schema-tree")},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/merge-schema-tree", func(w http.ResponseWriter, _ *http.Request) {
		mergeSchemaRequests.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
			{Path: new("base"), Type: new("tree"), SHA: new("resolved-schema-tree")},
			{Path: new("production"), Type: new("blob"), Mode: new(gitSymlinkMode), SHA: new("old-link")},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/base-schema-tree", func(w http.ResponseWriter, _ *http.Request) {
		baseSchemaRequests.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{Entries: []*gh.TreeEntry{
			{Path: new("base"), Type: new("tree"), SHA: new("resolved-schema-tree")},
			{Path: new("production"), Type: new("blob"), Mode: new(gitSymlinkMode), SHA: new("new-link")},
		}}))
	})
	registerEmptyTree(t, mux, "resolved-schema-tree")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	changed, linkTargets, baseTipSHA, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", []string{"schema/base", "schema/production"})

	require.NoError(t, err)
	assert.Equal(t, []string{"schema/production"}, changed, "only the retargeted symlink changed")
	assert.Nil(t, linkTargets, "the symlink itself changed, so no link target is named")
	assert.Equal(t, "base-tip-sha", baseTipSHA)
	assert.Equal(t, int32(1), mergeRootRequests.Load())
	assert.Equal(t, int32(1), baseRootRequests.Load())
	assert.Equal(t, int32(1), headRootRequests.Load(), "the head shares the base tip's schema directory, so the head costs one root read")
	assert.Equal(t, int32(1), mergeSchemaRequests.Load())
	assert.Equal(t, int32(1), baseSchemaRequests.Load())
}

func TestSchemaPathsChangedSinceMergeBaseUsesRootTreeSHA(t *testing.T) {
	client, mux := setupRateLimitedTestGitHubServer(t)
	registerBaseTipRef(t, mux, "base-tip-sha")
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...head-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
			MergeBaseCommit: &gh.RepositoryCommit{SHA: new("merge-base-sha")},
		}))
	})
	for _, ref := range []string{"merge-base-sha", "base-tip-sha", "head-sha"} {
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+ref, func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{SHA: new("same-root-tree")}))
		})
	}
	registerEmptyTree(t, mux, "same-root-tree")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	changed, _, _, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", []string{"."})

	require.NoError(t, err)
	assert.Empty(t, changed, "different commit SHAs with the same root tree are unchanged")
}

// The schema freshness gate follows the symlinks schema discovery reads
// through: a namespace symlink directly inside an environment's schema
// directory, and an environment path that is itself a symlink to the schema
// directory. Those links are taken from the base tip and from the head, since
// discovery reads the head, and the base branch changing what one of them
// names after the PR diverged makes the PR stale even when the schema
// directory's own tree object is the same at both commits. Symlinks inside a
// namespace directory are skipped by discovery, so they are not read and
// cannot fail the check. Every case compares merge-base-sha with base-tip-sha
// and reads the head at head-sha; a tree or blob a case does not list is not
// found, so a read the comparison should not make fails the case.
func TestSchemaPathsChangedSinceMergeBaseFollowsDiscoveredSymlinks(t *testing.T) {
	tooManyLinks := make([]*gh.TreeEntry, maxSchemaSymlinkReads+1)
	tooManyLinkTargets := make(map[string]string, len(tooManyLinks))
	for i := range tooManyLinks {
		sha := "namespace-link-" + strconv.Itoa(i)
		tooManyLinks[i] = linkTreeEntry("app_db_"+strconv.Itoa(i), sha)
		tooManyLinkTargets[sha] = "../tables"
	}

	tests := []struct {
		name        string
		schemaPaths []string
		trees       map[string][]*gh.TreeEntry
		links       map[string]string
		wantChanged []string
		// wantLinkTargets is the changed target reported for each path that is
		// changed only because a symlink's target changed.
		wantLinkTargets map[string]string
		wantErr         string
	}{
		{
			name:            "base edited a table behind the namespace symlink",
			wantLinkTargets: map[string]string{"db/staging": "db/tables"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-old")},
				"db-new":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-new")},
				"staging-tree":   {linkTreeEntry("app_db", "namespace-link")},
			},
			links:       map[string]string{"namespace-link": "../tables"},
			wantChanged: []string{"db/staging"},
		},
		{
			name: "table directory unchanged on base",
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-old")},
				"db-new":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-old"), dirTreeEntry("docs", "docs-new")},
				"staging-tree":   {linkTreeEntry("app_db", "namespace-link")},
			},
			links: map[string]string{"namespace-link": "../tables"},
		},
		{
			name:            "namespace symlink only the head adds, to a table directory the base edited",
			wantLinkTargets: map[string]string{"db/production": "tables"},
			schemaPaths:     []string{"db/production"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha":  {dirTreeEntry("db", "db-old"), dirTreeEntry("tables", "tables-old")},
				"base-tip-sha":    {dirTreeEntry("db", "db-old"), dirTreeEntry("tables", "tables-new")},
				"head-sha":        {dirTreeEntry("db", "db-head"), dirTreeEntry("tables", "tables-old")},
				"db-old":          {fileTreeEntry("README.md", "readme")},
				"db-head":         {fileTreeEntry("README.md", "readme"), dirTreeEntry("production", "production-head")},
				"production-head": {linkTreeEntry("app_db", "head-link")},
			},
			links:       map[string]string{"head-link": "../../tables"},
			wantChanged: []string{"db/production"},
		},
		{
			name:        "namespace symlink only the head adds, to a table directory the base left alone",
			schemaPaths: []string{"db/production"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha":  {dirTreeEntry("db", "db-old"), dirTreeEntry("tables", "tables-old")},
				"base-tip-sha":    {dirTreeEntry("db", "db-new"), dirTreeEntry("tables", "tables-old")},
				"head-sha":        {dirTreeEntry("db", "db-head"), dirTreeEntry("tables", "tables-old")},
				"db-old":          {fileTreeEntry("README.md", "readme")},
				"db-new":          {fileTreeEntry("README.md", "readme-new")},
				"db-head":         {fileTreeEntry("README.md", "readme"), dirTreeEntry("production", "production-head")},
				"production-head": {linkTreeEntry("app_db", "head-link")},
			},
			links: map[string]string{"head-link": "../../tables"},
		},
		{
			name:            "namespace symlink the head repoints at a table directory the base edited",
			wantLinkTargets: map[string]string{"db/staging": "db/tables_b"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-head")},
				"db-old":         {dirTreeEntry("staging", "staging-base"), dirTreeEntry("tables_a", "a-old"), dirTreeEntry("tables_b", "b-old")},
				"db-new":         {dirTreeEntry("staging", "staging-base"), dirTreeEntry("tables_a", "a-old"), dirTreeEntry("tables_b", "b-new")},
				"db-head":        {dirTreeEntry("staging", "staging-head"), dirTreeEntry("tables_a", "a-old"), dirTreeEntry("tables_b", "b-old")},
				"staging-base":   {linkTreeEntry("app_db", "link-a")},
				"staging-head":   {linkTreeEntry("app_db", "link-b")},
			},
			links:       map[string]string{"link-a": "../tables_a", "link-b": "../tables_b"},
			wantChanged: []string{"db/staging"},
		},
		{
			name:            "every schema path whose namespace symlink names the changed directory is reported",
			wantLinkTargets: map[string]string{"db/staging": "db/tables", "db/production": "db/tables"},
			schemaPaths:     []string{"db/staging", "db/production"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "env-tree"), dirTreeEntry("production", "env-tree"), dirTreeEntry("tables", "tables-old")},
				"db-new":         {dirTreeEntry("staging", "env-tree"), dirTreeEntry("production", "env-tree"), dirTreeEntry("tables", "tables-new")},
				"env-tree":       {linkTreeEntry("app_db", "namespace-link")},
			},
			links:       map[string]string{"namespace-link": "../tables"},
			wantChanged: []string{"db/staging", "db/production"},
		},
		{
			name: "symlinks inside namespace directories are not read",
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-old")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-old")},
				"staging-tree":   {dirTreeEntry("app_db", "app-db-tree"), linkTreeEntry("shared", "namespace-link")},
				"app-db-tree":    {fileTreeEntry("users.sql", "users-v1"), linkTreeEntry("cache", "absolute-link")},
				"tables-old":     {fileTreeEntry("orders.sql", "orders-v1"), linkTreeEntry("cache", "escaping-link")},
			},
			links: map[string]string{"namespace-link": "../tables", "absolute-link": "/tmp/cache", "escaping-link": "../../../outside"},
		},
		{
			name:            "environment symlink whose schema directory the base edited",
			wantLinkTargets: map[string]string{"db/staging": "db/shared"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {linkTreeEntry("staging", "environment-link"), dirTreeEntry("shared", "shared-old")},
				"db-new":         {linkTreeEntry("staging", "environment-link"), dirTreeEntry("shared", "shared-new")},
				"shared-old":     {fileTreeEntry("users.sql", "users-v1")},
				"shared-new":     {fileTreeEntry("users.sql", "users-v2")},
			},
			links:       map[string]string{"environment-link": "shared"},
			wantChanged: []string{"db/staging"},
		},
		{
			name:            "namespace symlink inside the directory an environment symlink names",
			wantLinkTargets: map[string]string{"db/staging": "db/tables"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {linkTreeEntry("staging", "environment-link"), dirTreeEntry("shared", "shared-tree"), dirTreeEntry("tables", "tables-old")},
				"db-new":         {linkTreeEntry("staging", "environment-link"), dirTreeEntry("shared", "shared-tree"), dirTreeEntry("tables", "tables-new")},
				"shared-tree":    {linkTreeEntry("app_db", "namespace-link")},
			},
			links:       map[string]string{"environment-link": "shared", "namespace-link": "../tables"},
			wantChanged: []string{"db/staging"},
		},
		{
			name:            "namespace symlink target the base added",
			wantLinkTargets: map[string]string{"db/staging": "db/tables"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "staging-tree")},
				"db-new":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-new")},
				"staging-tree":   {linkTreeEntry("app_db", "namespace-link")},
			},
			links:       map[string]string{"namespace-link": "../tables"},
			wantChanged: []string{"db/staging"},
		},
		{
			name:            "namespace symlink target the base removed",
			wantLinkTargets: map[string]string{"db/staging": "db/tables"},
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-new")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-old")},
				"db-new":         {dirTreeEntry("staging", "staging-tree")},
				"staging-tree":   {linkTreeEntry("app_db", "namespace-link")},
			},
			links:       map[string]string{"namespace-link": "../tables"},
			wantChanged: []string{"db/staging"},
		},
		{
			name: "namespace symlink target that runs through another symlink cannot be verified",
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-old")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "staging-tree"), linkTreeEntry("tables", "tables-link")},
				"staging-tree":   {linkTreeEntry("app_db", "namespace-link")},
			},
			links:   map[string]string{"namespace-link": "../tables/app"},
			wantErr: "path passes through a non-directory entry",
		},
		{
			name: "more distinct namespace symlinks than a comparison reads cannot be verified",
			trees: map[string][]*gh.TreeEntry{
				"merge-base-sha": {dirTreeEntry("db", "db-old")},
				"base-tip-sha":   {dirTreeEntry("db", "db-old")},
				"head-sha":       {dirTreeEntry("db", "db-old")},
				"db-old":         {dirTreeEntry("staging", "staging-tree"), dirTreeEntry("tables", "tables-old")},
				"staging-tree":   tooManyLinks,
			},
			links:   tooManyLinkTargets,
			wantErr: "more than the " + strconv.Itoa(maxSchemaSymlinkReads) + " distinct symlinks",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupRateLimitedTestGitHubServer(t)
			registerFreshnessCommits(t, mux)
			for sha, entries := range tt.trees {
				registerTreeEntries(t, mux, sha, entries...)
			}
			for sha, target := range tt.links {
				mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/"+sha, func(w http.ResponseWriter, _ *http.Request) {
					require.NoError(t, json.NewEncoder(w).Encode(gh.Blob{Content: new(target), Encoding: new("utf-8")}))
				})
			}
			schemaPaths := tt.schemaPaths
			if schemaPaths == nil {
				schemaPaths = []string{"db/staging"}
			}

			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			changed, linkTargets, _, err := ic.SchemaPathsChangedSinceMergeBase(t.Context(), "octocat/hello-world", "main", "head-sha", schemaPaths)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Empty(t, changed)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantChanged, changed)
			assert.Equal(t, tt.wantLinkTargets, linkTargets)
		})
	}
}

// registerFreshnessCommits serves the base tip (base-tip-sha) and the merge
// base (merge-base-sha) a freshness comparison against head-sha resolves.
func registerFreshnessCommits(t *testing.T, mux *http.ServeMux) {
	t.Helper()
	registerBaseTipRef(t, mux, "base-tip-sha")
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/base-tip-sha...head-sha", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.CommitsComparison{
			MergeBaseCommit: &gh.RepositoryCommit{SHA: new("merge-base-sha")},
		}))
	})
}

// registerTreeEntries serves one shallow tree level, sha, holding entries.
func registerTreeEntries(t *testing.T, mux *http.ServeMux, sha string, entries ...*gh.TreeEntry) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+sha, func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{SHA: new(sha), Entries: entries}))
	})
}

func dirTreeEntry(name, sha string) *gh.TreeEntry {
	return &gh.TreeEntry{Path: new(name), Type: new("tree"), Mode: new(gitTreeMode), SHA: new(sha)}
}

func fileTreeEntry(name, sha string) *gh.TreeEntry {
	return &gh.TreeEntry{Path: new(name), Type: new("blob"), Mode: new("100644"), SHA: new(sha)}
}

func linkTreeEntry(name, sha string) *gh.TreeEntry {
	return &gh.TreeEntry{Path: new(name), Type: new("blob"), Mode: new(gitSymlinkMode), SHA: new(sha)}
}

func registerEmptyTree(t *testing.T, mux *http.ServeMux, sha string) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+sha, func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Tree{SHA: new(sha)}))
	})
}

func setupRateLimitedTestGitHubServer(t *testing.T) (*gh.Client, *http.ServeMux) {
	t.Helper()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(&http.Client{Transport: newGitHubRateLimitTransport(http.DefaultTransport)})
	client.DisableRateLimitCheck = true
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL

	return client, mux
}

func writeGitHubSecondaryRateLimitError(t *testing.T, w http.ResponseWriter, statusCode int) {
	t.Helper()

	w.Header().Set("X-RateLimit-Remaining", "1")
	w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(-time.Second).Unix(), 10))
	w.WriteHeader(statusCode)
	require.NoError(t, json.NewEncoder(w).Encode(gh.ErrorResponse{
		Message:          "You have exceeded a secondary rate limit",
		DocumentationURL: "https://docs.github.com/rest/using-the-rest-api/rate-limits-for-the-rest-api#about-secondary-rate-limits",
	}))
}

// serveMergeQueueEntries serves GitHub's merge queue GraphQL query: the
// entry head commits of each base branch's queue, one page per call, so a
// test can check that every page is read. An entry written "oid#n" is built
// for pull request n; a bare oid names no pull request. A branch absent from
// the map has no merge queue. It returns the branches each request asked for,
// in order.
func serveMergeQueueEntries(t *testing.T, mux *http.ServeMux, pagesByBranch map[string][][]string) *[]string {
	t.Helper()
	var asked []string
	mux.HandleFunc("POST /graphql", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Contains(t, body.Query, "mergeQueue(branch: $branch)")
		assert.Equal(t, "octocat", body.Variables["owner"])
		assert.Equal(t, "hello-world", body.Variables["name"])
		branch, _ := body.Variables["branch"].(string)
		asked = append(asked, branch)
		pages, ok := pagesByBranch[branch]
		if !ok {
			_, err := w.Write([]byte(`{"data":{"repository":{"mergeQueue":null}}}`))
			require.NoError(t, err)
			return
		}
		page := 0
		if after, _ := body.Variables["after"].(string); after != "" {
			page, _ = strconv.Atoi(after)
		}
		nodes := make([]map[string]any, 0, len(pages[page]))
		for _, entry := range pages[page] {
			oid, number, built := strings.Cut(entry, "#")
			node := map[string]any{"headCommit": map[string]string{"oid": oid}}
			if built {
				pr, err := strconv.Atoi(number)
				require.NoError(t, err)
				node["pullRequest"] = map[string]int{"number": pr}
			}
			nodes = append(nodes, node)
		}
		hasNext := page+1 < len(pages)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"repository": map[string]any{"mergeQueue": map[string]any{
			"entries": map[string]any{"nodes": nodes, "pageInfo": map[string]any{"hasNextPage": hasNext, "endCursor": strconv.Itoa(page + 1)}},
		}}}}))
	})
	return &asked
}

// The queue branches are listed in one request for every base branch, and
// each group's base branch and PR come from its branch name, including a base
// branch whose own name contains slashes. Each base branch's merge queue is
// read once, every page of it, to confirm the groups.
func TestListMergeQueueHeadsReadsEveryMergeGroup(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	requests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/git/matching-refs/heads/gh-readonly-queue/", func(w http.ResponseWriter, _ *http.Request) {
		requests++
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.Reference{
			{Ref: new("refs/heads/gh-readonly-queue/main/pr-412-0a1b2c3d"), Object: &gh.GitObject{SHA: new("group-412")}},
			{Ref: new("refs/heads/gh-readonly-queue/main/pr-415-9f8e7d6c"), Object: &gh.GitObject{SHA: new("group-415")}},
			{Ref: new("refs/heads/gh-readonly-queue/release/2026-11/pr-418-4e5f6a7b"), Object: &gh.GitObject{SHA: new("group-418")}},
		}))
	})
	asked := serveMergeQueueEntries(t, mux, map[string][][]string{
		"main":            {{"group-412"}, {"group-415"}},
		"release/2026-11": {{"group-418"}},
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	heads, err := ic.ListMergeQueueHeads(t.Context(), "octocat/hello-world")

	require.NoError(t, err)
	assert.Equal(t, 1, requests)
	assert.Equal(t, []string{"main", "main", "release/2026-11"}, *asked, "each base branch's queue is read once, every page of it")
	assert.Equal(t, []MergeQueueHead{
		{Ref: "gh-readonly-queue/main/pr-412-0a1b2c3d", BaseRef: "main", PR: 412, HeadSHA: "group-412"},
		{Ref: "gh-readonly-queue/main/pr-415-9f8e7d6c", BaseRef: "main", PR: 415, HeadSHA: "group-415"},
		{Ref: "gh-readonly-queue/release/2026-11/pr-418-4e5f6a7b", BaseRef: "release/2026-11", PR: 418, HeadSHA: "group-418"},
	}, heads)
}

// Anyone who can push a branch can name it gh-readonly-queue/..., and a
// passing check on such a commit would pass whatever else points at it. So a
// branch counts as a merge group only when GitHub's merge queue for its base
// branch has an entry headed at the branch's commit. A branch the queue does
// not list, or whose name does not say its base branch, is left out.
func TestListMergeQueueHeadsLeavesOutBranchesTheQueueDoesNotList(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/matching-refs/heads/gh-readonly-queue/", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.Reference{
			{Ref: new("refs/heads/gh-readonly-queue/main/pr-412-0a1b2c3d"), Object: &gh.GitObject{SHA: new("group-412")}},
			{Ref: new("refs/heads/gh-readonly-queue/main/pr-77-feedface"), Object: &gh.GitObject{SHA: new("pushed-by-hand")}},
			{Ref: new("refs/heads/gh-readonly-queue/no-pr-segment"), Object: &gh.GitObject{SHA: new("unparsed")}},
		}))
	})
	asked := serveMergeQueueEntries(t, mux, map[string][][]string{"main": {{"group-412"}}})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	heads, err := ic.ListMergeQueueHeads(t.Context(), "octocat/hello-world")

	require.NoError(t, err)
	assert.Equal(t, []MergeQueueHead{
		{Ref: "gh-readonly-queue/main/pr-412-0a1b2c3d", BaseRef: "main", PR: 412, HeadSHA: "group-412"},
	}, heads)
	assert.Equal(t, []string{"main"}, *asked, "a branch with no base branch in its name asks no queue")
}

// A merge group whose branch name carries no PR number takes it from its
// merge queue entry.
func TestListMergeQueueHeadsTakesThePRFromTheQueueEntry(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/matching-refs/heads/gh-readonly-queue/", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.Reference{
			{Ref: new("refs/heads/gh-readonly-queue/main/pr-x-1a2b"), Object: &gh.GitObject{SHA: new("group-7")}},
		}))
	})
	serveMergeQueueEntries(t, mux, map[string][][]string{"main": {{"group-7#7"}}})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	heads, err := ic.ListMergeQueueHeads(t.Context(), "octocat/hello-world")

	require.NoError(t, err)
	assert.Equal(t, []MergeQueueHead{
		{Ref: "gh-readonly-queue/main/pr-x-1a2b", BaseRef: "main", PR: 7, HeadSHA: "group-7"},
	}, heads)
}

// The entry lookup reads every page of the base branch's queue, accepts the
// refs/heads/ prefix a merge_group delivery carries, and returns 0 when no
// entry has the commit.
func TestMergeQueueEntryPRFindsTheEntryForAHead(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	asked := serveMergeQueueEntries(t, mux, map[string][][]string{"main": {{"group-412#412"}, {"group-415#415", "group-9"}}})
	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

	pr, err := ic.MergeQueueEntryPR(t.Context(), "octocat/hello-world", "refs/heads/main", "group-415")
	require.NoError(t, err)
	assert.Equal(t, 415, pr)
	assert.Equal(t, []string{"main", "main"}, *asked)

	pr, err = ic.MergeQueueEntryPR(t.Context(), "octocat/hello-world", "main", "group-9")
	require.NoError(t, err)
	assert.Equal(t, 0, pr, "an entry GitHub names no pull request for")

	pr, err = ic.MergeQueueEntryPR(t.Context(), "octocat/hello-world", "main", "not-queued")
	require.NoError(t, err)
	assert.Equal(t, 0, pr)
}

// A base branch with queue branches but no merge queue GitHub will return, as
// when the App cannot read merge queues, is an error rather than an empty
// queue, so the caller reports the queue as unread instead of clean.
func TestListMergeQueueHeadsFailsWhenTheQueueCannotBeRead(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/matching-refs/heads/gh-readonly-queue/", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.Reference{
			{Ref: new("refs/heads/gh-readonly-queue/main/pr-412-0a1b2c3d"), Object: &gh.GitObject{SHA: new("group-412")}},
		}))
	})
	serveMergeQueueEntries(t, mux, map[string][][]string{})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	heads, err := ic.ListMergeQueueHeads(t.Context(), "octocat/hello-world")

	require.Error(t, err)
	assert.Nil(t, heads)
	assert.Contains(t, err.Error(), "GitHub returned no merge queue for branch main")
}

// GitHub answering the merge queue query with a 502 is an outage, not an
// answer about the queue: the page is read again, and the group it lists is
// confirmed as if the first answer never happened. A queue that stays
// unavailable fails the lookup with an error that says so.
func TestListMergeQueueHeadsRetriesAQueueGitHubWasUnavailableFor(t *testing.T) {
	t.Cleanup(SetUnavailableReadRetryDelayForTest(time.Millisecond))
	for _, tc := range []struct {
		name     string
		failures int32
		wantErr  bool
	}{
		{name: "one 502", failures: 1},
		{name: "502 on every attempt", failures: githubUnavailableReadRetryMaxAttempts, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, mux := setupRateLimitedTestGitHubServer(t)
			mux.HandleFunc("GET /repos/octocat/hello-world/git/matching-refs/heads/gh-readonly-queue/", func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode([]*gh.Reference{
					{Ref: new("refs/heads/gh-readonly-queue/main/pr-412-0a1b2c3d"), Object: &gh.GitObject{SHA: new("group-412")}},
				}))
			})
			var queueReads atomic.Int32
			mux.HandleFunc("POST /graphql", func(w http.ResponseWriter, _ *http.Request) {
				if queueReads.Add(1) <= tc.failures {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				_, err := io.WriteString(w, `{"data":{"repository":{"mergeQueue":{"entries":{"nodes":[{"headCommit":{"oid":"group-412"}}],"pageInfo":{"hasNextPage":false,"endCursor":""}}}}}}`)
				require.NoError(t, err)
			})

			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			heads, err := ic.ListMergeQueueHeads(t.Context(), "octocat/hello-world")

			if tc.wantErr {
				require.Error(t, err)
				assert.True(t, IsUnavailableError(err), "callers can tell GitHub was unavailable: %v", err)
				assert.Contains(t, err.Error(), "502")
				assert.Equal(t, int32(githubUnavailableReadRetryMaxAttempts), queueReads.Load())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, int32(2), queueReads.Load())
			assert.Equal(t, []MergeQueueHead{
				{Ref: "gh-readonly-queue/main/pr-412-0a1b2c3d", BaseRef: "main", PR: 412, HeadSHA: "group-412"},
			}, heads)
		})
	}
}

// The lookup finds an open PR whose head is the commit, ignoring PRs that only
// contain it or are closed, and reads every page before saying there is none.
func TestOpenPullRequestHeadedAtMatchesOnlyAnOpenPRsHead(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/group-412/pulls", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "" {
			w.Header().Set("Link", `<https://api.github.com/repos/octocat/hello-world/commits/group-412/pulls?page=2>; rel="next"`)
			require.NoError(t, json.NewEncoder(w).Encode([]*gh.PullRequest{
				{Number: new(7), State: new("open"), Head: &gh.PullRequestBranch{SHA: new("later-commit")}},
				{Number: new(8), State: new("closed"), Head: &gh.PullRequestBranch{SHA: new("group-412")}},
			}))
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.PullRequest{
			{Number: new(9), State: new("open"), Head: &gh.PullRequestBranch{SHA: new("group-412")}},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/group-418/pulls", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.PullRequest{}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	pr, err := ic.OpenPullRequestHeadedAt(t.Context(), "octocat/hello-world", "group-412")
	require.NoError(t, err)
	assert.Equal(t, 9, pr)

	pr, err = ic.OpenPullRequestHeadedAt(t.Context(), "octocat/hello-world", "group-418")
	require.NoError(t, err)
	assert.Zero(t, pr)
}

// GitHub lists a pull request's commits oldest first, a hundred to a page. The
// newest commits come from the last page, topped up from the page before it
// when the last page holds fewer than asked for, and pages in between are
// never read.
func TestRecentPullRequestCommitsReadsNewestFromTheLastPages(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	pageOf := func(first, count int) []*gh.RepositoryCommit {
		commits := make([]*gh.RepositoryCommit, count)
		for i := range commits {
			commits[i] = &gh.RepositoryCommit{SHA: new("c" + strconv.Itoa(first+i))}
		}
		return commits
	}
	var pagesRead []string
	var mu sync.Mutex
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/commits", func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page")
		mu.Lock()
		pagesRead = append(pagesRead, page)
		mu.Unlock()
		w.Header().Set("Link", `<https://api.github.com/repos/octocat/hello-world/pulls/1/commits?page=4>; rel="last"`)
		switch page {
		case "1":
			require.NoError(t, json.NewEncoder(w).Encode(pageOf(1, 100)))
		case "3":
			require.NoError(t, json.NewEncoder(w).Encode(pageOf(201, 100)))
		case "4":
			require.NoError(t, json.NewEncoder(w).Encode(pageOf(301, 2)))
		default:
			http.Error(w, "unexpected page", http.StatusBadRequest)
		}
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/2/commits", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(pageOf(1, 3)))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	shas, err := ic.RecentPullRequestCommits(t.Context(), "octocat/hello-world", 1, 4)
	require.NoError(t, err)
	assert.Equal(t, []string{"c302", "c301", "c300", "c299"}, shas)
	assert.Equal(t, []string{"1", "4", "3"}, pagesRead)

	shas, err = ic.RecentPullRequestCommits(t.Context(), "octocat/hello-world", 2, 4)
	require.NoError(t, err)
	assert.Equal(t, []string{"c3", "c2", "c1"}, shas, "a short pull request returns every commit, newest first")
}

// A merge group branch whose name does not follow the pr-<n>-<sha> shape
// leaves the PR unknown, and the base branch too when no PR segment is found.
func TestMergeQueueHeadFromUnexpectedBranchName(t *testing.T) {
	t.Parallel()

	assert.Equal(t, MergeQueueHead{Ref: "gh-readonly-queue/main/group-7", HeadSHA: "sha7"},
		mergeQueueHeadFrom("heads/gh-readonly-queue/main/group-7", "sha7"))
	assert.Equal(t, MergeQueueHead{Ref: "gh-readonly-queue/main/pr-x-1a2b", BaseRef: "main", HeadSHA: "sha8"},
		mergeQueueHeadFrom("heads/gh-readonly-queue/main/pr-x-1a2b", "sha8"))
}

// The merge_group webhook names its branch as a full ref. The pull request is
// read from the branch's last segment, so a base branch with slashes in it
// still yields the right number, and a ref outside the merge queue's namespace
// or without a PR segment yields none.
func TestMergeQueuePR(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		ref    string
		pr     int
		hasPR  bool
		reason string
	}{
		{ref: "refs/heads/gh-readonly-queue/main/pr-42-0a1b2c3d", pr: 42, hasPR: true, reason: "webhook ref"},
		{ref: "heads/gh-readonly-queue/release/2.0/pr-7-0a1b2c3d", pr: 7, hasPR: true, reason: "base branch with slashes"},
		{ref: "refs/heads/gh-readonly-queue/main/group-7", reason: "no PR segment"},
		{ref: "refs/heads/gh-readonly-queue/main/pr-x-0a1b", reason: "PR segment without a number"},
		{ref: "refs/heads/feature/pr-42-0a1b2c3d", reason: "outside the merge queue namespace"},
		{ref: "", reason: "empty ref"},
	} {
		pr, ok := MergeQueuePR(tc.ref)
		assert.Equal(t, tc.hasPR, ok, tc.reason)
		assert.Equal(t, tc.pr, pr, tc.reason)
	}
}

// A failed listing is an error, never an empty queue, so a caller cannot
// mistake a GitHub failure for a queue with nothing blocked in it.
func TestListMergeQueueHeadsReturnsListingFailure(t *testing.T) {
	t.Parallel()

	client, mux := setupRateLimitedTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/matching-refs/heads/gh-readonly-queue/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		require.NoError(t, json.NewEncoder(w).Encode(gh.ErrorResponse{Message: "Resource not accessible by integration"}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	heads, err := ic.ListMergeQueueHeads(t.Context(), "octocat/hello-world")

	require.Error(t, err)
	assert.Nil(t, heads)
	assert.Contains(t, err.Error(), "list merge queue refs for octocat/hello-world")
}

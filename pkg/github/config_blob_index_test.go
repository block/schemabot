package github

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	configCommitA = "1111111111111111111111111111111111111111"
	configCommitB = "2222222222222222222222222222222222222222"
)

// configContentServer serves schema/schemabot.yaml with the content the test
// sets for each ref and counts the reads of it per ref. A ref with no content
// answers 404.
type configContentServer struct {
	mu      sync.Mutex
	content map[string]string
	sha     map[string]string
	reads   map[string]int
}

func newConfigContentServer(t *testing.T, mux *http.ServeMux) *configContentServer {
	t.Helper()
	s := &configContentServer{content: map[string]string{}, sha: map[string]string{}, reads: map[string]int{}}
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema/schemabot.yaml", func(w http.ResponseWriter, r *http.Request) {
		ref := r.URL.Query().Get("ref")
		s.mu.Lock()
		s.reads[ref]++
		content, ok := s.content[ref]
		sha := s.sha[ref]
		s.mu.Unlock()
		if !ok {
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:     new("file"),
			Encoding: new("base64"),
			Content:  new(base64.StdEncoding.EncodeToString([]byte(content))),
			SHA:      new(sha),
		}))
	})
	return s
}

// serve sets the file at ref, reported under its real blob SHA.
func (s *configContentServer) serve(ref, content string) {
	s.serveWithSHA(ref, content, gitBlobSHA(content))
}

func (s *configContentServer) serveWithSHA(ref, content, sha string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.content[ref] = content
	s.sha[ref] = sha
}

func (s *configContentServer) readsAt(ref string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads[ref]
}

// One delivery discovers configs through several lookups that read the same
// schemabot.yaml at the same commit. Only the first read reaches GitHub. A
// read that could return something else later is read again every time: one
// at another commit, one on a branch name, one GitHub answered not-found, and
// one whose reported SHA does not name its content.
func TestFetchConfigReadsAFileAtACommitOnce(t *testing.T) {
	const orders = "database: orders\ntype: mysql\n"
	const billing = "database: billing\ntype: mysql\n"
	newClient := func(t *testing.T) (*InstallationClient, *configContentServer) {
		client, mux := setupConfigTestGitHubServer(t)
		server := newConfigContentServer(t, mux)
		return NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil))), server
	}
	fetch := func(t *testing.T, ic *InstallationClient, ref string) *SchemabotConfig {
		t.Helper()
		config, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", ref)
		require.NoError(t, err)
		return config
	}

	t.Run("the same commit is read once, another commit is read for itself", func(t *testing.T) {
		ic, server := newClient(t)
		server.serve(configCommitA, orders)
		server.serve(configCommitB, billing)

		for range 3 {
			assert.Equal(t, "orders", fetch(t, ic, configCommitA).Database)
		}
		assert.Equal(t, "billing", fetch(t, ic, configCommitB).Database)

		assert.Equal(t, 1, server.readsAt(configCommitA))
		assert.Equal(t, 1, server.readsAt(configCommitB))
	})

	t.Run("a branch name is read every time", func(t *testing.T) {
		ic, server := newClient(t)
		server.serve("main", orders)
		assert.Equal(t, "orders", fetch(t, ic, "main").Database)
		server.serve("main", billing)
		assert.Equal(t, "billing", fetch(t, ic, "main").Database)

		assert.Equal(t, 2, server.readsAt("main"))
	})

	t.Run("a file GitHub answered not-found is read again", func(t *testing.T) {
		ic, server := newClient(t)
		_, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", configCommitA)
		require.ErrorIs(t, err, ErrNoConfig)
		server.serve(configCommitA, orders)

		assert.Equal(t, "orders", fetch(t, ic, configCommitA).Database)
		assert.Equal(t, 2, server.readsAt(configCommitA))
	})

	t.Run("content whose reported SHA does not name it is read every time", func(t *testing.T) {
		ic, server := newClient(t)
		server.serveWithSHA(configCommitA, orders, gitBlobSHA(billing))

		assert.Equal(t, "orders", fetch(t, ic, configCommitA).Database)
		assert.Equal(t, "orders", fetch(t, ic, configCommitA).Database)
		assert.Equal(t, 2, server.readsAt(configCommitA))
	})
}

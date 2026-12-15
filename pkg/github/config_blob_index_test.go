package github

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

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
	// release, when set, holds every answer until it is closed.
	release chan struct{}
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
		release := s.release
		s.mu.Unlock()
		if release != nil {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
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

	t.Run("a reported SHA that names another cached file is not followed", func(t *testing.T) {
		ic, server := newClient(t)
		ic.blobs.put("octocat/hello-world", gitBlobSHA(billing), billing)
		server.serveWithSHA(configCommitA, orders, gitBlobSHA(billing))

		assert.Equal(t, "orders", fetch(t, ic, configCommitA).Database)
		assert.Equal(t, "orders", fetch(t, ic, configCommitA).Database)
		assert.Equal(t, 2, server.readsAt(configCommitA))
	})
}

// Two schemabot.yaml files at one commit are two entries: a read of one is
// never served the other's content.
func TestFetchConfigKeepsPathsAtOneCommitApart(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	contents := map[string]string{
		"schema/schemabot.yaml": "database: orders\ntype: mysql\n",
		"other/schemabot.yaml":  "database: billing\ntype: mysql\n",
	}
	for p, content := range contents {
		mux.HandleFunc("GET /repos/octocat/hello-world/contents/"+p, func(w http.ResponseWriter, _ *http.Request) {
			require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
				Type:     new("file"),
				Encoding: new("base64"),
				Content:  new(base64.StdEncoding.EncodeToString([]byte(content))),
				SHA:      new(gitBlobSHA(content)),
			}))
		})
	}
	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

	for range 2 {
		orders, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", configCommitA)
		require.NoError(t, err)
		assert.Equal(t, "orders", orders.Database)
		billing, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "other/schemabot.yaml", configCommitA)
		require.NoError(t, err)
		assert.Equal(t, "billing", billing.Database)
	}
}

// Two deliveries on one head, such as a push's auto-plan and a plan command,
// can read the same schemabot.yaml at the same time before either has
// finished. They share one request, and each gets the file.
func TestFetchConfigSharesConcurrentFirstReads(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	server := newConfigContentServer(t, mux)
	server.serve(configCommitA, "database: orders\ntype: mysql\n")
	server.release = make(chan struct{})
	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			config, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", configCommitA)
			if assert.NoError(t, err) {
				assert.Equal(t, "orders", config.Database)
			}
		})
	}
	require.Eventually(t, func() bool { return server.readsAt(configCommitA) > 0 }, 10*time.Second, time.Millisecond,
		"no read reached GitHub")
	close(server.release)
	wg.Wait()

	assert.Equal(t, 1, server.readsAt(configCommitA))
}

// The index bounds its memory by the bytes of its keys and values, so long
// paths fill it sooner than short ones, and a full index starts over empty.
func TestConfigBlobIndexBoundsItsBytes(t *testing.T) {
	index := newConfigBlobIndex()
	half := strings.Repeat("a", maxIndexedConfigBytes/2)
	blob := gitBlobSHA("database: orders\n")

	index.put("octocat/hello-world", configCommitA, "one/"+half, blob)
	_, ok := index.get("octocat/hello-world", configCommitA, "one/"+half)
	require.True(t, ok)

	index.put("octocat/hello-world", configCommitA, "two/"+half, blob)
	_, ok = index.get("octocat/hello-world", configCommitA, "one/"+half)
	assert.False(t, ok, "the index started over rather than grow past its bound")
	_, ok = index.get("octocat/hello-world", configCommitA, "two/"+half)
	assert.True(t, ok)

	index.put("octocat/hello-world", configCommitA, strings.Repeat("a", maxIndexedConfigBytes), blob)
	_, ok = index.get("octocat/hello-world", configCommitA, "two/"+half)
	assert.True(t, ok, "an entry larger than the whole bound is not stored and does not empty the index")
}

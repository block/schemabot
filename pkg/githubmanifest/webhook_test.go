package githubmanifest

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeHookAPI answers GitHub's App webhook config calls, signed as the App,
// and keeps the URL it was last given.
type fakeHookAPI struct {
	url     string
	patches int
}

func (f *fakeHookAPI) serve(t *testing.T) *url.URL {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/app/hook/config" || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodPatch {
			var body struct {
				URL string `json:"url"`
			}
			data, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.NoError(t, json.Unmarshal(data, &body))
			f.url = body.URL
			f.patches++
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"url": f.url, "content_type": "json"}))
	}))
	t.Cleanup(srv.Close)
	base, err := url.Parse(srv.URL + "/")
	require.NoError(t, err)
	return base
}

// An App whose webhook still names an old server is pointed at the new one.
func TestPointWebhookMovesTheApp(t *testing.T) {
	fake := &fakeHookAPI{url: "https://old.example.com/webhook"}
	changed, err := PointWebhook(t.Context(), fake.serve(t), savedWithRealKey(t), "https://new.example.com/webhook")
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, "https://new.example.com/webhook", fake.url)
}

// An App already pointed at the server is left alone.
func TestPointWebhookLeavesACurrentApp(t *testing.T) {
	fake := &fakeHookAPI{url: "https://new.example.com/webhook"}
	changed, err := PointWebhook(t.Context(), fake.serve(t), savedWithRealKey(t), "https://new.example.com/webhook")
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Zero(t, fake.patches)
}

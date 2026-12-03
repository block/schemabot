package github

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hookConfigClient is a Client whose App-JWT requests reach a fake of GitHub's
// App webhook config, which starts out pointing at url.
func hookConfigClient(t *testing.T, url string) (*Client, *[]string) {
	t.Helper()
	var calls []string
	client := &Client{
		appID:      1,
		privateKey: testRSAKeyPEM(t),
		logger:     slog.New(slog.DiscardHandler),
		appTransportBase: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			calls = append(calls, req.Method+" "+req.URL.Path)
			if req.URL.Path != "/app/hook/config" || !strings.HasPrefix(req.Header.Get("Authorization"), "Bearer ") {
				return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(`{}`)), Header: http.Header{}, Request: req}, nil
			}
			if req.Method == http.MethodPatch {
				var body struct {
					URL string `json:"url"`
				}
				data, err := io.ReadAll(req.Body)
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(data, &body))
				url = body.URL
			}
			data, err := json.Marshal(map[string]string{"url": url, "content_type": "json"})
			require.NoError(t, err)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(data))), Header: http.Header{"Content-Type": {"application/json"}}, Request: req}, nil
		}),
	}
	return client, &calls
}

// A server at a new address points its App there.
func TestPointWebhookMovesTheApp(t *testing.T) {
	client, calls := hookConfigClient(t, "https://old.trycloudflare.com/webhook")
	changed, err := client.PointWebhook(t.Context(), "https://new.trycloudflare.com/webhook")
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, []string{"GET /app/hook/config", "PATCH /app/hook/config"}, *calls)
}

// An App already pointed at the server is left alone.
func TestPointWebhookLeavesACurrentApp(t *testing.T) {
	client, calls := hookConfigClient(t, "https://new.trycloudflare.com/webhook")
	changed, err := client.PointWebhook(t.Context(), "https://new.trycloudflare.com/webhook")
	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, []string{"GET /app/hook/config"}, *calls)
}

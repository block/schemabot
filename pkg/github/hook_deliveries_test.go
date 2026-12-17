package github

import (
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deliveryLogClient is a Client whose App-JWT requests reach a fake of the
// App's delivery log, holding two deliveries under ETag "v1".
func deliveryLogClient(t *testing.T) (*Client, *[]*http.Request) {
	t.Helper()
	var requests []*http.Request
	respond := func(req *http.Request, status int, header http.Header, body string) *http.Response {
		header.Set("Content-Type", "application/json")
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: header, Request: req}
	}
	client := &Client{
		appID:      1,
		privateKey: testRSAKeyPEM(t),
		logger:     slog.New(slog.DiscardHandler),
		appTransportBase: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requests = append(requests, req)
			if !strings.HasPrefix(req.Header.Get("Authorization"), "Bearer ") {
				return respond(req, http.StatusUnauthorized, http.Header{}, `{}`), nil
			}
			switch req.URL.Path {
			case "/app/hook/deliveries":
				if req.Header.Get("If-None-Match") == `"v1"` {
					return respond(req, http.StatusNotModified, http.Header{"Etag": {`"v1"`}}, ``), nil
				}
				header := http.Header{"Etag": {`"v1"`}}
				if req.URL.Query().Get("cursor") == "" {
					header.Set("Link", `<https://api.github.com/app/hook/deliveries?per_page=100&cursor=older>; rel="next"`)
				}
				return respond(req, http.StatusOK, header, `[{"id":2,"guid":"b","event":"issue_comment"},{"id":1,"guid":"a","event":"push"}]`), nil
			case "/app/hook/deliveries/4":
				return respond(req, http.StatusOK, http.Header{}, `{"id":4,"guid":"d","event":"push"}`), nil
			case "/app/hook/deliveries/2":
				return respond(req, http.StatusOK, http.Header{}, `{"id":2,"guid":"b","event":"issue_comment","request":{"headers":{"X-GitHub-Event":"issue_comment"},"payload":{"action":"created"}}}`), nil
			}
			return respond(req, http.StatusNotFound, http.Header{}, `{}`), nil
		}),
	}
	return client, &requests
}

// A server reads the delivery log newest first, and a read that passes the
// last ETag is answered "not modified" while the log is unchanged.
func TestHookDeliveries_ReadsTheLogAndHonorsItsETag(t *testing.T) {
	client, requests := deliveryLogClient(t)

	page, err := client.HookDeliveries(t.Context(), "", "")
	require.NoError(t, err)
	require.Len(t, page.Deliveries, 2)
	assert.Equal(t, int64(2), page.Deliveries[0].GetID())
	assert.Equal(t, "b", page.Deliveries[0].GetGUID())
	assert.Equal(t, `"v1"`, page.ETag)
	assert.Equal(t, "older", page.NextCursor)
	assert.False(t, page.NotModified)
	assert.Equal(t, "100", (*requests)[0].URL.Query().Get("per_page"))

	unchanged, err := client.HookDeliveries(t.Context(), page.ETag, "")
	require.NoError(t, err)
	assert.True(t, unchanged.NotModified)
	assert.Empty(t, unchanged.Deliveries)

	older, err := client.HookDeliveries(t.Context(), "", "older")
	require.NoError(t, err)
	assert.Equal(t, "older", (*requests)[2].URL.Query().Get("cursor"))
	assert.Empty(t, older.NextCursor, "the last page has no next cursor")
}

// One delivery is read with the event type and payload GitHub sent.
func TestHookDelivery_ReadsTheRecordedRequest(t *testing.T) {
	client, _ := deliveryLogClient(t)

	delivery, err := client.HookDelivery(t.Context(), 2)
	require.NoError(t, err)
	assert.Equal(t, "issue_comment", delivery.GetRequest().GetHeader("X-GitHub-Event"))
	assert.JSONEq(t, `{"action":"created"}`, string(*delivery.GetRequest().RawPayload))

	_, err = client.HookDelivery(t.Context(), 3)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read delivery 3")
	assert.NotErrorIs(t, err, ErrDeliveryNotRecorded, "a failed read may succeed when tried again")
}

// A delivery the log holds no request for says so with an error the caller
// can tell apart from a read that failed, since reading it again returns the
// same nothing.
func TestHookDelivery_ReportsADeliveryWithNoRecordedRequest(t *testing.T) {
	client, _ := deliveryLogClient(t)

	_, err := client.HookDelivery(t.Context(), 4)
	require.ErrorIs(t, err, ErrDeliveryNotRecorded)
	assert.Contains(t, err.Error(), "delivery 4 in the webhook delivery log of GitHub App 1")
}

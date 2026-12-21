package awsdeploy

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testDigest = "sha256:dd3f507048e5cb9f08ecdc0bbc3dcd54c5128f23d32cc59b1f76e9171379b8c5"

// fakeRegistry hands out an anonymous pull token and answers a manifest
// lookup for block/schemabot:latest with digest, when that token is sent.
func fakeRegistry(t *testing.T, digest string) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /token", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "repository:block/schemabot:pull", r.URL.Query().Get("scope"))
		_, _ = w.Write([]byte(`{"token":"anonymous"}`))
	})
	mux.HandleFunc("HEAD /v2/block/schemabot/manifests/latest", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer anonymous" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		assert.Contains(t, r.Header.Get("Accept"), "application/vnd.oci.image.index.v1+json")
		w.Header().Set("Docker-Content-Digest", digest)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

// The latest tag resolves to the digest the registry reports for it, which
// is what create pins the service to.
func TestTagDigest(t *testing.T) {
	server := fakeRegistry(t, testDigest)
	digest, err := tagDigest(t.Context(), server.Client(), server.URL, "latest")
	require.NoError(t, err)
	assert.Equal(t, testDigest, digest)
}

// A registry that answers without a usable digest is an error, never an
// image create would run unpinned.
func TestTagDigestRefusesAnAnswerWithoutADigest(t *testing.T) {
	server := fakeRegistry(t, "")
	_, err := tagDigest(t.Context(), server.Client(), server.URL, "latest")
	require.EqualError(t, err, "look up the block/schemabot:latest image: the registry answered without a sha256 digest")
}

// A tag the registry does not have says what the registry answered.
func TestTagDigestReportsAMissingTag(t *testing.T) {
	server := fakeRegistry(t, testDigest)
	_, err := tagDigest(t.Context(), server.Client(), server.URL, "v0.0.0")
	require.EqualError(t, err, "look up the block/schemabot:v0.0.0 image: the registry answered 404 Not Found")
}

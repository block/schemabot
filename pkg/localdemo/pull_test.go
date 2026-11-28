package localdemo

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/jsonstream"
	"github.com/moby/moby/api/types/registry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// daemonPull is a pull stream as Docker Engine sends it for a seven-layer
// image: every layer is announced before any downloads, small layers finish
// without ever reporting bytes, extraction overlaps downloading, and the
// image config and manifest are reported as finished without being announced.
const daemonPull = `{"status":"Pulling from library/app","id":"1.0"}
{"status":"Pulling fs layer","progressDetail":{},"id":"16cda2556898"}
{"status":"Pulling fs layer","progressDetail":{},"id":"8fe75981dbac"}
{"status":"Pulling fs layer","progressDetail":{},"id":"fb602ba0b128"}
{"status":"Pulling fs layer","progressDetail":{},"id":"e8978eba2bb2"}
{"status":"Pulling fs layer","progressDetail":{},"id":"fea5b91588ca"}
{"status":"Pulling fs layer","progressDetail":{},"id":"54abef31ddd9"}
{"status":"Pulling fs layer","progressDetail":{},"id":"4f4fb700ef54"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"16cda2556898"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"8fe75981dbac"}
{"status":"Downloading","progressDetail":{"current":2097152,"total":4127385},"id":"fea5b91588ca"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"e8978eba2bb2"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"fea5b91588ca"}
{"status":"Extracting","progressDetail":{"current":1,"units":"s"},"id":"fea5b91588ca"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"fb602ba0b128"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"4f4fb700ef54"}
{"status":"Downloading","progressDetail":{"current":5242880,"total":12578115},"id":"54abef31ddd9"}
{"status":"Pull complete","progressDetail":{"hidecounts":true},"id":"fea5b91588ca"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"54abef31ddd9"}
{"status":"Pull complete","progressDetail":{"hidecounts":true},"id":"fb602ba0b128"}
{"status":"Pull complete","progressDetail":{"hidecounts":true},"id":"8fe75981dbac"}
{"status":"Pull complete","progressDetail":{"hidecounts":true},"id":"16cda2556898"}
{"status":"Pull complete","progressDetail":{"hidecounts":true},"id":"e8978eba2bb2"}
{"status":"Pull complete","progressDetail":{"hidecounts":true},"id":"4f4fb700ef54"}
{"status":"Pull complete","progressDetail":{"hidecounts":true},"id":"54abef31ddd9"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"a99ab7f50347"}
{"status":"Download complete","progressDetail":{"hidecounts":true},"id":"4704a97c8705"}
{"status":"Digest: sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe"}
{"status":"Status: Downloaded newer image for app:1.0"}`

// replay feeds a pull stream to a tracker line by line, recording the
// progress after each line that changed it, keyed by that line's position.
func replay(t *testing.T, tracker *pullTracker, stream string) map[int]PullProgress {
	t.Helper()
	seen := map[int]PullProgress{}
	for i, line := range strings.Split(stream, "\n") {
		var message jsonstream.Message
		require.NoError(t, json.Unmarshal([]byte(line), &message), line)
		if tracker.observe(message) {
			seen[i] = tracker.progress()
		}
	}
	return seen
}

// The daemon gives a layer's size only once that layer starts downloading, so
// a download reports bytes and layers until every layer has started or
// finished, then reports against the full size from there on. Small layers
// that finish without ever reporting bytes add nothing to either figure, and
// unpacking shows only once every layer has downloaded.
func TestPullTrackerReportsTheSizeOnceEveryLayerHasGivenIt(t *testing.T) {
	tracker := newPullTracker()
	seen := replay(t, tracker, daemonPull)
	const total = int64(4_127_385 + 12_578_115)

	assert.Equal(t, PullProgress{Layers: 7}, seen[7], "every layer announced, none started")
	assert.Equal(t, PullProgress{Downloaded: 2_097_152, Layers: 7, Fetched: 2}, seen[10],
		"layers that have not started leave the size unknown")
	assert.Equal(t, PullProgress{Downloaded: 4_127_385 + 5_242_880, Total: total, Layers: 7, Fetched: 6, Unpacked: 0}, seen[16],
		"the last layer to start gives the last size")
	assert.False(t, seen[16].Unpacking(), "one layer is still downloading")
	assert.True(t, seen[18].Unpacking(), "every layer has downloaded")
	assert.Equal(t, PullProgress{Downloaded: total, Total: total, Layers: 7, Fetched: 7, Unpacked: 7}, tracker.progress())
	_, configChanged := seen[25]
	assert.False(t, configChanged, "the image config is not a layer")
}

// A layer the daemon already holds is not downloaded, so it counts toward
// neither the bytes moved nor the size.
func TestPullTrackerLeavesOutLayersAlreadyHeld(t *testing.T) {
	tracker := newPullTracker()
	replay(t, tracker, `{"status":"Pulling fs layer","id":"aaaaaaaaaaaa"}
{"status":"Already exists","id":"bbbbbbbbbbbb"}
{"status":"Downloading","progressDetail":{"current":100,"total":500},"id":"aaaaaaaaaaaa"}`)
	assert.Equal(t, PullProgress{Downloaded: 100, Total: 500, Layers: 1}, tracker.progress())
}

// A layer the daemon retries starts its byte count again, and the reported
// bytes hold at the furthest point the layer reached until the retry passes it.
func TestPullTrackerNeverMovesBytesBackwardsOnARetry(t *testing.T) {
	tracker := newPullTracker()
	replay(t, tracker, `{"status":"Pulling fs layer","id":"aaaaaaaaaaaa"}
{"status":"Downloading","progressDetail":{"current":45,"total":100},"id":"aaaaaaaaaaaa"}
{"status":"Retrying in 1 second","id":"aaaaaaaaaaaa"}
{"status":"Downloading","progressDetail":{"current":30,"total":100},"id":"aaaaaaaaaaaa"}`)
	assert.Equal(t, PullProgress{Downloaded: 45, Total: 100, Layers: 1}, tracker.progress())

	replay(t, tracker, `{"status":"Downloading","progressDetail":{"current":60,"total":100},"id":"aaaaaaaaaaaa"}`)
	assert.Equal(t, PullProgress{Downloaded: 60, Total: 100, Layers: 1}, tracker.progress())
}

// A download that runs behind other steps holds its progress until its own
// step shows, then reports where it has reached and every report after.
func TestGatedPullReportsOnlyOnceItsStepShows(t *testing.T) {
	var reported []PullProgress
	gate := &gatedPull{report: func(p PullProgress) { reported = append(reported, p) }}
	gate.observe(PullProgress{Downloaded: 1, Total: 10})
	gate.observe(PullProgress{Downloaded: 4, Total: 10})
	assert.Empty(t, reported)
	gate.show()
	gate.observe(PullProgress{Downloaded: 6, Total: 10})
	assert.Equal(t, []PullProgress{{Downloaded: 4, Total: 10}, {Downloaded: 6, Total: 10}}, reported)
}

func TestEncodeRegistryAuthMatchesTheDockerCLI(t *testing.T) {
	decode := func(encoded string) registry.AuthConfig {
		raw, err := base64.URLEncoding.DecodeString(encoded)
		require.NoError(t, err)
		var auth registry.AuthConfig
		require.NoError(t, json.Unmarshal(raw, &auth))
		return auth
	}
	anonymous, err := encodeRegistryAuth(credentials{server: "ghcr.io"})
	require.NoError(t, err)
	assert.Empty(t, anonymous)

	password, err := encodeRegistryAuth(credentials{server: "ghcr.io", username: "octo", password: "secret"})
	require.NoError(t, err)
	assert.Equal(t, registry.AuthConfig{ServerAddress: "ghcr.io", Username: "octo", Password: "secret"}, decode(password))

	token, err := encodeRegistryAuth(credentials{server: "https://index.docker.io/v1/", password: "identity"})
	require.NoError(t, err)
	assert.Equal(t, registry.AuthConfig{ServerAddress: "https://index.docker.io/v1/", IdentityToken: "identity"}, decode(token))
}

// Credentials the docker CLI holds are sent with the download. When they
// cannot be read, the download goes ahead without them rather than failing,
// so a public image still downloads.
func TestRegistryAuthDownloadsWithoutCredentialsItCannotRead(t *testing.T) {
	held, err := registryAuth("ghcr.io", func(domain string) (credentials, error) {
		assert.Equal(t, "ghcr.io", domain)
		return credentials{server: "ghcr.io", username: "octo", password: "secret"}, nil
	})
	require.NoError(t, err)
	expected, err := encodeRegistryAuth(credentials{server: "ghcr.io", username: "octo", password: "secret"})
	require.NoError(t, err)
	assert.Equal(t, expected, held)

	unreadable, err := registryAuth("ghcr.io", func(string) (credentials, error) {
		return credentials{}, errors.New("credential helper docker-credential-desktop not found")
	})
	require.NoError(t, err)
	assert.Empty(t, unreadable, "an unreadable credential store downloads anonymously")
}

// Only a socket or named pipe is pulled through the API client. A tcp
// endpoint can need its context's TLS certificates, which only the docker CLI
// reads.
func TestSocketEndpointIsOnlyASocketOrPipe(t *testing.T) {
	assert.True(t, socketEndpoint("unix:///var/run/docker.sock"))
	assert.True(t, socketEndpoint("npipe:////./pipe/docker_engine"))
	assert.False(t, socketEndpoint("tcp://127.0.0.1:2376"))
	assert.False(t, socketEndpoint("tcp://localhost:2375"))
}

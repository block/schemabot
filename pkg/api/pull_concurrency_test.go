package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// gatedReadWait bounds how long a gated read waits for its siblings to arrive.
// A pull that reads one call at a time never fills the gate, so the wait is
// what turns a serial pull into a failing test instead of a hang.
const gatedReadWait = 10 * time.Second

// gatedPullClient answers no read until `gate` reads are in flight at once, so
// a pull that reads fewer than that concurrently fails rather than passes by
// finishing quickly. With hold set, a released read waits for its context
// instead of answering, which is how a test stands in for reads a caller
// abandons part-way through.
type gatedPullClient struct {
	mockTernClient
	gate   int
	hold   bool
	onFull func()

	mu       sync.Mutex
	inFlight int
	peak     int
	full     chan struct{}
	fullOnce sync.Once
}

func newGatedPullClient(gate int) *gatedPullClient {
	return &gatedPullClient{gate: gate, full: make(chan struct{})}
}

func (c *gatedPullClient) PullSchema(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	c.mu.Lock()
	c.inFlight++
	c.peak = max(c.peak, c.inFlight)
	if c.inFlight >= c.gate {
		c.fullOnce.Do(func() {
			close(c.full)
			if c.onFull != nil {
				c.onFull()
			}
		})
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.inFlight--
		c.mu.Unlock()
	}()

	select {
	case <-c.full:
	case <-ctx.Done():
		return nil, grpcstatus.FromContextError(ctx.Err()).Err()
	case <-time.After(gatedReadWait):
		return nil, fmt.Errorf("read of %s/%s waited for %d concurrent reads that never arrived", req.Target, req.Namespace, c.gate)
	}
	if c.hold {
		<-ctx.Done()
		return nil, grpcstatus.FromContextError(ctx.Err()).Err()
	}
	return &ternv1.PullSchemaResponse{
		Database:    "testapp",
		Type:        storage.DatabaseTypeMySQL,
		Environment: "production",
		Namespaces: map[string]*ternv1.PulledNamespace{req.Namespace: {Tables: map[string]string{
			"users": pullUsersDDL,
		}}},
		TableCount: 1,
	}, nil
}

func (c *gatedPullClient) peakInFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peak
}

// wideShardedPullEnv places the same namespaces on each of members targets,
// the shape of a sharded environment whose every cluster pins several schemas.
func wideShardedPullEnv(members int, namespaces ...string) EnvironmentConfig {
	targets := make([]TargetEntry, 0, members)
	for i := range members {
		targets = append(targets, TargetEntry{Target: fmt.Sprintf("testapp-%03d", i+1), Namespaces: namespaces})
	}
	return EnvironmentConfig{Deployment: "eu", Targets: targets}
}

// capturePullLogs points svc's logger at a buffer that keeps every level, so a
// test can count the lines one pull writes.
func capturePullLogs(svc *Service) *bytes.Buffer {
	var buf bytes.Buffer
	svc.logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return &buf
}

// A sharded environment pinning two schemas on each of eight clusters is read
// with every member and both of each member's namespaces in flight together,
// so the pull costs about one read's time rather than sixteen. The schema still
// comes back whole and in configuration order.
func TestExecutePullSchema_ReadsMembersAndTheirNamespacesConcurrently(t *testing.T) {
	const members = 8
	client := newGatedPullClient(members * 2)
	svc := pullTargetService(t, wideShardedPullEnv(members, "testapp_a", "testapp_b"), map[string]tern.Client{"eu/production": client})

	resp, err := svc.ExecutePullSchema(t.Context(), pullRequest())
	require.NoError(t, err)

	assert.Equal(t, members*2, client.peakInFlight(), "every member and each of its namespaces is read at once")
	require.Len(t, resp.Namespaces, 2)
	assert.Equal(t, map[string]string{"users": pullUsersDDL}, resp.Namespaces["testapp_a"].Tables)
	assert.Equal(t, map[string]string{"users": pullUsersDDL}, resp.Namespaces["testapp_b"].Tables)
	require.Len(t, resp.Targets, members)
	for i, target := range resp.Targets {
		assert.Equal(t, fmt.Sprintf("testapp-%03d", i+1), target.Target, "members are reported in configuration order")
		assert.Equal(t, int32(2), target.TableCount, target.Target)
		assert.Empty(t, target.DivergedTables, target.Target)
	}
}

// One target's namespaces are read under their own cap, so a target pinning
// many schemas never has more than that many reads open against its server.
func TestExecutePullSchema_CapsConcurrentReadsAgainstOneTarget(t *testing.T) {
	namespaces := make([]string, 0, pullNamespaceConcurrency*2)
	for i := range pullNamespaceConcurrency * 2 {
		namespaces = append(namespaces, fmt.Sprintf("testapp_%d", i))
	}
	client := newGatedPullClient(pullNamespaceConcurrency)
	svc := pullTargetService(t, EnvironmentConfig{Deployment: "eu", Targets: []TargetEntry{
		{Target: "testapp-001", Namespaces: namespaces},
	}}, map[string]tern.Client{"eu/production": client})

	resp, err := svc.ExecutePullSchema(t.Context(), pullRequest())
	require.NoError(t, err)

	assert.Equal(t, pullNamespaceConcurrency, client.peakInFlight())
	assert.Len(t, resp.Namespaces, len(namespaces))
}

// A caller that hangs up part-way through a wide pull stops every read, and the
// pull logs that once. Each abandoned read is logged at debug, not as a failed
// read, so one cancelled pull does not file an error per member and namespace.
func TestPullSchemaHandler_CallerHangupLogsOnce(t *testing.T) {
	const members = 6
	client := newGatedPullClient(members * 2)
	client.hold = true
	svc := pullTargetService(t, wideShardedPullEnv(members, "testapp_a", "testapp_b"), map[string]tern.Client{"eu/production": client})
	logs := capturePullLogs(svc)

	ctx, hangUp := context.WithCancel(t.Context())
	defer hangUp()
	client.onFull = hangUp

	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/pull",
		strings.NewReader(`{"database":"testapp","environment":"production"}`))
	req.Header.Set("Content-Type", "application/json")
	mux.ServeHTTP(httptest.NewRecorder(), req)

	out := logs.String()
	assert.Equal(t, 1, strings.Count(out, "pull schema abandoned: the caller closed the request"), out)
	assert.NotContains(t, out, "level=ERROR", "an abandoned pull is not a failed one")
	assert.Equal(t, members*2, strings.Count(out, "namespace read stopped with its context"),
		"each abandoned read is still traceable at debug")
}

// One member failing for its own reason fails the pull with that member's
// error, logged once; the sibling reads it stops are not reported as failures
// of their own.
func TestExecutePullSchema_OneFailedMemberIsTheOnlyErrorLogged(t *testing.T) {
	client := namespacePullClient(map[string]map[string]map[string]string{
		"testapp-001": {"": {"users": pullUsersDDL}},
		"testapp-003": {"": {"users": pullUsersDDL}},
	})
	svc := pullTargetService(t, EnvironmentConfig{Deployment: "eu", Targets: targetNames("testapp-001", "testapp-002", "testapp-003")},
		map[string]tern.Client{"eu/production": client})
	logs := capturePullLogs(svc)

	_, err := svc.ExecutePullSchema(t.Context(), pullRequest())
	require.ErrorContains(t, err, "pull rollout member")
	require.ErrorContains(t, err, "testapp-002")

	out := logs.String()
	assert.Equal(t, 1, strings.Count(out, "level=ERROR"), out)
	assert.Contains(t, out, "target=testapp-002")
}

// A pull whose budget runs out stops reading and answers 504, so the caller
// learns the pull did not finish instead of waiting on a connection the server
// has stopped writing to.
func TestPullSchemaHandler_PullOutOfTimeAnswers504(t *testing.T) {
	client := newGatedPullClient(1)
	client.hold = true
	svc := pullTargetService(t, wideShardedPullEnv(2, "testapp_a"), map[string]tern.Client{"eu/production": client})
	logs := capturePullLogs(svc)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/pull",
		strings.NewReader(`{"database":"testapp","environment":"production"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	require.Equal(t, http.StatusGatewayTimeout, w.Code, w.Body.String())
	var resp apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, `pull schema for database "testapp" in environment "production" did not finish within 28 seconds. `+
		"Pull fewer namespaces with --namespace, or retry in a moment.", resp.Error)
	assert.Equal(t, 1, strings.Count(logs.String(), "level=ERROR"), logs.String())
}

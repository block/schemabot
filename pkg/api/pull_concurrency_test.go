package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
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

	mu             sync.Mutex
	calls          int
	maxConnections []uint32
	stopped        int
	inFlight       int
	peak           int
	full           chan struct{}
	fullOnce       sync.Once
}

func newGatedPullClient(gate int) *gatedPullClient {
	return &gatedPullClient{gate: gate, full: make(chan struct{})}
}

func (c *gatedPullClient) PullSchema(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	c.mu.Lock()
	c.calls++
	c.maxConnections = append(c.maxConnections, req.GetMaxConnections())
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

	// A read whose context ends as the gate opens can leave through either
	// case, so both count it as stopped.
	select {
	case <-c.full:
	case <-ctx.Done():
		c.mu.Lock()
		c.stopped++
		c.mu.Unlock()
		return nil, grpcstatus.FromContextError(ctx.Err()).Err()
	case <-time.After(gatedReadWait):
		return nil, fmt.Errorf("read of %s/%s waited for %d concurrent reads that never arrived", req.Target, req.Namespace, c.gate)
	}
	if c.hold {
		<-ctx.Done()
		c.mu.Lock()
		c.stopped++
		c.mu.Unlock()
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

// counts returns how many reads the client was asked for and how many of them
// ended because their context did.
func (c *gatedPullClient) counts() (calls, stopped int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls, c.stopped
}

// connectionLimits returns the connection limit each read was sent with.
func (c *gatedPullClient) connectionLimits() []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.maxConnections)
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

// The namespaces of one target read at once share its connection budget: a
// target with one namespace gives that read the whole budget, and a target with
// more namespaces than the namespace cap splits it across the reads in flight,
// so no pull holds more than the budget against one server.
func TestExecutePullSchema_SplitsTargetConnectionsAcrossNamespaces(t *testing.T) {
	cases := []struct {
		namespaces int
		perRead    uint32
	}{
		{namespaces: 1, perRead: 8},
		{namespaces: 2, perRead: 4},
		{namespaces: 3, perRead: 2},
		{namespaces: pullNamespaceConcurrency, perRead: 2},
		{namespaces: pullNamespaceConcurrency * 2, perRead: 2},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%d_namespaces", tc.namespaces), func(t *testing.T) {
			namespaces := make([]string, 0, tc.namespaces)
			for i := range tc.namespaces {
				namespaces = append(namespaces, fmt.Sprintf("testapp_%d", i))
			}
			client := newGatedPullClient(min(tc.namespaces, pullNamespaceConcurrency))
			svc := pullTargetService(t, EnvironmentConfig{Deployment: "eu", Targets: []TargetEntry{
				{Target: "testapp-001", Namespaces: namespaces},
			}}, map[string]tern.Client{"eu/production": client})

			_, err := svc.ExecutePullSchema(t.Context(), pullRequest())
			require.NoError(t, err)

			limits := client.connectionLimits()
			require.Len(t, limits, tc.namespaces)
			for _, limit := range limits {
				assert.Equal(t, tc.perRead, limit)
			}
			assert.LessOrEqual(t, int(tc.perRead)*client.peakInFlight(), pullTargetConnections,
				"the reads in flight together stay inside the target's budget")
		})
	}
}

// A pull of one namespace reads only the members whose entries select it, and
// says so once: each member it reads logs how long it took, the pull logs how
// many members it routed to and which was slowest, and the members it skips
// stay at debug, so a namespace pull of a wide environment does not write a
// line per member it never reads.
func TestExecutePullSchema_LogsEachReadMemberAndTheRouting(t *testing.T) {
	client := newGatedPullClient(1)
	svc := pullTargetService(t, EnvironmentConfig{Deployment: "eu", Targets: []TargetEntry{
		{Target: "testapp-001", Namespaces: []string{"testapp_a"}},
		{Target: "testapp-002", Namespaces: []string{"testapp_b"}},
		{Target: "testapp-003", Namespaces: []string{"testapp_b"}},
	}}, map[string]tern.Client{"eu/production": client})
	logs := capturePullLogs(svc)

	req := pullRequest()
	req.Namespaces = []string{"testapp_a"}
	_, err := svc.ExecutePullSchema(t.Context(), req)
	require.NoError(t, err)

	lines := strings.Split(logs.String(), "\n")
	pulled := linesContaining(lines, "msg=\"ExecutePullSchema: target pulled\"")
	require.Len(t, pulled, 1, logs.String())
	assert.Contains(t, pulled[0], "target=testapp-001")
	assert.Contains(t, pulled[0], "pull_call_count=1")
	assert.Contains(t, pulled[0], "duration_ms=")

	summary := linesContaining(lines, "msg=\"ExecutePullSchema: rollout members pulled\"")
	require.Len(t, summary, 1, logs.String())
	assert.Contains(t, summary[0], "member_count=3")
	assert.Contains(t, summary[0], "members_routed=1")
	assert.Contains(t, summary[0], "slowest_target=eu/testapp-001", "only a member the pull read can be the slowest")

	assert.Len(t, linesContaining(lines, "msg=\"ExecutePullSchema: calling PullSchema\""), 1,
		"only the member that holds the namespace is called")
	for _, line := range linesContaining(lines, "skips a requested namespace") {
		assert.Contains(t, line, "level=DEBUG", "a skipped member is traceable at debug only")
	}
	assert.Len(t, linesContaining(lines, "skips a requested namespace"), 2)
}

// A pull that stops part-way says how far the environment got: how many
// members it routed to and how many finished, so an operator can tell a pull
// that ran out of budget from one that failed on its first member.
func TestExecutePullSchema_StoppedPullLogsHowFarItGot(t *testing.T) {
	members := pullMemberConcurrency + 4
	client := newGatedPullClient(pullMemberConcurrency)
	client.hold = true
	svc := pullTargetService(t, wideShardedPullEnv(members, "testapp_a"), map[string]tern.Client{"eu/production": client})
	logs := capturePullLogs(svc)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client.onFull = cancel

	_, err := svc.ExecutePullSchema(ctx, pullRequest())
	require.ErrorIs(t, err, context.Canceled)

	stopped := linesContaining(strings.Split(logs.String(), "\n"), "rollout member pull stopped before every member finished")
	require.Len(t, stopped, 1, logs.String())
	assert.Contains(t, stopped[0], fmt.Sprintf("member_count=%d", members))
	assert.Contains(t, stopped[0], fmt.Sprintf("members_routed=%d", members))
	assert.Contains(t, stopped[0], "members_finished=0")
	assert.NotContains(t, logs.String(), "msg=\"ExecutePullSchema: rollout members pulled\"")
}

// A stopped pull counts only the members it routed to as finished: a member
// whose entry selects none of the requested namespaces reads nothing, so it
// never shows up as progress.
func TestExecutePullSchema_StoppedPullCountsOnlyRoutedMembers(t *testing.T) {
	client := namespacePullClient(map[string]map[string]map[string]string{
		"testapp-001": {"testapp_a": {"users": pullUsersDDL}},
	})
	svc := pullTargetService(t, EnvironmentConfig{Deployment: "eu", Targets: []TargetEntry{
		{Target: "testapp-001", Namespaces: []string{"testapp_a"}},
		{Target: "testapp-002", Namespaces: []string{"testapp_b"}},
		{Target: "testapp-003", Namespaces: []string{"testapp_b"}},
		{Target: "testapp-004", Namespaces: []string{"testapp_a"}},
	}}, map[string]tern.Client{"eu/production": client})
	logs := capturePullLogs(svc)

	req := pullRequest()
	req.Namespaces = []string{"testapp_a"}
	_, err := svc.ExecutePullSchema(t.Context(), req)
	require.ErrorContains(t, err, "testapp-004")

	stopped := linesContaining(strings.Split(logs.String(), "\n"), "rollout member pull stopped before every member finished")
	require.Len(t, stopped, 1, logs.String())
	assert.Contains(t, stopped[0], "member_count=4")
	assert.Contains(t, stopped[0], "members_routed=2")
	assert.Regexp(t, `members_finished=[01] `, stopped[0], "only the routed member that succeeded can have finished")
}

// A member whose entry selects none of the requested namespaces reads nothing,
// so it never resolves its deployment's client: a deployment the pull does not
// need cannot fail it.
func TestPullTargetSchema_UnroutedMemberNeedsNoClient(t *testing.T) {
	svc := pullTargetService(t, multiTargetPullEnv(), map[string]tern.Client{})
	req := pullRequest()
	req.Namespaces = []string{"testapp_a"}
	target := routing.ExecutionTarget{
		Deployment:   "not-configured",
		Target:       "testapp-002",
		DatabaseType: storage.DatabaseTypeMySQL,
		Namespaces:   []string{"testapp_b"},
	}

	resp, err := svc.pullTargetSchema(t.Context(), req, target, req.Namespaces, ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_BASIC)
	require.NoError(t, err)
	assert.Empty(t, resp.Namespaces)
	assert.Equal(t, "testapp", resp.Database)
}

// The pull's counts and its reads follow one routing rule, for a pull of every
// namespace, of named ones, and for a target that selects none.
func TestMemberRoutedFollowsTheReadRouting(t *testing.T) {
	pinned := routing.ExecutionTarget{Target: "testapp-001", Namespaces: []string{"testapp_a"}}
	open := routing.ExecutionTarget{Target: "testapp-002"}
	for _, tt := range []struct {
		name       string
		target     routing.ExecutionTarget
		namespaces []string
		want       bool
	}{
		{name: "every namespace, pinned target", target: pinned, namespaces: []string{""}, want: true},
		{name: "a namespace the target selects", target: pinned, namespaces: []string{"testapp_a"}, want: true},
		{name: "a namespace the target does not select", target: pinned, namespaces: []string{"testapp_b"}},
		{name: "a target that selects none", target: open, namespaces: []string{"testapp_b"}, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			selected, _ := routeMemberNamespaces(tt.target, tt.namespaces)
			assert.Equal(t, tt.want, memberRouted(tt.target, tt.namespaces))
			assert.Equal(t, tt.want, len(selected) > 0, "the count and the read agree")
		})
	}
}

// linesContaining returns the log lines that contain substr.
func linesContaining(lines []string, substr string) []string {
	return slices.DeleteFunc(slices.Clone(lines), func(line string) bool { return !strings.Contains(line, substr) })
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
// has stopped writing to. The caller's own context is still live: the pull's
// budget, not the caller, ended the reads.
func TestPullSchemaHandler_PullOutOfTimeAnswers504(t *testing.T) {
	const members = 2
	client := newGatedPullClient(members)
	client.hold = true
	svc := pullTargetService(t, wideShardedPullEnv(members, "testapp_a"), map[string]tern.Client{"eu/production": client})
	svc.pullBudget = 50 * time.Millisecond
	logs := capturePullLogs(svc)

	ctx, cancel := context.WithTimeout(t.Context(), gatedReadWait)
	defer cancel()
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/pull",
		strings.NewReader(`{"database":"testapp","environment":"production"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	require.NoError(t, ctx.Err(), "the caller's context outlives the pull's budget")
	require.Equal(t, http.StatusGatewayTimeout, w.Code, w.Body.String())
	var resp apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, `pull schema for database "testapp" in environment "production" did not finish within 50ms. `+
		"Pull fewer namespaces with --namespace, or retry in a moment.", resp.Error)
	// A member scheduled after the budget ran out never starts its read, so how
	// many reads began depends on the scheduler; every one that did must stop.
	calls, stopped := client.counts()
	require.GreaterOrEqual(t, calls, 1, "at least one read started before the budget ran out")
	assert.Equal(t, calls, stopped, "the budget ends every read in flight")
	assert.Equal(t, 1, strings.Count(logs.String(), "level=ERROR"), logs.String())
}

// A pull cancelled while members wait behind the member cap ends with the
// reads already in flight: the queued members never start, so cancelling a
// wide pull does not keep reading the environment after the caller has gone.
func TestExecutePullSchema_CancelledPullStartsNoQueuedMember(t *testing.T) {
	members := pullMemberConcurrency + 4
	client := newGatedPullClient(pullMemberConcurrency)
	client.hold = true
	svc := pullTargetService(t, wideShardedPullEnv(members, "testapp_a"), map[string]tern.Client{"eu/production": client})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client.onFull = cancel

	_, err := svc.ExecutePullSchema(ctx, pullRequest())
	require.ErrorIs(t, err, context.Canceled)

	calls, stopped := client.counts()
	assert.Equal(t, pullMemberConcurrency, calls, "only the members in flight when the pull stopped were read")
	assert.Equal(t, pullMemberConcurrency, stopped)
}

// A first client resolution that is slow, such as a secrets lookup that hangs,
// does not hold a caller past its own context. The resolution keeps running
// for whoever asks next.
func TestTernClientContextStopsWaitingWithItsContext(t *testing.T) {
	svc := pullTargetService(t, multiTargetPullEnv(), map[string]tern.Client{})
	release := make(chan struct{})
	defer close(release)
	started := make(chan struct{})
	go func() {
		_, _, _ = svc.ternFlight.Do("eu/production", func() (any, error) {
			close(started)
			<-release
			return nil, context.Canceled
		})
	}()
	<-started

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := svc.ternClientContext(ctx, "eu", "production")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "wait for tern client eu/production")
}

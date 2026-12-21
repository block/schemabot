package tern

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// Operators set service mesh timeouts and retry policy from the "Connecting
// through a service mesh or gateway" section of docs/configuration.md, so the
// deadlines, retried methods, and message limit it states must be the ones the
// client applies. These tests read that section and compare it with the code.

const meshDocHeading = "### Connecting through a service mesh or gateway"

// readsNotRetried are the read-only calls retryServiceConfig leaves out. Every
// other method it leaves out is treated as state-changing, so a new RPC with no
// retry policy must appear in the doc's state-changing row until someone
// decides it is a read and adds it here.
var readsNotRetried = []string{"Logs", "StorageSchemaPlan"}

// meshDocSection returns the text of the mesh section, up to the next heading.
func meshDocSection(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../docs/configuration.md")
	require.NoError(t, err)
	_, rest, found := strings.Cut(string(raw), meshDocHeading)
	require.True(t, found, "docs/configuration.md has no %q section", meshDocHeading)
	if next := strings.Index(rest, "\n#"); next >= 0 {
		rest = rest[:next]
	}
	return rest
}

// docTableRows returns the body rows of the table whose header row starts with
// header, as trimmed cells.
func docTableRows(t *testing.T, section, header string) [][]string {
	t.Helper()
	lines := strings.Split(section, "\n")
	start := slices.IndexFunc(lines, func(l string) bool { return strings.HasPrefix(l, header) })
	require.GreaterOrEqual(t, start, 0, "no table with header %q", header)

	var rows [][]string
	for _, line := range lines[start+2:] { // skip the header and its separator
		if !strings.HasPrefix(line, "|") {
			break
		}
		cells := strings.Split(strings.Trim(line, "|"), " | ")
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		rows = append(rows, cells)
	}
	require.NotEmpty(t, rows, "table %q has no rows", header)
	return rows
}

var backtickedName = regexp.MustCompile("`([A-Za-z0-9_]+)`")

// backtickedNames returns the code spans in a table cell, sorted.
func backtickedNames(cell string) []string {
	var names []string
	for _, m := range backtickedName.FindAllStringSubmatch(cell, -1) {
		names = append(names, m[1])
	}
	slices.Sort(names)
	return names
}

// ternMethods returns every unary method of the Tern service, as the short name
// mapped to its full method name.
func ternMethods() map[string]string {
	methods := make(map[string]string, len(ternv1.Tern_ServiceDesc.Methods))
	for _, m := range ternv1.Tern_ServiceDesc.Methods {
		methods[m.MethodName] = "/" + ternv1.Tern_ServiceDesc.ServiceName + "/" + m.MethodName
	}
	return methods
}

// docDuration writes a duration the way the doc does: whole minutes from two up,
// seconds otherwise.
func docDuration(d time.Duration) string {
	if d >= 2*time.Minute && d%time.Minute == 0 {
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
	return fmt.Sprintf("%d seconds", d/time.Second)
}

func TestMeshDocDeadlinesMatchClient(t *testing.T) {
	rows := docTableRows(t, meshDocSection(t), "| Calls | Default deadline |")

	// deadlineCell reads "60 seconds (`grpcControlRPCDeadline`)": the value, then
	// the constant that holds it.
	deadlineCell := regexp.MustCompile("^(\\d+ (?:seconds|minutes)) \\(`(\\w+)`\\)")
	type docRow struct {
		duration string
		methods  []string
	}
	byConstant := map[string]docRow{}
	for _, row := range rows {
		require.Len(t, row, 2)
		m := deadlineCell.FindStringSubmatch(row[1])
		require.NotNil(t, m, "deadline cell %q must read `N seconds (`constant`)`", row[1])
		byConstant[m[2]] = docRow{duration: m[1], methods: backtickedNames(row[0])}
	}

	// The control row lists a few examples and says "every call not in the next
	// two rows", so it must name only methods with that deadline. The other two
	// rows must name exactly the methods that have theirs.
	tests := []struct {
		constant string
		value    time.Duration
		listsAll bool
	}{
		{"grpcControlRPCDeadline", grpcControlRPCDeadline, false},
		{"grpcHeavyRPCDeadline", grpcHeavyRPCDeadline, true},
		{"grpcStorageSchemaApplyDeadline", grpcStorageSchemaApplyDeadline, true},
	}
	require.Len(t, byConstant, len(tests), "the deadline table must have one row per constant")
	require.Equal(t, 61*time.Minute, grpcStorageSchemaApplyDeadline, "the doc states 61 minutes")

	for _, tc := range tests {
		t.Run(tc.constant, func(t *testing.T) {
			got, ok := byConstant[tc.constant]
			require.True(t, ok, "the deadline table has no row for %s", tc.constant)
			require.Equal(t, docDuration(tc.value), got.duration)

			var want []string
			for name, full := range ternMethods() {
				if grpcMethodDeadline(full) == tc.value {
					want = append(want, name)
				}
			}
			slices.Sort(want)
			if tc.listsAll {
				require.Equal(t, want, got.methods)
				return
			}
			for _, name := range got.methods {
				require.Contains(t, want, name)
			}
		})
	}
}

func TestMeshDocRetriesMatchClient(t *testing.T) {
	rows := docTableRows(t, meshDocSection(t), "| Calls | Attempts |")

	doc := parseRetryTable(t, rows)
	code := retryPoliciesByMethod(t)
	require.Equal(t, code, doc.policies, "the retry table must list the methods retryServiceConfig retries, with their attempts and wait budget")

	// Every Tern method sits in exactly one row, so the doc cannot leave a
	// write out of the state-changing row the mesh is told not to retry.
	var writes []string
	for name := range ternMethods() {
		require.Equal(t, 1, doc.rowsNaming[name], "the retry table must name %s in exactly one row", name)
		if _, retried := code[name]; !retried && !slices.Contains(readsNotRetried, name) {
			writes = append(writes, name)
		}
	}
	slices.Sort(writes)
	require.Equal(t, writes, doc.neverRetried["State-changing calls"])
	require.Equal(t, slices.Sorted(slices.Values(readsNotRetried)), doc.neverRetried["Other reads"])
}

// retryPolicy is what the doc states about a retried method: its attempts, and
// the most time the client waits between them, rounded up to a whole second.
type retryPolicy struct {
	attempts    int
	waitSeconds int
}

// retryTable is the doc's retry table, read into the facts the test compares.
type retryTable struct {
	policies     map[string]retryPolicy
	neverRetried map[string][]string // row label, such as "Other reads", to its methods
	rowsNaming   map[string]int      // method to the number of rows that name it
}

var attemptsCell = regexp.MustCompile(`^up to (\d+) attempts, with at most (\d+) seconds? of waits between them$`)

func parseRetryTable(t *testing.T, rows [][]string) retryTable {
	t.Helper()
	table := retryTable{policies: map[string]retryPolicy{}, neverRetried: map[string][]string{}, rowsNaming: map[string]int{}}
	for _, row := range rows {
		require.Len(t, row, 2)
		names := backtickedNames(row[0])
		for _, name := range names {
			table.rowsNaming[name]++
		}
		m := attemptsCell.FindStringSubmatch(row[1])
		if m == nil {
			require.True(t, strings.HasPrefix(row[1], "never retried"), "unrecognized attempts cell %q", row[1])
			label, _, _ := strings.Cut(row[0], ":")
			table.neverRetried[label] = names
			continue
		}
		var policy retryPolicy
		_, err := fmt.Sscan(m[1], &policy.attempts)
		require.NoError(t, err)
		_, err = fmt.Sscan(m[2], &policy.waitSeconds)
		require.NoError(t, err)
		for _, name := range names {
			table.policies[name] = policy
		}
	}
	return table
}

// configRetryPolicy is one retryPolicy block of retryServiceConfig.
type configRetryPolicy struct {
	MaxAttempts       int     `json:"maxAttempts"`
	InitialBackoff    string  `json:"initialBackoff"`
	MaxBackoff        string  `json:"maxBackoff"`
	BackoffMultiplier float64 `json:"backoffMultiplier"`
}

// maxWait is the longest the client can wait across all its retries. gRPC
// waits a random time up to the current backoff, so the sum of the backoffs is
// the bound.
func (p configRetryPolicy) maxWait(t *testing.T) time.Duration {
	t.Helper()
	backoff, err := time.ParseDuration(p.InitialBackoff)
	require.NoError(t, err)
	limit, err := time.ParseDuration(p.MaxBackoff)
	require.NoError(t, err)
	var total time.Duration
	for range p.MaxAttempts - 1 {
		total += min(backoff, limit)
		backoff = time.Duration(float64(backoff) * p.BackoffMultiplier)
	}
	return total
}

// retryPoliciesByMethod parses retryServiceConfig into method name to the
// policy the doc states for it.
func retryPoliciesByMethod(t *testing.T) map[string]retryPolicy {
	t.Helper()
	var config struct {
		MethodConfig []struct {
			Name []struct {
				Method string `json:"method"`
			} `json:"name"`
			RetryPolicy configRetryPolicy `json:"retryPolicy"`
		} `json:"methodConfig"`
	}
	require.NoError(t, json.Unmarshal([]byte(retryServiceConfig), &config))

	policies := map[string]retryPolicy{}
	for _, mc := range config.MethodConfig {
		wait := mc.RetryPolicy.maxWait(t)
		policy := retryPolicy{attempts: mc.RetryPolicy.MaxAttempts, waitSeconds: int((wait + time.Second - 1) / time.Second)}
		for _, n := range mc.Name {
			policies[n.Method] = policy
		}
	}
	return policies
}

func TestMeshDocMessageLimitMatchesClient(t *testing.T) {
	require.Zero(t, DefaultMaxRecvMsgBytes%(1<<20), "the doc states the limit in whole MiB")
	mib := DefaultMaxRecvMsgBytes >> 20
	section := meshDocSection(t)
	require.Contains(t, section, fmt.Sprintf("%d MiB (`DefaultMaxRecvMsgBytes` in `pkg/tern/grpc_client.go`)", mib))
	// The server's limit is the same constant; pkg/serve's grpc_recovery_test
	// proves the server refuses a request past it.
	require.Contains(t, section, fmt.Sprintf("the Tern gRPC server accepts requests up to the same %d MiB", mib))
	raw, err := os.ReadFile("../../docs/configuration.md")
	require.NoError(t, err)
	require.Contains(t, string(raw), fmt.Sprintf("the Tern gRPC server accepts at most %d MiB per request", mib))
}

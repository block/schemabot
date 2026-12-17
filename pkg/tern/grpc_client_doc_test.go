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

// neverRetriedMethods are the state-changing calls the doc says the client never
// retries. The code has no table for them: they are the calls retryServiceConfig
// leaves out on purpose, so this list is the one place that names them.
var neverRetriedMethods = []string{"Apply", "Cutover", "Stop", "Cancel", "Start", "Revert", "SkipRevert"}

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

	docAttempts := map[string]int{}
	var docNeverRetried []string
	attemptsCell := regexp.MustCompile(`^up to (\d+) attempts`)
	for _, row := range rows {
		require.Len(t, row, 2)
		names := backtickedNames(row[0])
		m := attemptsCell.FindStringSubmatch(row[1])
		if m == nil {
			require.True(t, strings.HasPrefix(row[1], "never retried"), "unrecognized attempts cell %q", row[1])
			docNeverRetried = names
			continue
		}
		var attempts int
		_, err := fmt.Sscan(m[1], &attempts)
		require.NoError(t, err)
		for _, name := range names {
			docAttempts[name] = attempts
		}
	}

	codeAttempts := retryAttemptsByMethod(t)
	require.Equal(t, codeAttempts, docAttempts, "the retry table must list the methods retryServiceConfig retries, with their maxAttempts")

	slices.Sort(docNeverRetried)
	require.Equal(t, slices.Sorted(slices.Values(neverRetriedMethods)), docNeverRetried)
	methods := ternMethods()
	for _, name := range neverRetriedMethods {
		require.Contains(t, methods, name, "never-retried method %s is not a Tern method", name)
		require.NotContains(t, codeAttempts, name, "%s is retried by retryServiceConfig", name)
	}
}

// retryAttemptsByMethod parses retryServiceConfig into method name to maxAttempts.
func retryAttemptsByMethod(t *testing.T) map[string]int {
	t.Helper()
	var config struct {
		MethodConfig []struct {
			Name []struct {
				Method string `json:"method"`
			} `json:"name"`
			RetryPolicy struct {
				MaxAttempts int `json:"maxAttempts"`
			} `json:"retryPolicy"`
		} `json:"methodConfig"`
	}
	require.NoError(t, json.Unmarshal([]byte(retryServiceConfig), &config))

	attempts := map[string]int{}
	for _, mc := range config.MethodConfig {
		for _, n := range mc.Name {
			attempts[n.Method] = mc.RetryPolicy.MaxAttempts
		}
	}
	return attempts
}

func TestMeshDocMessageLimitMatchesClient(t *testing.T) {
	require.Zero(t, DefaultMaxRecvMsgBytes%(1<<20), "the doc states the limit in whole MiB")
	want := fmt.Sprintf("%d MiB (`DefaultMaxRecvMsgBytes` in `pkg/tern/grpc_client.go`)", DefaultMaxRecvMsgBytes>>20)
	require.Contains(t, meshDocSection(t), want)
}

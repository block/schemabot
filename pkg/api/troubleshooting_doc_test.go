package api

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// TestTroubleshootingDocMatchesCode fails when a value or log line that
// docs/troubleshooting.md quotes changes in code, so an operator deciding
// whether an apply is stuck never reads a stale number or searches for a log
// line that no longer exists. The CLI examples are rendered in pkg/cmd/commands.
func TestTroubleshootingDocMatchesCode(t *testing.T) {
	raw, err := os.ReadFile("../../docs/troubleshooting.md")
	require.NoError(t, err)
	doc := strings.Join(strings.Fields(string(raw)), " ") // undo the guide's line wrapping

	t.Run("quoted durations", func(t *testing.T) {
		for _, want := range []string{
			"the lease expires after about " + minutes(t, storage.ApplyLeaseStaleAfter) + ".",
			"writes no task progress to storage for " + minutes(t, storage.ApplyDriveStallAfter) + ",",
		} {
			assert.Truef(t, strings.Contains(doc, want), "docs/troubleshooting.md must contain %q", want)
		}
	})

	t.Run("messages and states", func(t *testing.T) {
		unscoped := requireNarrowableEnvironment(&ServerConfig{}, "staging")
		require.Error(t, unscoped)
		unknown := (&Service{}).unconfiguredRouteMessage(&DatabaseNotConfiguredError{Database: "shipments"})
		const unreachable = "SchemaBot could not reach the deployment that serves it."
		assert.Contains(t, pullUnavailableMessage("shipments", "staging"), unreachable)
		for _, want := range []string{
			unknown, unscoped.Error(), unreachable, apitypes.ErrCodeSchemaRefused,
			(&CheckpointExpiredError{}).Error(),
			state.Label(state.Apply.Paused), state.Label(state.Apply.WaitingForDeploy),
			state.Label(state.Apply.RevertWindow), state.Label(state.Apply.WaitingForCutover),
			state.Label(state.Apply.Stopped), string(storage.ControlRequestPending),
			string(storage.ControlRequestCompleted), string(storage.ControlRequestFailed),
			state.Label(state.Apply.FailedRetryable), state.Apply.FailedRetryable,
			strings.TrimSpace(ui.ThrottledSuffix(true)), "throttled=true",
			"⏳ Cancel requested", "⏹️  Schema change stopped", "Checkpoint saved.",
			"│  State:        " + state.Label(state.Apply.Running),
		} {
			assert.Truef(t, strings.Contains(string(raw), want), "docs/troubleshooting.md must contain %q", want)
		}
	})

	t.Run("operator health probes", func(t *testing.T) {
		var patterns []string
		for _, route := range (&Service{}).apiRoutes() {
			patterns = append(patterns, route.pattern)
		}
		for _, path := range []string{"/livez", "/health", "/tern-health/{deployment}/{environment}"} {
			assert.Contains(t, patterns, "GET "+path)
			example := strings.NewReplacer("{", "<", "}", ">").Replace(path)
			assert.Contains(t, doc, `"<server-url>`+example+`"`)
		}
	})

	t.Run("GitHub quota messages", func(t *testing.T) {
		checks, err := os.ReadFile("../webhook/check_runs.go")
		require.NoError(t, err)
		const title = "Waiting for the GitHub quota to reset"
		assert.Contains(t, string(checks), `"`+title+`"`)
		assert.Contains(t, doc, "`"+title+"`")

		throttling, err := os.ReadFile("../github/throttling_metrics.go")
		require.NoError(t, err)
		const message = "GitHub primary quota exhausted"
		assert.Contains(t, string(throttling), `"`+message+`"`)
		assert.Contains(t, doc, "`"+message+"`")
		assert.Contains(t, string(throttling), `"reset_time"`)
		assert.Contains(t, doc, "`reset_time`")
	})

	t.Run("quoted log lines exist", func(t *testing.T) {
		dispatch, err := os.ReadFile("../tern/grpc_client.go")
		require.NoError(t, err)
		const prefix = "Apply dispatched to remote Tern"
		assert.Contains(t, string(dispatch), `"`+prefix+`: target=%s deployment=%s remote_apply_id=%s"`)
		assert.Contains(t, doc, "`"+prefix+"`")
		operator, err := os.ReadFile("operator.go")
		require.NoError(t, err)
		// quoted is what the guide tells operators to search for; logged is
		// the whole message in operator.go, so a different message that only
		// starts the same way does not count.
		for _, line := range []struct{ quoted, logged string }{
			{"operator: claimed apply", "operator: claimed apply"},
			{"operator: failed to resume apply", "operator: failed to resume apply"},
			{
				"operator: drive has mirrored no task progress for the full stall window",
				"operator: drive has mirrored no task progress for the full stall window while its heartbeat stayed fresh; the run will be cancelled so the operation can be re-claimed",
			},
		} {
			assert.Truef(t, strings.Contains(doc, "`"+line.quoted+"`"), "docs/troubleshooting.md no longer quotes %q", line.quoted)
			assert.Truef(t, strings.Contains(string(operator), `"`+line.logged+`"`), "operator.go no longer logs %q", line.logged)
		}
	})
}

// minutes writes d the way the guide does, such as "1 minute" or
// "15 minutes". The guide quotes whole minutes, so a duration that is not one
// fails here and the guide's wording has to change with it.
func minutes(t *testing.T, d time.Duration) string {
	t.Helper()
	require.Zerof(t, d%time.Minute, "%s is not a whole number of minutes; reword docs/troubleshooting.md and this test", d)
	if d == time.Minute {
		return "1 minute"
	}
	return fmt.Sprintf("%d minutes", d/time.Minute)
}

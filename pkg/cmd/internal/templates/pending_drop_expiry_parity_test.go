package templates

import (
	"regexp"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

var (
	cliExpiryTime = regexp.MustCompile(`Expires:[^(\n]*\((\d{4}-\d\d-\d\d \d\d:\d\d UTC)\)`)
	prExpiryTime  = regexp.MustCompile(`Kept in quarantine until (\d{4}-\d\d-\d\d \d\d:\d\d UTC)`)
)

// A dropped table's kept copy expires at one time, whichever surface the
// operator reads it on. The pending drops list and the PR summary's note under
// the DROP both take the expiry from the copy's quarantine time and the
// deployment's retention, and print it the same way, so one drop ID never
// shows two expiry times.
func TestPendingDropExpiryReadsTheSameOnEverySurface(t *testing.T) {
	quarantinedAt := time.Date(2026, 12, 8, 14, 30, 22, 123_000_000, time.UTC)
	expires := presentation.PendingDropExpiresAt(quarantinedAt, 7*24*time.Hour)

	cli := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{
			Database: "shop", Environment: "staging",
			Targets: []apitypes.PendingDropsTarget{{
				QuarantineEnabled: true,
				Cleanup:           apitypes.PendingDropsCleanupDrops,
				Expiry:            apitypes.PendingDropsCleanupDrops,
				Copies: []apitypes.PendingDropCopy{{
					Table: "20261208143022123_legacy_sessions", DropID: "drop-3e9b0c7d21a4f586",
					QuarantinedAt: quarantinedAt.Format(time.RFC3339Nano), ExpiresAt: expires.UTC().Format(time.RFC3339),
					SourceNamespace: "shop", SourceTable: "legacy_sessions", ApplyID: "apply_abc", Recorded: true,
				}},
			}},
		})
	})
	comment := webhooktemplates.RenderApplySummaryComment(webhooktemplates.ApplyStatusCommentData{
		ApplyID: "apply_abc", Database: "shop", Environment: "staging", State: state.Apply.Completed, Engine: "spirit",
		Tables: []webhooktemplates.TableProgressData{{
			Namespace: "shop", TableName: "legacy_sessions", DDL: "DROP TABLE `legacy_sessions`", ChangeType: "drop", Status: state.Task.Completed,
			Quarantine: &webhooktemplates.QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586", ExpiresAt: expires, Environment: "staging"},
		}},
	})

	cliMatch := cliExpiryTime.FindStringSubmatch(cli)
	require.Len(t, cliMatch, 2, "the list names the copy's expiry:\n%s", cli)
	prMatch := prExpiryTime.FindStringSubmatch(comment)
	require.Len(t, prMatch, 2, "the summary names the copy's expiry:\n%s", comment)
	assert.Equal(t, "2026-12-15 14:30 UTC", cliMatch[1])
	assert.Equal(t, cliMatch[1], prMatch[1], "the list and the PR summary name one expiry for one drop ID")
}

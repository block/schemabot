package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
)

// The note lands in the aggregate check's Change column, which any reader of
// the PR sees, so it names the person who drove the apply and never the
// machine the CLI ran on.
func TestMergeGateNoteNamesThePersonNotTheMachine(t *testing.T) {
	req := func(requestedBy string) *storage.MergeGateRequest {
		return &storage.MergeGateRequest{
			DatabaseName:    "testapp",
			Environment:     "staging",
			ApplyIdentifier: "apply-a1b2c3d4",
			RequestedBy:     requestedBy,
		}
	}

	t.Run("CLI caller", func(t *testing.T) {
		assert.Equal(t,
			"re-planned: schema for testapp in staging changed (apply apply-a1b2c3d4 by `armand` from the CLI)",
			mergeGateNote(req("cli:armand@workstation-7.example.local")))
	})

	t.Run("PR command caller", func(t *testing.T) {
		assert.Equal(t,
			"re-planned: schema for testapp in staging changed (apply apply-a1b2c3d4 by `octocat`)",
			mergeGateNote(req("github:octocat@acme/shop#42")))
	})

	t.Run("no recorded caller", func(t *testing.T) {
		assert.Equal(t,
			"re-planned: schema for testapp in staging changed (apply apply-a1b2c3d4)",
			mergeGateNote(req("")))
	})
}

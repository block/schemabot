package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/webhook"
)

// A rollout copying `orders` on two targets is served to the CLI from the
// tasks its drivers saved, and the PR comment reads the same tasks. Rendered
// from one set of stored rows, the table reads the same on both surfaces: the
// same percent, and the same rows line with the table's size and the slower
// target's ETA. A progress fact either surface drops on its way out of storage
// makes the two disagree (UX-7).
func TestStoredRolloutReadsTheSameInTheCLIAndThePRComment(t *testing.T) {
	rollout := LargeCopyRollout()

	cliPercent, cliRows := tableReading(t, renderRollout(t, StoredRolloutProgressData(rollout)), cliTableLine)
	prPercent, prRows := tableReading(t, webhook.RenderStoredProgressComment(rollout.Apply, rollout.Operations, rollout.Tasks), prTableLine)

	assert.Equal(t, "Rows: 2,000,000,000 / 60,000,000,000 · ~110 TB · ETA: 1w 2d", cliRows, "CLI rows")
	assert.Equal(t, cliRows, prRows, "PR comment rows")
	assert.Equal(t, cliPercent, prPercent, "PR comment percent")
}

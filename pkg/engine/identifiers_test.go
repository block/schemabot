package engine

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIdentifierMintsPrefixAndRandomSuffix(t *testing.T) {
	suffix := regexp.MustCompile(`^[0-9a-f]{16}$`)
	mints := map[string]func() string{
		"plan-":  NewPlanID,
		"apply-": NewApplyID,
		"task-":  NewTaskID,
		"drop-":  NewPendingDropID,
	}
	for prefix, mint := range mints {
		seen := map[string]bool{}
		for range 100 {
			id := mint()
			assert.Regexp(t, suffix, id[len(prefix):], "identifier %q must carry a hex suffix after %q", id, prefix)
			assert.Equal(t, prefix, id[:len(prefix)])
			assert.False(t, seen[id], "identifier %q minted twice", id)
			seen[id] = true
		}
	}
}

// One apply's drop of one table gets the same ID on every target and every
// drive of the apply, and a different ID for any other apply, schema, or
// table, so nothing needs to store it for a later drive to agree.
func TestPendingDropIDIsDerivedFromTheApplyAndTable(t *testing.T) {
	id := PendingDropID("apply-7f3c9a21e4b05d6c", "app", "orders")
	assert.Regexp(t, `^drop-[0-9a-f]{16}$`, id)
	assert.Equal(t, id, PendingDropID("apply-7f3c9a21e4b05d6c", "app", "orders"))
	for name, other := range map[string]string{
		"another apply":  PendingDropID("apply-0000000000000000", "app", "orders"),
		"another schema": PendingDropID("apply-7f3c9a21e4b05d6c", "billing", "orders"),
		"another table":  PendingDropID("apply-7f3c9a21e4b05d6c", "app", "invoices"),
		"split shifted":  PendingDropID("apply-7f3c9a21e4b05d6c", "app\x00o", "rders"),
	} {
		assert.NotEqual(t, id, other, name)
	}
}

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

// Every target of one apply derives the same drop ID for a table, whatever its
// physical namespace is called and whichever apply the target drives it
// under: the ID comes from the apply as the control plane names it and the
// schema repository's name for the namespace.
func TestDropIdentityAgreesAcrossTargets(t *testing.T) {
	want := PendingDropID("apply-control", "bikeshare", "orders")

	bundled := DropIdentityOf(&ApplyRequest{ApplyIdentifier: "apply-control"})
	assert.Equal(t, want, bundled.DropID("bikeshare", "orders"), "a server that admits the apply derives from its own apply")

	eu := DropIdentityOf(&ApplyRequest{
		ApplyIdentifier:       "apply-eu",
		OriginApplyIdentifier: "apply-control",
		CanonicalSchemas:      map[string]string{"bikeshare_eu_qa": "bikeshare"},
	})
	us := DropIdentityOf(&ApplyRequest{
		ApplyIdentifier:       "apply-us",
		OriginApplyIdentifier: "apply-control",
		CanonicalSchemas:      map[string]string{"bikeshare_us_qa": "bikeshare"},
	})
	assert.Equal(t, want, eu.DropID("bikeshare_eu_qa", "orders"))
	assert.Equal(t, want, us.DropID("bikeshare_us_qa", "orders"))
	assert.NotEqual(t, eu.DropID("bikeshare_eu_qa", "orders"), PendingDropID("apply-eu", "bikeshare_eu_qa", "orders"),
		"a target's own apply and physical namespace would name a drop the control plane never recorded")
}

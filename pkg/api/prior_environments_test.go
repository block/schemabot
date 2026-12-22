package api

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/storage"
)

// TestPriorEnvironments covers the promotion order the prior environment gate
// walks. On a scoped instance each database's environment_order override
// decides which environments precede the target, so databases with different
// promotion sequences share an instance without gating each other on
// environments they do not have. A target the database's order leaves out is
// unlisted, since its prior environments cannot be known.
func TestPriorEnvironments(t *testing.T) {
	bureau := DatabaseConfig{
		EnvironmentOrder: []string{"qa", "sandbox", "production"},
		Environments:     map[string]EnvironmentConfig{"qa": {}, "sandbox": {}},
	}
	scoped := &ServerConfig{
		AllowedEnvironments: []string{"qa", "staging", "load", "sandbox"},
		EnvironmentOrder:    []string{"qa", "staging", "load", "production"},
		Databases: map[string]DatabaseConfig{
			"bureau": bureau,
			"orders": {Environments: map[string]EnvironmentConfig{"qa": {}, "staging": {}, "load": {}}},
		},
	}
	unscoped := &ServerConfig{EnvironmentOrder: []string{"qa", "staging", "production"}, Databases: map[string]DatabaseConfig{"bureau": bureau}}
	cases := []struct {
		name                       string
		config                     *ServerConfig
		database, environment      string
		environments, order, prior []string
		unlisted                   bool
	}{
		{"override gates a sandbox apply on qa only", scoped, "bureau", "sandbox", []string{"qa", "sandbox"}, []string{"qa", "sandbox", "production"}, []string{"qa"}, false},
		{"database without an override keeps the server order", scoped, "orders", "staging", []string{"qa", "staging", "load"}, []string{"qa", "staging", "load", "production"}, []string{"qa"}, false},
		{"target missing from the server order is unlisted", scoped, "orders", "sandbox", nil, []string{"qa", "staging", "load", "production"}, nil, true},
		{"target missing from the override is unlisted", scoped, "bureau", "staging", nil, []string{"qa", "sandbox", "production"}, nil, true},
		{"unscoped instance orders enabled environments by the override", unscoped, "bureau", "sandbox", []string{"sandbox", "qa"}, []string{"qa", "sandbox"}, []string{"qa"}, false},
		{"first environment has no prior environments", unscoped, "bureau", "qa", []string{"sandbox", "qa"}, []string{"qa", "sandbox"}, nil, false},
		{"nil config keeps the environments' order", nil, "bureau", "qa", []string{"staging", "qa"}, []string{"staging", "qa"}, []string{"staging"}, false},
	}
	for _, tc := range cases {
		order, prior, unlisted := tc.config.PriorEnvironments(tc.database, tc.environment, tc.environments)
		assert.Equal(t, tc.order, order, tc.name)
		assert.Equal(t, tc.prior, prior, tc.name)
		assert.Equal(t, tc.unlisted, unlisted, tc.name)
	}
}

// Only a success recorded on the PR head is clean. A running row reads as
// running on any commit, and any other row on another commit, or on an
// unknown head, reads as on another commit whatever it concluded.
func TestJudgeStoredPriorEnvCheck(t *testing.T) {
	completed := func(conclusion, headSHA string) *storage.Check {
		return &storage.Check{Status: checkstate.StatusCompleted, Conclusion: conclusion, HeadSHA: headSHA}
	}
	pending := completed(checkstate.ConclusionActionRequired, "head")
	pending.HasChanges = true
	cases := []struct {
		check   *storage.Check
		headSHA string
		want    PriorEnvVerdict
	}{
		{nil, "head", PriorEnvMissing},
		{completed(checkstate.ConclusionSuccess, "head"), "head", PriorEnvClean},
		{&storage.Check{Status: checkstate.StatusInProgress, HeadSHA: "earlier"}, "head", PriorEnvRunning},
		{completed(checkstate.ConclusionSuccess, "earlier"), "head", PriorEnvOnAnotherCommit},
		{completed(checkstate.ConclusionSuccess, ""), "", PriorEnvOnAnotherCommit},
		{pending, "head", PriorEnvPendingDatabase},
		{completed(checkstate.ConclusionActionRequired, "head"), "head", PriorEnvPendingChanges},
		{completed(checkstate.ConclusionFailure, "head"), "head", PriorEnvFailed},
	}
	assert.NotEqual(t, PriorEnvClean, PriorEnvVerdict(""), "an unset verdict must block")
	for _, tc := range cases {
		assert.Equal(t, tc.want, JudgeStoredPriorEnvCheck(tc.check, tc.headSHA), "%+v head=%q", tc.check, tc.headSHA)
		mayChange := tc.want == PriorEnvMissing || tc.want == PriorEnvRunning || tc.want == PriorEnvOnAnotherCommit
		assert.Equal(t, mayChange, StoredPriorEnvCheckMayChange(tc.check, tc.headSHA), "%+v head=%q", tc.check, tc.headSHA)
	}
}

package tern

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
)

// A release that keeps leaving a constraint is retried a minute later, then
// twice as long after each attempt, and never more than half an hour apart.
func TestArtifactReleaseRetryDelayDoublesUpToTheCap(t *testing.T) {
	for attempts, want := range []time.Duration{
		time.Minute,
		2 * time.Minute,
		4 * time.Minute,
		8 * time.Minute,
		16 * time.Minute,
		30 * time.Minute,
		30 * time.Minute,
	} {
		assert.Equal(t, want, artifactReleaseRetryDelay(attempts), "after %d attempts", attempts)
	}
	assert.Equal(t, 30*time.Minute, artifactReleaseRetryDelay(1000), "a long-running holder does not overflow the delay")
}

// A retry logs a constraint it still cannot drop only when the earlier
// release did not already report it, so a holder that runs for hours does not
// repeat the same apply log line on every retry. What it removes is always
// logged.
func TestWithoutReportedDropsOnlyConstraintsAlreadyReported(t *testing.T) {
	reported := engine.EngineConstraint{Table: "public.users", Name: "users_name_not_null_check"}
	sameNameElsewhere := engine.EngineConstraint{Table: "public.accounts", Name: "users_name_not_null_check"}
	removed := engine.EngineConstraint{Table: "public.users", Name: "users_email_not_null_check"}
	result := &engine.ReleaseArtifactsResult{
		RemovedConstraints:   []engine.EngineConstraint{removed},
		RemainingConstraints: []engine.EngineConstraint{reported, sameNameElsewhere},
	}

	filtered := withoutReported(result, map[string]bool{constraintKey(reported.Table, reported.Name): true})
	assert.Equal(t, []engine.EngineConstraint{sameNameElsewhere}, filtered.RemainingConstraints)
	assert.Equal(t, []engine.EngineConstraint{removed}, filtered.RemovedConstraints)
	assert.Len(t, result.RemainingConstraints, 2, "the engine's result is left as it was")

	assert.Same(t, result, withoutReported(result, nil), "a first release reports everything")
}

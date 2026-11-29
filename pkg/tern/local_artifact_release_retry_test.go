package tern

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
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

// A cancelled apply that ran on two deployments releases each operation's
// tasks on their own, in operation order, and an apply without operations
// releases its tasks as one group.
func TestTasksByOperationGroupsEachOperationsTasks(t *testing.T) {
	operation := func(id int64) *int64 { return &id }
	first := &storage.Task{TaskIdentifier: "task_a", ApplyOperationID: operation(4)}
	second := &storage.Task{TaskIdentifier: "task_b", ApplyOperationID: operation(3)}
	third := &storage.Task{TaskIdentifier: "task_c", ApplyOperationID: operation(4)}

	groups := tasksByOperation([]*storage.Task{first, nil, second, third})
	require.Len(t, groups, 2)
	assert.Equal(t, int64(3), groups[0].operationID)
	assert.Equal(t, []*storage.Task{second}, groups[0].tasks)
	assert.Equal(t, int64(4), groups[1].operationID)
	assert.Equal(t, []*storage.Task{first, third}, groups[1].tasks)

	unsplit := tasksByOperation([]*storage.Task{{TaskIdentifier: "task_d"}, {TaskIdentifier: "task_e"}})
	require.Len(t, unsplit, 1)
	assert.Zero(t, unsplit[0].operationID)
	assert.Len(t, unsplit[0].tasks, 2)
}

// A retry may drop only the constraints the earlier release recorded as left,
// each with the definition it had then. A constraint the apply added that the
// earlier release already removed is not the retry's to touch.
func TestRetriedConstraintsNarrowsToWhatTheReleaseLeft(t *testing.T) {
	added := map[string][]string{
		"users":  {"users_name_not_null_check", "users_email_not_null_check"},
		"orders": {"orders_note_not_null_check"},
	}
	left := map[string]string{
		constraintKey("public.users", "users_name_not_null_check"): "CHECK ((name IS NOT NULL)) NOT VALID",
	}

	narrowed, definitions := retriedConstraints("public", added, left)
	assert.Equal(t, map[string][]string{"users": {"users_name_not_null_check"}}, narrowed)
	assert.Equal(t, map[string]string{"users_name_not_null_check": "CHECK ((name IS NOT NULL)) NOT VALID"}, definitions["users"])
	assert.Empty(t, definitions["orders"], "a table the release left nothing on gives the engine an empty map, so it drops nothing there")
}

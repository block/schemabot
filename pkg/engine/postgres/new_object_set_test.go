package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A refused set names every table and the step that fixes it: a rename for
// a name two members claim, otherwise applying the types first.
func TestNewObjectSetRefusalNamesTheFix(t *testing.T) {
	duplicate := &newObjectSetRefusal{
		tables: []string{"orders", "refunds"},
		err:    fmt.Errorf("index %q: %w", "shared_idx", executor.ErrDuplicateCreateName),
	}
	assert.Equal(t, "`orders` and `refunds` can't be created in one change: index \"shared_idx\": "+executor.ErrDuplicateCreateName.Error()+". Rename the object in one of the files.", duplicate.Error())
	require.ErrorIs(t, duplicate, executor.ErrDuplicateCreateName)

	other := &newObjectSetRefusal{tables: []string{"a", "b", "c"}, err: errors.New("boom")}
	assert.Equal(t, "`a`, `b` and `c` can't be created in one change with the enum types they use: boom. Apply the types first, then these tables.", other.Error())
}

// A reviewed set whose tables pg-sprite would now run in another order is
// refused as planned-object drift before any DDL runs.
func TestReviewedOrderMismatchIsPlannedObjectDrift(t *testing.T) {
	err := fmt.Errorf("%w: the set creates its tables in the order [refunds orders], not the reviewed [orders refunds]", executor.ErrCreateSetPlanChanged)
	r := refusalForCause(err, "orders")
	require.NotNil(t, r)
	assert.Equal(t, "planned-object-drift", r.reason)
}

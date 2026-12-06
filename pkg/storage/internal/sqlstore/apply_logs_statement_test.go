package sqlstore

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
)

// The retention count and the purge select the same applies: both render the
// one eligibility test, with the settled states, the database-clock cutoff and
// the lease gate, on both dialects.
func TestSettledApplyLogCountMatchesPurgeEligibility(t *testing.T) {
	for _, d := range []Dialect{MySQLDialect{}, PostgresDialect{}} {
		eligible, args := settledApplyLogEligibility(d, 30*24*time.Hour)
		assert.Equal(t, strings.Count(eligible, "?"), len(args), "one bound state per placeholder")
		assert.Contains(t, eligible, "a.state IN (")
		assert.Contains(t, eligible, "a.completed_at < ")
		assert.Contains(t, eligible, "a.lease_owner = ''")
		assert.Contains(t, eligible, "lease_holder.lease_owner <> ''")

		count := settledApplyLogCountQuery(eligible)
		assert.Contains(t, count, "WHERE "+eligible)
		assert.NotContains(t, count, "LIMIT", "the count covers every eligible entry")
		for _, startAfterCursor := range []bool{false, true} {
			page := settledApplyLogPageQuery(eligible, startAfterCursor)
			assert.Contains(t, page, "WHERE "+eligible)
			// The states, then the cursor's six values when there is a
			// cursor, then the limit, which is what
			// DeleteForSettledAppliesOlderThan binds.
			bound := len(args) + 1
			if startAfterCursor {
				bound += 6
			}
			assert.Equal(t, bound, strings.Count(page, "?"), "one bound value per placeholder")
		}
	}
}

// The purge cursor moves past only the applies a page has finished with: every
// apply of a short page, every apply but the last of a full page, and none when
// a full page is all one apply or a page is empty.
func TestNextApplyLogPurgeCursor(t *testing.T) {
	after := storage.ApplyLogPurgeCursor{ApplyID: 1}
	first := storage.ApplyLogPurgeCursor{ApplyID: 2}
	second := storage.ApplyLogPurgeCursor{ApplyID: 3}

	assert.Equal(t, after, nextApplyLogPurgeCursor(after, nil, 3), "an empty page keeps the cursor")
	assert.Equal(t, second, nextApplyLogPurgeCursor(after, []storage.ApplyLogPurgeCursor{first, second}, 3),
		"a short page finishes with its last apply")
	assert.Equal(t, first, nextApplyLogPurgeCursor(after, []storage.ApplyLogPurgeCursor{first, second, second}, 3),
		"a full page may stop part way through its last apply")
	assert.Equal(t, after, nextApplyLogPurgeCursor(after, []storage.ApplyLogPurgeCursor{second, second, second}, 3),
		"a full page of one apply finishes with no apply")
}

package postgres

import (
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/stretchr/testify/assert"
)

// The warning about an invalid index no schema file declares asks only for
// the declaration while a build is running, says whether writes still update
// the index and whether it still rejects repeated keys, and ends in how to
// keep or drop it. A copy a REINDEX CONCURRENTLY left beside a valid index is
// never offered as one to keep: while the reindex runs it removes the copy,
// and once cancelled the copy is only dropped.
func TestInvalidIndexUndeclaredMessage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ix        schemadiff.InvalidIndex
		reindexOf string
		want      string
	}{
		{
			name: "a build still running asks only for the declaration",
			ix:   schemadiff.InvalidIndex{Name: "events_name_key", Unique: true, Ready: true, BuilderPID: 4242, BuilderObservable: true},
			want: "Invalid index `public.events_name_key` is not in any schema file, so this plan leaves it in place." +
				" A build is running on it now (backend 4242). Once it finishes, the next plan drops the index unless the table's schema file declares it.",
		},
		{
			name: "a ready unique index still rejects repeated keys",
			ix:   schemadiff.InvalidIndex{Name: "events_name_key", Unique: true, Ready: true, BuilderObservable: true},
			want: "Invalid index `public.events_name_key` is not in any schema file, so this plan leaves it in place." +
				" Its concurrent build did not finish, but every write to the table still updates it, and it rejects writes that repeat its key. No query uses it." +
				" To keep it, resolve the rows with duplicate keys, then declare it in the table's schema file and the apply builds it again." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY public.events_name_key.",
		},
		{
			name: "a ready index is still updated by every write",
			ix:   schemadiff.InvalidIndex{Name: "events_at_idx", Ready: true, BuilderObservable: true},
			want: "Invalid index `public.events_at_idx` is not in any schema file, so this plan leaves it in place." +
				" Its concurrent build did not finish, but every write to the table still updates it. No query uses it." +
				" To keep it, declare it in the table's schema file and the apply builds it again." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY public.events_at_idx.",
		},
		{
			name: "an index that is not ready costs no write",
			ix:   schemadiff.InvalidIndex{Name: "events_at_idx", BuilderObservable: true},
			want: "Invalid index `public.events_at_idx` is not in any schema file, so this plan leaves it in place." +
				" Its concurrent build did not finish, so no write updates it and no query uses it." +
				" To keep it, declare it in the table's schema file and the apply builds it again." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY public.events_at_idx.",
		},
		{
			name:      "a running reindex removes its copy itself",
			ix:        schemadiff.InvalidIndex{Name: "events_at_idx_ccnew", Ready: true, BuilderPID: 4242, BuilderObservable: true},
			reindexOf: "events_at_idx",
			want: "Invalid index `public.events_at_idx_ccnew` is not in any schema file, so this plan leaves it in place." +
				" It is a copy a REINDEX CONCURRENTLY of `public.events_at_idx` is working on now (backend 4242), and the reindex removes it when it finishes.",
		},
		{
			name:      "a cancelled reindex's copy is only dropped",
			ix:        schemadiff.InvalidIndex{Name: "events_name_key_ccold", Unique: true, Ready: true, BuilderObservable: true},
			reindexOf: "events_name_key",
			want: "Invalid index `public.events_name_key_ccold` is not in any schema file, so this plan leaves it in place." +
				" It is a copy a cancelled REINDEX CONCURRENTLY of `public.events_name_key` left behind." +
				" Every write to the table still updates it, and it rejects writes that repeat its key." +
				" It only duplicates that index, so drop it with DROP INDEX CONCURRENTLY public.events_name_key_ccold.",
		},
		{
			name:      "a cancelled reindex's copy is dropped only once no build is running when SchemaBot cannot see every build",
			ix:        schemadiff.InvalidIndex{Name: "events_at_idx_ccnew1"},
			reindexOf: "events_at_idx",
			want: "Invalid index `public.events_at_idx_ccnew1` is not in any schema file, so this plan leaves it in place." +
				" It is a copy a cancelled REINDEX CONCURRENTLY of `public.events_at_idx` left behind." +
				" It only duplicates that index, so drop it with DROP INDEX CONCURRENTLY public.events_at_idx_ccnew1 once no build is running on it." +
				" SchemaBot's role cannot see every index build here, so check pg_stat_progress_create_index as a role with pg_read_all_stats first.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, invalidIndexUndeclaredMessage("public", tc.ix, tc.reindexOf))
		})
	}
}

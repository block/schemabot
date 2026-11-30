package postgres

import (
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/stretchr/testify/assert"
)

// The reason a pull gives for leaving out an invalid index tells the
// operator to wait while a build is running, warns that a ready unique index
// still rejects writes that repeat its key, and offers the drop outright only
// when SchemaBot's role can see every index build in the database.
func TestLeftOutIndexReason(t *testing.T) {
	for _, tc := range []struct {
		name string
		ix   schemadiff.InvalidIndex
		want string
	}{
		{
			name: "a build still running is waited for",
			ix:   schemadiff.InvalidIndex{Name: "events_name_key", Unique: true, Ready: true, BuilderPID: 4242, BuilderObservable: true},
			want: "invalid while a concurrent build is still running on it (backend 4242). Wait for the build to finish, then pull again.",
		},
		{
			name: "a ready unique index still rejects repeated keys",
			ix:   schemadiff.InvalidIndex{Name: "events_name_key", Unique: true, Ready: true, BuilderObservable: true},
			want: "invalid, a unique index whose concurrent build did not finish. It still rejects writes that repeat its key." +
				" To keep it, resolve the rows with duplicate keys, then declare it in the table's schema file and the apply builds it again." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY app.events_name_key.",
		},
		{
			name: "a unique index no write maintains says nothing about writes",
			ix:   schemadiff.InvalidIndex{Name: "events_name_key", Unique: true, BuilderObservable: true},
			want: "invalid, a unique index whose concurrent build did not finish." +
				" To keep it, resolve the rows with duplicate keys, then declare it in the table's schema file and the apply builds it again." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY app.events_name_key.",
		},
		{
			name: "a build SchemaBot cannot see is checked for before the drop",
			ix:   schemadiff.InvalidIndex{Name: "events_at_idx"},
			want: "invalid, a concurrent build that did not finish. To keep it, declare it in the table's schema file and the apply builds it again." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY app.events_at_idx once no build is running on it." +
				" SchemaBot's role cannot see every index build here, so check pg_stat_progress_create_index as a role with pg_read_all_stats first.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, leftOutIndexReason("app", tc.ix))
		})
	}
}

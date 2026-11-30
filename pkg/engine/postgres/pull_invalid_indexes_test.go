package postgres

import (
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/stretchr/testify/assert"
)

// The reason a pull gives for leaving out an invalid index tells the
// operator to wait while a build is running, warns that a ready unique index
// still rejects writes that repeat its key, keeps a partition's index by
// rebuilding it since no schema file can declare it, and offers the rebuild
// and the drop outright only when SchemaBot's role can see every index build
// in the database.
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
		{
			name: "a partition's index is rebuilt, not declared",
			ix:   schemadiff.InvalidIndex{Table: "events_2027", Name: "events_2027_at_idx", Partition: true, BuilderObservable: true},
			want: "invalid, a concurrent build that did not finish. To keep it, rebuild it with REINDEX INDEX CONCURRENTLY app.events_2027_at_idx, since a schema file cannot declare an index on a partition." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY app.events_2027_at_idx.",
		},
		{
			name: "a partition's unique index rebuilt once no build SchemaBot cannot see is running",
			ix:   schemadiff.InvalidIndex{Table: "events_2027", Name: "events_2027_name_key", Unique: true, Partition: true},
			want: "invalid, a unique index whose concurrent build did not finish." +
				" To keep it, resolve the rows with duplicate keys, then rebuild it with REINDEX INDEX CONCURRENTLY app.events_2027_name_key once no build is running on it, since a schema file cannot declare an index on a partition." +
				" Otherwise drop it with DROP INDEX CONCURRENTLY app.events_2027_name_key once no build is running on it." +
				" SchemaBot's role cannot see every index build here, so check pg_stat_progress_create_index as a role with pg_read_all_stats first.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, leftOutIndexReason("app", tc.ix))
		})
	}
}

// An index attaches to a partitioned parent's only when the two definitions
// match, and the invalid index list does not say whether they do, so a
// partition's lone invalid index is offered for attachment only on that
// condition, with a matching new index as the alternative.
func TestUnattachedIndexReasonNamesACandidateOnlyIfItMatches(t *testing.T) {
	parent := schemadiff.InvalidIndex{Table: "metrics", Name: "metrics_host_at_idx", Partitioned: true, Unattached: []string{"metrics_2027", "metrics_2028"}}
	invalid := []schemadiff.InvalidIndex{
		parent,
		{Table: "metrics_2027", Name: "metrics_2027_payload_idx", Partition: true},
	}
	assert.Equal(t, "index metrics_host_at_idx is not attached on every partition, so a schema file cannot declare it."+
		" On metrics_2027, if its invalid index app.metrics_2027_payload_idx has the same definition,"+
		" run REINDEX INDEX CONCURRENTLY app.metrics_2027_payload_idx and ALTER INDEX app.metrics_host_at_idx ATTACH PARTITION app.metrics_2027_payload_idx."+
		" Otherwise create a matching index with CREATE INDEX CONCURRENTLY and attach that one."+
		" On metrics_2028, create the index with CREATE INDEX CONCURRENTLY, then run ALTER INDEX app.metrics_host_at_idx ATTACH PARTITION with its name.",
		unattachedIndexReason("app", parent, invalid))
}

package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The reason a pull gives for leaving out an invalid index tells the
// operator to wait while a build is running, warns that a ready unique index
// still rejects writes that repeat its key, keeps a partition's index by
// rebuilding it since no schema file can declare it, and offers the rebuild
// and the drop outright only when SchemaBot's role can see every index build
// in the database.
func TestLeftOutIndexReason(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ix        schemadiff.InvalidIndex
		reindexOf string
		want      string
	}{
		{
			name:      "a cancelled reindex's copy is only dropped",
			ix:        schemadiff.InvalidIndex{Name: "orders_status_idx_ccnew", Ready: true, BuilderObservable: true},
			reindexOf: "orders_status_idx",
			want: "invalid, a copy a cancelled REINDEX CONCURRENTLY of app.orders_status_idx left behind." +
				" It only duplicates that index, so drop it with DROP INDEX CONCURRENTLY app.orders_status_idx_ccnew.",
		},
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
			assert.Equal(t, tc.want, leftOutIndexReason("app", tc.ix, tc.reindexOf))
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

// An invalid index is listed as left out only when its table is one the pull
// delivers a file for. A table the pull skips is reported as not managed
// instead, and so is a table or partition tree the ignore_tables config
// leaves out, whether the config names the partition or its parent. An index
// on a partition of a managed table is listed, as is an index whose partition
// tree sits in another namespace the skip does not reach, and a partitioned
// parent's own index never is.
func TestLeftOutIndexesLeavesOutWhatThePullDoesNotDeliver(t *testing.T) {
	ignored := mustIgnoredTables(t, []string{"audit_log", "/^legacy_.*/"})
	scope := leftOutScope{
		policy:  baselinePolicy{ignoredTables: ignored},
		refused: map[string]bool{"unlogged_events": true, "metrics": true},
		roots: map[string]partitionRoot{
			"metrics_2027":   {namespace: "app", table: "metrics"},
			"audit_log_2027": {namespace: "app", table: "audit_log"},
			"legacy_2027":    {namespace: "app", table: "legacy_series"},
			"orders_2027":    {namespace: "app", table: "orders"},
			"remote_2027":    {namespace: "other", table: "metrics"},
			"deep_2027_01":   {namespace: "app", table: "metrics"},
		},
	}
	invalid := []schemadiff.InvalidIndex{
		{Table: "events", Name: "events_name_idx"},
		{Table: "unlogged_events", Name: "unlogged_events_name_idx"},
		{Table: "audit_log", Name: "audit_log_at_idx"},
		{Table: "legacy_orders", Name: "legacy_orders_at_idx"},
		{Table: "metrics", Name: "metrics_host_idx", Partitioned: true},
		{Table: "metrics_2027", Name: "metrics_2027_host_idx", Partition: true},
		{Table: "deep_2027_01", Name: "deep_2027_01_host_idx", Partition: true},
		{Table: "audit_log_2027", Name: "audit_log_2027_at_idx", Partition: true},
		{Table: "legacy_2027", Name: "legacy_2027_at_idx", Partition: true},
		{Table: "orders_2027", Name: "orders_2027_at_idx", Partition: true},
		{Table: "remote_2027", Name: "remote_2027_at_idx", Partition: true},
		{Table: "legacy_child_of_orders", Name: "legacy_child_of_orders_idx", Partition: true},
	}

	var listed []string
	for _, ix := range leftOutIndexes("app", invalid, nil, scope) {
		listed = append(listed, ix.GetTable()+"."+ix.GetIndex())
	}
	assert.Equal(t, []string{
		"events.events_name_idx",
		"orders_2027.orders_2027_at_idx",
		"remote_2027.remote_2027_at_idx",
	}, listed)
}

// A partition below a table another namespace skipped is not reached by this
// namespace's skip: its parent's refusal belongs to that namespace.
func TestLeftOutScopeMatchesARefusedRootOnlyInItsOwnNamespace(t *testing.T) {
	scope := leftOutScope{
		refused: map[string]bool{"metrics": true},
		roots:   map[string]partitionRoot{"metrics_2027": {namespace: "series", table: "metrics"}},
	}
	assert.False(t, scope.withholds("app", "metrics_2027"))
	assert.True(t, scope.withholds("series", "metrics_2027"))
}

// A skipping pull names the tables the render refused. An error that names no
// table adds none, since the caller reports or returns it itself.
func TestRefusedTablesNamesOnlyTableRefusals(t *testing.T) {
	refused := refusedTables([]error{
		&tableRefusal{namespace: "app", table: "events", detail: "d", reason: "r"},
		fmt.Errorf("wrapped: %w", &tableRefusal{namespace: "app", table: "audit", detail: "d", reason: "r"}),
		errors.New("render failed"),
	})
	require.Len(t, refused, 2)
	assert.True(t, refused["events"])
	assert.True(t, refused["audit"])
}

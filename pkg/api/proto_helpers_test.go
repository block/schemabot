package api

import (
	"encoding/json"
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A change type stored through the API boundary reads back as the same proto
// value, and the one value without an operation is retained as "other" rather
// than dropped.
func TestProtoChangeTypeToOperationRoundTrips(t *testing.T) {
	for value, name := range ternv1.ChangeType_name {
		ct := ternv1.ChangeType(value)
		if ct == ternv1.ChangeType_CHANGE_TYPE_OTHER {
			continue
		}
		op := protoChangeTypeToOperation(ct)
		assert.Equal(t, ct, ternconv.OpToChangeType(op), "round-trip failed for %s (op=%q)", name, op)
	}
	assert.Equal(t, "other", protoChangeTypeToOperation(ternv1.ChangeType_CHANGE_TYPE_OTHER))
}

func TestPlanResponseFromProto_ChangeType(t *testing.T) {
	resp := &ternv1.PlanResponse{
		Changes: []*ternv1.SchemaChange{
			{
				Namespace: "testapp",
				TableChanges: []*ternv1.TableChange{
					{TableName: "users", Ddl: "CREATE TABLE users (id int)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_CREATE},
					{TableName: "orders", Ddl: "ALTER TABLE orders ADD col int", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER},
					{TableName: "old_table", Ddl: "DROP TABLE old_table", ChangeType: ternv1.ChangeType_CHANGE_TYPE_DROP},
				},
			},
		},
	}

	result := planResponseFromProto(resp)
	tables := result.FlatTables()

	assert.Equal(t, "create", tables[0].ChangeType, "CREATE should be lowercase 'create', not proto enum string")
	assert.Equal(t, "alter", tables[1].ChangeType, "ALTER should be lowercase 'alter', not proto enum string")
	assert.Equal(t, "drop", tables[2].ChangeType, "DROP should be lowercase 'drop', not proto enum string")
}

// A shard plan with no changes is a shard already matching the desired schema
// in a partially-applied keyspace. planResponseFromProto must carry it (rather
// than dropping it) so the plan comment can show the divergent state; the
// changing shard is carried with its DDL alongside.
func TestPlanResponseFromProto_CarriesSatisfiedShard(t *testing.T) {
	resp := &ternv1.PlanResponse{
		Shards: []*ternv1.ShardPlan{
			{Namespace: "cdb_resolute_sharded", Shard: "-40"}, // satisfied: no changes
			{Namespace: "cdb_resolute_sharded", Shard: "40-80", Changes: []*ternv1.TableChange{
				{TableName: "mutes", Ddl: "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`)", ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER},
			}},
		},
	}

	result := planResponseFromProto(resp)

	require.Len(t, result.Shards, 2, "the satisfied shard is carried, not dropped")
	assert.Equal(t, "-40", result.Shards[0].Shard)
	assert.Empty(t, result.Shards[0].Changes, "the satisfied shard carries no changes")
	assert.Equal(t, "40-80", result.Shards[1].Shard)
	require.Len(t, result.Shards[1].Changes, 1, "the changing shard keeps its DDL")
}

func TestProtoChangesToNamespacesPreservesUnsafeMetadata(t *testing.T) {
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{{
		Namespace: "testapp",
		TableChanges: []*ternv1.TableChange{{
			TableName:    "users",
			Ddl:          "ALTER TABLE `users` DROP COLUMN `legacy_id`",
			ChangeType:   ternv1.ChangeType_CHANGE_TYPE_ALTER,
			IsUnsafe:     true,
			UnsafeReason: "DROP COLUMN removes data",
		}},
	}}, nil)
	require.NoError(t, err)

	require.Contains(t, namespaces, "testapp")
	require.Len(t, namespaces["testapp"].Tables, 1)
	change := namespaces["testapp"].Tables[0]
	assert.True(t, change.IsUnsafe)
	assert.Equal(t, "DROP COLUMN removes data", change.UnsafeReason)
}

// A plan stored from a remote plan response keeps the engine's blocked verdict
// and its reason, which is what the apply admission gate reads.
func TestProtoChangesToNamespacesPreservesBlockedVerdict(t *testing.T) {
	reason := "requires privileges unavailable to the engine"
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{{
		Namespace: "public",
		TableChanges: []*ternv1.TableChange{{
			TableName:     "users",
			Ddl:           "ALTER TABLE users ADD COLUMN email text",
			ChangeType:    ternv1.ChangeType_CHANGE_TYPE_ALTER,
			ExecutionMode: engine.ExecutionModeBlocked,
			ModeReason:    reason,
		}},
	}}, nil)
	require.NoError(t, err)

	change := namespaces["public"].Tables[0]
	assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	assert.Equal(t, reason, change.ModeReason)
	plan := &storage.Plan{PlanIdentifier: "plan-x", Namespaces: namespaces}
	require.EqualError(t, plan.BlockedApplyError(),
		`stored plan plan-x contains a blocked change for table "users": `+reason)
}

// A remote data plane plans a Strata keyspace, payments, whose only work is a
// finalize its engine asked for, next to commerce, which changes its VSchema.
// The plan stored from that gRPC response records the finalize request on
// payments, so the apply still schedules its group finalizer, and gives
// commerce the VSchema artifact without inventing a finalize for it.
func TestProtoChangesToNamespacesRecordsFinalizeRequest(t *testing.T) {
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{
		{Namespace: "payments", Metadata: map[string]string{engine.MetadataNeedsFinalizer: "true", storage.PlanMetadataVSchemaChanged: "false"}},
		{Namespace: "commerce", Metadata: map[string]string{storage.PlanMetadataVSchemaChanged: "true"}},
	}, map[string]*ternv1.SchemaFiles{
		"commerce": {Files: map[string]string{storage.VSchemaArtifactName: `{"tables":{"orders":{}}}`}},
	})
	require.NoError(t, err)

	payments := namespaces["payments"]
	require.NotNil(t, payments)
	assert.True(t, payments.Finalize)
	assert.False(t, payments.ChangesVSchema())
	assert.True(t, payments.NeedsFinalizer())
	commerce := namespaces["commerce"]
	require.NotNil(t, commerce)
	assert.False(t, commerce.Finalize)
	assert.True(t, commerce.ChangesVSchema())

	plan := &storage.Plan{Namespaces: namespaces}
	assert.Equal(t, []string{"commerce", "payments"}, plan.FinalizerNamespaces())
}

func TestProtoShardPlansToStoragePreservesUnsafeMetadata(t *testing.T) {
	shards, err := protoShardPlansToStorage([]*ternv1.ShardPlan{{
		Namespace: "testapp",
		Shard:     "-80",
		Changes: []*ternv1.TableChange{{
			Namespace:    "testapp",
			TableName:    "users",
			Ddl:          "DROP TABLE `users`",
			ChangeType:   ternv1.ChangeType_CHANGE_TYPE_DROP,
			IsUnsafe:     true,
			UnsafeReason: "DROP TABLE removes all data",
		}},
	}})
	require.NoError(t, err)

	require.Len(t, shards, 1)
	require.Len(t, shards[0].Changes, 1)
	change := shards[0].Changes[0]
	assert.True(t, change.IsUnsafe)
	assert.Equal(t, "DROP TABLE removes all data", change.UnsafeReason)
}

// A null namespace value in the proto map (e.g. JSON `{"default": null}`)
// converts to an empty namespace rather than dereferencing a nil pointer.
func TestProtoToSchemaFiles_NilNamespaceValue(t *testing.T) {
	result := protoToSchemaFiles(map[string]*ternv1.SchemaFiles{
		"default": nil,
		"payments": {Files: map[string]string{
			"users.sql": "CREATE TABLE users (id bigint primary key)",
		}},
	})

	require.Contains(t, result, "default")
	require.NotNil(t, result["default"])
	assert.Empty(t, result["default"].Files)

	require.Contains(t, result, "payments")
	require.NotNil(t, result["payments"])
	assert.Equal(t, map[string]string{
		"users.sql": "CREATE TABLE users (id bigint primary key)",
	}, result["payments"].Files)
}

func TestProtoChangesToNamespacesPreservesVSchemaFiles(t *testing.T) {
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{{
		Namespace: "commerce",
		Metadata:  map[string]string{"vschema_changed": "true"},
		TableChanges: []*ternv1.TableChange{{
			TableName:  "users",
			Ddl:        "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
		}},
		OriginalFiles: map[string]string{
			"users.sql":    "CREATE TABLE `users` (`id` bigint unsigned NOT NULL)",
			"vschema.json": `{"tables":{"users":{"column_vindexes":[{"column":"old_id","name":"hash"}]}}}`,
		},
		OriginalFilesCaptured: true,
	}}, map[string]*ternv1.SchemaFiles{
		"commerce": {Files: map[string]string{
			"users.sql":    "CREATE TABLE `users` (`id` bigint unsigned NOT NULL, `email` varchar(255))",
			"vschema.json": `{"tables":{"users":{"column_vindexes":[{"column":"id","name":"hash"}]}}}`,
		}},
	})

	require.NoError(t, err)
	require.Contains(t, namespaces, "commerce")
	nsData := namespaces["commerce"]
	assert.Equal(t, "CREATE TABLE `users` (`id` bigint unsigned NOT NULL)", nsData.OriginalFiles["users.sql"])
	assert.True(t, nsData.OriginalFilesCaptured)
	assert.JSONEq(t, `{"tables":{"users":{"column_vindexes":[{"column":"old_id","name":"hash"}]}}}`, nsData.OriginalFiles["vschema.json"])
	assert.JSONEq(t, `{"tables":{"users":{"column_vindexes":[{"column":"id","name":"hash"}]}}}`, nsData.Artifacts["vschema.json"])

	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(nsData.OriginalFiles["vschema.json"]), &decoded))
}

func TestProtoChangesToNamespacesPreservesOriginalFiles(t *testing.T) {
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{{
		Namespace: "commerce",
		Metadata:  map[string]string{"vschema_changed": "true"},
		OriginalFiles: map[string]string{
			"schema.sql": "CREATE SCHEMA commerce;",
		},
		OriginalFilesCaptured: true,
	}}, map[string]*ternv1.SchemaFiles{
		"commerce": {Files: map[string]string{"vschema.json": `{"tables":{"users":{}}}`}},
	})

	require.NoError(t, err)
	require.Contains(t, namespaces, "commerce")
	nsData := namespaces["commerce"]
	assert.Equal(t, "CREATE SCHEMA commerce;", nsData.OriginalFiles["schema.sql"])
	assert.True(t, nsData.OriginalFilesCaptured)
}

// TestProtoChangesToNamespacesPersistsVSchemaMetadata verifies the gRPC
// plan-persistence path stores the apply-time VSchema change-metadata — the
// changed flag, the recorded deletions and mutations the unsafe gate reads,
// and the rendered diff apply-time display shows — while dropping other
// engine metadata, matching what the local persistence path stores for the
// same change so apply-time consumers read either identically.
func TestProtoChangesToNamespacesPersistsVSchemaMetadata(t *testing.T) {
	deletions := `[{"kind":"vindex","name":"email_idx","reason":"removing vindex email_idx changes query routing"}]`
	mutations := `[{"kind":"vindex_type","name":"user_idx","reason":"changing vindex user_idx type re-computes keyspace ids"}]`
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{{
		Namespace: "commerce",
		Metadata: map[string]string{
			"vschema_changed":   "true",
			"vschema_deletions": deletions,
			"vschema_mutations": mutations,
			"vschema":           "rendered diff for display",
			"branch":            "engine-internal detail",
		},
	}}, map[string]*ternv1.SchemaFiles{
		"commerce": {Files: map[string]string{"vschema.json": `{"tables":{"users":{}}}`}},
	})

	require.NoError(t, err)
	require.Contains(t, namespaces, "commerce")
	nsData := namespaces["commerce"]
	assert.Equal(t, map[string]string{
		storage.PlanMetadataVSchemaChanged:   "true",
		storage.PlanMetadataVSchemaDeletions: deletions,
		storage.PlanMetadataVSchemaMutations: mutations,
		storage.PlanMetadataVSchemaDiff:      "rendered diff for display",
	}, nsData.Metadata)
	assert.JSONEq(t, `{"tables":{"users":{}}}`, nsData.Artifacts["vschema.json"])
}

// TestProtoChangesToNamespacesNoMetadataWithoutVSchemaWork verifies a DDL-only
// change persists no VSchema change-metadata, so the stored plan's
// unsafe-VSchema gate has nothing to inspect for it.
func TestProtoChangesToNamespacesNoMetadataWithoutVSchemaWork(t *testing.T) {
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{{
		Namespace: "commerce",
		TableChanges: []*ternv1.TableChange{{
			TableName:  "users",
			Ddl:        "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
		}},
	}}, nil)

	require.NoError(t, err)
	require.Contains(t, namespaces, "commerce")
	assert.Nil(t, namespaces["commerce"].Metadata)
}

func TestProtoChangesToNamespacesRejectsDuplicateNamespaces(t *testing.T) {
	_, err := protoChangesToNamespaces([]*ternv1.SchemaChange{
		{Namespace: "commerce"},
		{Namespace: "commerce"},
	}, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), `duplicate schema change namespace "commerce"`)
}

func TestProtoChangesToNamespacesRejectsDuplicateDefaultNamespaces(t *testing.T) {
	_, err := protoChangesToNamespaces([]*ternv1.SchemaChange{
		{},
		{Namespace: "default"},
	}, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), `duplicate schema change namespace "default"`)
}

func TestProtoShardPlansToStorage(t *testing.T) {
	got, err := protoShardPlansToStorage([]*ternv1.ShardPlan{
		{Namespace: "commerce", Shard: "-80"},
		{Shard: "80-"},
	})

	require.NoError(t, err)
	assert.Equal(t, []storage.ShardPlan{
		{Namespace: "commerce", Shard: "-80"},
		{Namespace: "default", Shard: "80-"},
	}, got)
}

func TestProtoShardPlansToStorageRejectsNilShardPlan(t *testing.T) {
	_, err := protoShardPlansToStorage([]*ternv1.ShardPlan{nil})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "shard plan 0 is null")
}

func TestProtoShardPlansToStorageRejectsEmptyShard(t *testing.T) {
	_, err := protoShardPlansToStorage([]*ternv1.ShardPlan{{Namespace: "commerce", Shard: "  "}})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "shard plan 0 has empty shard")
}

// schema_files with a null namespace value is rejected as a hard validation
// error so the request gets a clear 4xx instead of reaching the converter.
func TestValidateSchemaFiles_NullNamespaceRejected(t *testing.T) {
	warning, err := validateSchemaFiles(map[string]*ternv1.SchemaFiles{
		"default": nil,
	})

	require.Error(t, err)
	assert.Empty(t, warning)
	assert.Contains(t, err.Error(), `schema_files["default"] is null`)
}

// An empty (but non-null) files map is valid input and only produces a
// warning, since it legitimately signals "drop all tables" in a namespace.
func TestValidateSchemaFiles_EmptyFilesWarnsButAllows(t *testing.T) {
	warning, err := validateSchemaFiles(map[string]*ternv1.SchemaFiles{
		"default": {Files: map[string]string{}},
	})

	require.NoError(t, err)
	assert.Contains(t, warning, `schema_files["default"] has no files`)
}

// Missing schema_files is rejected with a clear required-field error.
func TestValidateSchemaFiles_MissingRejected(t *testing.T) {
	warning, err := validateSchemaFiles(nil)

	require.Error(t, err)
	assert.Empty(t, warning)
	assert.Contains(t, err.Error(), "schema_files is required")
}

// Every namespace holding an unfinished copy is carried through to the plan
// response. A plan spanning several namespaces reports one entry per
// namespace, and dropping any of them would leave an operator consenting to
// destroy work they were never shown.
func TestPlanResponseFromProto_CarriesEveryExistingCopy(t *testing.T) {
	resp := &ternv1.PlanResponse{
		ExistingCopies: []*ternv1.ExistingCopy{
			{
				Namespace:   "orders_ks",
				Disposition: "discard",
				Reason:      "statement_differs",
				Tables:      []string{"orders"},
				AgeSeconds:  11520,
				Statement:   "ALTER TABLE `orders` ADD INDEX `idx_user_created` (`user_id`)",
			},
			{
				Namespace:   "products_ks",
				Disposition: "adopt",
				Tables:      []string{"products"},
				AgeSeconds:  60,
				Running:     true,
			},
		},
	}

	result := planResponseFromProto(resp)

	require.Len(t, result.ExistingCopies, 2)
	assert.Equal(t, "orders_ks", result.ExistingCopies[0].Namespace)
	assert.Equal(t, "discard", result.ExistingCopies[0].Disposition)
	assert.Equal(t, "statement_differs", result.ExistingCopies[0].Reason)
	assert.Equal(t, []string{"orders"}, result.ExistingCopies[0].Tables)
	assert.Equal(t, int64(11520), result.ExistingCopies[0].AgeSeconds)
	assert.Equal(t, "ALTER TABLE `orders` ADD INDEX `idx_user_created` (`user_id`)", result.ExistingCopies[0].Statement,
		"the statement the copy was started for is what a discard disclosure compares the plan against")
	assert.False(t, result.ExistingCopies[0].Running,
		"a copy the deployment did not mark as running stays unmarked")
	assert.Equal(t, "products_ks", result.ExistingCopies[1].Namespace)
	assert.Equal(t, "adopt", result.ExistingCopies[1].Disposition)
	assert.True(t, result.ExistingCopies[1].Running,
		"whether the copy is still being made survives the wire, or every disclosure reads as left behind")
}

// A plan against a clean target carries no copy disclosure, so the plan
// response is unchanged from what it has always been.
func TestPlanResponseFromProto_NoExistingCopiesOnCleanTarget(t *testing.T) {
	result := planResponseFromProto(&ternv1.PlanResponse{})

	assert.Empty(t, result.ExistingCopies)
}

// Table-size estimates are copied field by field at each proto boundary. Each
// field gets a distinct value, so a dropped or swapped field fails the test.
const (
	sizedRows        int64 = 48_200_000
	sizedShards      int32 = 4
	sizedLargest     int64 = 13_100_000
	sizedBytes       int64 = 23_400_000_000
	sizedTable             = "orders"
	sizedNamespace         = "commerce"
	sizedAlterOrders       = "ALTER TABLE `orders` ADD INDEX `created_at`(`created_at`)"
)

func sizedProtoTableChange() *ternv1.TableChange {
	return &ternv1.TableChange{
		Namespace:        sizedNamespace,
		TableName:        sizedTable,
		Ddl:              sizedAlterOrders,
		ChangeType:       ternv1.ChangeType_CHANGE_TYPE_ALTER,
		EstimatedRows:    new(sizedRows),
		ShardCount:       sizedShards,
		LargestShardRows: new(sizedLargest),
		EstimatedBytes:   new(sizedBytes),
	}
}

func assertSizedStorageChange(t *testing.T, change storage.TableChange) {
	t.Helper()
	require.NotNil(t, change.EstimatedRows)
	assert.Equal(t, sizedRows, *change.EstimatedRows)
	assert.Equal(t, int(sizedShards), change.ShardCount)
	require.NotNil(t, change.LargestShardRows)
	assert.Equal(t, sizedLargest, *change.LargestShardRows)
	require.NotNil(t, change.EstimatedBytes)
	assert.Equal(t, sizedBytes, *change.EstimatedBytes)
}

// The plan response a data plane returns over gRPC reaches the API caller —
// the plan comment among them — with its table-size estimates, on both the
// namespace view and the per-shard view.
func TestPlanResponseFromProtoPreservesSizeEstimates(t *testing.T) {
	result := planResponseFromProto(&ternv1.PlanResponse{
		Changes: []*ternv1.SchemaChange{{Namespace: sizedNamespace, TableChanges: []*ternv1.TableChange{sizedProtoTableChange()}}},
		Shards:  []*ternv1.ShardPlan{{Namespace: sizedNamespace, Shard: "-80", Changes: []*ternv1.TableChange{sizedProtoTableChange()}}},
	})

	require.Len(t, result.Changes, 1)
	require.Len(t, result.Changes[0].TableChanges, 1)
	require.Len(t, result.Shards, 1)
	require.Len(t, result.Shards[0].Changes, 1)
	for view, change := range map[string]*apitypes.TableChangeResponse{
		"namespace": result.Changes[0].TableChanges[0],
		"shard":     result.Shards[0].Changes[0],
	} {
		require.NotNil(t, change.EstimatedRows, view)
		assert.Equal(t, sizedRows, *change.EstimatedRows, view)
		assert.Equal(t, int(sizedShards), change.ShardCount, view)
		require.NotNil(t, change.LargestShardRows, view)
		assert.Equal(t, sizedLargest, *change.LargestShardRows, view)
		require.NotNil(t, change.EstimatedBytes, view)
		assert.Equal(t, sizedBytes, *change.EstimatedBytes, view)
	}
}

// A plan stored from a remote plan response keeps its table-size estimates,
// so reading the stored plan back shows the sizes the plan was made with.
func TestProtoChangesToNamespacesPreservesSizeEstimates(t *testing.T) {
	namespaces, err := protoChangesToNamespaces([]*ternv1.SchemaChange{{
		Namespace:    sizedNamespace,
		TableChanges: []*ternv1.TableChange{sizedProtoTableChange()},
	}}, nil)
	require.NoError(t, err)

	require.Contains(t, namespaces, sizedNamespace)
	require.Len(t, namespaces[sizedNamespace].Tables, 1)
	assertSizedStorageChange(t, namespaces[sizedNamespace].Tables[0])
}

func TestProtoShardPlansToStoragePreservesSizeEstimates(t *testing.T) {
	shards, err := protoShardPlansToStorage([]*ternv1.ShardPlan{{
		Namespace: sizedNamespace,
		Shard:     "-80",
		Changes:   []*ternv1.TableChange{sizedProtoTableChange()},
	}})
	require.NoError(t, err)

	require.Len(t, shards, 1)
	require.Len(t, shards[0].Changes, 1)
	assertSizedStorageChange(t, shards[0].Changes[0])
}

// A plan's collation changes reach the API caller with every field, whether
// the response comes over gRPC or from the stored plan.
func TestTableChangeResponseCarriesCollationChanges(t *testing.T) {
	want := []apitypes.CollationChange{{
		Column:         "sku",
		From:           "utf8mb4_general_ci",
		To:             "utf8mb4_bin",
		Case:           "becomes_sensitive",
		TrailingSpaces: "unknown",
		CanMergeValues: true,
		UniqueIndexes:  []string{"uk_sku"},
	}}
	fromProto := tableChangeResponseFromProto(&ternv1.TableChange{
		TableName: "products",
		CollationChanges: []*ternv1.CollationChange{{
			Column:                  "sku",
			FromCollation:           "utf8mb4_general_ci",
			ToCollation:             "utf8mb4_bin",
			CaseComparison:          "becomes_sensitive",
			TrailingSpaceComparison: "unknown",
			CanMergeValues:          true,
			UniqueIndexes:           []string{"uk_sku"},
		}},
	})
	fromStorage := tableChangeResponseFromStorage(storage.TableChange{
		Table: "products",
		CollationChanges: []storage.CollationChange{{
			Column:         "sku",
			From:           "utf8mb4_general_ci",
			To:             "utf8mb4_bin",
			Case:           "becomes_sensitive",
			TrailingSpaces: "unknown",
			CanMergeValues: true,
			UniqueIndexes:  []string{"uk_sku"},
		}},
	})
	assert.Equal(t, want, fromProto.CollationChanges, "from proto")
	assert.Equal(t, want, fromStorage.CollationChanges, "from storage")
}

// A plan response labels a catalog-only change whether it was planned just
// now or read back from storage.
func TestTableChangeResponseCarriesCatalogOnly(t *testing.T) {
	fromProto := tableChangeResponseFromProto(&ternv1.TableChange{TableName: "orders", CatalogOnly: true})
	fromStorage := tableChangeResponseFromStorage(storage.TableChange{Table: "orders", CatalogOnly: true})
	assert.True(t, fromProto.CatalogOnly, "from proto")
	assert.True(t, fromStorage.CatalogOnly, "from storage")
}

// A plan response carries the engine's notes whether it was planned just now
// or read back from storage.
func TestTableChangeResponseCarriesNotes(t *testing.T) {
	notes := []string{"rebuilds invalid index"}
	assert.Equal(t, notes, tableChangeResponseFromProto(&ternv1.TableChange{TableName: "events", Notes: notes}).Notes, "from proto")
	assert.Equal(t, notes, tableChangeResponseFromStorage(storage.TableChange{Table: "events", Notes: notes}).Notes, "from storage")
}

// Every lint finding field reaches the HTTP form, from one plan and from a
// rollout's merged findings, and a merged finding names the schema of the
// target that raised it rather than the schema on the grouped copy.
func TestLintViolationResponseFromProtoCarriesEveryField(t *testing.T) {
	lint := func(namespace string) *ternv1.LintViolation {
		return &ternv1.LintViolation{Message: "Column `note` has no default", Table: "users", Column: "note", Linter: "missing_default",
			Severity: "warning", FixType: "add_default", Suggestion: "Add DEFAULT ''", Context: map[string]string{"column_type": "text"}, Namespace: namespace}
	}
	want := &apitypes.LintViolationResponse{Message: "Column `note` has no default", Table: "users", Column: "note", Linter: "missing_default",
		Severity: "warning", FixType: "add_default", Suggestion: "Add DEFAULT ''", Context: map[string]string{"column_type": "text"}, Namespace: "grouped"}
	plan := planResponseFromProto(&ternv1.PlanResponse{LintViolations: []*ternv1.LintViolation{lint("grouped")}})
	assert.Equal(t, []*apitypes.LintViolationResponse{want}, plan.LintResults)

	var merge rolloutLintMerge
	merge.add("eu/app-001", DeploymentRollupEntry{LintViolations: []*ternv1.LintViolation{lint("grouped")}},
		DeploymentRollupEntry{LintViolations: []*ternv1.LintViolation{lint("ledger_a")}})
	want.Namespace, want.Namespaces = "ledger_a", []string{"ledger_a"}
	assert.Equal(t, []*apitypes.LintViolationResponse{want}, merge.results())
}

package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
)

func fingerprint(t *testing.T, cs ChangeSet) string {
	t.Helper()
	fp, err := ChangeSetFingerprint(schema.DialectMySQL, cs)
	require.NoError(t, err)
	require.NotEmpty(t, fp)
	return fp
}

// Two members whose plans differ only in how the DDL is written run the same
// work, so they group together. This is the property that makes grouping by
// fingerprint sound: it keys on the canonicalized change, not on the text.
func TestChangeSetFingerprint_CanonicallyIdenticalSetsShareAKey(t *testing.T) {
	backticked := protoNonShardedSet(protoAlterUsersEmail())
	bare := protoNonShardedSet(&ternv1.TableChange{
		TableName:  "users",
		Ddl:        "ALTER TABLE users ADD COLUMN email varchar(255)",
		ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
		Namespace:  "testapp",
	})

	assert.Equal(t, fingerprint(t, backticked), fingerprint(t, bare))
}

// Members that would run different DDL must not be grouped together, however
// similar the change looks.
func TestChangeSetFingerprint_DifferentWorkGetsDifferentKeys(t *testing.T) {
	email := protoNonShardedSet(protoAlterUsersEmail())
	phone := protoNonShardedSet(protoAlterUsersPhone())

	assert.NotEqual(t, fingerprint(t, email), fingerprint(t, phone))
}

// The engine may return one member's changes in a different order than
// another's. Order is not work, so it must not split a group.
func TestChangeSetFingerprint_IgnoresChangeOrder(t *testing.T) {
	forward := protoNonShardedSet(protoAlterUsersEmail(), protoAlterUsersPhone())
	reversed := protoNonShardedSet(protoAlterUsersPhone(), protoAlterUsersEmail())

	assert.Equal(t, fingerprint(t, forward), fingerprint(t, reversed))
}

// Running a change once and running it twice are different amounts of work, so
// the key counts changes rather than collecting them into a set.
func TestChangeSetFingerprint_CountsDuplicateChanges(t *testing.T) {
	once := protoNonShardedSet(protoAlterUsersEmail())
	twice := protoNonShardedSet(protoAlterUsersEmail(), protoAlterUsersEmail())

	assert.NotEqual(t, fingerprint(t, once), fingerprint(t, twice))
}

// A member already at the desired schema plans nothing. That is a group of its
// own — "nothing to apply here" — not a member that failed to produce a key.
func TestChangeSetFingerprint_EmptySetIsItsOwnGroup(t *testing.T) {
	empty := fingerprint(t, ChangeSet{})
	noChanges := fingerprint(t, protoNonShardedSet())
	withWork := fingerprint(t, protoNonShardedSet(protoAlterUsersEmail()))

	assert.Equal(t, empty, noChanges, "a namespace planning nothing is the same work as no namespace at all")
	assert.NotEqual(t, empty, withWork)
}

// A vschema change carries no table DDL, so it would be invisible to a key built
// from table changes alone: two members would group together while only one of
// them rewrites the vschema.
func TestChangeSetFingerprint_VSchemaChangeSplitsAGroup(t *testing.T) {
	plain := ChangeSet{Changes: []*ternv1.SchemaChange{{
		Namespace:    "testapp",
		TableChanges: []*ternv1.TableChange{protoAlterUsersEmail()},
	}}}
	withVSchema := ChangeSet{Changes: []*ternv1.SchemaChange{{
		Namespace:    "testapp",
		TableChanges: []*ternv1.TableChange{protoAlterUsersEmail()},
		Metadata:     map[string]string{"vschema_changed": "true"},
	}}}

	assert.NotEqual(t, fingerprint(t, plain), fingerprint(t, withVSchema))
}

// A requested finalize carries no table DDL, and the comparison reports one
// member finalizing a namespace the other does not as drift. The key has to
// split them too, and keep a finalize apart from a vschema change on the same
// namespace, so grouping never merges members the comparison would not.
func TestChangeSetFingerprint_FinalizeRequestSplitsAGroup(t *testing.T) {
	change := func(metadata map[string]string) ChangeSet {
		return ChangeSet{Changes: []*ternv1.SchemaChange{{
			Namespace:    "testapp",
			TableChanges: []*ternv1.TableChange{protoAlterUsersEmail()},
			Metadata:     metadata,
		}}}
	}
	plain := change(nil)
	finalize := change(map[string]string{apitypes.NeedsFinalizerMetadataKey: "true"})
	vschema := change(map[string]string{"vschema_changed": "true"})

	assert.NotEqual(t, fingerprint(t, plain), fingerprint(t, finalize))
	assert.NotEqual(t, fingerprint(t, vschema), fingerprint(t, finalize))
	diff, err := CompareChangeSets(schema.DialectMySQL, plain, finalize)
	require.NoError(t, err)
	assert.False(t, diff.Empty(), "the comparison and the key agree that these differ")
}

// The key joins fields that can each hold anything a schema author wrote, so it
// has to separate them. These two change sets run against different shards of
// different namespaces and share every other field, including the DDL — so the
// boundary between namespace and shard is the only thing telling them apart, and
// a key that concatenated its fields would group them as identical work.
func TestChangeSetFingerprint_SeparatesItsFields(t *testing.T) {
	sharded := func(namespace, shard string) ChangeSet {
		return ChangeSet{Shards: []*ternv1.ShardPlan{{
			Namespace: namespace,
			Shard:     shard,
			Changes:   []*ternv1.TableChange{protoAlterUsersEmail()},
		}}}
	}

	assert.NotEqual(t, fingerprint(t, sharded("app", "a1")), fingerprint(t, sharded("appa", "1")))
}

// Separating fields within a record is not enough on its own: a vschema record
// is a prefix and a namespace with no internal structure, so two of them run
// together into something a single longer namespace also renders. One member
// changing the vschema of `a` and of `pp` does different work from one changing
// the vschema of `avpp`, and a key that ran its records together would group
// them as the same plan.
func TestChangeSetFingerprint_SeparatesItsRecords(t *testing.T) {
	vschemaOf := func(namespaces ...string) ChangeSet {
		changes := make([]*ternv1.SchemaChange, 0, len(namespaces))
		for _, ns := range namespaces {
			changes = append(changes, &ternv1.SchemaChange{
				Namespace: ns,
				Metadata:  map[string]string{"vschema_changed": "true"},
			})
		}
		return ChangeSet{Changes: changes}
	}

	assert.NotEqual(t, fingerprint(t, vschemaOf("a", "pp")), fingerprint(t, vschemaOf("avpp")))
}

// Separating fields is not enough either, because a field can hold the
// separator. A namespace and a shard both come through as free-form strings, so
// one carrying the separator moves the boundary between them and a different
// pair renders the same way. The key length-prefixes each field, which fixes
// every boundary before any content is read.
func TestChangeSetFingerprint_AFieldCannotShiftItsOwnBoundary(t *testing.T) {
	sharded := func(namespace, shard string) ChangeSet {
		return ChangeSet{Shards: []*ternv1.ShardPlan{{
			Namespace: namespace,
			Shard:     shard,
			Changes:   []*ternv1.TableChange{protoAlterUsersEmail()},
		}}}
	}

	assert.NotEqual(t,
		fingerprint(t, sharded("app\x1fa", "1")),
		fingerprint(t, sharded("app", "a\x1f1")))
}

// A change set the comparison cannot canonicalize has no key. A caller must be
// able to tell that apart from a key, so it can refuse to group the member
// rather than group it with members it was never compared against.
func TestChangeSetFingerprint_MalformedSetHasNoKey(t *testing.T) {
	_, err := ChangeSetFingerprint(schema.DialectMySQL, ChangeSet{
		Changes: []*ternv1.SchemaChange{{Namespace: "testapp", TableChanges: []*ternv1.TableChange{nil}}},
	})
	require.Error(t, err)
}

// The contract the grouping rests on: two members share a key exactly when the
// comparison reports no difference between them. If these two ever disagree, a
// comment would either split one plan across several blocks or render two
// different plans as one.
func TestChangeSetFingerprint_AgreesWithCompareChangeSets(t *testing.T) {
	restyled := protoNonShardedSet(&ternv1.TableChange{
		TableName:  "users",
		Ddl:        "ALTER TABLE users ADD COLUMN email varchar(255)",
		ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
		Namespace:  "testapp",
	})

	cases := []struct {
		name                string
		baseline, candidate ChangeSet
	}{
		{"identical", protoNonShardedSet(protoAlterUsersEmail()), protoNonShardedSet(protoAlterUsersEmail())},
		{"restyled DDL", protoNonShardedSet(protoAlterUsersEmail()), restyled},
		{"reordered", protoNonShardedSet(protoAlterUsersEmail(), protoAlterUsersPhone()), protoNonShardedSet(protoAlterUsersPhone(), protoAlterUsersEmail())},
		{"both empty", protoNonShardedSet(), ChangeSet{}},
		{"missing change", protoNonShardedSet(protoAlterUsersEmail()), protoNonShardedSet()},
		{"extra change", protoNonShardedSet(protoAlterUsersEmail()), protoNonShardedSet(protoAlterUsersEmail(), protoAlterUsersPhone())},
		{"different DDL", protoNonShardedSet(protoAlterUsersEmail()), protoNonShardedSet(protoAlterUsersPhone())},
		{"duplicated change", protoNonShardedSet(protoAlterUsersEmail()), protoNonShardedSet(protoAlterUsersEmail(), protoAlterUsersEmail())},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			diff, err := CompareChangeSets(schema.DialectMySQL, tc.baseline, tc.candidate)
			require.NoError(t, err)
			assert.Equal(t, diff.Empty(), fingerprint(t, tc.baseline) == fingerprint(t, tc.candidate),
				"fingerprint equality must agree with the comparison; diff: %+v", diff)
		})
	}
}

// Targets that each hold the database under a schema name of their own run the
// same work when their DDL matches, the way every shard of one keyspace does.
// The work key leaves the sole namespace out so they group, while the plan key
// keeps it, since drift and dedupe compare which namespace runs the change.
func TestChangeSetWorkFingerprint_GroupsTheSameDDLUnderDifferentSchemaNames(t *testing.T) {
	under := func(namespace string) ChangeSet {
		change := protoAlterUsersEmail()
		change.Namespace = namespace
		return ChangeSet{Changes: []*ternv1.SchemaChange{{Namespace: namespace, TableChanges: []*ternv1.TableChange{change}}}}
	}
	first, second := under("shop_1_production"), under("shop_2_production")

	firstWork, firstNamespace, err := ChangeSetWorkFingerprint(schema.DialectMySQL, first)
	require.NoError(t, err)
	secondWork, secondNamespace, err := ChangeSetWorkFingerprint(schema.DialectMySQL, second)
	require.NoError(t, err)

	assert.Equal(t, firstWork, secondWork)
	assert.Equal(t, "shop_1_production", firstNamespace)
	assert.Equal(t, "shop_2_production", secondNamespace)
	assert.NotEqual(t, fingerprint(t, first), fingerprint(t, second), "the plan key still names the namespace")

	phone := protoAlterUsersPhone()
	phone.Namespace = "shop_2_production"
	different := ChangeSet{Changes: []*ternv1.SchemaChange{{Namespace: "shop_2_production", TableChanges: []*ternv1.TableChange{phone}}}}
	differentWork, _, err := ChangeSetWorkFingerprint(schema.DialectMySQL, different)
	require.NoError(t, err)
	assert.NotEqual(t, firstWork, differentWork, "different DDL never groups")
}

// A change set that spans several namespaces keeps every name in its work key:
// which namespace runs which change is part of the work.
func TestChangeSetWorkFingerprint_KeepsNamesAcrossSeveralNamespaces(t *testing.T) {
	spanning := func(emailOn, phoneOn string) ChangeSet {
		email, phone := protoAlterUsersEmail(), protoAlterUsersPhone()
		email.Namespace, phone.Namespace = emailOn, phoneOn
		return ChangeSet{Changes: []*ternv1.SchemaChange{
			{Namespace: emailOn, TableChanges: []*ternv1.TableChange{email}},
			{Namespace: phoneOn, TableChanges: []*ternv1.TableChange{phone}},
		}}
	}

	forward, namespace, err := ChangeSetWorkFingerprint(schema.DialectMySQL, spanning("orders", "billing"))
	require.NoError(t, err)
	assert.Empty(t, namespace)
	swapped, _, err := ChangeSetWorkFingerprint(schema.DialectMySQL, spanning("billing", "orders"))
	require.NoError(t, err)
	assert.NotEqual(t, forward, swapped)
}

// A change set whose sole namespace is left out does not key the same as one
// that names no namespace at all: only change sets that each had their own
// namespace left out share a work key.
func TestChangeSetWorkFingerprint_LeftOutNamespaceDiffersFromNone(t *testing.T) {
	under := func(namespace string) ChangeSet {
		change := protoAlterUsersEmail()
		change.Namespace = namespace
		return ChangeSet{Changes: []*ternv1.SchemaChange{{Namespace: namespace, TableChanges: []*ternv1.TableChange{change}}}}
	}
	named, namespace, err := ChangeSetWorkFingerprint(schema.DialectMySQL, under("shop_1_production"))
	require.NoError(t, err)
	require.Equal(t, "shop_1_production", namespace)
	unnamed, namespace, err := ChangeSetWorkFingerprint(schema.DialectMySQL, under(""))
	require.NoError(t, err)
	require.Empty(t, namespace)
	assert.NotEqual(t, named, unnamed)
}

package postgres

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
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

func typeCreate(name string) engine.TableChange {
	return engine.TableChange{
		Table:     name,
		Operation: ddl.StatementCreateType,
		DDL:       "CREATE TYPE public." + name + " AS ENUM ('x', 'y')",
	}
}

func setMember(t *testing.T, table string, types ...string) newObjectSetMember {
	t.Helper()
	columns := []string{"id bigint PRIMARY KEY"}
	for _, name := range types {
		columns = append(columns, name+"_col public."+name+" NOT NULL")
	}
	member, err := newObjectSetMemberFor(table, []engine.TableChange{{
		Table:     table,
		Operation: ddl.StatementCreateTable,
		DDL:       "CREATE TABLE public." + table + " (" + strings.Join(columns, ", ") + ")",
	}}, types)
	require.NoError(t, err)
	return member
}

func postgresParser(t *testing.T) ddl.StatementParser {
	t.Helper()
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	return parser
}

// Tables that share a type are one set, and so are tables connected only
// through a table that uses both of their types. A table whose types no
// other table uses is a set of its own, and a type no table uses stays its
// own change.
func TestNewObjectSetsGroupsTablesThroughTheTypesTheyShare(t *testing.T) {
	parser := postgresParser(t)
	enums := []engine.TableChange{typeCreate("a"), typeCreate("b"), typeCreate("c"), typeCreate("d")}
	members := []newObjectSetMember{
		setMember(t, "t1", "a"),
		setMember(t, "t2", "b"),
		setMember(t, "t3", "a", "b"),
		setMember(t, "t4", "c"),
	}

	remaining, sets, refusals, err := newObjectSets("public", parser, enums, members)
	require.NoError(t, err)
	assert.Empty(t, refusals)
	require.Len(t, remaining, 1)
	assert.Equal(t, "d", remaining[0].Table)
	require.Len(t, sets, 2)

	assert.Equal(t, "t1", sets[0].Table)
	first, err := ddl.ParseNewObjectSet(parser, sets[0].DDL)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, first.Types)
	assert.Equal(t, []string{"t1", "t2", "t3"}, first.Tables)

	assert.Equal(t, "t4", sets[1].Table)
	second, err := ddl.ParseNewObjectSet(parser, sets[1].DDL)
	require.NoError(t, err)
	assert.Equal(t, []string{"c"}, second.Types)
	assert.Equal(t, []string{"t4"}, second.Tables)
}

// A table that uses a type whose create the plan blocks, or a type the plan
// does not create at all, is refused naming that type. The blocked type
// keeps its own change, and the other tables still form their set.
func TestNewObjectSetsRefusesEveryTableWhoseTypeCreateIsBlocked(t *testing.T) {
	parser := postgresParser(t)
	blocked := typeCreate("a")
	blocked.ExecutionMode = engine.ExecutionModeBlocked
	enums := []engine.TableChange{blocked, typeCreate("b")}
	members := []newObjectSetMember{
		setMember(t, "t1", "a"),
		setMember(t, "t2", "a", "b"),
		setMember(t, "t3", "b"),
		setMember(t, "t4", "z"),
	}

	remaining, sets, refusals, err := newObjectSets("public", parser, enums, members)
	require.NoError(t, err)
	require.Len(t, refusals, 3)
	assert.Equal(t, &newEnumTypeUseError{table: "t1", types: []string{"a"}}, refusals[0])
	assert.Equal(t, &newEnumTypeUseError{table: "t2", types: []string{"a"}}, refusals[1])
	assert.Equal(t, &newEnumTypeUseError{table: "t4", types: []string{"z"}}, refusals[2])
	require.Len(t, remaining, 1)
	assert.Equal(t, blocked, remaining[0])
	require.Len(t, sets, 1)
	parsed, err := ddl.ParseNewObjectSet(parser, sets[0].DDL)
	require.NoError(t, err)
	assert.Equal(t, []string{"b"}, parsed.Types)
	assert.Equal(t, []string{"t3"}, parsed.Tables)
}

// A table joins a set only when it plans as one create the engine runs as
// is. Any other plan keeps its own rendering and the table is refused.
func TestNewObjectSetMemberForAdmitsOnlyAPlainCreate(t *testing.T) {
	create := engine.TableChange{Table: "orders", Operation: ddl.StatementCreateTable, DDL: "CREATE TABLE public.orders (id bigint PRIMARY KEY)"}
	blocked := create
	blocked.ExecutionMode = engine.ExecutionModeBlocked
	unsafe := create
	unsafe.IsUnsafe = true
	alter := create
	alter.Operation = ddl.StatementAlterTable
	for name, tc := range map[string]struct {
		changes []engine.TableChange
		refusal string
	}{
		"blocked create":  {[]engine.TableChange{blocked}, `plans a create with execution mode "blocked"`},
		"unsafe create":   {[]engine.TableChange{unsafe}, "plans an unsafe create"},
		"not a create":    {[]engine.TableChange{alter}, "not a create"},
		"several changes": {[]engine.TableChange{create, create}, "plans 2 changes"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := newObjectSetMemberFor("orders", tc.changes, []string{"order_status"})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.refusal)
		})
	}

	member, err := newObjectSetMemberFor("orders", []engine.TableChange{create}, []string{"order_status"})
	require.NoError(t, err)
	assert.Equal(t, "orders", member.table)
	assert.Equal(t, []string{"order_status"}, member.types)
}

// A stored change that starts with CREATE TYPE is read only as a set of new
// objects, so one that is not an admitted set fails with the reason, not a
// generic shape error. A single create keeps its other admission paths.
func TestNewObjectSetForApplyNamesWhyASetIsNotAdmitted(t *testing.T) {
	req := &engine.ApplyRequest{Database: "app", Changes: []engine.SchemaChange{{Namespace: "public"}}}
	malformed := engine.TableChange{Table: "orders", DDL: "CREATE TYPE public.order_status AS ENUM ('new');\nDROP TABLE public.orders"}
	_, ok, err := newObjectSetForApply(req, malformed)
	require.Error(t, err)
	assert.False(t, ok)
	assert.Contains(t, err.Error(), `apply PostgreSQL table "orders": read the planned set of new objects`)
	assert.NotContains(t, err.Error(), "greenfield")

	single := engine.TableChange{Table: "orders", DDL: "CREATE TABLE public.orders (id bigint PRIMARY KEY)"}
	_, ok, err = newObjectSetForApply(req, single)
	require.NoError(t, err)
	assert.False(t, ok)
}

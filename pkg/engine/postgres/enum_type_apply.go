package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/preflight"
	pgstatement "github.com/block/pg-sprite/pkg/statement"

	"github.com/block/schemabot/pkg/engine"
)

// enumTypeStep reports whether a planned step's statements are a single
// enum type statement, the one statement each step an enum types file plans
// holds: an ALTER TYPE ... ADD VALUE, or the CREATE TYPE ... AS ENUM that
// creates a type the schema lacks.
func enumTypeStep(statements []string) (pgstatement.Statement, bool, error) {
	if len(statements) != 1 {
		return pgstatement.Statement{}, false, nil
	}
	st, err := pgstatement.ParseOne(statements[0])
	if err != nil {
		return pgstatement.Statement{}, false, fmt.Errorf("parse planned statement: %w", err)
	}
	switch st.Kind() {
	case pgstatement.KindAddEnumValue, pgstatement.KindCreateEnumType:
		return st, true, nil
	default:
		return st, false, nil
	}
}

// validateEnumTypeStep admits one step planned from an enum types file. The
// plan qualified the statement with the schema it was made against and
// named the step by the type, so a statement that names another schema or
// another type is not the step that was reviewed and is refused before any
// work is queued.
func validateEnumTypeStep(req *engine.ApplyRequest, tc engine.TableChange, st pgstatement.Statement) (nativeApply, error) {
	namespace := req.Changes[0].Namespace
	ref := st.EnumType()
	if ref.Schema == "" {
		return nativeApply{}, fmt.Errorf("apply PostgreSQL enum type %q: the planned statement does not name the type's schema, so plan again", tc.Table)
	}
	if ref.Schema != namespace {
		return nativeApply{}, fmt.Errorf("apply PostgreSQL enum type %q: the planned statement names schema %q but the apply targets schema %q; the target's schema route changed after planning, so plan again", tc.Table, ref.Schema, namespace)
	}
	create := st.Kind() == pgstatement.KindCreateEnumType
	if ref.Name != tc.Table {
		if create {
			return nativeApply{}, fmt.Errorf("apply PostgreSQL enum type %q: the planned statement creates type %q", tc.Table, ref.Name)
		}
		return nativeApply{}, fmt.Errorf("apply PostgreSQL enum type %q: the planned statement adds a label to type %q", tc.Table, ref.Name)
	}
	return nativeApply{namespace: namespace, table: tc.Table, sql: tc.DDL, steps: 1, enumValueAdd: !create, enumTypeCreate: create}, nil
}

// executeEnumValueAdd adds one enum label. The type is resolved and the
// role's right to alter it is proven in the session that executes, because
// what held at plan time proves nothing now. pg-sprite then runs the
// statement under the apply's lock and statement budgets, in a transaction
// of its own that commits before the step ends, so the next step of the
// apply can use the label. Several labels for one type are separate steps,
// run in planned order, and each placement names a label the type already
// carried when the plan was made.
//
// The label is added only to the type the check resolved: pg-sprite's
// executor confirms the type by OID before its commit and rolls back
// otherwise (pg-sprite's ST-7, not an entry in SchemaBot's registry).
func executeEnumValueAdd(ctx context.Context, pool *pgxpool.Pool, change nativeApply) error {
	st, err := pgstatement.ParseOne(change.sql)
	if err != nil {
		return fmt.Errorf("parse planned label addition for enum type %q: %w", change.table, err)
	}
	target, err := preflight.CheckEnumTarget(ctx, pool, st.EnumType())
	if err != nil {
		return &enumTypeError{err: fmt.Errorf("check enum type %q.%q: %w", change.namespace, change.table, err)}
	}
	err = executor.ExecuteEnumValueAdd(ctx, pool, target, st, executor.Budget{
		LockTimeout: optimisticLockTimeout, StatementTimeout: optimisticStatementLimit,
	}, executor.DefaultRetryPolicy())
	if err != nil {
		return &enumTypeError{
			label:    st.AddedEnumValue(),
			neighbor: st.EnumValueNeighbor(),
			err:      fmt.Errorf("add label %q to enum type %q.%q: %w", st.AddedEnumValue(), change.namespace, change.table, err),
		}
	}
	return nil
}

// executeEnumTypeCreate creates an enum type the schema lacked when the plan
// was made. The role's right to create in the schema, as the configured
// table owner when there is one, and the name's absence are proven in the
// session that executes, because what held at plan time proves nothing now.
// pg-sprite then runs the statement under the apply's lock and statement
// budgets, in a transaction of its own that confirms, before it commits,
// that it created exactly the planned type with the planned labels, owned by
// the expected role, and rolls back otherwise. A new type is used by no table
// yet, so the create waits on no session that reads or writes data.
func executeEnumTypeCreate(ctx context.Context, pool *pgxpool.Pool, change nativeApply, tableOwner string) error {
	st, err := pgstatement.ParseOne(change.sql)
	if err != nil {
		return fmt.Errorf("parse planned create of enum type %q: %w", change.table, err)
	}
	role, err := preflight.CheckCreatePrivilegesAs(ctx, pool, change.namespace, tableOwner)
	if err != nil {
		return &enumTypeError{create: true, err: fmt.Errorf("check creation access for enum type %q.%q: %w", change.namespace, change.table, err)}
	}
	absent, err := preflight.CheckTypeAbsent(ctx, pool, role.Schema(), st.EnumType().Name)
	if err != nil {
		return &enumTypeError{create: true, err: fmt.Errorf("verify enum type %q.%q is absent: %w", change.namespace, change.table, err)}
	}
	err = executor.ExecuteEnumTypeCreate(ctx, pool, absent, role, st, executor.Budget{
		LockTimeout: optimisticLockTimeout, StatementTimeout: optimisticStatementLimit,
	}, executor.DefaultRetryPolicy())
	if err != nil {
		return &enumTypeError{create: true, err: fmt.Errorf("create enum type %q.%q: %w", change.namespace, change.table, err)}
	}
	return nil
}

// enumTypeError marks a failure of an enum type step, so the refusal names
// the type instead of a table and the labels the step names. create is set
// for the step that creates the type. label is the label a label addition
// adds and neighbor the label it is placed BEFORE or AFTER; both are empty
// for a create and for a failure of the check that runs before the
// statement, and neighbor is empty when the step names no position.
type enumTypeError struct {
	create   bool
	label    string
	neighbor string
	// typeName names the type when the change is named after something
	// else, such as a set of new objects named after its first table.
	typeName string
	err      error
}

func (e *enumTypeError) Error() string { return e.err.Error() }

func (e *enumTypeError) Unwrap() error { return e.err }

// enumTypeRefusal maps the outcomes only an enum step produces to permanent
// refusals that name the labels the step carries. A nil result leaves the
// failure to the shared mapping, which covers the budgets, the type drift
// pg-sprite reports, and the rest of the executor's vocabulary.
func enumTypeRefusal(err error, typeName string) *refusal {
	var enumErr *enumTypeError
	if !errors.As(err, &enumErr) {
		return nil
	}
	if enumErr.typeName != "" {
		typeName = enumErr.typeName
	}
	var privilegeErr *preflight.PrivilegeError
	if errors.As(err, &privilegeErr) {
		verb := "alter"
		if enumErr.create {
			verb = "create"
		}
		return &refusal{reason: "insufficient-privileges",
			cause:         fmt.Sprintf("the engine role lacks access to %s enum type %s", verb, quotedTable(typeName)),
			remedy:        privilegeRemedy(privilegeErr),
			provisionable: true}
	}
	if enumErr.create {
		if r := enumTypeCreateRefusal(err, typeName); r != nil {
			return r
		}
	}
	if errors.Is(err, preflight.ErrEnumTypeNotFound) {
		return &refusal{reason: "planned-object-drift",
			cause:  fmt.Sprintf("%s is no longer an enum type on the target", quotedTable(typeName)),
			remedy: replanRemedy}
	}
	if errors.Is(err, executor.ErrEnumLabelExists) {
		return &refusal{reason: "planned-object-drift",
			cause:  fmt.Sprintf("enum type %s already has label %s, which another change added after planning", quotedTable(typeName), quotedLabel(enumErr.label)),
			remedy: replanRemedy}
	}
	if errors.Is(err, executor.ErrEnumNeighborMissing) {
		return &refusal{reason: "planned-object-drift",
			cause:  fmt.Sprintf("%s is placed next to label %s, which another change renamed or removed from enum type %s after planning", quotedLabel(enumErr.label), quotedLabel(enumErr.neighbor), quotedTable(typeName)),
			remedy: replanRemedy}
	}
	if executor.OutcomeCode(err) == executor.CodeInvariantViolation {
		// The shared arm words this for a table; an enum step names its type.
		verb := "changing"
		if enumErr.create {
			verb = "creating"
		}
		return &refusal{reason: "engine-invariant-violation",
			cause:  fmt.Sprintf("the engine's safety invariants did not hold while %s enum type %s", verb, quotedTable(typeName)),
			remedy: invariantViolationRemedy}
	}
	return nil
}

// enumTypeCreateRefusal maps the outcomes only the create of an enum type
// produces. Nothing was created in any of them. A nil result leaves the
// failure to the shared mapping.
func enumTypeCreateRefusal(err error, typeName string) *refusal {
	if errors.Is(err, preflight.ErrCreateOwnerNotFound) {
		return &refusal{reason: "insufficient-privileges",
			cause:         fmt.Sprintf("the configured table owner, which would own enum type %s, is not a role on the target", quotedTable(typeName)),
			remedy:        "create the role or correct the target's table_owner, then re-plan",
			provisionable: true}
	}
	if errors.Is(err, preflight.ErrSchemaNotFound) {
		return &refusal{reason: "schema-not-found",
			cause:         fmt.Sprintf("the schema that would hold enum type %s does not exist on the target", quotedTable(typeName)),
			remedy:        "create the schema first",
			provisionable: true}
	}
	if preflight.IsNameOccupied(err) || errors.Is(err, executor.ErrCreateCollision) {
		return &refusal{reason: "create-collision",
			cause:  fmt.Sprintf("another type or a table took the name of enum type %s after planning", quotedTable(typeName)),
			remedy: enumTypeCollisionRemedy}
	}
	if errors.Is(err, executor.ErrEnumTypeCreateMismatch) {
		return enumTypeCreateMismatchRefusal(typeName)
	}
	return nil
}

// enumTypeCollisionRemedy leads with a re-plan, which alone resolves a type
// another change created with the same labels: the next plan sees it and
// plans nothing, or the labels it lacks.
const enumTypeCollisionRemedy = "re-plan, and if it recurs drop or rename the type or table that holds the name"

// enumTypeCreateMismatchRefusal is the refusal for a create that did not
// produce the type, labels or owner the engine checked, which rolled back
// with nothing created. Something on the target changed the statement's
// effect, such as an event trigger, so a retry of the same statement meets
// it again.
func enumTypeCreateMismatchRefusal(typeName string) *refusal {
	return &refusal{reason: "engine-invariant-violation",
		cause:  fmt.Sprintf("creating enum type %s did not produce the type, labels and owner the engine checked, so nothing was created", quotedTable(typeName)),
		remedy: invariantViolationRemedy}
}

package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/block/schemabot/pkg/schema"
)

// foreignKeyReach says which schemas, other than its own, a table's foreign
// key may reference. A key may reach a schema no schema file manages, such
// as one a hosting platform or an extension owns: the planner binds it to a
// stand-in copy of the referenced table, and the live table is only read.
// A key into a schema the plan manages is refused, because that table's
// file belongs to the same plan and can change under the key.
type foreignKeyReach struct {
	// managed are the namespaces the plan holds schema files for.
	managed map[string]bool
	// live are the target's schemas SchemaBot does not reserve, managed or not.
	live map[string]bool
}

// foreignKeyReachReader reads a plan's foreignKeyReach from the target the
// first time a step needs it, so a plan the files alone refuse never reads
// the target for it.
type foreignKeyReachReader struct {
	pool    *pgxpool.Pool
	managed []string
	reach   *foreignKeyReach
}

func newForeignKeyReachReader(pool *pgxpool.Pool, managed []string) *foreignKeyReachReader {
	return &foreignKeyReachReader{pool: pool, managed: managed}
}

// read returns the reach, reading the target's schemas on the first call.
func (r *foreignKeyReachReader) read(ctx context.Context) (foreignKeyReach, error) {
	if r.reach == nil {
		reach, err := readForeignKeyReach(ctx, r.pool, r.managed)
		if err != nil {
			return foreignKeyReach{}, err
		}
		r.reach = &reach
	}
	return *r.reach, nil
}

// readForeignKeyReach reads the target's schemas and pairs them with the
// namespaces the plan manages.
func readForeignKeyReach(ctx context.Context, pool *pgxpool.Pool, managed []string) (foreignKeyReach, error) {
	live, err := pullNamespaces(ctx, pool, "")
	if err != nil {
		return foreignKeyReach{}, fmt.Errorf("list the schemas a foreign key may reference: %w", err)
	}
	reach := foreignKeyReach{managed: make(map[string]bool, len(managed)), live: make(map[string]bool, len(live))}
	for _, namespace := range managed {
		reach.managed[namespace] = true
	}
	for _, namespace := range live {
		reach.live[namespace] = true
	}
	return reach, nil
}

// schemas returns the schemas a foreign key may reference, in name order:
// the target's schemas less those the plan manages. It is the list both the
// planner and the renderer are given, so a pulled file that declares such a
// key plans.
func (r foreignKeyReach) schemas() []string {
	var allowed []string
	for namespace := range r.live {
		if !r.managed[namespace] {
			allowed = append(allowed, namespace)
		}
	}
	slices.Sort(allowed)
	return allowed
}

// errForeignKeyIntoManagedNamespace refuses a foreign key into another
// namespace the plan manages.
var errForeignKeyIntoManagedNamespace = errors.New("a foreign key references a table in another namespace SchemaBot manages")

// errForeignKeyIntoReservedSchema refuses a foreign key into a schema
// SchemaBot reserves for itself or the server.
var errForeignKeyIntoReservedSchema = errors.New("a foreign key references a table in a schema SchemaBot reserves")

// errForeignKeyIntoMissingSchema refuses a foreign key into a schema the
// target does not have.
var errForeignKeyIntoMissingSchema = errors.New("a foreign key references a table in a schema the target does not have")

// refuseUnreachable refuses the first foreign key of the file that
// references a schema it may not reach, naming why in the file author's
// terms. A key into the table's own namespace, qualified, is left to the
// planner, which refuses it with its own remedy.
func (r foreignKeyReach) refuseUnreachable(namespace string, desired statement.DesiredSchema) error {
	for _, ref := range desired.ForeignReferencedTables() {
		switch {
		case ref.Schema == namespace:
			continue
		case r.managed[ref.Schema]:
			return fmt.Errorf("%w: the foreign key on %s references %s, and %s has schema files of its own. Keep tables that reference each other in one namespace, or remove the key",
				errForeignKeyIntoManagedNamespace, quoteName(desired.Table()), quoteName(ref.Schema, ref.Name), quoteName(ref.Schema))
		case r.live[ref.Schema]:
			continue
		case schema.IsReservedPullNamespaceForDialect(schema.DialectPostgres, ref.Schema):
			return fmt.Errorf("%w: the foreign key on %s references %s. Remove the key",
				errForeignKeyIntoReservedSchema, quoteName(desired.Table()), quoteName(ref.Schema, ref.Name))
		default:
			return fmt.Errorf("%w: the foreign key on %s references %s, and schema %s does not exist on the target. Create the schema and its table on the target first, or remove the key",
				errForeignKeyIntoMissingSchema, quoteName(desired.Table()), quoteName(ref.Schema, ref.Name), quoteName(ref.Schema))
		}
	}
	return nil
}

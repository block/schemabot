package postgres

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/block/schemabot/pkg/engine"
)

// refusedReferenceError refuses a table whose foreign key references a new
// table the plan refuses. The new table is not created, so the key would
// have nothing to reference when the change applied.
type refusedReferenceError struct {
	table      string
	referenced []string
}

func (e *refusedReferenceError) Error() string {
	if len(e.referenced) == 1 {
		return fmt.Sprintf("`%s` has a foreign key to %s, which can't apply in this change. Fix %s as its entry says, then plan again.",
			e.table, backtickList(e.referenced), backtickList(e.referenced))
	}
	return fmt.Sprintf("`%s` has foreign keys to %s, which can't apply in this change. Fix them as their entries say, then plan again.",
		e.table, backtickList(e.referenced))
}

func (e *refusedReferenceError) refusedTables() []string { return []string{e.table} }

// refusedReferrers blocks every table whose foreign key references a new
// table the plan refuses, and every table that references one it blocks
// that is new too, so no planned change keys to a table the change never
// creates (RV-4). A refused table the target already holds blocks nothing:
// it is still there for its referrers' keys.
type refusedReferrers struct {
	// referrers names, per table, the declared tables whose foreign keys
	// reference it.
	referrers map[string][]string
	// created are the tables the namespace's files create.
	created map[string]bool
	// refused are the tables the plan refuses, for any reason.
	refused  map[string]bool
	refusals []error
}

func newRefusedReferrers(referrers map[string][]string, created map[string]bool) *refusedReferrers {
	return &refusedReferrers{referrers: referrers, created: created, refused: map[string]bool{}}
}

// block records tables as refused and blocks their referrers, transitively
// through the new tables it blocks. It returns the tables it blocked; their
// refusals collect in r.refusals.
func (r *refusedReferrers) block(namespace string, tables []string) map[string]bool {
	var next []string
	for _, table := range tables {
		if r.refused[table] {
			continue
		}
		r.refused[table] = true
		next = append(next, table)
	}
	blocked := map[string]bool{}
	for len(next) > 0 {
		referenced := map[string][]string{}
		for _, table := range next {
			if !r.created[table] {
				continue
			}
			for _, referrer := range r.referrers[table] {
				if !r.refused[referrer] && !slices.Contains(referenced[referrer], table) {
					referenced[referrer] = append(referenced[referrer], table)
				}
			}
		}
		next = nil
		for _, referrer := range sortedKeys(referenced) {
			tables := referenced[referrer]
			slices.Sort(tables)
			slog.Info("PostgreSQL plan blocks a table whose foreign key references a new table the plan refuses; planning the other files to list every refusal",
				"namespace", namespace, "table", referrer, "references", tables)
			r.refusals = append(r.refusals, &refusedReferenceError{table: referrer, referenced: tables})
			r.refused[referrer] = true
			blocked[referrer] = true
			next = append(next, referrer)
		}
	}
	return blocked
}

// splitRefusalTables lists the tables each refusal names.
func splitRefusalTables(namespace string, refusals []error) ([]string, error) {
	var tables []string
	for _, err := range refusals {
		refusal, ok := errors.AsType[splitRefusal](err)
		if !ok {
			return nil, fmt.Errorf("plan PostgreSQL schema in namespace %q: a refusal names no table: %w", namespace, err)
		}
		tables = append(tables, refusal.refusedTables()...)
	}
	return tables, nil
}

// withoutTables drops the changes of the blocked tables.
func withoutTables(changes []engine.TableChange, blocked map[string]bool) []engine.TableChange {
	return slices.DeleteFunc(changes, func(change engine.TableChange) bool { return blocked[change.Table] })
}

// withoutMembers drops the set members of the blocked tables.
func withoutMembers(members []newObjectSetMember, blocked map[string]bool) []newObjectSetMember {
	return slices.DeleteFunc(members, func(member newObjectSetMember) bool { return blocked[member.table] })
}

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
	table string
	// referenced are the refused new tables the table's keys reference.
	referenced []string
	// roots are the tables whose own refusals hold the referenced tables
	// back: each referenced table refused for its own reason, or, for one
	// that waits on a table further along its keys, that table's roots. The
	// entry names them, so an operator goes straight to what to fix.
	roots []string
}

func (e *refusedReferenceError) Error() string {
	keys := "a foreign key"
	if len(e.referenced) > 1 {
		keys = "foreign keys"
	}
	roots := e.roots
	if len(roots) == 0 {
		roots = e.referenced
	}
	entries := "the entry for " + backtickList(roots) + " says"
	if len(roots) > 1 {
		entries = "the entries for " + backtickList(roots) + " say"
	}
	if len(e.roots) == 0 || slices.Equal(e.roots, e.referenced) {
		return fmt.Sprintf("`%s` has %s to %s, which can't apply in this change, so it waits. Do what %s, then plan again.",
			e.table, keys, backtickList(e.referenced), entries)
	}
	return fmt.Sprintf("`%s` has %s to %s, which waits on %s, so it waits too. Do what %s, then plan again.",
		e.table, keys, backtickList(e.referenced), backtickList(roots), entries)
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
	refused map[string]bool
	// roots names, per blocked referrer, the tables whose own refusals hold
	// it back.
	roots    map[string][]string
	refusals []error
}

func newRefusedReferrers(referrers map[string][]string, created map[string]bool) *refusedReferrers {
	return &refusedReferrers{referrers: referrers, created: created, refused: map[string]bool{}, roots: map[string][]string{}}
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
			var roots []string
			for _, table := range tables {
				if held, ok := r.roots[table]; ok {
					roots = append(roots, held...)
					continue
				}
				roots = append(roots, table)
			}
			slices.Sort(roots)
			roots = slices.Compact(roots)
			r.roots[referrer] = roots
			r.refusals = append(r.refusals, &refusedReferenceError{table: referrer, referenced: tables, roots: roots})
			r.refused[referrer] = true
			blocked[referrer] = true
			next = append(next, referrer)
		}
	}
	return blocked
}

// blockRefused records the tables refusals name as refused and blocks their
// referrers, like block. A refusal that already blocks a table for its key to
// a refused new table names the roots it waits on, resolved through the other
// refusals, since the planner finds such tables in file order rather than
// along their keys.
func (r *refusedReferrers) blockRefused(namespace string, refusals []error) (map[string]bool, error) {
	tables, err := splitRefusalTables(namespace, refusals)
	if err != nil {
		return nil, err
	}
	waiting := map[string]*refusedReferenceError{}
	for _, err := range refusals {
		if referrer, ok := errors.AsType[*refusedReferenceError](err); ok {
			waiting[referrer.table] = referrer
		}
	}
	var rootsOf func(table string, seen map[string]bool) []string
	rootsOf = func(table string, seen map[string]bool) []string {
		if held, ok := r.roots[table]; ok {
			return held
		}
		referrer, ok := waiting[table]
		if !ok || seen[table] {
			return []string{table}
		}
		seen[table] = true
		var roots []string
		for _, referenced := range referrer.referenced {
			roots = append(roots, rootsOf(referenced, seen)...)
		}
		slices.Sort(roots)
		return slices.Compact(roots)
	}
	for _, table := range sortedKeys(waiting) {
		referrer := waiting[table]
		var roots []string
		for _, referenced := range referrer.referenced {
			roots = append(roots, rootsOf(referenced, map[string]bool{table: true})...)
		}
		slices.Sort(roots)
		referrer.roots = slices.Compact(roots)
	}
	for _, referrer := range waiting {
		r.roots[referrer.table] = referrer.roots
	}
	return r.block(namespace, tables), nil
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

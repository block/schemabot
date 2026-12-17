package presentation

import (
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
)

// SchemaNoun and KeyspaceNoun are what a plan's namespaces are called: the
// schemas of a MySQL or PostgreSQL database, the keyspaces of a Vitess one.
var (
	SchemaNoun   = Noun{Singular: "schema", Plural: "schemas"}
	KeyspaceNoun = Noun{Singular: "keyspace", Plural: "keyspaces"}
)

// NamespaceNounFor is what a database type's plan calls its namespaces: the
// schemas of a MySQL or PostgreSQL database, the keyspaces of a Vitess or
// Strata one.
func NamespaceNounFor(databaseType string) Noun {
	if databaseType == storage.DatabaseTypeMySQL || schema.DialectForDatabaseType(databaseType) == schema.DialectPostgres {
		return SchemaNoun
	}
	return KeyspaceNoun
}

// NamespaceScope is how a list names the namespaces each of its items holds
// in: the plan's word for its namespaces and how many the plan changes. A
// zero Total names none, as for a plan that changes a single namespace.
type NamespaceScope struct {
	Noun  Noun
	Total int
}

// NamespaceFold is one item a plan lists per namespace, such as a namespace's
// DDL or a lint finding, with every namespace that holds the same item.
type NamespaceFold[T any] struct {
	// Item is the first namespace's copy of the item.
	Item T
	// Namespaces names each namespace that holds the item, in the order the
	// items arrived. It is empty when no copy named a namespace.
	Namespaces []string
}

// FoldNamespaces folds the items that differ only in the namespace they belong
// to into one item that names each of those namespaces. A database split into
// many schemas usually runs the same change in every schema, and a plan that
// lists that change once per schema hides the schemas whose work differs among
// copies of the ones whose work does not.
//
// key is an item's identity without its namespace: two items with the same key
// are the same item. Folds come out in the order of their first item, so a
// plan reads in the order its namespaces were planned. Every surface folds
// with this one function, so the CLI and the PR comment group the same
// namespaces together.
func FoldNamespaces[T any](items []T, namespace func(T) string, key func(T) string) []NamespaceFold[T] {
	index := make(map[string]int)
	var folds []NamespaceFold[T]
	for _, item := range items {
		k := key(item)
		i, ok := index[k]
		if !ok {
			i = len(folds)
			index[k] = i
			folds = append(folds, NamespaceFold[T]{Item: item})
		}
		if ns := namespace(item); ns != "" && !slices.Contains(folds[i].Namespaces, ns) {
			folds[i].Namespaces = append(folds[i].Namespaces, ns)
		}
	}
	return folds
}

// NamespacesPhrase names the namespaces an item holds in, out of total:
// "both schemas" or "all 8 schemas" when it holds in every one, "schema `a`"
// or "schemas `a`, `b`" when few enough to name, and "12 of 32 schemas"
// otherwise. quote formats each name for the surface.
func NamespacesPhrase(noun Noun, namespaces []string, total int, quote func(string) string) string {
	switch {
	case len(namespaces) == total && total == 2:
		return "both " + noun.Plural
	case len(namespaces) == total && total > 2:
		return CoveragePhrase(noun, total, total)
	case len(namespaces) > MemberNamesInlineLimit:
		return CoveragePhrase(noun, len(namespaces), total)
	case len(namespaces) == 1:
		return noun.Singular + " " + quote(namespaces[0])
	}
	quoted := make([]string, len(namespaces))
	for i, ns := range namespaces {
		quoted[i] = quote(ns)
	}
	return noun.Plural + " " + strings.Join(quoted, ", ")
}

// NamespaceWork is what a plan runs in one namespace, as far as deciding
// whether a list's items name the namespaces they hold in.
type NamespaceWork struct {
	Namespace string
	// DDL is set when the plan changes a table in the namespace, directly or
	// on any of its shards.
	DDL bool
	// VSchemaChange is set when the plan shows a VSchema change for it.
	VSchemaChange bool
	// Finalize is set when the engine finalizes the namespace.
	Finalize bool
}

// HasWork reports whether the plan runs anything in the namespace.
func (w NamespaceWork) HasWork() bool {
	return w.DDL || w.VSchemaChange || w.Finalize
}

// CountNamespacesWithWork adds to set each namespace a plan has work in, and
// reports whether it has work in more than one. A VSchema change or a finalize
// is work as much as DDL is, so a plan with DDL in one keyspace and only a
// VSchema change in another has work in two. Both surfaces count with this
// one function, so they agree on when a finding's line names its namespaces.
func CountNamespacesWithWork(work []NamespaceWork, set map[string]bool) bool {
	withWork := make(map[string]bool)
	for _, w := range work {
		if w.HasWork() {
			withWork[w.Namespace] = true
			set[w.Namespace] = true
		}
	}
	return len(withWork) > 1
}

// NamesSomeOfMany reports whether an item's line counts the namespaces it
// holds in rather than naming them: it holds in too many to name inline,
// though not in every one. Such an item lists its namespaces beneath its
// line, under NamespaceListTitle.
func NamesSomeOfMany(namespaces []string, total int) bool {
	return total > 0 && len(namespaces) > MemberNamesInlineLimit && len(namespaces) < total
}

// NamespaceListTitle is the title of the list of namespaces an item holds in:
// "Schema names" or "Keyspace names".
func NamespaceListTitle(noun Noun) string {
	if noun.Singular == "" {
		return "Names"
	}
	return strings.ToUpper(noun.Singular[:1]) + noun.Singular[1:] + " names"
}

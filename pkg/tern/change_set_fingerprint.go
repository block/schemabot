package tern

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/block/schemabot/pkg/ddl"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
)

// ChangeSetFingerprint returns a stable key for a change set: two change sets
// share a fingerprint exactly when CompareChangeSets reports them identical, and
// differ otherwise. It exists so callers can group members that would run the
// same work without comparing every pair.
//
// It is built on the same canonicalized multiset the comparison keys on, which
// is what makes grouping by it sound rather than a textual heuristic. Members of
// one environment are planned by the same differ against the same desired
// schema, so the only thing that can make two members' plans differ is the live
// schema each was diffed against — and any such difference changes the multiset.
// Equal fingerprints therefore mean equal work, not merely similar-looking DDL.
//
// The fingerprint is opaque and not stable across releases: it is a grouping
// key for one rollup, never something to persist, compare across versions, or
// show an operator. Nothing about it identifies which plan it belongs to.
//
// Errors on exactly what the comparison errors on — a malformed change set or
// DDL that cannot be canonicalized — so a caller that cannot fingerprint a
// member treats it as unclassifiable rather than grouping it with members it was
// never compared against.
func ChangeSetFingerprint(dialect schema.Dialect, cs ChangeSet) (string, error) {
	parser, err := ddl.ParserForDialect(dialect)
	if err != nil {
		return "", err
	}
	ms, vschema, err := changeSetMultiset(parser, cs)
	if err != nil {
		return "", fmt.Errorf("fingerprint change set: %w", err)
	}
	return digestChangeSet(ms, vschema, changeSetFinalizeNamespaces(cs), ""), nil
}

// ChangeSetWorkFingerprint keys a change set by its work alone. When every
// change names the same namespace, the key leaves that name out and the name
// is returned, so targets that each hold the database under a namespace of
// their own still share a key when they run the same DDL, the way the shards
// of one keyspace do. A change set that names several namespaces, or none,
// keeps every name in its key, since which namespace runs which change is
// then part of the work, and the returned name is empty.
//
// It errors exactly where ChangeSetFingerprint does, and like it the key is a
// grouping key for one rollup only. It is for display grouping: drift and
// dedupe compare ChangeSetFingerprint, for which the namespace is part of the
// work.
func ChangeSetWorkFingerprint(dialect schema.Dialect, cs ChangeSet) (fingerprint, namespace string, err error) {
	parser, err := ddl.ParserForDialect(dialect)
	if err != nil {
		return "", "", err
	}
	ms, vschema, err := changeSetMultiset(parser, cs)
	if err != nil {
		return "", "", fmt.Errorf("fingerprint change set: %w", err)
	}
	finalize := changeSetFinalizeNamespaces(cs)
	namespace = soleNamespace(ms, vschema, finalize)
	return digestChangeSet(ms, vschema, finalize, namespace), namespace, nil
}

// ChangeSetStatementIdentities maps each statement of a change set, as the
// engine wrote it, to the identity ChangeSetWorkFingerprint keys it by. Two
// targets can plan the same work in text that differs, such as DDL that names
// each target's own schema, and the identity is what lets a caller match one
// target's statement to another's the way the fingerprint matched them. A
// schema file the engine refused carries no statement and has no entry.
//
// It errors where ChangeSetWorkFingerprint does.
func ChangeSetStatementIdentities(dialect schema.Dialect, cs ChangeSet) (map[string]string, error) {
	parser, err := ddl.ParserForDialect(dialect)
	if err != nil {
		return nil, err
	}
	identities := map[string]string{}
	record := func(changes []*ternv1.TableChange) error {
		for _, tc := range changes {
			if tc == nil || strings.TrimSpace(tc.GetDdl()) == "" || refusesFile(tc) {
				continue
			}
			if _, ok := identities[tc.GetDdl()]; ok {
				continue
			}
			canon, err := canonicalDDLForDrift(parser, tc.GetDdl())
			if err != nil {
				return fmt.Errorf("statement identity for table %q: %w", tc.GetTableName(), err)
			}
			identities[tc.GetDdl()] = canon
		}
		return nil
	}
	for _, sc := range cs.Changes {
		if err := record(sc.GetTableChanges()); err != nil {
			return nil, err
		}
	}
	for _, sp := range cs.Shards {
		if err := record(sp.GetChanges()); err != nil {
			return nil, err
		}
	}
	return identities, nil
}

// soleNamespace returns the namespace every entry of a change set names, or
// an empty string when the entries name several namespaces or none.
func soleNamespace(ms driftChangeMultiset, vschema, finalize map[string]bool) string {
	names := map[string]bool{}
	for key := range ms {
		names[key.namespace] = true
	}
	for ns := range vschema {
		names[ns] = true
	}
	for ns := range finalize {
		names[ns] = true
	}
	if len(names) != 1 {
		return ""
	}
	for ns := range names {
		return ns
	}
	return ""
}

// digestChangeSet hashes a change set's multiset, VSchema set, and finalize
// set. Every record naming elide is hashed as if it named no namespace, and
// the digest records that a namespace was left out.
func digestChangeSet(ms driftChangeMultiset, vschema, finalize map[string]bool, elide string) string {
	name := func(ns string) string {
		if elide != "" && ns == elide {
			return ""
		}
		return ns
	}
	// A multiset and a set are both unordered, so the digest has to consume them
	// in an order neither one carries. Sorting the rendered lines is what makes
	// the fingerprint depend on the change set's content and not on the order the
	// engine happened to return it in.
	lines := make([]string, 0, len(ms)+len(vschema)+len(finalize))
	for key, count := range ms {
		lines = append(lines, "c"+fingerprintRecord(
			name(key.namespace), key.shard, key.table, key.operation, key.ddl, strconv.Itoa(count)))
	}
	for ns := range vschema {
		lines = append(lines, "v"+fingerprintRecord(name(ns)))
	}
	// A requested finalize carries no table DDL either, and CompareChangeSets
	// reports it as a difference, so it has to split a group the same way.
	for ns := range finalize {
		lines = append(lines, "f"+fingerprintRecord(name(ns)))
	}
	// A change set whose sole namespace was left out hashes its records as if
	// they named no namespace, which is also how a change set that really names
	// none hashes them. The marker keeps the two apart: only change sets that
	// each had their own namespace left out share a key.
	if elide != "" {
		lines = append(lines, "e")
	}
	sort.Strings(lines)

	digest := sha256.New()
	for _, line := range lines {
		// Record separator, not part of any field: the field separator inside
		// fingerprintRecord already keeps fields from running together, and this
		// keeps two records from doing the same.
		digest.Write([]byte(line))
		digest.Write([]byte{0x1e})
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// fingerprintRecord renders one multiset entry's fields so that no pair of
// distinct entries can render to the same line.
//
// A namespace, table, or DDL body can contain anything a schema author wrote,
// including any byte a separator might be chosen from, so separating the fields
// is not on its own enough: a field carrying the separator would move the
// boundary and let a different tuple of fields render identically. Each field is
// therefore length-prefixed, which fixes every boundary before any content is
// read and leaves nothing a field's content can shift. The separator between a
// length and its field only has to be a byte no decimal length can contain.
func fingerprintRecord(fields ...string) string {
	var record strings.Builder
	for _, field := range fields {
		record.WriteString(strconv.Itoa(len(field)))
		record.WriteByte(0x1f)
		record.WriteString(field)
	}
	return record.String()
}

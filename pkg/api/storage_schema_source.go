package api

import (
	"fmt"
	"maps"
	"path"
	"sort"
	"strings"

	"github.com/block/schemabot/pkg/schema"
)

// The desired side of a storage schema diff is an input, and naming it is part
// of the answer.
//
// The live side is never in question: it is read from the catalog of the one
// database the request addresses. The desired side is, because the question an
// operator asks during a deploy is not always "does this storage match the
// binary that is running". Deploying a later release asks "does this storage
// match the release I am about to roll", and the running binary cannot answer
// that from files it does not carry.
//
// So the schema may come from elsewhere — a checkout on disk, a published
// release — and wherever it came from, the report says so. Two diffs of one
// database against two releases give different answers, both correct, and a
// report that did not name its desired side would leave an operator holding
// the wrong one with no way to tell.
//
// A convergence takes the same input, for the same reason: an operator rolling
// a later release converges the storage to that release before its first pod
// starts, which is the whole point of having this as a command. Supplying the
// files moves which schema runs and nothing else — the destructive refusal and
// the manual-remediation gate decide exactly as they decide for a boot, so no
// supplied set can cost the storage a table that nobody permitted losing
// (AV-9).

// storageSchemaNamespace is the namespace the storage schema files declare.
// EnsureSchema passes the same value to the engine; naming it once keeps the
// diff and the bootstrap from drifting apart on a literal.
const storageSchemaNamespace = "schemabot"

// StorageSchemaSource is the desired schema of a diff, with the words the
// report uses to attribute it.
type StorageSchemaSource struct {
	// Description says where the schema came from, as a report renders it
	// ("the schema embedded in v1.2.3", "the schema files in ./schema/mysql").
	Description string
	// Files is the schema, as file name → file contents.
	Files map[string]string
	// embedded marks the one source whose files are not carried here because
	// they are compiled in: the running binary's own. Everything else has to
	// bring its files, so a source that names a release and carries nothing is
	// an error rather than this binary's schema under that release's name.
	embedded bool
}

// embeddedStorageSchemaDescription attributes a diff to the running binary's
// own files when nothing said otherwise.
const embeddedStorageSchemaDescription = "the schema embedded in this binary"

// EmbeddedStorageSchema is the desired schema a boot would converge to: the
// files embedded in this binary. The version is attribution only — it names
// whose files these are and is never used to find them, because a version that
// disagrees with the files it labels is exactly the failure this whole surface
// exists to avoid.
func EmbeddedStorageSchema(version string) *StorageSchemaSource {
	description := embeddedStorageSchemaDescription
	if v := strings.TrimSpace(version); v != "" {
		description = fmt.Sprintf("the schema embedded in %s", v)
	}
	return &StorageSchemaSource{Description: description, embedded: true}
}

// StorageSchemaFromFiles is a desired schema supplied by the caller, validated
// before anything reads a database with it.
//
// Validation is strict and happens up front because the failure it prevents is
// a quiet one. A file set that is missing half its tables still diffs cleanly
// and reports the missing ones as surplus — a report full of statements that
// destroy the storage schema an operator was about to extend. Refusing an
// unreadable set at the door turns that into an error naming the file.
//
// What it does not do is establish that a readable set is *complete*, because
// nothing here can: a set is a map, and a map has no way to say what is
// missing from it. A convergence can consume a supplied set, so what an
// incomplete one costs is a real question rather than a hypothetical, and the
// two dialects answer it differently enough to be worth stating separately.
//
// What both rest on is that the selectors reaching here produce a complete set
// by construction — a directory listing and a release listing, each an error
// if it fetches partially. Assembling a partial set means going around them,
// through the API.
//
// On MySQL an omitted table is reported as surplus, which is a statement that
// would drop it. That is destructive, so it is refused unless destroying
// storage state was explicitly permitted (AV-9), and a convergence to a schema
// the running binary does not carry is confirmed by an operator who is shown
// those statements first. An incomplete set therefore costs a report that
// overstates what is surplus, and it takes a separate, explicit permission
// before it costs a table.
//
// On PostgreSQL the convergence is additive-only and walks only the tables the
// set supplies, so an omitted table is not reported at all. Nothing is dropped,
// and the cost is the other way round: a set missing most of a release's files
// can plan as converged, so a caller assembling its own files is answering for
// the completeness of what it sent. The selectors are what make that answer
// true for every operator-facing path.
func StorageSchemaFromFiles(description string, files map[string]string) (*StorageSchemaSource, error) {
	description = strings.TrimSpace(description)
	if description == "" {
		return nil, fmt.Errorf("a supplied storage schema needs a description saying where it came from, so the report can attribute the answer to it")
	}
	if description == embeddedStorageSchemaDescription {
		// The embedded description is how a report says "these are the answering
		// binary's own files", and AttributeTo rewrites it to that binary's
		// version. A supplied set wearing it would be relabelled with a version
		// that did not produce it, which is the misattribution this whole
		// surface exists to prevent — so the phrase is reserved.
		return nil, fmt.Errorf("%q is reserved for a binary's own embedded schema. Describe a supplied schema by where it came from, so the report can attribute the answer to it", description)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no schema files supplied for %s: a diff against an empty schema would propose dropping every existing storage table", description)
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := validateStorageSchemaFileName(name); err != nil {
			return nil, fmt.Errorf("schema file %q from %s: %w", name, description, err)
		}
		if strings.TrimSpace(files[name]) == "" {
			return nil, fmt.Errorf("schema file %q from %s is empty: an empty file declares no table, so the diff would propose dropping the table it is named for", name, description)
		}
	}
	return &StorageSchemaSource{Description: description, Files: files}, nil
}

// validateStorageSchemaFileName holds the file set to the shape both
// convergences already assume: a flat directory of .sql files, one per storage
// table. The PostgreSQL convergence derives a table name from the file name, so
// a nested path or a stray extension there is not a cosmetic problem — it
// becomes a table nothing declares.
func validateStorageSchemaFileName(name string) error {
	if name == "" {
		return fmt.Errorf("has no name")
	}
	if name != path.Base(name) || strings.ContainsAny(name, `/\`) {
		return fmt.Errorf("is a path, not a file name. A storage schema is a flat directory of .sql files")
	}
	if !strings.HasSuffix(name, ".sql") {
		return fmt.Errorf("is not a .sql file. A storage schema is a flat directory of .sql files, one per storage table")
	}
	if strings.TrimSuffix(name, ".sql") == "" {
		return fmt.Errorf("names no table")
	}
	return nil
}

// AttributeTo stamps the report with the SchemaBot version of the binary that
// produced it, and names that version as the desired schema's origin when the
// desired schema was that binary's own embedded files.
//
// It is a stamp applied after the fact because only the caller knows its own
// version, and a version is deliberately not an input to the diff itself. A
// schema the caller supplied keeps its own attribution: the answer came from
// those files, and relabelling them with the responder's version is exactly the
// misattribution the report's wording exists to prevent.
func (r *StorageSchemaReport) AttributeTo(version string) {
	if r == nil {
		return
	}
	r.Version = version
	if r.SchemaSource == "" || r.SchemaSource == embeddedStorageSchemaDescription {
		r.SchemaSource = EmbeddedStorageSchema(version).Description
	}
}

// isEmbedded reports whether the diff should read this binary's compiled-in
// schema files. No source at all is the embedded schema — that is how a boot
// asks — and so is one EmbeddedStorageSchema built.
func (s *StorageSchemaSource) isEmbedded() bool {
	return s == nil || s.embedded
}

// checkSupplied refuses a source that carries no files to diff against. The
// alternative — reading the running binary's own files instead — produces a
// report computed from one release and attributed to another, which is the
// misattribution this whole surface exists to prevent, and it is reached by an
// empty map and by a nil one alike. StorageSchemaFromFiles already refuses this
// at the door; this holds the same line for a source built as a struct literal.
func (s *StorageSchemaSource) checkSupplied() error {
	if len(s.Files) > 0 {
		return nil
	}
	return fmt.Errorf("no schema files supplied for %s: a diff against an empty schema would propose dropping every existing storage table", s.Describe())
}

// Describe is the report's attribution for this source.
func (s *StorageSchemaSource) Describe() string {
	if s == nil || strings.TrimSpace(s.Description) == "" {
		return embeddedStorageSchemaDescription
	}
	return s.Description
}

// mysqlSchemaFiles renders the source the way the MySQL differ consumes it —
// the same SchemaFiles shape ensureMySQLSchema builds, under the same
// namespace, so a supplied set and the embedded set travel one code path.
func (s *StorageSchemaSource) mysqlSchemaFiles() (schema.SchemaFiles, error) {
	if s.isEmbedded() {
		return readEmbeddedSchemaFiles()
	}
	if err := s.checkSupplied(); err != nil {
		return nil, err
	}
	files := make(map[string]string, len(s.Files))
	maps.Copy(files, s.Files)
	return schema.SchemaFiles{storageSchemaNamespace: &schema.Namespace{Files: files}}, nil
}

// postgresSchemaFiles renders the source the way the PostgreSQL convergence
// consumes it: sorted table names, and contents keyed by table rather than by
// file. The table name is the file's base name, which is the same invariant the
// embedded reader relies on and the schema parity tests pin.
func (s *StorageSchemaSource) postgresSchemaFiles() ([]string, map[string]string, error) {
	if s.isEmbedded() {
		return readEmbeddedPostgresSchemaFiles()
	}
	if err := s.checkSupplied(); err != nil {
		return nil, nil, err
	}
	tables := make([]string, 0, len(s.Files))
	files := make(map[string]string, len(s.Files))
	for name, content := range s.Files {
		table := strings.TrimSuffix(name, ".sql")
		if existing, ok := files[table]; ok && existing != content {
			return nil, nil, fmt.Errorf("two schema files from %s declare table %q with different contents, but each storage table has one file", s.Describe(), table)
		}
		files[table] = content
		tables = append(tables, table)
	}
	sort.Strings(tables)
	return tables, files, nil
}

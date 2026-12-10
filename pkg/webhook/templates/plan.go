package templates

import (
	"cmp"
	"fmt"
	"html"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"

	"github.com/mattn/go-runewidth"

	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// LintViolationData represents a structured lint warning for template rendering.
type LintViolationData struct {
	Message    string
	Table      string
	Column     string
	LinterName string
	CanAutoFix bool
	// Suggestion is what the linter advises changing, empty when it offers
	// none. A finding SchemaBot will not fix for you is only actionable with
	// it, so the comment shows it beside the message.
	Suggestion string
	// Targets names the rollout targets that raised this finding when only
	// some of those it covers did: some of a target plan group's targets, or
	// some of the targets with work in the comment's merged lint section.
	// Empty when all of them raised it, or for a single target's plan.
	Targets []string
	// TotalTargets is how many targets the finding's scope holds, so a subset
	// too wide to name reads as coverage ("3 of 12 targets"). Zero when
	// Targets is empty.
	TotalTargets int
	// Context holds the linter's structured facts about the finding, which
	// is how the section recognizes the findings of a cross-table tie.
	Context map[string]string
	// Namespace is the MySQL schema, Vitess keyspace, or Postgres schema the
	// finding was raised in, set when the plan covers more than one.
	Namespace string
	// Namespaces names every namespace that raised the finding, once the
	// section has folded the copies each namespace raised into one finding.
	Namespaces []string
	// TotalNamespaces is how many namespaces the plan's findings can be raised
	// in, when the finding's line names the namespaces it holds in: a plan in
	// which one target runs work in several namespaces. Zero otherwise, as in
	// a plan whose targets each run it in a namespace of their own, where the
	// targets a finding names already say where it holds.
	TotalNamespaces int
	// namespaceNoun is what the plan calls its namespaces, set with
	// TotalNamespaces.
	namespaceNoun presentation.Noun
	// TieValues lists, for a finding that stands for a whole cross-table tie,
	// each value the column takes with the tables that take it. The section
	// sets it when it folds a tie; it is empty otherwise.
	TieValues []presentation.LintTieValue
}

// foldLintTies folds each cross-table tie into its first finding, so a column
// split evenly between collations or types is one finding that names every
// table, not one finding per table.
func foldLintTies(warnings []LintViolationData) []LintViolationData {
	return presentation.FoldLintTies(warnings,
		func(w LintViolationData) presentation.LintTieFacts {
			return presentation.LintTieFacts{
				Linter:    w.LinterName,
				Table:     w.Table,
				Column:    w.Column,
				Context:   w.Context,
				Namespace: lintNamespacesKey(w),
				Scope:     fmt.Sprintf("%d:%s", w.TotalTargets, strings.Join(w.Targets, ",")),
			}
		},
		func(w LintViolationData, values []presentation.LintTieValue) LintViolationData {
			w.TieValues = values
			return w
		})
}

// UnsafeChangeData represents a destructive schema change for template rendering.
type UnsafeChangeData struct {
	Table  string
	Reason string
	DDL    string
	// ChangeType is the engine's change type (e.g. "drop"), rendered when the
	// change carries no parseable reason so the finding still explains itself.
	ChangeType string
	// FindingColumns maps a finding of Reason, as ui.LintReasons lists it, to
	// the column the engine said the finding concerns. A finding absent from
	// it names no column, and its attribution is matched against the whole
	// statement.
	FindingColumns map[string]string
	// Shards names the shards this unsafe change applies to, for a sharded plan
	// where only some shards carry it. Empty for a non-sharded change (applies to
	// the whole table).
	Shards []string
	// TotalShards is how many shards the plan covers in the keyspace, so a
	// rendering too wide to name every shard can state coverage ("12 of 32
	// shards") instead of a bare count. Zero when unknown.
	TotalShards int
	// Targets names the rollout targets that carry this change, for a target
	// plan group in which only some targets do, or for a refusal that lists
	// other targets' changes beside the primary plan's. Empty when the change
	// is the primary plan's, or every target in its group carries it.
	Targets []string
	// TotalTargets is how many targets the group holds, so a subset too wide
	// to name reads as coverage ("3 of 12 targets"). Zero when Targets names
	// the whole list.
	TotalTargets int
	// VSchemaNamespace names the namespace whose VSchema this change alters.
	// Empty for a change to a table.
	VSchemaNamespace string
	// Namespace is the namespace whose plan carries this change. Empty when
	// unknown.
	Namespace string
	// Namespaces names every namespace whose plan carries this same change,
	// once FoldUnsafeNamespaces merged their copies, so a change a database
	// runs in each of its schemas is listed once.
	Namespaces []string
	// TotalNamespaces is how many namespaces the plan changes, so the line
	// reads "in all 8 schemas" or "in 3 of 8 schemas". Zero when the plan
	// changes one namespace, whose name the line leaves out.
	TotalNamespaces int
	// NamespaceNoun is what the plan calls its namespaces, set with
	// TotalNamespaces.
	NamespaceNoun presentation.Noun
}

// NamespaceNounFor is what a plan calls its namespaces: the schemas of a
// MySQL or PostgreSQL database, the keyspaces of a Vitess or Strata one.
func NamespaceNounFor(isMySQL bool, databaseType string) presentation.Noun {
	if isMySQL {
		return presentation.SchemaNoun
	}
	return presentation.NamespaceNounFor(databaseType)
}

// FoldUnsafeNamespaces merges the unsafe changes that differ only in their
// namespace into one change naming each namespace that carries it. total is
// how many namespaces the plan changes; when it is one or fewer, no line
// names a namespace and the changes are returned as they are.
func FoldUnsafeNamespaces(changes []UnsafeChangeData, noun presentation.Noun, total int) []UnsafeChangeData {
	if total <= 1 {
		return changes
	}
	folds := presentation.FoldNamespaces(changes,
		func(c UnsafeChangeData) string { return c.Namespace },
		func(c UnsafeChangeData) string {
			return fmt.Sprintf("%q %q %q %q %q %d %q %d %q", c.Table, c.Reason, c.DDL, c.ChangeType, c.Shards, c.TotalShards, c.Targets, c.TotalTargets, c.VSchemaNamespace)
		})
	folded := make([]UnsafeChangeData, 0, len(folds))
	for _, fold := range folds {
		c := fold.Item
		if len(fold.Namespaces) > 0 {
			c.Namespaces = fold.Namespaces
			c.TotalNamespaces = total
			c.NamespaceNoun = noun
		}
		folded = append(folded, c)
	}
	return folded
}

// BlockedChangeData is a planned change the engine deterministically refuses:
// an apply will fail on it, so the plan comment discloses it up front.
type BlockedChangeData struct {
	// Namespace is the change's namespace, so a change read from several
	// targets' plans is matched on its namespace and table rather than on how
	// each target's own list qualified the name. Empty when unknown.
	Namespace string
	Table     string
	Reason    string
	// Steps is how many of the table's statements the reason refuses, so
	// several refused for one reason are named once. Zero reads as one.
	Steps int
	// Shards names the shards this blocked change applies to, for a sharded
	// plan where only some shards carry it. Empty for a non-sharded change.
	Shards []string
	// TotalShards is how many shards the plan covers in the keyspace, so a
	// rendering too wide to name every shard can state coverage ("12 of 32
	// shards") instead of a bare count. Zero when unknown.
	TotalShards int
	// Targets names the rollout targets that refuse this change, for a target
	// plan group in which only some targets do: the group is keyed on the work
	// its targets would run, and whether the engine refuses that work can
	// depend on the target. Empty when every target in the group refuses it.
	Targets []string
	// TotalTargets is how many targets the group holds, so a subset too wide
	// to name reads as coverage ("3 of 12 targets").
	TotalTargets int
	// Statements are the refused statements of a table that plans more than
	// one, and Unrefused how many of the table's statements no engine
	// refuses, so the item names which statements are refused
	// (apitypes.BlockedChange.Statements).
	Statements []string
	Unrefused  int
	// WithoutStatement is how many of Steps carry no statement
	// (apitypes.BlockedChange.WithoutStatement), which the plan summary counts
	// as refused changes.
	WithoutStatement int
	// Namespaces, TotalNamespaces, and NamespaceNoun mirror
	// DirectChangeData's, so the two disclosures keep one shape. A refused
	// change leaves them empty and names its namespace in Table.
	Namespaces      []string
	TotalNamespaces int
	NamespaceNoun   presentation.Noun
}

// DirectChangeData is a planned change the database's direct execution policy
// routes to native MySQL DDL instead of the schema change engine. The plan
// comment discloses what running it that way does to the table.
type DirectChangeData struct {
	// Namespace mirrors BlockedChangeData.Namespace.
	Namespace string
	Table     string
	Reason    string
	// Steps mirrors BlockedChangeData.Steps, so the two disclosures keep one
	// shape and convert into each other. Zero reads as one.
	Steps int
	// Shards names the shards this direct change applies to, for a sharded
	// plan where only some shards carry it. Empty for a non-sharded change.
	Shards []string
	// TotalShards is how many shards the plan covers in the keyspace, so a
	// rendering too wide to name every shard can state coverage ("12 of 32
	// shards") instead of a bare count. Zero when unknown.
	TotalShards int
	// Targets names the rollout targets that run this change directly, for a
	// target plan group in which only some targets do: the direct execution
	// policy judges each target's own table. Empty when every target in the
	// group runs it directly.
	Targets []string
	// TotalTargets is how many targets the group holds, so a subset too wide
	// to name reads as coverage ("3 of 12 targets").
	TotalTargets int
	// Statements, Unrefused, and WithoutStatement mirror BlockedChangeData's,
	// so the two disclosures keep one shape. A direct change leaves them
	// empty.
	Statements       []string
	Unrefused        int
	WithoutStatement int
	// Namespaces names every namespace whose plan runs this same change
	// directly, once FoldDirectNamespaces merged their copies, so a change a
	// database runs in each of its schemas is listed once.
	Namespaces []string
	// TotalNamespaces is how many namespaces the plan changes, so the line
	// reads "in all 8 schemas" or "in 3 of 8 schemas". Zero when the line
	// names no namespace.
	TotalNamespaces int
	// NamespaceNoun is what the plan calls its namespaces, set with
	// TotalNamespaces.
	NamespaceNoun presentation.Noun
}

// FoldDirectNamespaces merges the direct changes that differ only in their
// namespace into one change naming each namespace that runs it, as
// FoldUnsafeNamespaces does for unsafe changes. total is how many namespaces
// the plan changes. Changes that all hold in one namespace are returned as
// they are, since their table needs no namespace beside it.
func FoldDirectNamespaces(changes []DirectChangeData, noun presentation.Noun, total int) []DirectChangeData {
	if !directChangesSpanNamespaces(changes) {
		return changes
	}
	folds := presentation.FoldNamespaces(changes,
		func(c DirectChangeData) string { return c.Namespace },
		func(c DirectChangeData) string {
			return fmt.Sprintf("%q %q %d %q %d %q %d", c.Table, c.Reason, max(c.Steps, 1), c.Shards, c.TotalShards, c.Targets, c.TotalTargets)
		})
	folded := make([]DirectChangeData, 0, len(folds))
	for _, fold := range folds {
		c := fold.Item
		c.Namespaces = fold.Namespaces
		c.TotalNamespaces = max(total, len(fold.Namespaces))
		c.NamespaceNoun = noun
		folded = append(folded, c)
	}
	return folded
}

// directChangesSpanNamespaces reports whether the changes are read from more
// than one namespace.
func directChangesSpanNamespaces(changes []DirectChangeData) bool {
	return slices.ContainsFunc(changes, func(c DirectChangeData) bool {
		return c.Namespace != changes[0].Namespace
	})
}

// AttributedChangeData is a table carrying a planned destructive change that
// stored task history attributes to a pull request other than the one being
// planned. Repository and PullRequest name the owner when the lookup resolved
// an open one; Unresolved marks a table whose ownership could not be
// established, which is annotated the same way — the lookup fails toward
// ownership rather than presenting a change SchemaBot cannot vouch for as one
// this pull request proposes.
//
// OwnerChanges is what the owner's stored statements did to the table's
// columns, indexes and constraints, merged across them, so each finding can be
// matched against the owner's work (UndoesAttributedWork). It is nil when that
// is unknown, and every finding on the table then carries the attribution.
type AttributedChangeData struct {
	Table        string
	Repository   string
	PullRequest  int
	Unresolved   bool
	OwnerChanges *ddl.ObjectChanges
}

// UndoesAttributedWork reports whether a planned change, as ReadPlannedChange
// read its statement, would reverse part of what the attributed pull request's
// statements did to its table. That is dropping or changing any object those
// statements built on (ddl.ObjectChanges.Built, which covers every role a
// statement gives an object other than removing it); putting back an object
// they dropped; or dropping the table itself.
//
// A change that touches only objects the owner never touched belongs to this
// pull request, so it is not attributed, even when the owner created the
// table. Anything the match cannot read counts as undoing the owner's work,
// since over-attributing is the safe direction: an unresolved owner, unknown
// owner changes, a missing parser, or a statement that does not parse.
func UndoesAttributedWork(a AttributedChangeData, planned *ddl.ObjectChanges) bool {
	return undoesOwnerWork(a, planned, "")
}

// ReadPlannedChange reads what a planned statement does to its table's
// objects, or returns nil when it cannot: no statement, no parser, or a
// statement the parser rejects. A nil result attributes every finding of the
// statement to each owner (undoesOwnerWork). Callers read each statement
// once and match the result against every owner, so a failure is logged once.
func ReadPlannedChange(table, stmt string, parser ddl.StatementParser) *ddl.ObjectChanges {
	if parser == nil {
		slog.Debug("planned change is attributed to every owning pull request because no statement parser is known for its database type",
			"table", table)
		return nil
	}
	if strings.TrimSpace(stmt) == "" {
		slog.Debug("planned change is attributed to every owning pull request because it carries no statement",
			"table", table)
		return nil
	}
	change, err := parser.ObjectChanges(stmt)
	if err != nil {
		slog.Warn("planned change is attributed to every owning pull request because its statement's objects could not be read",
			"table", table, "error", err)
		return nil
	}
	return &change
}

// undoesOwnerWork is UndoesAttributedWork for the one finding of a planned
// change that concerns column, so a compound ALTER TABLE whose other clauses
// undo the owner's work does not lend this finding the owner's note. An empty
// column, or one the statement does not change, matches the whole statement.
// A nil change is one ReadPlannedChange could not read, and it counts as
// undoing the owner's work. Objects compare exactly: each parser folds names
// the way its dialect does before they get here, and only the finding's column
// name, which comes from the linter, is matched without case.
func undoesOwnerWork(a AttributedChangeData, planned *ddl.ObjectChanges, column string) bool {
	if a.Unresolved || a.OwnerChanges == nil || planned == nil {
		return true
	}
	change := *planned
	if column != "" {
		if narrowed, ok := narrowToColumn(change, column); ok {
			change = narrowed
		}
	}
	owner := *a.OwnerChanges
	destroyed := slices.Concat(change.Dropped, change.Modified)
	if slices.ContainsFunc(destroyed, isTableObject) {
		return true
	}
	if slices.ContainsFunc(destroyed, isColumnObject) && ownerReachesUnnamedColumns(owner) {
		return true
	}
	if slices.ContainsFunc(destroyed, func(o ddl.SchemaObject) bool { return slices.Contains(owner.Unnamed, o.Kind) }) {
		return true
	}
	return sharesObject(destroyed, owner.Built()) || sharesObject(change.Added, owner.Dropped)
}

// ownerReachesUnnamedColumns reports whether the owner's statements touched
// columns they do not name: an index or check over an expression, or a change
// to the table as a whole. Any column dropped or changed may be one of them.
// An index or constraint the owner never named is not: dropping it leaves
// every column the owner's expression reads in place.
// A table the owner created is not one: its CREATE TABLE names every column
// and key it built, so a later drop of a column it never had is not the
// owner's work.
func ownerReachesUnnamedColumns(owner ddl.ObjectChanges) bool {
	return slices.ContainsFunc(slices.Concat(owner.Modified, owner.Referenced), isTableObject)
}

// narrowToColumn keeps only what a statement does to one column, and reports
// whether the statement does anything to it.
func narrowToColumn(change ddl.ObjectChanges, column string) (ddl.ObjectChanges, bool) {
	isColumn := func(o ddl.SchemaObject) bool {
		return o.Kind == ddl.ObjectColumn && strings.EqualFold(o.Name, column)
	}
	narrowed := ddl.ObjectChanges{
		Added:    slices.DeleteFunc(slices.Clone(change.Added), func(o ddl.SchemaObject) bool { return !isColumn(o) }),
		Dropped:  slices.DeleteFunc(slices.Clone(change.Dropped), func(o ddl.SchemaObject) bool { return !isColumn(o) }),
		Modified: slices.DeleteFunc(slices.Clone(change.Modified), func(o ddl.SchemaObject) bool { return !isColumn(o) }),
	}
	found := len(narrowed.Added)+len(narrowed.Dropped)+len(narrowed.Modified) > 0
	return narrowed, found
}

// isColumnObject reports whether an object is a column.
func isColumnObject(o ddl.SchemaObject) bool {
	return o.Kind == ddl.ObjectColumn
}

// isTableObject reports whether an object is a whole table, which covers
// every column, index and constraint on it.
func isTableObject(o ddl.SchemaObject) bool {
	return o.Kind == ddl.ObjectTable
}

// sharesObject reports whether the two lists name a common object.
func sharesObject(a, b []ddl.SchemaObject) bool {
	return slices.ContainsFunc(a, func(o ddl.SchemaObject) bool { return slices.Contains(b, o) })
}

// PlanCommentData contains all data needed to render a plan comment.
type PlanCommentData struct {
	Database string

	// Freezes are the freezes covering this environment's change when it was
	// planned, nil when none does, when they could not be read, or when the
	// comment offers no apply.
	Freezes *PlanFreezeNotice

	// RunningApply is the apply that held this environment's database when it
	// was planned, nil when none did or when the lookup failed. A comment with
	// work to run ends in it, in place of the apply instruction.
	RunningApply *RunningApplyNotice

	// ScopedDatabase is the database this comment's copy-paste commands name,
	// so the follow-up an operator is being asked for is one they can paste in
	// a repository that configures several databases rather than one rejected
	// as ambiguous. It comes from the -d on the command that produced the
	// comment, or, on a comment SchemaBot posts on its own, from the database
	// that comment plans — the comment's own identity rather than a guess at
	// what an operator meant. Empty renders the commands bare, which is what an
	// unscoped command is answered with, and what a comment SchemaBot posts on
	// its own carries when a bare command already reaches only the database the
	// comment is about.
	ScopedDatabase string

	SchemaName  string // Schema directory name (e.g. filepath.Base of schema dir)
	Environment string

	// Target is the --target selector a plan or apply was narrowed to: one
	// rollout member of Environment, named by its target or as
	// deployment/target. Empty means the comment covers every target. The
	// metadata line names it, and the copy-paste apply carries it, because
	// an apply of a narrowed plan has to name the same target.
	Target string

	// Shards are the shards a plan or apply was narrowed to with --shard,
	// sorted. Empty means the comment covers every shard. The metadata line
	// names them, and the copy-paste apply carries them, because an apply of
	// the plan runs on those shards alone.
	Shards []string

	Tenant       string
	HeadSHA      string
	Repository   string
	RequestedBy  string // Empty means auto-generated
	DatabaseType string
	IsMySQL      bool
	ApplyID      string

	// PlanID is the identifier of the stored plan this comment renders, so DDL
	// cut to fit the comment names the command that prints the plan in full.
	// Empty when the plan was not stored, which leaves a cut block pointing at
	// the PR's schema files.
	PlanID string

	// CLIName is the tool name the comment's CLI command hints start with,
	// the server's cli_name. Empty renders the CLI's own default.
	CLIName string

	// AgentHint is the deployment's configured guidance for AI agents reading
	// the plan. Empty on deployments that configure none, which render an
	// unchanged comment.
	AgentHint string

	Changes        []KeyspaceChangeData
	LintViolations []LintViolationData

	// LintRuleNames includes rule IDs from findings of every severity.
	LintRuleNames []string
	Errors        []string

	// IgnoredNamespaces lists the namespaces the repository's ignore_namespaces
	// config kept out of this plan, sorted: those whose schema directory an
	// entry removed, and retired ones whose directory is gone but whose live
	// tables on a target the entry withholds. Disclosed on the comment so a
	// reviewer can tell "this namespace has no changes" apart from "this
	// namespace was withheld by config", which is what makes a PR that
	// introduces an ignore_namespaces entry visible in review.
	IgnoredNamespaces []string

	// ExemptTables lists live tables excluded from a plan verdict by namespace.
	ExemptTables []ExemptTablesData

	// UnmatchedDropTables lists the drop_tables entries that name no live
	// table on the target, in the order the config lists them. Each plans no
	// drop, so the comment says so rather than reading as if the table were
	// seen and kept.
	UnmatchedDropTables []string
	HiddenTableDrops    []apitypes.HiddenTableDrop

	// RollbackBlockers lists, per namespace, the live tables that kept the
	// plan from saving the namespace's current schema, so an apply of the
	// plan cannot be rolled back. The comment says so before anyone applies.
	RollbackBlockers []RollbackBlockersData
	// RollbackKeeps holds, on a rollback plan comment only, what the apply
	// being rolled back changed that the rollback leaves in place.
	RollbackKeeps RollbackKeptData
	// RollbackRestores lists, on a rollback plan comment only, the tables the
	// rollback restores from quarantine, rows included, before it runs
	// anything else.
	RollbackRestores []*apitypes.RollbackRestore
	// RollbackEmptyTables lists, on a rollback plan comment only, the dropped
	// tables the rollback creates again without their rows, and why.
	RollbackEmptyTables []*apitypes.RollbackEmptyTable

	// ApplyAuthorization lists who may run the apply the comment offers. Nil
	// when PR command authorization is off or the reader may run the apply.
	ApplyAuthorization *ApplyAuthorizationData

	// Unsafe change tracking
	HasUnsafeChanges bool
	AllowUnsafe      bool
	UnsafeChanges    []UnsafeChangeData

	// Changes the engine refuses; the apply will fail on them.
	BlockedChanges []BlockedChangeData

	// Changes the direct execution policy routes to native MySQL DDL.
	DirectChanges []DirectChangeData

	// NoCutoverToDefer marks a paused apply where no target it runs has a
	// cutover to defer, so the apply-confirm command the comment suggests
	// leaves out --defer-cutover, which apply-confirm rejects on it. Only a
	// caller that read every target's plan can say so; the primary plan alone
	// cannot on a rollout. The zero value keeps the flag, the safe side: a kept
	// flag costs a refusal, while a dropped one runs a cutover the operator
	// asked to hold.
	NoCutoverToDefer bool

	// Unfinished copies already on the target that the apply will throw away
	// and copy again from the start.
	DiscardedCopies []ExistingCopyData

	// Unfinished copies already on the target, left behind by an apply that is
	// over, that the apply will resume.
	AdoptedCopies []ExistingCopyData

	// Unfinished copies still being made on the target right now, that the
	// apply will join rather than resume or restart.
	RunningCopies []ExistingCopyData

	// Tables carrying a destructive change that another pull request owns, or
	// whose ownership could not be established.
	AttributedChanges []AttributedChangeData

	// Options
	DeferCutover bool
	SkipRevert   bool

	// RequestedAt is when the command that asked for this comment was posted.
	// The attribution line shows it as the request time. Zero shows the
	// render time instead.
	RequestedAt time.Time

	// Lock state (set when rendering apply-plan comments)
	IsLocked     bool
	LockOwner    string
	LockAcquired string // formatted timestamp

	// Automatic apply state

	// PendingManualConfirmation marks a locked comment that is waiting on the
	// operator rather than announcing an apply already under way. It is the
	// state itself, not evidence of it, so a downgrade whose cause is disclosed
	// in a section above can leave the reason below empty without the comment
	// reading as an apply in flight.
	PendingManualConfirmation bool

	// PausedApplyCause discloses why the apply is waiting, as a section among
	// the other disclosures rather than a line in the footer. Every warning on
	// this comment is then in one region, marked the same way and carrying the
	// same kind of detail, and the footer is the same sentence on every
	// comment. Nil when a disclosure above already explains the cause, never a
	// signal that the apply is proceeding.
	PausedApplyCause *PausedApplyCauseData

	// UnsafeConsentComparedWith names the plan the apply's --allow-unsafe was
	// given against, as the comment words it (one of the UnsafeConsentGivenOn
	// phrases), when SchemaBot compared this paused plan's unsafe changes with
	// that plan's. Empty when no comparison could be made. A paused comment
	// carries the flag on its apply-confirm only when the comparison was made
	// and found no unsafe change that plan lacked; every other paused comment
	// leaves the flag out for the reader to add once they have read the unsafe
	// changes.
	UnsafeConsentComparedWith string

	// UnsafeChangesNotShown are the unsafe changes a paused apply would run
	// that the plan named by UnsafeConsentComparedWith did not have. The
	// apply's --allow-unsafe was given against that plan, so it does not cover
	// them: the comment names them, and its apply-confirm leaves the flag out.
	UnsafeChangesNotShown []UnsafeChangeData

	// UnsafeConsentUnplannedTargets names the targets that have unsafe changes
	// but had no plan in the round the apply's --allow-unsafe was given against,
	// when that is why no comparison could be made. The footer names them
	// rather than saying the comparison failed.
	UnsafeConsentUnplannedTargets []string

	// RefusedByChangeGate marks the locked comment of an automatic apply that a
	// change gate refused after the comment was posted. The comment announced an
	// apply that never ran, so it is edited to say so: the footer no longer
	// promises one and the lock line no longer claims a lock the refusal
	// released. The body still shows the plan as it was posted. The gate is not
	// named, since a refusal and a gate that could not decide both land here and
	// the comment posted after this one says which.
	RefusedByChangeGate bool

	// LockReleased and RefusalPosted say what a refused comment may claim. The
	// lock line reads released only when this refusal released it: a failed
	// release or a lock re-pinned to a newer intent leaves it held, and then the
	// comment makes no lock claim at all. The footer points at the comment below
	// only when the refusal posted; otherwise it is self-contained, saying it did
	// not apply and how to see the reason. Both are read only with
	// RefusedByChangeGate.
	LockReleased  bool
	RefusalPosted bool

	RecoveredApplyOwnedCheckState bool

	// DeploymentDrift is the review-time rollup of how every configured
	// deployment compares to the primary plan. Nil for a single-target
	// database (nothing to compare) or when drift was not evaluated.
	DeploymentDrift *DeploymentDriftData

	// OperationsAtOnce is how many of an apply's operations SchemaBot runs at
	// once (max_drivers_per_apply). The plan summary states it when the plan
	// rolls out to more targets or shards than that, so a reviewer knows before
	// applying that the rest will wait their turn. Zero states nothing.
	OperationsAtOnce int

	// BaseSchema says whether the PR's base branch changed this environment's
	// schema after the PR branched off it. Nil when it was not checked.
	BaseSchema *BaseSchemaData

	// PlanChangedCause says why this comment replaces the PR's earlier plan
	// comment for the environment when nothing on the PR changed: what differs
	// from the plan that comment showed, such as columns another PR's apply
	// added that this branch would now drop. It leads the comment, in the shape
	// of the other disclosures. Nil on every other plan comment.
	PlanChangedCause *PausedApplyCauseData

	// MemberApplyRefusal says why a PR apply cannot run the plan of
	// MemberApplyRefusalTarget, one of the targets' plans this comment
	// renders, whether or not the primary target has work of its own, naming
	// only tables and namespaces. Such an apply is
	// refused whatever its flags, so the comment offers no apply command in its
	// place. Empty when the apply can run them, or when the comment renders the
	// primary plan alone.
	MemberApplyRefusal string
	// MemberApplyRefusalTarget names the target whose plan MemberApplyRefusal
	// is about.
	MemberApplyRefusalTarget string

	// summaryRollout is the rollout a summary of several targets' plans
	// covers. The summary then says which targets the diff rolls out to, so a
	// count combined across targets never reads as any one target's work. Nil
	// when the summary is one plan's.
	summaryRollout *DeploymentDriftData
	// summaryRolloutOperations is how many operations an apply of the
	// summarized rollout would run across its targets that have work, counted
	// from each target's own plan before the summary combines them.
	summaryRolloutOperations int
	// applyWithheld is set on an environment's plan whose apply a multi-env
	// footer does not offer, because an earlier environment's apply is
	// refused, so its unsafe warning keeps the drop steps no footer carries.
	applyWithheld bool

	// namespaceLabelsInline renders each keyspace's label as a bold line
	// rather than a heading, for changes under a target group heading that
	// already sits at the namespace heading's level, so the label never
	// outranks the heading it sits under.
	namespaceLabelsInline bool
	// namespacePerTarget leaves out the label naming the changes' schema, for
	// a target group whose targets each run the changes under a schema of
	// their own that the comment lists beside them.
	namespacePerTarget bool
}

// ExemptTablesData describes live tables exempt from a plan verdict.
type ExemptTablesData struct {
	Namespace string
	Tables    []string
	Reason    string
}

// RollbackBlockersData names the tables that kept a plan from saving one
// namespace's current schema as its rollback baseline.
type RollbackBlockersData struct {
	Namespace string
	Tables    []RollbackBlockerData
}

// RollbackBlockerData is one table a plan could not save, with what it
// carries that a schema file cannot describe.
type RollbackBlockerData struct {
	Table  string
	Reason string
}

// DeploymentDriftData renders the review-time drift rollup in the PR preview: a
// uniform line when every member passed its contract, or a per-member breakdown
// when some member diverged from — or could not be confirmed against — the
// primary plan.
type DeploymentDriftData struct {
	// Deployments is every configured rollout member in rollout order, primary
	// first.
	Deployments []DeploymentDriftEntry
	// Clean means every member passed its contract: under mirrored members, that
	// they all match the primary plan; under independent members, that they all
	// produced a plan of their own.
	Clean bool
	// Computed is false when the rollup itself could not be evaluated; the check
	// still fails closed, and the preview says the deployments are unverified.
	Computed bool
	// Independent reports that each member holds its own schema and was planned
	// against it. Members are then not expected to match each other, so a clean
	// rollup means every target was planned rather than that they agree — which
	// is the opposite of what the mirrored wording says.
	Independent bool
	// Plans is the members grouped by the plan they would run, one entry per
	// distinct plan, the primary's first. It says how much the members actually
	// agree this round, which the contract alone cannot: members that are free
	// to differ usually do not. Set only for a clean rollup of independent
	// members — members expected to match each other say nothing by matching,
	// and a blocked rollup describes each member on its own instead.
	Plans []DeploymentPlanGroup
	// TableSizes is every target's size estimate for each table its own plan
	// changes with a statement whose cost scales with the table's size, in
	// rollout order, primary first. Each target applies to its own data, so
	// the size section ranks a table by its largest target rather than by the
	// primary plan alone. Set only for a clean rollup, where every target was
	// planned: a target missing from the list would read as one with nothing
	// to copy.
	TableSizes []TargetTableSize
	// DiscardedCopies are the unfinished copies applying the other targets'
	// own plans discards, each naming its target, in rollout order. The
	// primary target's are PlanCommentData.DiscardedCopies. Each is written
	// under the plan of the target it is on, so the comment the operator
	// confirms names every copy the apply destroys, wherever it is. Set only
	// for a clean rollup, the only one whose targets' plans an apply runs.
	DiscardedCopies []TargetExistingCopy
	// UnmatchedDropTables are the drop_tables entries that name no live table
	// on any target, primary included, in the order the config lists them.
	// PlanCommentData.UnmatchedDropTables describes the primary target alone,
	// and an entry it lists can still drop a table on another target. Empty
	// when a target could not be planned or the rollup was not computed,
	// since what that target holds is unknown.
	UnmatchedDropTables []string
	// IgnoredManagedNamespaces are the namespaces ignore_namespaces kept out
	// of the plan that SchemaBot managed on any target, primary included, and
	// that still hold a table there, in name order. The plan comment lists
	// them with the namespaces whose directory the entries removed.
	IgnoredManagedNamespaces []string
}

// TargetExistingCopy is an unfinished copy on one rollout target.
type TargetExistingCopy struct {
	// Target names the target the way an operator addresses it.
	Target string
	Copy   ExistingCopyData
}

// TargetTableSize is one rollout target's size estimate for one table its plan
// changes.
type TargetTableSize struct {
	// Target names the target the way an operator addresses it.
	Target   string
	Keyspace string
	Size     TableSizeData
}

// DeploymentPlanGroup is the members of a rollout that would run the same plan.
// Members share a group exactly when their plans are identical work, so a group
// is what the comment can describe once and attribute to all of them.
//
// Identical work is what an apply would do to each member, not what each
// member's plan looks like written down. Members are keyed on canonicalized
// table DDL and on which namespaces change their VSchema, because a VSchema is
// applied as the file the PR holds rather than as a computed delta: two members
// given the same file are doing the same work even where their recorded diffs
// differ, since a diff differs by where the member started.
type DeploymentPlanGroup struct {
	// Members names the group's members the way an operator addresses them, in
	// rollout order.
	Members []string
	// MemberNamespaces names, parallel to Members, the schema each member holds
	// the database under, set when the members run the same DDL under schemas
	// that are not all the same. Changes then name the first member's schema,
	// so the comment names each member's own instead of that one.
	MemberNamespaces []string
	// MemberRefusals lists, parallel to Members, the statements each member's
	// own plan refuses, by namespace, in the words of the group's first
	// member. Changes mark a statement refused when any member refuses it, so
	// a line that describes one member reads that member's refusals here.
	MemberRefusals []map[string][]string
	// Primary marks the group the primary target belongs to. Exactly one group
	// carries it. The primary is planned first and its plan is what the
	// comment's plan-wide sections describe, but it is no more reviewed than
	// any other group: an approval covers every target's plan the comment
	// shows, so the primary's group is ordered like any other.
	Primary bool
	// Changes is one member's plan, in the same shape the comment renders the
	// primary plan itself. Empty for a group whose members are already at the
	// desired schema.
	//
	// The group's members run the same work, so any member's plan describes all
	// of them — but they are grouped on canonicalized DDL, so two members can
	// legitimately share a group while spelling the same statement differently.
	// What renders is whichever member came first in rollout order, not a
	// spelling every member would produce.
	Changes []KeyspaceChangeData
	// BlockedChanges are the group's changes the engine will refuse at apply,
	// each naming the targets that refuse it when that is not all of them.
	BlockedChanges []BlockedChangeData
	// UnsafeChanges are the group's changes that need `--allow-unsafe`, each
	// naming the targets that carry it when that is not all of them. The
	// primary group discloses the primary plan's own, so beside them it adds
	// only those its other targets carry without the primary target
	// (unsafeBeyondPrimaryPlan).
	UnsafeChanges []UnsafeChangeData
	// PlanID is the identifier of the stored plan the group's first member
	// would run, so DDL cut to fit the comment names the command that prints
	// the group's plan in full. Unused for the primary's group, which runs the
	// primary's plan and points at PlanCommentData.PlanID. Empty when the
	// member's plan was not stored.
	PlanID string
	// DirectChanges are the group's changes the direct execution policy routes
	// to native DDL, each naming the targets that run it that way when that is
	// not all of them.
	DirectChanges []DirectChangeData
	// LintViolations are the advisory lint findings the group's members' own
	// plans raised, each once however many members raise it. Lint reads each
	// target's live schema, so these are the group's, not the primary's. The
	// comment merges every group's into its one lint section (targetLint).
	LintViolations []LintViolationData
}

// Empty reports that the group's members are already at the desired schema and
// would apply nothing. That is a plan in its own right, not a missing one, and
// naming it is the difference between a fleet that is converging and one the
// comment has quietly left out.
// A vschema rewrite carries no DDL and is still work, so a group is counted the
// same way the comment counts the primary plan: statements and vschema
// rewrites together.
func (g DeploymentPlanGroup) Empty() bool {
	statements, vschema := countChanges(g.Changes)
	return statements+vschema == 0
}

// showsPlan reports whether the comment renders the group's plan: it has
// work to run, or the engine refuses a change in it. A group whose only
// changes are refused runs nothing, so it counts as no target that changes,
// yet its members' refusals still have to be named (RV-4).
func (g DeploymentPlanGroup) showsPlan() bool {
	return !g.Empty() || len(g.BlockedChanges) > 0
}

// DeploymentDriftEntry is one rollout member's classification against the
// primary plan.
type DeploymentDriftEntry struct {
	Deployment string
	// Target is the member's target within its deployment. One deployment can
	// address several targets, so the deployment name alone does not always name
	// the member.
	Target  string
	Primary bool
	// Class is "match", "planned", "diverged", or "errored".
	Class string
	// Blocked is the number of changes this member will refuse at apply.
	Blocked int
	// Detail is a short human explanation for a diverged or errored member;
	// empty for a member that passed. It is plain text that can quote names
	// from the schema files, such as an engine's refusal, so the comment
	// escapes it rather than writing it as markdown.
	Detail string
}

// driftMemberNames renders each rollup entry the way an operator addresses it,
// index-parallel to the entries. The naming rule is shared with every other
// member-facing surface, so a deployment that addresses several targets is named
// the same way in the plan comment, the check summary, and the progress comment.
func driftMemberNames(entries []DeploymentDriftEntry) []string {
	members := make([]routing.ExecutionTarget, len(entries))
	for i, e := range entries {
		members[i] = routing.ExecutionTarget{Deployment: e.Deployment, Target: e.Target}
	}
	return routing.DisplayNames(members)
}

// applyingWithoutConfirmation reports whether this comment announces an apply
// that is already running rather than one waiting on the operator: a locked
// comment with nothing pausing it. Nothing on such a comment is a question, so
// the disclosures above the footer state what the apply is doing instead of
// warning about what confirming would cost, and never offer a remedy that is
// already out of reach. The footer reads the same predicate, so the two cannot
// disagree about whether the reader still has a decision to make.
func (d PlanCommentData) applyingWithoutConfirmation() bool {
	return d.IsLocked && !d.PendingManualConfirmation
}

// disclosesUnsafeChanges reports whether this comment lists the plan's unsafe
// changes: wherever the reader still decides whether they run. The plan
// comment lists them for review, and a paused comment lists what its
// apply-confirm consents to, since a plan can turn unsafe after the opt-in
// (see reasksUnsafeConsent). The comment of an apply already
// running leaves them out: the operator consented to them on the plan comment,
// and the DDL on this comment is the record of what the apply runs.
func (d PlanCommentData) disclosesUnsafeChanges() bool {
	return !d.applyingWithoutConfirmation()
}

// The plans a paused comment's UnsafeConsentComparedWith can name: the plan
// an apply's --allow-unsafe was given against.
const (
	UnsafeConsentGivenOnPRPlan        = "the plan this PR showed"
	UnsafeConsentGivenOnStartedPlan   = "the plan this apply was started from"
	UnsafeConsentGivenOnConfirmedPlan = "the plan this confirmation was given against"
)

// unsafeConsentProven reports whether a comparison showed that this plan has
// no unsafe change the plan the apply's --allow-unsafe was given against
// lacked.
func (d PlanCommentData) unsafeConsentProven() bool {
	return d.UnsafeConsentComparedWith != "" && len(d.UnsafeChangesNotShown) == 0
}

// withholdsUnsafeConsent reports whether this paused comment leaves out of
// its apply-confirm the --allow-unsafe the apply carried. An opt-in covers
// only the unsafe changes of the plan it was given against, so it is carried
// only when a comparison proved the paused plan has no other; a pause that
// could not make the comparison fails closed and leaves the flag out.
func (d PlanCommentData) withholdsUnsafeConsent() bool {
	return d.IsLocked && d.PendingManualConfirmation && d.AllowUnsafe && !d.unsafeConsentProven()
}

// reasksUnsafeConsent reports whether this paused comment asks for
// --allow-unsafe again: it withholds the flag the apply carried, and its plan
// has unsafe changes for the reader to consent to. The apply-confirm it offers
// leaves the flag out, as every retry of a consent does, and the reader types
// it after reading them.
func (d PlanCommentData) reasksUnsafeConsent() bool {
	if !d.withholdsUnsafeConsent() {
		return false
	}
	_, disclosed := disclosedUnsafeConsent(d)
	return disclosed || len(d.UnsafeChangesNotShown) > 0
}

// directNotesDeferCutover reports whether the direct disclosure says
// --defer-cutover leaves the direct statements alone: on an apply that passed
// the flag, and on a paused comment, where the operator can still pass it to
// apply-confirm.
func (d PlanCommentData) directNotesDeferCutover() bool {
	return d.DeferCutover || (d.IsLocked && d.PendingManualConfirmation)
}

// PausedApplyCauseData is a cause the rest of the comment does not already
// disclose, in the shape every other disclosure uses: a heading naming what is
// wrong and the specifics behind it. The footer says what the operator can do,
// so the cause does not repeat it. Entries may be empty where the cause has no
// per-table detail to give.
type PausedApplyCauseData struct {
	Heading string
	Entries []string
}

// KeyspaceChangeData contains changes for a single keyspace/schema.
type KeyspaceChangeData struct {
	Keyspace       string
	Statements     []string
	VSchemaChanged bool
	VSchemaDiff    string

	// Finalize marks a keyspace the engine asked to finalize after its DDL.
	// A keyspace with DDL or a VSchema change to show finalizes as part of that
	// work, so the finalize gets its own line and count only when it is the
	// keyspace's only work, which keeps such a plan from reading as having no
	// changes.
	Finalize bool
	// TableSizes carries plan-time size estimates for the existing tables this
	// keyspace's changes copy, rebuild, or scan, rendered in the size section
	// after the DDL. Tables being created have no size and are omitted. An
	// entry without a byte estimate renders an explicit "unavailable" so a
	// failed size probe never reads as a small table, unless no table in the
	// plan has an estimate, in which case the section is omitted (see
	// writeTableSizesSection).
	TableSizes []TableSizeData
	// CollationChanges lists the existing columns this keyspace's changes move
	// onto another collation, rendered under the table sizes (see
	// writeCollationChangesSection).
	CollationChanges []CollationChangeData
	// CatalogOnly names, by statement, the changes the engine proved touch
	// only the catalog, so each is labelled above its SQL and a reviewer
	// reading a change to a large table can tell it costs the same at any
	// size.
	CatalogOnly map[string]bool
	// Notes names, by statement, the facts the engine reported about running
	// it that the SQL does not show, each written as a comment above its SQL.
	Notes map[string][]string
	// Tables names, by statement, the table the engine planned it under. A
	// statement the dialect's parser names no table for, such as a DROP INDEX,
	// still groups with the other steps of its table's change.
	Tables map[string]string
	// Refused names, by statement, the changes an engine refuses, in the
	// namespace view or on any shard. The plan summary counts them as refused
	// rather than as work, so a refused change never reads as a table to
	// alter.
	Refused map[string]bool

	// Shards carries this keyspace's per-shard changes for a sharded plan. When
	// set, the DDL is rendered per shard-group ("what applies where") instead of
	// the single Statements block — so a keyspace whose shards diverge is shown
	// faithfully. Empty for a non-sharded keyspace.
	Shards []KeyspaceShardChange
}

// TableSizeData is one existing table's plan-time size estimate for display.
// The estimate is approximate — sourced from engine statistics that may be
// stale — and is rendered as such.
type TableSizeData struct {
	Table string
	// ShardCount is the number of shards the change spans. Zero when the
	// target is not sharded or the topology is unknown, which omits the shard
	// clause entirely.
	ShardCount int
	// EstimatedBytes is the table's approximate on-disk footprint (data plus
	// indexes), summed across shards for a sharded target. Nil renders as
	// explicitly unavailable.
	EstimatedBytes *int64
}

// KeyspaceShardChange is one shard's planned statements within a keyspace.
type KeyspaceShardChange struct {
	Shard      string
	Statements []string
	// Satisfied marks a shard that already matches the desired schema while
	// sibling shards in the keyspace change — a partially-applied keyspace. It
	// carries no Statements and renders as an "already applied" group, so the
	// plan comment shows the divergent state rather than hiding the shard.
	Satisfied bool
}

// RenderPlanComment renders the plan comment markdown. The DDL takes every
// byte the rest of the comment leaves under GitHub's size limit.
func RenderPlanComment(data PlanCommentData) string {
	return renderWithinCommentLimit(countCommentDDLBlocks(data), 0, func(budget *ddlBlockBudget) string {
		return renderPlanComment(data, budget)
	})
}

func renderPlanComment(data PlanCommentData, budget *ddlBlockBudget) string {
	var sb strings.Builder

	// Header
	if data.IsLocked {
		writeEnvironmentTitle(&sb, "Schema Change Apply", data.Environment)
	} else {
		writeEnvironmentTitle(&sb, "Schema Change Plan", data.Environment)
	}

	writePlanMetadata(&sb, data)
	writePlanAttribution(&sb, data)

	switch {
	case data.IsLocked && data.RefusedByChangeGate:
		if data.LockReleased {
			sb.WriteString("\n🔓 **Lock released**\n")
		}
	case data.IsLocked && data.LockOwner != "":
		fmt.Fprintf(&sb, "\n🔒 **Lock acquired by** %s", CallerMarkdown(data.LockOwner))
		if data.LockAcquired != "" {
			fmt.Fprintf(&sb, " at %s", data.LockAcquired)
		}
		sb.WriteString("\n")
	}

	sb.WriteString("\n")

	// A branch missing newer base-branch schema changes is shown first, since
	// it says the plan below may not be the change the PR means to make.
	writeBaseSchema(&sb, data.BaseSchema)
	writeHiddenTableDrops(&sb, data.HiddenTableDrops)
	// Why this comment replaced the PR's earlier one comes next, so a reader
	// learns why the statements differ before reading them.
	if data.PlanChangedCause != nil {
		writePausedApplyCause(&sb, data.PlanChangedCause)
	}
	writePlanFreezesIfApplyOffered(&sb, data)
	// Review-time deployment drift is shown before the change list — and before
	// the no-changes short-circuit — because a non-primary deployment can drift
	// even when the primary plan is a clean no-op.
	writeDeploymentDrift(&sb, data.DeploymentDrift, data.Changes)
	targetPlans := RendersTargetPlans(data.DeploymentDrift)
	summary := data
	if targetPlans {
		// With each target's plan under its own heading, a cause written after
		// them would read as part of the last target's section. It leads instead,
		// so the reader knows why the apply is waiting before reading the plans.
		if data.PausedApplyCause != nil {
			writePausedApplyCause(&sb, data.PausedApplyCause)
		}
		writeUnsafeChangesNotShown(&sb, data)
		writeTargetPlans(&sb, data, budget, false)
		summary.summarizeRollout(data)
	}

	// Count changes
	totalStatements, keyspaceUpdates := countChanges(data.Changes)
	totalChanges := totalStatements + keyspaceUpdates
	summaryStatements, summaryKeyspaceUpdates := countChanges(summary.Changes)

	// No changes — short-circuit with a single clean message. Lint findings
	// and the ignore_namespaces disclosure still render: a no-changes result is
	// exactly where a reviewer needs to tell a withheld namespace apart from a
	// genuinely unchanged one.
	//
	// A primary target with nothing to run while other targets still have work
	// is not a no-op: the comment goes on to summarize their plans and offer the
	// apply, which runs each of those targets' own plans. Nor is a plan the
	// engine refuses: a schema file it could not plan as written runs no
	// statement, and the comment still says it cannot apply (RV-4).
	if totalChanges == 0 && !targetPlans && len(data.BlockedChanges) == 0 {
		writeNoChangesDetected(&sb, data)
		// A plan with nothing to run can still carry a finding, such as an
		// enum label the file dropped that stays on the type, and the reader
		// needs it most when the plan otherwise reads as matching the file.
		if lint := planLint(data); !data.IsLocked && len(lint) > 0 {
			sb.WriteString("\n")
			writeLintViolationsWithin(&sb, lint, budget, planCommandFor(data.CLIName, data.Environment))
		}
		if len(data.IgnoredNamespaces) > 0 || hasExemptTables(data.ExemptTables) || len(data.shownUnmatchedDropTables()) > 0 {
			sb.WriteString("\n")
			writeIgnoredNamespaces(&sb, data.IgnoredNamespaces)
			writeExemptTables(&sb, data.ExemptTables, data.Environment)
			writeUnmatchedDropTables(&sb, data)
		}
		return appendAgentHint(sb.String(), data.AgentHint)
	}

	// Detailed changes, unless every target's plan was already rendered above.
	if !targetPlans {
		writeKeyspaceChanges(&sb, data, budget)
	}

	// Sizes of the tables the DDL above copies, rebuilds, or scans.
	writeTableSizesSection(&sb, summary)

	// How the DDL above changes the way existing columns sort and compare, on
	// the primary target.
	writeCollationChangesSection(&sb, data)

	// Blocked changes — statements the engine refuses. Unlike unsafe changes,
	// these cannot be acknowledged away: the apply will fail on them. Shown on
	// the locked apply comment too, so the operator sees the guaranteed
	// failure before confirming.
	if len(data.BlockedChanges) > 0 && !targetPlansDiscloseBlocked(data) {
		writeBlockedChanges(&sb, data.BlockedChanges, budget)
	}

	// Destructive changes to tables another pull request owns — shown where the
	// reader still decides whether the apply proceeds, omitted on the
	// auto-applying locked comment: the disclosure coaches re-planning ("merge
	// that PR ... then re-plan"), which is noise once the apply is already
	// running.
	// When the unsafe warning below lists every attributed table, the
	// attribution rides on those findings instead of a section of its own, so
	// each change is explained once.
	unsafeShown := data.HasUnsafeChanges && len(data.UnsafeChanges) > 0 && data.disclosesUnsafeChanges()
	attributionNotes, attributionFolded := unsafeAttributionNotes(data, unsafeShown && attributionStillActionable(data))
	if len(data.AttributedChanges) > 0 && attributionStillActionable(data) && !attributionFolded {
		writeAttributedChanges(&sb, data.AttributedChanges)
	}

	// Direct-execution changes — statements the policy routes to native DDL.
	// The policy approves them, so the plan only discloses how they run; the
	// locked apply comment repeats it so the apply shows what it is running.
	if len(data.DirectChanges) > 0 && !targetPlansDiscloseDirect(data) {
		writeDirectChanges(&sb, data.DirectChanges, data.DatabaseType, data.IsMySQL, data.directNotesDeferCutover())
	}

	// Copies already on the target. Shown on the locked apply comment too:
	// discarding an unfinished copy destroys hours of work already done, so the
	// disclosure must sit on the comment the confirmation acts on. The copy is
	// read from the target at plan time, so it can appear on the apply comment
	// without having been on the plan comment that preceded it. Target plans
	// disclose them under the primary target's group, the target they were
	// read from.
	if !targetPlans {
		writeExistingCopies(&sb, data)
	}

	// Why the apply is waiting, when no disclosure above says so. It sits here
	// rather than in the footer so every warning on the comment is in one
	// region: the reader meets them in one pass, and the footer stays the same
	// sentence whatever paused the apply.
	if data.PausedApplyCause != nil && !targetPlans {
		writePausedApplyCause(&sb, data.PausedApplyCause)
	}
	if !targetPlans {
		writeUnsafeChangesNotShown(&sb, data)
	}

	// Unsafe changes warning — shown where the reader still decides whether
	// they run (see disclosesUnsafeChanges). Target plans disclose them under
	// the primary target's group, whose plan they are from.
	if unsafeShown && !targetPlans {
		writeUnsafeWarning(&sb, data.UnsafeChanges, attributionNotes, data.DatabaseType, data.IsMySQL, !data.applyInstructionCarriesDropSteps())
	}

	// Lint violations — shown on the plan comment for review, omitted on the
	// locked apply comment where they are noise (the operator already reviewed
	// them at plan time).
	if !data.IsLocked {
		writePlanWideLint(&sb, data, budget)
	}
	writeRelatedGuidance(&sb, data.disclosesEverySeverity())

	// Errors
	if len(data.Errors) > 0 {
		writeErrors(&sb, data.Errors)
	}

	// Summary and options (after DDL, matching CLI layout). Target plans are
	// summarized together, as a sharded keyspace's shards are.
	writePlanSummary(&sb, summary, summaryStatements, summaryKeyspaceUpdates)
	writeOptions(&sb, data)

	// Footer
	sb.WriteString("\n---\n\n")

	switch {
	case data.IsLocked && data.RefusedByChangeGate && !data.RefusalPosted:
		// The comment this footer would point at never posted, so the footer
		// carries the next step itself (UX-4). The next step is a retry, which
		// starts the apply once the gate allows it, so the footer says so before
		// the reader copies it. The copyable command never carries
		// --allow-unsafe: an apply that consented to unsafe changes asks for
		// that consent again in the words every other apply instruction uses.
		rerun := ApplyCommand(data.Environment, data.ScopedDatabase, ApplyCommandOptions{
			Target:           data.Target,
			Shards:           data.Shards,
			DropHiddenTables: apitypes.HiddenTableDropNames(data.HiddenTableDrops),
			Tenant:           data.Tenant,
			DeferCutover:     data.DeferCutover && !data.NoCutoverToDefer,
			SkipRevert:       data.SkipRevert,
		})
		sb.WriteString("**Not applied** — a change gate refused this apply, and SchemaBot could not post why.\n\n")
		sb.WriteString("Commenting the apply again retries it. If the gate still refuses it, SchemaBot posts why. If the gate now allows it, **the apply starts**.\n\n")
		if consent, ok := retryUnsafeConsent(data); ok {
			writeUnsafeConsentCommand(&sb, "To retry", consent, rerun)
		} else {
			fmt.Fprintf(&sb, "To retry, comment:\n```\n%s\n```\n", rerun)
		}
	case data.IsLocked && data.RefusedByChangeGate:
		sb.WriteString("**Not applied** — see the comment below for why.\n")
	case data.IsLocked:
		applyConfirmCmd := scopedApplyCommand("schemabot apply-confirm", data.Environment, data.ScopedDatabase, ApplyCommandOptions{
			Tenant:       data.Tenant,
			AllowUnsafe:  data.AllowUnsafe && !data.withholdsUnsafeConsent(),
			DeferCutover: data.DeferCutover && !data.NoCutoverToDefer,
			SkipRevert:   data.SkipRevert,
		})

		if !data.applyingWithoutConfirmation() {
			// Automatic apply was downgraded to manual confirmation — show unlock since user needs to act
			// The same sentence on every paused comment, whatever paused it.
			// The cause is a disclosure above, so the footer is only ever the
			// decision the reader is being asked for.
			switch {
			case len(data.HiddenTableDrops) > 0 && !data.AllowUnsafe:
				sb.WriteString("**Confirmation required** — review the plan above, then confirm manually with `--allow-unsafe`:\n")
				fmt.Fprintf(&sb, "```\n%s\n```\n", applyConfirmCmd)
			case data.reasksUnsafeConsent():
				writeUnsafeReconsentConfirmation(&sb, data, applyConfirmCmd)
			default:
				sb.WriteString("**Confirmation required** — review the plan above, then confirm manually:\n")
				fmt.Fprintf(&sb, "```\n%s\n```\n", applyConfirmCmd)
			}
			sb.WriteString("\n🔓 To discard this plan and unlock, comment:\n")
			unlockCmd := AppendTenantFlag(appendDatabaseFlag("schemabot unlock", data.ScopedDatabase), data.Tenant)
			fmt.Fprintf(&sb, "```\n%s\n```\n", unlockCmd)
		} else {
			// Automatic apply is proceeding. No unlock hint — it's noise on the
			// happy path; the operator can still unlock from the CLI if needed.
			sb.WriteString("**Applying now**\n")
		}
	case hasUnmatchedHiddenTables(data.HiddenTableDrops):
		// The plan already discloses the names that prevent applying.
	case data.MemberApplyRefusal != "":
		writeMemberApplyRefusal(&sb, data.MemberApplyRefusalTarget, data.MemberApplyRefusal)
	case data.applyFailsOnRefusedChange():
		replan := appendNarrowingFlags(appendDatabaseFlag(fmt.Sprintf("schemabot plan -e %s", data.Environment), data.ScopedDatabase), data.Target, data.Shards)
		writeRefusedChangeReplan(&sb, "this plan", AppendTenantFlag(appendHiddenDropFlag(replan, apitypes.HiddenTableDropNames(data.HiddenTableDrops)), data.Tenant))
	case data.waitingOnRunningApply():
		writeWaitingOnRunningApply(&sb, data, false)
	default:
		applyCmd := appendNarrowingFlags(appendDatabaseFlag(fmt.Sprintf("schemabot apply -e %s", data.Environment), data.ScopedDatabase), data.Target, data.Shards)
		applyCmd = appendHiddenDropFlag(applyCmd, apitypes.HiddenTableDropNames(data.HiddenTableDrops))
		if data.Tenant != "" {
			applyCmd += fmt.Sprintf(" --tenant %s", data.Tenant)
		}
		writeApplyInstruction(&sb, appendFreezeOverride(applyCmd, data.Freezes), data)
		writeNarrowedApplyFinish(&sb, data)
		writeWhoCanApplyIfApplyOffered(&sb, data)
	}

	return appendAgentHint(sb.String(), data.AgentHint)
}

// OffersApply reports whether the comment offers `schemabot apply`: the plan
// has work to run (a change on the primary target, or on another target of a
// rollout), and nothing withholds the apply instruction (a locked apply, a
// change the engine refuses, or a running apply that holds the database). Only
// a comment that offers an apply shows who can run it, so the handler checks
// the reader's authorization only then.
func (d PlanCommentData) OffersApply() bool {
	return !hasUnmatchedHiddenTables(d.HiddenTableDrops) && environmentHasWork(&d) && !d.IsLocked && !d.applyFailsOnRefusedChange() && !d.waitingOnRunningApply()
}

// OffersApply reports whether the comment offers `schemabot apply` for any
// environment: one has work to run and no refused environment ahead of it
// withholds its apply. Only then does the comment show who can run it.
func (d MultiEnvPlanCommentData) OffersApply() bool {
	return len(sortMultiEnvApplies(d).withChanges) > 0
}

// writeUnsafeReconsentConfirmation writes the confirmation a paused comment
// asks for when it withholds the apply's --allow-unsafe: its plan gained
// unsafe changes the plan the flag was given against did not have, or
// SchemaBot could not compare the two. The copyable apply-confirm leaves the
// flag out: the reader types it again, in the words every apply instruction
// uses, which count every unsafe change the flag consents to.
func writeUnsafeReconsentConfirmation(sb *strings.Builder, data PlanCommentData, applyConfirmCmd string) {
	sb.WriteString("**Confirmation required** — review the plan above, then confirm manually.\n\n")
	if len(data.UnsafeChangesNotShown) > 0 {
		fmt.Fprintf(sb, "The `--allow-unsafe` on this apply was given before the plan gained the unsafe changes listed under **%s**, so the command below leaves it out.\n\n", unsafeChangesNotShownHeading(data))
	} else if targets := data.UnsafeConsentUnplannedTargets; len(targets) > 0 {
		names := make([]string, len(targets))
		for i, target := range targets {
			names[i] = ui.CodeSpan(target)
		}
		if len(targets) == 1 {
			fmt.Fprintf(sb, "The `--allow-unsafe` on this apply was given before target %s was planned, and that target has unsafe changes, so the command below leaves it out.\n\n", names[0])
		} else {
			fmt.Fprintf(sb, "The `--allow-unsafe` on this apply was given before targets %s were planned, and those targets have unsafe changes, so the command below leaves it out.\n\n", ui.JoinWithAnd(names))
		}
	} else {
		sb.WriteString("SchemaBot could not check this plan's unsafe changes against the plan the `--allow-unsafe` on this apply was given for, so the command below leaves it out.\n\n")
	}
	consent, ok := disclosedUnsafeConsent(data)
	if !ok {
		consent = newUnsafeConsent(data.UnsafeChangesNotShown, data.DatabaseType, data.IsMySQL, !unsafeCountCoversEveryTarget(data.DeploymentDrift))
	}
	writeUnsafeConsentCommand(sb, "To confirm after reading them", consent, applyConfirmCmd)
}

// writeMemberApplyRefusal writes, in place of the apply instruction, why a PR
// apply cannot run every target's plan the comment renders. Offering the
// command there would coach an apply that is refused whatever its flags.
func writeMemberApplyRefusal(sb *strings.Builder, target, reason string) {
	reason = engineReasonMarkdown(strings.Join(strings.Fields(reason), " "))
	fmt.Fprintf(sb, glyph.Attention+" **This PR cannot apply every target's plan**: target %s: %s.\n\n", ui.CodeSpan(target), reason)
	sb.WriteString("An apply runs every target or none, so nothing runs until that plan can. The schema check keeps blocking merge until every target has the change.\n")
}

// applyFailsOnRefusedChange reports whether the plan carries a change the
// engine refuses. Its apply fails on that change whatever its flags, so the
// comment offers a re-plan instead of an apply it knows will fail. A refused
// change on another target is a member apply refusal, which the footer states
// on its own.
func (d PlanCommentData) applyFailsOnRefusedChange() bool {
	return len(d.BlockedChanges) > 0
}

// writeRefusedChangeReplan writes, in place of the apply instruction, that the
// named plan's apply fails on a refused change, and the command that re-plans
// once it is fixed. The change itself is listed under Cannot apply above.
func writeRefusedChangeReplan(sb *strings.Builder, plan, planCommand string) {
	fmt.Fprintf(sb, "The engine refuses a change in %s (see **Cannot apply** above), so its apply fails whatever its flags. After fixing it, re-plan:\n", plan)
	fmt.Fprintf(sb, "```\n%s\n```\n", planCommand)
}

// writeApplyInstruction writes the ▶️ apply instruction with the given command.
func writeApplyInstruction(sb *strings.Builder, command string, data PlanCommentData) {
	if consent, ok := planUnsafeConsent(data); ok {
		writeUnsafeConsentCommand(sb, "▶️ **To apply**", consent, command)
		return
	}
	sb.WriteString("▶️ **To apply**, comment:\n")
	fmt.Fprintf(sb, "```\n%s\n```\n", command)
}

// ApplyAuthorizationData lists who may run `schemabot apply` for the planned
// database when PR command authorization is on and the comment's reader may
// not run it, so the plan comment tells them up front whom to ask, and that a
// review approval does not let them run it. Nil means PR command authorization
// is off or the reader may run the apply, and the comment says nothing about
// it.
type ApplyAuthorizationData struct {
	// OperatorPrincipals are the database's own operator teams (org/team) and
	// users.
	OperatorPrincipals []string
	// OtherPrincipals are the deployment-wide and repository admins.
	OtherPrincipals []string
	// DeniedReader is the comment's reader when the apply gate's check ran
	// and denied them, so the comment can say they cannot run the apply. It
	// is empty when the check could not run or had no reader to check; the
	// comment then says only who can, which stays true either way.
	DeniedReader string
}

// writeWhoCanApplyIfApplyOffered writes who may run the apply when the
// footer offers one.
func writeWhoCanApplyIfApplyOffered(sb *strings.Builder, data PlanCommentData) {
	if !data.OffersApply() {
		return
	}
	writeWhoCanApply(sb, data.Database, data.ApplyAuthorization)
}

// writeWhoCanApply writes who may run the apply, directly under the apply
// command it qualifies, so a PR author who cannot run that command reads it
// and whom to ask in the same place. The principals stay a list rather than
// joining the apply sentence, because a database can have many operator teams
// and admins. Principals and the reader render as inline code rather than
// @-mentions: the plan comment is posted on every push, and a mention would
// notify every listed team each time.
func writeWhoCanApply(sb *strings.Builder, database string, auth *ApplyAuthorizationData) {
	if auth == nil {
		return
	}
	operators, others := auth.OperatorPrincipals, auth.OtherPrincipals
	if len(operators) == 0 && len(others) == 0 {
		fmt.Fprintf(sb, "\n🔐 No team or user can run `schemabot apply` for %s yet. Name its `operator_teams` or `operator_users` in the server config.\n", ui.CodeSpan(database))
		return
	}
	fmt.Fprintf(sb, "\n🔐 %s\n", whoCanApplySentence(database, auth.DeniedReader, append(append([]string{}, operators...), others...)))
	if len(operators) > 0 {
		fmt.Fprintf(sb, "- Operators: %s\n", principalList(operators))
	}
	if len(others) > 0 {
		fmt.Fprintf(sb, "- Admins: %s\n", principalList(others))
	}
}

// whoCanApplySentence says who can run the apply and whom to ask, worded for
// what principals holds: teams, users, or both, one or several. A principal in
// org/team form is a team; GitHub logins cannot contain a slash, so anything
// else is a user. A non-empty deniedReader leads the sentence, naming them as
// unable to run the apply.
func whoCanApplySentence(database, deniedReader string, principals []string) string {
	teams, users := 0, 0
	for _, principal := range principals {
		if strings.Contains(principal, "/") {
			teams++
		} else {
			users++
		}
	}
	noun := func(count int, one, many string) string {
		if count == 1 {
			return one
		}
		return many
	}
	var who, ask string
	switch {
	case teams > 0 && users > 0:
		who = noun(teams, "this team", "these teams") + " and " + noun(users, "this user", "these users")
		ask = "Ask one of them to run it:"
	case teams > 0:
		who = noun(teams, "this team", "these teams")
		ask = noun(teams, "Ask a member to run it:", "Ask a member of one of them to run it:")
	default:
		who = noun(users, "this user", "these users")
		ask = noun(users, "Ask them to run it:", "Ask one of them to run it:")
	}
	if deniedReader != "" {
		return fmt.Sprintf("**%s cannot run `schemabot apply` for %s.** Only %s can. %s", ui.CodeSpan(deniedReader), ui.CodeSpan(database), who, ask)
	}
	return fmt.Sprintf("Only %s can run `schemabot apply` for %s. %s", who, ui.CodeSpan(database), ask)
}

// maxListedPrincipals bounds each who-can-apply line, so a database with a
// long allowlist cannot grow a list the comment size budget never trims.
const maxListedPrincipals = 10

// principalList renders principals as inline code, naming at most
// maxListedPrincipals and counting the rest.
func principalList(principals []string) string {
	if len(principals) <= maxListedPrincipals {
		return strings.Join(inlineCodeList(principals), ", ")
	}
	return fmt.Sprintf("%s, and %d more", strings.Join(inlineCodeList(principals[:maxListedPrincipals]), ", "), len(principals)-maxListedPrincipals)
}

// unsafeConsent is what an apply of one plan would confirm with
// --allow-unsafe. The apply instruction states it in the sentence that leads
// into the command, so the reader meets the requirement before copying the
// command rather than after the gate rejects it, and without scrolling back up
// to the sections that explain it.
type unsafeConsent struct {
	findings int
	tables   string
	// primaryOnly is set when the count covers the primary target alone: the
	// flag also consents to whatever unsafe changes the other targets carry,
	// which the comment has no per-target plan to count from.
	primaryOnly bool
	// dropSteps is what to do before the destructive drops among the changes
	// run (see unsafeDropSteps). The instruction numbers them ahead of the
	// consent, so everything the reader must do before applying is one list in
	// the order to do it.
	dropSteps []string
}

// newUnsafeConsent is the consent --allow-unsafe gives to the changes.
func newUnsafeConsent(changes []UnsafeChangeData, databaseType string, isMySQL, primaryOnly bool) unsafeConsent {
	return unsafeConsent{
		findings:    countUnsafeFindings(changes),
		tables:      unsafeChangeTables(changes, databaseType),
		primaryOnly: primaryOnly,
		dropSteps:   unsafeDropSteps(changes, databaseType, isMySQL),
	}
}

// planUnsafeConsent reports what the plan's apply would confirm with
// --allow-unsafe, and false when the flag would not make the apply run: the
// apply needs no consent, or the plan carries a change the engine refuses,
// which fails the apply whatever its flags.
func planUnsafeConsent(data PlanCommentData) (unsafeConsent, bool) {
	if data.AllowUnsafe || data.applyFailsOnRefusedChange() {
		return unsafeConsent{}, false
	}
	return disclosedUnsafeConsent(data)
}

// disclosedUnsafeConsent is what --allow-unsafe consents to on the comment,
// and false when the comment discloses no unsafe change. The flag consents to
// every target's disclosed unsafe changes, not only the reviewed plan's, so
// the instruction counts and names them all.
func disclosedUnsafeConsent(data PlanCommentData) (unsafeConsent, bool) {
	var changes []UnsafeChangeData
	if data.HasUnsafeChanges {
		changes = append(changes, data.UnsafeChanges...)
	}
	changes = append(changes, TargetPlanUnsafeChanges(data.DeploymentDrift)...)
	if len(changes) == 0 {
		return unsafeConsent{}, false
	}
	return newUnsafeConsent(changes, data.DatabaseType, data.IsMySQL, !unsafeCountCoversEveryTarget(data.DeploymentDrift)), true
}

// retryUnsafeConsent is the consent a retry of a refused apply must give
// again, and false when the refused apply gave none. Unlike planUnsafeConsent,
// it counts the changes because the apply carried --allow-unsafe: the retry
// command leaves the flag out, so the reader types it again.
func retryUnsafeConsent(data PlanCommentData) (unsafeConsent, bool) {
	if !data.AllowUnsafe {
		return unsafeConsent{}, false
	}
	return disclosedUnsafeConsent(data)
}

// applyInstructionCarriesDropSteps reports whether the comment's footer offers
// the apply with its --allow-unsafe consent, and so numbers the steps that
// make a destructive drop safe ahead of it. The unsafe warning then leaves
// the steps to the footer. A comment whose footer offers no such apply — one
// paused for confirmation, refused, queued behind a refused environment, or
// waiting on a running apply — keeps them as tips beneath the warning. A
// paused comment that asks for --allow-unsafe again offers its apply-confirm
// with the consent, so it carries them.
func (d PlanCommentData) applyInstructionCarriesDropSteps() bool {
	if d.reasksUnsafeConsent() {
		return true
	}
	if d.IsLocked || d.MemberApplyRefusal != "" || d.applyWithheld || d.waitingOnRunningApply() {
		return false
	}
	_, ok := planUnsafeConsent(d)
	return ok
}

// writeUnsafeConsentCommand leads into a command that requires the operator
// to type the consent flag.
func writeUnsafeConsentCommand(sb *strings.Builder, lead string, consent unsafeConsent, command string) {
	writeConsentCommand(sb, lead, consent.dropSteps, consent.instruction(false), command)
}

// writeConsentCommand renders any prerequisites before the consent instruction.
func writeConsentCommand(sb *strings.Builder, lead string, dropSteps []string, instruction, command string) {
	if len(dropSteps) == 0 {
		fmt.Fprintf(sb, "%s, %s:\n", lead, instruction)
		fmt.Fprintf(sb, "```\n%s\n```\n", command)
		return
	}
	writeUnsafeConsentSteps(sb, lead, dropSteps, instruction, command)
}

// writeUnsafeConsentSteps writes the lead as the heading of a numbered list:
// each drop step, then the consent, with the command indented under it so it
// renders inside the step it belongs to.
func writeUnsafeConsentSteps(sb *strings.Builder, lead string, dropSteps []string, instruction, command string) {
	fmt.Fprintf(sb, "%s:\n", lead)
	for i, step := range dropSteps {
		fmt.Fprintf(sb, "%d. %s.\n", i+1, capitalizeFirst(step))
	}
	fmt.Fprintf(sb, "%d. %s:\n", len(dropSteps)+1, capitalizeFirst(instruction))
	fmt.Fprintf(sb, "   ```\n   %s\n   ```\n", command)
}

// unsafeCountCoversEveryTarget reports whether the unsafe changes the comment
// counts are every one --allow-unsafe would consent to. A single target, or a
// clean rollup, has them all: mirrored targets run the primary plan, and
// independent targets' own plans are counted when they render. A rollup that
// is blocked or could not be computed carries no plan per target, so the
// count is the primary target's alone. Such a rollup also blocks the apply,
// but the apply plans the rollout again, and it can be clean by then.
func unsafeCountCoversEveryTarget(drift *DeploymentDriftData) bool {
	return drift == nil || (drift.Computed && drift.Clean)
}

// instruction is the clause that tells the reader how to apply, lower-cased
// to continue a sentence. Where a change came from is the unsafe warning's to
// say, on the finding itself, so the instruction stays one short clause.
func (c unsafeConsent) instruction(includeFlag bool) string {
	lead := "add `--allow-unsafe`"
	if includeFlag {
		lead = "post this command"
	}
	noun := "unsafe change"
	if c.findings > 1 {
		noun = "unsafe changes"
	}
	if c.primaryOnly {
		return fmt.Sprintf("%s to confirm %d %s on %s, and any the other targets carry", lead, c.findings, noun, c.tables)
	}
	return fmt.Sprintf("%s to confirm %d %s on %s", lead, c.findings, noun, c.tables)
}

// unsafeConsentTablesShown caps how many names the consent sentence lists.
// The unsafe findings above list every one, so the rest are only counted.
const unsafeConsentTablesShown = 2

// unsafeChangeTables names what the unsafe changes touch, each once,
// comma-separated, the destructive drops' names first so a capped list never
// hides a dropped table behind the count, then the rest in first-appearance
// order: a table by its code span and a
// VSchema by its namespace. The names match the ones the unsafe findings list
// above uses, so the reader can match one to the other. Which targets and
// shards each change runs on is the findings list's to say, so the consent
// sentence stays one short clause however wide the rollout. Past
// unsafeConsentTablesShown the rest are counted, unless naming the one left
// over is as short as counting it.
func unsafeChangeTables(changes []UnsafeChangeData, databaseType string) string {
	drops, rest := splitDestructiveDrops(changes, databaseType)
	seen := make(map[string]bool, len(changes))
	var names []string
	for _, c := range append(drops, rest...) {
		name := unsafeConsentName(c)
		if seen[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	if len(names) > unsafeConsentTablesShown+1 {
		hidden := len(names) - unsafeConsentTablesShown
		names = append(names[:unsafeConsentTablesShown:unsafeConsentTablesShown], fmt.Sprintf("%d more", hidden))
	}
	return ui.JoinWithAnd(names)
}

func unsafeConsentName(c UnsafeChangeData) string {
	if c.VSchemaNamespace != "" {
		return ui.CodeSpan(c.VSchemaNamespace) + " VSchema"
	}
	return ui.CodeSpan(c.Table)
}

// attributionStillActionable reports whether the attributed-changes
// disclosure still informs a choice this comment's reader holds. The plan
// comment offers the apply command, and a locked comment downgraded to manual
// confirmation pauses for apply-confirm — both readers can still merge the
// owning pull request and re-plan instead of applying. Once the locked
// comment is applying automatically, that re-plan alternative is gone and the
// operator consented to the destruction through --allow-unsafe, so the
// disclosure is omitted. That holds for every attributed table because the
// unsafe gate reads the same set the attribution does, a divergent shard's
// drops included (PlanResponse.UnsafeChanges walks the shard rows), so no
// attributed destruction reaches an automatic apply without consent having
// been solicited for it.
func attributionStillActionable(data PlanCommentData) bool {
	return !data.IsLocked || data.PendingManualConfirmation
}

// writeAttributedChanges writes the section for destructive changes to tables
// that stored task history attributes to another pull request. SchemaBot plans
// a full diff of the pull request's schema files against the live database, so
// what an unmerged pull request already applied reads as something this pull
// request wants gone. Reconciling the database to the declared schema is the
// operator's call to make; what the comment owes them is the attribution they
// cannot see from the DDL alone.
//
// A table is listed only when one of its planned changes undoes what the owner
// did to it (UndoesAttributedWork); the notice names the table and the owner,
// and the plan's own findings say which column or index is at stake.
func writeAttributedChanges(sb *strings.Builder, changes []AttributedChangeData) {
	var tables []string
	byTable := map[string][]AttributedChangeData{}
	for _, d := range changes {
		if _, seen := byTable[d.Table]; !seen {
			tables = append(tables, d.Table)
		}
		byTable[d.Table] = append(byTable[d.Table], d)
	}
	n := len(tables)
	fmt.Fprintf(sb, glyph.Attention+" **Check before applying**: %d %s SchemaBot cannot attribute to this PR\n", n, pluralize("destructive change", n))
	for _, table := range tables {
		owners := byTable[table]
		if slices.ContainsFunc(owners, func(d AttributedChangeData) bool { return d.Unresolved }) {
			fmt.Fprintf(sb, "- %s: ownership could not be established. See server logs\n", ui.CodeSpan(table))
			continue
		}
		// The owners named are the open pull requests whose work the plan
		// undoes, which need not include the last one to change the table: a
		// later change from a pull request that has since closed leaves no
		// open claim and is passed over.
		refs := make([]string, len(owners))
		for i, d := range owners {
			refs[i] = caller.PullRequestMarkdownLink(d.Repository, d.PullRequest)
		}
		if len(refs) == 1 {
			fmt.Fprintf(sb, "- %s: changed by %s, which is still open\n", ui.CodeSpan(table), refs[0])
			continue
		}
		fmt.Fprintf(sb, "- %s: changed by %s, which are still open\n", ui.CodeSpan(table), ui.JoinWithAnd(refs))
	}
	sb.WriteString("\nA plan diffs this PR's schema files against the live database, so what another PR applied before merging reads here as something to remove. If that is not what you intend, merge that PR, or bring this PR's schema files up to date with it, then re-plan.\n\n")
}

// appendTargetFlag appends the --target flag to a pasteable command hint when
// the comment was narrowed to one rollout member.
func appendTargetFlag(command, target string) string {
	if target == "" {
		return command
	}
	return fmt.Sprintf("%s --target %s", command, target)
}

// AppendShardFlags appends one --shard flag per shard to a pasteable command
// hint when the comment was narrowed to some shards. Each value is bound with
// `=`, so a shard named `-80` stays the shard rather than reading as a flag.
func AppendShardFlags(command string, shards []string) string {
	if len(shards) == 0 {
		return command
	}
	return command + " --shard=" + strings.Join(shards, ",")
}

// appendNarrowingFlags appends the --target and --shard flags a narrowed
// comment's pasteable command has to carry.
func appendNarrowingFlags(command, target string, shards []string) string {
	return AppendShardFlags(appendTargetFlag(command, target), shards)
}

// writeNarrowedApplyFinish tells the operator of a plan narrowed to some
// shards that its apply changes those shards alone, and which apply finishes
// the change on the rest: the same apply without --shard, which keeps the
// plan's database, target and tenant.
func writeNarrowedApplyFinish(sb *strings.Builder, data PlanCommentData) {
	if len(data.Shards) == 0 {
		return
	}
	finish := AppendTenantFlag(appendTargetFlag(appendDatabaseFlag(fmt.Sprintf("schemabot apply -e %s", data.Environment), data.ScopedDatabase), data.Target), data.Tenant)
	fmt.Fprintf(sb, "This apply changes only the shards named above. To finish the change on every other shard, comment %s after it completes.\n", ui.CodeSpan(finish))
}

// writePlanMetadata writes the metadata line for plan comments.
// Schema name (the schema directory) is shown for MySQL. Vitess uses keyspace headers instead.
func writePlanMetadata(sb *strings.Builder, data PlanCommentData) {
	parts := []string{fmt.Sprintf("**Database**: %s", ui.CodeSpan(data.Database))}
	parts = append(parts, fmt.Sprintf("**Type**: `%s`", schemaChangePlanDatabaseTypeLabel(data.DatabaseType, data.IsMySQL)))
	if data.IsMySQL && data.SchemaName != "" {
		parts = append(parts, fmt.Sprintf("**Schema Name**: %s", ui.CodeSpan(data.SchemaName)))
	}
	if data.Target != "" {
		parts = append(parts, fmt.Sprintf("**Target**: %s", ui.CodeSpan(data.Target)))
	}
	if len(data.Shards) > 0 {
		spans := make([]string, len(data.Shards))
		for i, shard := range data.Shards {
			spans[i] = ui.CodeSpan(shard)
		}
		parts = append(parts, fmt.Sprintf("**Shards**: %s", strings.Join(spans, ", ")))
	}
	if data.Tenant != "" {
		parts = append(parts, fmt.Sprintf("**Tenant**: %s", ui.CodeSpan(data.Tenant)))
	}
	fmt.Fprintf(sb, "%s\n", strings.Join(parts, " | "))
}

func writePlanAttribution(sb *strings.Builder, data PlanCommentData) {
	requestedAt := currentTimestamp()
	if !data.RequestedAt.IsZero() {
		requestedAt = data.RequestedAt.UTC().Format("2006-01-02 15:04:05 UTC")
	}
	writeAttributionLineAt(sb, "Requested", data.RequestedBy, requestedAt, planCommitSuffix(data.Repository, data.HeadSHA))
}

func planCommitSuffix(repository, sha string) string {
	if sha == "" {
		return ""
	}
	return fmt.Sprintf(" · planned from %s", formatCommitRef(repository, sha))
}

func formatCommitRef(repository, sha string) string {
	short := shortSHA(sha)
	if repository == "" {
		return fmt.Sprintf("`%s`", short)
	}
	return fmt.Sprintf("[`%s`](https://github.com/%s/commit/%s)", short, repository, sha)
}

func shortSHA(sha string) string {
	if len(sha) <= 7 {
		return sha
	}
	return sha[:7]
}

// writeOptions writes the options line if any options are enabled.
func writeOptions(sb *strings.Builder, data PlanCommentData) {
	writeOptionsLine(sb, data.DeferCutover, data.SkipRevert)
}

// writeOptionsLine writes the options an operator chose for an apply, if any.
// The plan, apply, and progress comments all write it through here, so an
// option reads the same from the plan through the apply and none is dropped
// along the way.
func writeOptionsLine(sb *strings.Builder, deferCutover, skipRevert bool) {
	var opts []string
	if deferCutover {
		opts = append(opts, "⏸️ Defer Cutover")
	}
	if skipRevert {
		opts = append(opts, "⏩ Skip Revert")
	}
	if len(opts) > 0 {
		fmt.Fprintf(sb, "\n**Options**: %s\n", strings.Join(opts, " | "))
	}
}

// countChanges counts a plan's DDL statements and its keyspace-level updates:
// each keyspace whose VSchema changes or whose only work is a finalize. A
// finalize beside DDL is part of that DDL's work, so it adds nothing.
func countChanges(changes []KeyspaceChangeData) (totalStatements, keyspaceUpdates int) {
	for _, ks := range changes {
		totalStatements += keyspaceStatementCount(ks)
		if ks.VSchemaChanged || finalizeIsOnlyWork(ks) {
			keyspaceUpdates++
		}
	}
	return
}

// countKeyspaceUpdates counts the summary's keyspace-level labels: the VSchema
// updates, and the keyspaces whose only work is a finalize.
func countKeyspaceUpdates(changes []KeyspaceChangeData) (vschemaUpdates, finalizes int) {
	for _, ks := range changes {
		switch {
		case ks.VSchemaChanged:
			vschemaUpdates++
		case finalizeIsOnlyWork(ks):
			finalizes++
		}
	}
	return
}

// finalizeIsOnlyWork reports whether a keyspace's only work is the finalize
// the engine asked for: no DDL and no VSchema change to show beside it.
func finalizeIsOnlyWork(ks KeyspaceChangeData) bool {
	return ks.Finalize && !ks.VSchemaChanged && keyspaceStatementCount(ks) == 0
}

// keyspaceStatementCount counts a keyspace's DDL statements for the summary and
// the no-changes short-circuit.
func keyspaceStatementCount(ks KeyspaceChangeData) int {
	return len(keyspaceStatements(ks))
}

// keyspaceStatements returns the DDL statements the plan comment renders for a
// keyspace, which is the set every summary count walks. A sharded keyspace
// renders its per-shard changes, so those are authoritative: the collapsed
// namespace-level Statements can omit a statement confined to one shard, and
// counting from them would drop it from the summary while the DDL block shows
// it. The per-shard statements are deduplicated in first-seen order so a
// uniform change across shards counts once, as it renders once.
func keyspaceStatements(ks KeyspaceChangeData) []string {
	if len(ks.Shards) == 0 {
		return ks.Statements
	}
	seen := make(map[string]struct{})
	var statements []string
	for _, sh := range ks.Shards {
		for _, stmt := range sh.Statements {
			if _, dup := seen[stmt]; !dup {
				seen[stmt] = struct{}{}
				statements = append(statements, stmt)
			}
		}
	}
	return statements
}

func writePlanSummary(sb *strings.Builder, data PlanCommentData, totalStatements, keyspaceUpdates int) {
	totalChanges := totalStatements + keyspaceUpdates
	if totalChanges == 0 {
		// A plan that runs nothing but refuses a schema file is not up to
		// date: Cannot apply above already says what blocks it, and there is
		// no statement to count.
		if len(data.BlockedChanges) == 0 {
			writeNoChangesDetected(sb, data)
			sb.WriteString("\n")
		}
		writeIgnoredNamespaces(sb, data.IgnoredNamespaces)
		writeExemptTables(sb, data.ExemptTables, data.Environment)
		writeUnmatchedDropTables(sb, data)
		return
	}

	text := planSummaryText(data, totalStatements)
	if data.summaryRollout != nil {
		text += " · " + rolloutScope(data.summaryRollout)
		changing := changingTargetCount(data.summaryRollout)
		if limit := presentation.LimitPhrase(changing, data.summaryRolloutOperations, data.OperationsAtOnce); limit != "" {
			text += ", " + limit
		}
	}
	if shards, operations := plannedShardWork(data.Changes, data.DatabaseType); shards > 0 {
		if limit := presentation.LimitPhrase(shards, operations, data.OperationsAtOnce); limit != "" {
			text += fmt.Sprintf(" · %d %s, %s", shards, pluralize("shard", shards), limit)
		}
	}
	fmt.Fprintf(sb, "📋 **Plan**: %s\n\n", text)

	// Disclosed directly under the plan summary so the exclusion reads as
	// part of the plan result: what was counted, then what was withheld,
	// then which drop_tables entries planned nothing.
	writeIgnoredNamespaces(sb, data.IgnoredNamespaces)
	writeExemptTables(sb, data.ExemptTables, data.Environment)
	writeUnmatchedDropTables(sb, data)
	writeRollbackBlockers(sb, data.shownRollbackBlockers(), len(data.BlockedChanges) == 0)
}

// shownRollbackBlockers is the rollback blockers the plan reports. A rollout
// plan reports none: rollback is refused for an environment with more than
// one target whatever was saved, so naming tables as the reason would point
// the reader at the wrong cause. The blockers also describe the primary
// target alone.
func (d PlanCommentData) shownRollbackBlockers() []RollbackBlockersData {
	if d.DeploymentDrift != nil {
		return nil
	}
	return d.RollbackBlockers
}

// writeRollbackBlockers renders, per namespace, that an apply of the plan
// cannot be rolled back and which tables are why. No-op when every changed
// namespace's current schema was saved, which is the ordinary case. The
// table names come from the target's catalog and the reasons are engine
// prose, so each is escaped for markdown. applies is false when the plan has
// a change the engine refuses (presentation.RollbackNotCaptured).
func writeRollbackBlockers(sb *strings.Builder, groups []RollbackBlockersData, applies bool) {
	for _, group := range groups {
		if len(group.Tables) == 0 {
			continue
		}
		fmt.Fprintf(sb, glyph.Attention+" %s\n\n", presentation.RollbackNotCaptured(ui.CodeSpan(group.Namespace), applies))
		shown, more := presentation.RollbackBlockersShown(len(group.Tables))
		for _, table := range group.Tables[:shown] {
			fmt.Fprintf(sb, "- %s: %s\n", ui.CodeSpan(table.Table), exemptReason(table.Reason))
		}
		if more > 0 {
			fmt.Fprintf(sb, "- %s\n", presentation.RollbackBlockersMore(more))
		}
		sb.WriteString("\n")
	}
}

// summarizeRollout makes s the summary of data's rollout: the union of every
// target's changes and refusals, the rollout it covers, and how many
// operations its apply would run (plannedRolloutOperations).
func (s *PlanCommentData) summarizeRollout(data PlanCommentData) {
	s.Changes = combinedTargetPlanChanges(data)
	s.BlockedChanges = rolloutBlockedChanges(data)
	s.summaryRollout = data.DeploymentDrift
	s.summaryRolloutOperations = plannedRolloutOperations(data)
}

// rolloutBlockedChanges is the primary plan's refusals plus the refusals with
// no statement, such as a schema file a target could not plan, that another
// target's group carries beyond the primary's. A refused statement is already
// counted from the combined changes, so only the refusals with no statement
// are added, each table counted at the most any one target refuses in total,
// as the CLI counts them. A table the primary refuses only for a statement
// still gains another target's refused file. A reason not yet named takes the
// added count first, so each reason a target gives reaches Cannot apply.
func rolloutBlockedChanges(data PlanCommentData) []BlockedChangeData {
	out := slices.Clone(data.BlockedChanges)
	counted := make(map[[2]string]int, len(out))
	named := make(map[blockedReasonKey]bool, len(out))
	for _, bc := range out {
		counted[blockedTableKey(bc)] += bc.WithoutStatement
		named[reasonKey(bc)] = true
	}
	for _, g := range data.DeploymentDrift.Plans {
		var tables [][2]string
		refusals := make(map[[2]string][]BlockedChangeData)
		refused := make(map[[2]string]int)
		for _, bc := range g.BlockedChanges {
			if bc.WithoutStatement == 0 {
				continue
			}
			key := blockedTableKey(bc)
			if _, seen := refusals[key]; !seen {
				tables = append(tables, key)
			}
			refusals[key] = append(refusals[key], bc)
			refused[key] += bc.WithoutStatement
		}
		for _, key := range tables {
			extra := refused[key] - counted[key]
			if extra <= 0 {
				continue
			}
			counted[key] = refused[key]
			entries := refusals[key]
			slices.SortStableFunc(entries, func(a, b BlockedChangeData) int {
				return cmp.Compare(boolRank(named[reasonKey(a)]), boolRank(named[reasonKey(b)]))
			})
			for _, bc := range entries {
				if extra == 0 {
					break
				}
				bc.WithoutStatement = min(bc.WithoutStatement, extra)
				extra -= bc.WithoutStatement
				named[reasonKey(bc)] = true
				out = append(out, bc)
			}
		}
	}
	return out
}

// blockedReasonKey is a refusal's table, keyed as blockedTableKey keys it,
// and its reason.
type blockedReasonKey struct {
	table  [2]string
	reason string
}

func reasonKey(bc BlockedChangeData) blockedReasonKey {
	return blockedReasonKey{table: blockedTableKey(bc), reason: bc.Reason}
}

// boolRank orders false before true.
func boolRank(b bool) int {
	if b {
		return 1
	}
	return 0
}

// blockedTableKey keys a refusal by its namespace and its table's own name,
// without the namespace qualifier its target's list may have added, so one
// table reads as one whichever target's list names it.
func blockedTableKey(bc BlockedChangeData) [2]string {
	if bc.Namespace == "" {
		return [2]string{"", bc.Table}
	}
	return [2]string{bc.Namespace, strings.TrimPrefix(bc.Table, bc.Namespace+".")}
}

// plannedRolloutOperations counts the operations an apply of data's rollout
// would run on its targets that have work. A target runs one operation for its
// whole plan, and a sharded target one per table on each of its shards with
// work (plannedShardWork), so a rollout across sharded targets has more
// operations than targets for the limit to hold back.
func plannedRolloutOperations(data PlanCommentData) int {
	if data.DeploymentDrift == nil {
		return 0
	}
	operations := 0
	for _, g := range data.DeploymentDrift.Plans {
		if g.Empty() {
			continue
		}
		perTarget := 1
		if _, shardOperations := plannedShardWork(targetPlanChanges(g, data), data.DatabaseType); shardOperations > 0 {
			perTarget = shardOperations
		}
		operations += perTarget * len(g.Members)
	}
	return operations
}

// plannedShardWork counts a sharded plan's shards that have work and the
// operations an apply would run on them. The apply runs one operation per
// table on each shard, however many statements that table's change has, so
// statements are counted by the distinct table each names. A statement the
// dialect's parser cannot name a table for counts as an operation of its own,
// which can only overstate the work the limit holds back. Both are zero for a
// plan with no sharded keyspace.
func plannedShardWork(changes []KeyspaceChangeData, databaseType string) (shards, operations int) {
	parser, parserErr := ddl.ParserForDialect(schema.DialectForDatabaseType(databaseType))
	if parserErr != nil {
		slog.Warn("plan summary cannot classify shard statements; it will count one operation per statement for the operation limit",
			"database_type", databaseType, "error", parserErr)
	}
	for _, ks := range changes {
		for _, sh := range ks.Shards {
			if sh.Satisfied || len(sh.Statements) == 0 {
				continue
			}
			shards++
			operations += shardTableCount(parser, ks.Keyspace, sh)
		}
	}
	return shards, operations
}

// shardTableCount is how many tables one shard's planned statements change,
// the operations an apply runs on that shard. With no parser, or for a
// statement the parser names no table for, each statement counts as one.
func shardTableCount(parser ddl.StatementParser, keyspace string, sh KeyspaceShardChange) int {
	if parser == nil {
		return len(sh.Statements)
	}
	tables := make(map[string]bool, len(sh.Statements))
	unnamed := 0
	for _, stmt := range sh.Statements {
		_, table, err := parser.Classify(stmt)
		if err != nil {
			slog.Debug("plan summary could not classify a shard statement; it counts as one operation for the operation limit",
				"keyspace", keyspace, "shard", sh.Shard, "error", err)
			unnamed++
			continue
		}
		if table == "" {
			slog.Debug("plan summary found no table in a shard statement; it counts as one operation for the operation limit",
				"keyspace", keyspace, "shard", sh.Shard)
			unnamed++
			continue
		}
		tables[table] = true
	}
	return len(tables) + unnamed
}

// planSummaryText renders what a plan would do as the plan summary counts it,
// e.g. "**2** alters, **1** vschema update", from the plan's changes and its
// counted statements.
func planSummaryText(data PlanCommentData, totalStatements int) string {
	parts := ui.PlanSummaryParts(planCounts(data), totalStatements, true)
	vschemaUpdates, finalizes := countKeyspaceUpdates(data.Changes)
	if vschemaUpdates > 0 && !data.IsMySQL {
		parts = append(parts, fmt.Sprintf("**%d** vschema %s", vschemaUpdates, pluralize("update", vschemaUpdates)))
	}
	if finalizes > 0 {
		parts = append(parts, fmt.Sprintf("**%d** %s to finalize", finalizes, pluralize("keyspace", finalizes)))
	}
	if len(parts) == 0 {
		// Fallback for unrecognized statement types
		return fmt.Sprintf("%d DDL %s", totalStatements, pluralize("statement", totalStatements))
	}
	return strings.Join(parts, ", ")
}

// writeIgnoredNamespaces renders the ignore_namespaces disclosure line. No-op
// when nothing was excluded, so plans from repos without the config render
// unchanged.
func writeIgnoredNamespaces(sb *strings.Builder, ignored []string) {
	if len(ignored) == 0 {
		return
	}
	quoted := make([]string, len(ignored))
	for i, ns := range ignored {
		quoted[i] = ui.CodeSpan(ns)
	}
	fmt.Fprintf(sb, glyph.Info+" Namespaces excluded from this plan by `ignore_namespaces`: %s\n\n", strings.Join(quoted, ", "))
}

// exemptTablesInlineLimit caps how many exempt table names render inline in
// the disclosure. Beyond it the names read as a wall standing above the plan
// they annotate, so the disclosure leads with its count and folds the names
// into a collapsed block. The count rides on the visible line either way: a
// reviewer has to be able to see that the plan withheld tables, and how many,
// without opening anything.
const exemptTablesInlineLimit = 5

// writeExemptTables renders a disclosure line for the live tables no schema
// file declares that the plan leaves in place rather than dropping, so a
// reviewer can tell an exempted table from a declared one. Namespaces that
// exempt the same tables for the same reason share one line. No-op when
// nothing was exempted, which is the ordinary case.
func writeExemptTables(sb *strings.Builder, groups []ExemptTablesData, environment string) {
	for _, run := range groupExemptNamespaces(groups) {
		writeExemptTablesGroup(sb, run, "", environment)
	}
}

// groupExemptNamespaces gathers the namespaces that exempt the same tables for
// the same reason, so each run renders as one disclosure.
func groupExemptNamespaces(groups []ExemptTablesData) [][]ExemptTablesData {
	return presentation.GroupExemptNamespaces(groups, func(g ExemptTablesData) (string, []string) {
		return g.Reason, g.Tables
	})
}

// writeExemptTablesGroup renders the exempt-table disclosure shared by a run of
// namespaces that exempt the same tables for the same reason, naming the
// environment when the caller breaks the disclosure down per environment
// (heading), and passing the plan's environment to the wording that depends on
// it. The namespace and table names come from the target's catalog and the
// reason is engine prose, so each is escaped for the surface it lands on:
// markdown inline, HTML inside the <summary> of the collapsed form.
func writeExemptTablesGroup(sb *strings.Builder, run []ExemptTablesData, env, environment string) {
	group := run[0]
	if len(group.Tables) == 0 {
		return
	}
	namespaces := make([]string, len(run))
	for i, g := range run {
		namespaces[i] = g.Namespace
	}
	shown, more := presentation.ExemptTableNames(group.Tables)
	names := strings.Join(inlineCodeList(shown), ", ")
	if more > 0 {
		names += fmt.Sprintf(", and %d more", more)
	}

	cause := presentation.ExemptTablesCause(group.Reason)
	if len(group.Tables) <= exemptTablesInlineLimit {
		prefix, noun := "", "Tables"
		if env != "" {
			prefix, noun = fmt.Sprintf("**%s**: ", capitalizeFirst(env)), "tables"
		}
		fmt.Fprintf(sb, glyph.Info+" %s%s in %s %s: %s\n\n",
			prefix, noun, presentation.ExemptNamespacesLabel(namespaces, ui.CodeSpan), exemptCauseMarkdown(cause), names)
		if cause.UnmanagedNamespace {
			fmt.Fprintf(sb, "%s\n\n", presentation.UnmanagedNamespaceAction(group.Namespace, environment, ui.CodeSpan))
		}
		if presentation.ExemptNamespacesUnnamed(namespaces) {
			fmt.Fprintf(sb, "<details>\n<summary>All %d namespaces</summary>\n\n%s\n\n</details>\n\n",
				len(namespaces), strings.Join(inlineCodeList(namespaces), ", "))
		}
		return
	}

	// GitHub renders <summary> content as HTML, not markdown, so the folded
	// header names the namespace in a <code> tag and escapes as HTML.
	prefix := ""
	if env != "" {
		prefix = fmt.Sprintf("<b>%s</b>: ", html.EscapeString(capitalizeFirst(env)))
	}
	body := names
	if presentation.ExemptNamespacesUnnamed(namespaces) {
		body = "Namespaces: " + strings.Join(inlineCodeList(namespaces), ", ") + "\n\nTables: " + names
	}
	if cause.UnmanagedNamespace {
		body += "\n\n" + presentation.UnmanagedNamespaceAction(group.Namespace, environment, ui.CodeSpan)
	}
	fmt.Fprintf(sb, "<details>\n<summary>"+glyph.Info+" %s%d tables in %s %s</summary>\n\n%s\n\n</details>\n\n",
		prefix, len(group.Tables), presentation.ExemptNamespacesLabel(namespaces, summaryCode),
		exemptCauseHTML(cause), body)
}

// exemptCauseMarkdown renders why tables were exempted as markdown, with the
// setting that caused it in code and an engine reason SchemaBot has no
// wording for escaped as prose.
func exemptCauseMarkdown(cause presentation.ExemptCause) string {
	text := cause.Text
	if cause.Setting != "" {
		text += " " + ui.CodeSpan(cause.Setting)
	}
	if cause.Unrecognized != "" {
		text += " (" + escapeProse(presentation.InlineError(cause.Unrecognized)) + ")"
	}
	return text
}

// exemptCauseHTML renders why tables were exempted for a <summary>, which
// GitHub renders as HTML rather than markdown. An engine reason SchemaBot has
// no wording for is escaped as HTML with its mentions written as code, as the
// markdown form writes them.
func exemptCauseHTML(cause presentation.ExemptCause) string {
	text := html.EscapeString(cause.Text)
	if cause.Setting != "" {
		text += " <code>" + html.EscapeString(cause.Setting) + "</code>"
	}
	if cause.Unrecognized != "" {
		text += " (" + codeMentionTags(html.EscapeString(presentation.InlineError(cause.Unrecognized))) + ")"
	}
	return text
}

// hasExemptTables reports whether writeExemptTables would render anything for
// these groups. It counts tables rather than groups, so a namespace entry
// that carries no tables does not earn the disclosure its spacing.
func hasExemptTables(groups []ExemptTablesData) bool {
	for _, group := range groups {
		if len(group.Tables) > 0 {
			return true
		}
	}
	return false
}

func exemptReason(reason string) string {
	return escapeProse(presentation.InlineError(reason))
}

// writeMultiEnvExemptTables renders the exempt-table disclosure for the
// all-environments-clean path, where no per-environment sections exist to
// carry it. When every environment exempted the same tables it renders the
// shared lines once; otherwise one set of lines per environment, since the
// live tables can differ per environment.
func writeMultiEnvExemptTables(sb *strings.Builder, data MultiEnvPlanCommentData) {
	if !multiEnvHasExemptTables(data) {
		return
	}
	first := planExemptTables(data, data.Environments[0])
	identical := true
	for _, env := range data.Environments[1:] {
		if !slices.EqualFunc(planExemptTables(data, env), first, exemptTablesEqual) {
			identical = false
			break
		}
	}
	if identical {
		writeExemptTables(sb, first, "")
		return
	}
	for _, env := range data.Environments {
		for _, run := range groupExemptNamespaces(planExemptTables(data, env)) {
			writeExemptTablesGroup(sb, run, env, env)
		}
	}
}

// writeMultiEnvLint writes the environments' lint findings on a comment where
// no environment has work. Environments that raised the same findings share
// one section; otherwise each environment's findings sit under its name.
func writeMultiEnvLint(sb *strings.Builder, data MultiEnvPlanCommentData, budget *ddlBlockBudget) {
	first := multiEnvPlanLint(data, data.Environments[0])
	identical := true
	for _, env := range data.Environments[1:] {
		if !slices.EqualFunc(multiEnvPlanLint(data, env), first, sameAttributedLintFinding) {
			identical = false
			break
		}
	}
	if identical {
		writeLintViolationsWithin(sb, first, budget, multiEnvPlanCommand(data, data.Environments[0]))
		return
	}
	for _, env := range data.Environments {
		if lint := multiEnvPlanLint(data, env); len(lint) > 0 {
			fmt.Fprintf(sb, "**%s**\n\n", capitalizeFirst(env))
			writeLintViolationsWithin(sb, lint, budget, multiEnvPlanCommand(data, env))
		}
	}
}

// AnyEnvHasLintFindings reports whether any environment's plan raised a lint
// finding, on its primary target or on another target of its rollout. A
// finding is advisory and never blocks an apply, but a comment that carries
// one has something for the reader to act on.
func AnyEnvHasLintFindings(data MultiEnvPlanCommentData) bool {
	for _, plan := range data.Plans {
		if plan != nil && len(planLint(*plan)) > 0 {
			return true
		}
	}
	return false
}

// multiEnvPlanCommand is the CLI plan that lists every one of an
// environment's lint findings.
func multiEnvPlanCommand(data MultiEnvPlanCommentData, env string) string {
	cliName := ""
	if plan := data.Plans[env]; plan != nil {
		cliName = plan.CLIName
	}
	return planCommandFor(cliName, env)
}

// multiEnvPlanLint returns one environment's lint findings, or nil when that
// environment has no plan.
func multiEnvPlanLint(data MultiEnvPlanCommentData, env string) []LintViolationData {
	plan, ok := data.Plans[env]
	if !ok || plan == nil {
		return nil
	}
	return planLint(*plan)
}

// sameAttributedLintFinding reports whether two findings say the same thing
// about the same targets.
func sameAttributedLintFinding(a, b LintViolationData) bool {
	return sameLintFinding(a, b) && slices.Equal(a.Targets, b.Targets) && a.TotalTargets == b.TotalTargets
}

// multiEnvHasExemptTables reports whether any environment's plan exempted
// tables, so callers can decide whether the disclosure (and its spacing)
// renders at all.
func multiEnvHasExemptTables(data MultiEnvPlanCommentData) bool {
	for _, env := range data.Environments {
		if hasExemptTables(planExemptTables(data, env)) {
			return true
		}
	}
	return false
}

// planExemptTables returns the exempt tables for one environment, or nil when
// that environment has no plan (for example, it failed to plan).
func planExemptTables(data MultiEnvPlanCommentData, env string) []ExemptTablesData {
	plan, ok := data.Plans[env]
	if !ok || plan == nil {
		return nil
	}
	return plan.ExemptTables
}

func exemptTablesEqual(a, b ExemptTablesData) bool {
	return a.Namespace == b.Namespace && a.Reason == b.Reason && slices.Equal(a.Tables, b.Tables)
}

// writeUnmatchedDropTables renders one line per drop_tables entry the plan
// reports as naming no live table, naming the first entries of a long list
// and counting the rest. A rollout plan, one with a deployment rollup, says
// no target has the table, since its entries are the ones no target matched.
// The entry comes from the repository's config, so it renders as inline code
// whatever characters it holds. No-op when every entry matched, which is the
// ordinary case.
func writeUnmatchedDropTables(sb *strings.Builder, data PlanCommentData) {
	writeUnmatchedDropTableLines(sb, data.shownUnmatchedDropTables(), data.DeploymentDrift != nil)
}

// writeUnmatchedDropTableLines renders the unmatched entries, saying no
// target has the table when rollout is set.
func writeUnmatchedDropTableLines(sb *strings.Builder, entries []string, rollout bool) {
	shown, more := presentation.UnmatchedDropTableEntries(entries)
	for _, entry := range shown {
		fmt.Fprintf(sb, glyph.Attention+" %s\n\n", presentation.UnmatchedDropTablesEntry("`drop_tables`", ui.CodeSpan(entry), rollout))
	}
	if more > 0 {
		fmt.Fprintf(sb, glyph.Attention+" %s\n\n", presentation.UnmatchedDropTablesMore("`drop_tables`", more, rollout))
	}
}

// shownUnmatchedDropTables is the unmatched drop_tables entries the plan
// reports. A rollout plan reports the entries no target matched: the plan's
// own list describes the primary target alone, while every other target is
// planned with the same list and can drop a table it still has, so a line
// saying the entry drops nothing could sit beside that target's DROP and tell
// the reader to remove the entry the drop depends on.
func (d PlanCommentData) shownUnmatchedDropTables() []string {
	if d.DeploymentDrift != nil {
		return d.DeploymentDrift.UnmatchedDropTables
	}
	return d.UnmatchedDropTables
}

// writeMultiEnvUnmatchedDropTables renders the unmatched drop_tables lines for
// the all-environments-clean path, where no per-environment sections exist to
// carry them. RenderMultiEnvPlanComment has already narrowed every plan to the
// entries no environment matched, so the environments agree and the lines
// render once. When any environment is a rollout, the lines say no target
// has the table: an entry no environment matched is unmatched on every
// target of every environment, so the sentence holds whichever environment
// is listed first.
func writeMultiEnvUnmatchedDropTables(sb *strings.Builder, data MultiEnvPlanCommentData) {
	var entries []string
	rollout := false
	for _, env := range data.Environments {
		plan := data.Plans[env]
		if plan == nil {
			continue
		}
		if entries == nil {
			entries = plan.shownUnmatchedDropTables()
		}
		rollout = rollout || plan.DeploymentDrift != nil
	}
	writeUnmatchedDropTableLines(sb, entries, rollout)
}

// multiEnvHasUnmatchedDropTables reports whether any environment's plan has a
// drop_tables entry that names no table.
func multiEnvHasUnmatchedDropTables(data MultiEnvPlanCommentData) bool {
	for _, env := range data.Environments {
		if plan := data.Plans[env]; plan != nil && len(plan.shownUnmatchedDropTables()) > 0 {
			return true
		}
	}
	return false
}

// withUnmatchedDropTablesInEveryPlan copies plans with each one's unmatched
// drop_tables entries narrowed to those every environment's plan reports, so
// no section tells the reader to remove an entry another environment still
// drops a table for (see presentation.UnmatchedDropTablesInEveryPlan). A
// rollout plan takes part with the entries no target of it matched.
func withUnmatchedDropTablesInEveryPlan(data MultiEnvPlanCommentData) map[string]*PlanCommentData {
	var lists [][]string
	for _, env := range data.Environments {
		switch plan := data.Plans[env]; {
		case data.Errors[env] != "":
			// A failed plan says nothing about which tables its target has.
			lists = append(lists, nil)
		case plan != nil:
			lists = append(lists, plan.shownUnmatchedDropTables())
		}
	}
	common := presentation.UnmatchedDropTablesInEveryPlan(lists)
	narrowed := make(map[string]*PlanCommentData, len(data.Plans))
	for env, plan := range data.Plans {
		if plan == nil {
			narrowed[env] = nil
			continue
		}
		copied := *plan
		copied.UnmatchedDropTables = common
		// A rollout's section reads its own list, so it is narrowed too, on
		// a copy that leaves the caller's data untouched.
		if plan.DeploymentDrift != nil {
			drift := *plan.DeploymentDrift
			drift.UnmatchedDropTables = common
			copied.DeploymentDrift = &drift
		}
		narrowed[env] = &copied
	}
	return narrowed
}

// multiEnvHasIgnoredNamespaces reports whether any environment's plan excluded
// namespaces, so callers can decide whether the disclosure (and its spacing)
// renders at all.
func multiEnvHasIgnoredNamespaces(data MultiEnvPlanCommentData) bool {
	for _, env := range data.Environments {
		if plan, ok := data.Plans[env]; ok && plan != nil && len(plan.IgnoredNamespaces) > 0 {
			return true
		}
	}
	return false
}

// writeMultiEnvIgnoredNamespaces renders the ignore_namespaces disclosure for
// the all-environments-clean path, where no per-environment sections exist to
// carry it. When every environment excluded the same namespaces it renders the
// single shared line; otherwise one line per environment, since entries can
// resolve differently per environment.
func writeMultiEnvIgnoredNamespaces(sb *strings.Builder, data MultiEnvPlanCommentData) {
	anyIgnored := false
	identical := true
	var first []string
	for i, env := range data.Environments {
		var ignored []string
		if plan, ok := data.Plans[env]; ok && plan != nil {
			ignored = plan.IgnoredNamespaces
		}
		if len(ignored) > 0 {
			anyIgnored = true
		}
		if i == 0 {
			first = ignored
		} else if !slices.Equal(ignored, first) {
			identical = false
		}
	}
	if !anyIgnored {
		return
	}
	if identical {
		writeIgnoredNamespaces(sb, first)
		return
	}
	for _, env := range data.Environments {
		plan, ok := data.Plans[env]
		if !ok || plan == nil || len(plan.IgnoredNamespaces) == 0 {
			continue
		}
		quoted := make([]string, len(plan.IgnoredNamespaces))
		for i, ns := range plan.IgnoredNamespaces {
			quoted[i] = ui.CodeSpan(ns)
		}
		fmt.Fprintf(sb, glyph.Info+" **%s**: namespaces excluded from this plan by `ignore_namespaces`: %s\n\n", capitalizeFirst(env), strings.Join(quoted, ", "))
	}
}

// noChangesDetected is the line that closes a comment with nothing to apply.
// Its ✅ says the whole plan is done, so it is never written while any shard or
// target still has work.
const noChangesDetected = "✅ **No schema changes detected**"

// groupNoChanges is written under a shard group with nothing to apply. Such a
// group only renders beside a group that still has work, so it
// carries no ✅ and no emphasis: the rollout is not done, and the groups that
// have work are what the reader needs to find.
const groupNoChanges = "No schema changes detected"

// changingTargetCount counts the rollout's members whose own plan runs work.
//
// It answers only for a grouped rollup, which is a clean independent one: a
// mirrored rollup that passed has already established that every member matches
// the primary plan, so an empty primary plan is empty everywhere, and a rollup
// that did not pass carries no per-member plans to count.
func changingTargetCount(drift *DeploymentDriftData) int {
	if drift == nil {
		return 0
	}
	var changing int
	for _, g := range drift.Plans {
		if !g.Empty() {
			changing += len(g.Members)
		}
	}
	return changing
}

// rolloutScope states which targets the plan rolls out to: "rolling out to
// all 4 targets" (or "both targets") when every target has work, otherwise the
// targets that have it, by name when there are few and when no plan heading
// already names them: "rolling out to targets `a`, `c`", or "rolling out to
// 12 targets". Targets already at the desired schema run nothing, so the
// comment neither names nor counts them.
// The summary is the union of every target's changes, so each target runs some
// of that work, not necessarily all of it.
func rolloutScope(drift *DeploymentDriftData) string {
	changing, total := changingTargetCount(drift), len(drift.Deployments)
	if changing == total && total == 2 {
		return "rolling out to both " + targetNoun.Plural
	}
	if changing == total {
		return fmt.Sprintf("rolling out to all %d %s", total, targetNoun.Plural)
	}
	if targetPlansHeaded(drift) {
		return "rolling out to " + presentation.CoveragePhrase(targetNoun, changing, 0)
	}
	return "rolling out to " + planGroupList(targetNoun, rolloutTargetsWithWork(drift), 0)
}

// rolloutTargetsWithWork is the rollout's targets that have work, in rollout
// order, as every other list of targets reads.
func rolloutTargetsWithWork(drift *DeploymentDriftData) []string {
	var working []string
	for _, g := range drift.Plans {
		if !g.Empty() {
			working = append(working, g.Members...)
		}
	}
	order := make(map[string]int)
	for i, name := range driftMemberNames(drift.Deployments) {
		order[name] = i
	}
	slices.SortStableFunc(working, func(a, b string) int { return order[a] - order[b] })
	return working
}

// targetPlansHeaded reports whether the rollout's plans render under headings
// naming their targets, which they do when more than one plan shows: targets
// with work running plans of their own, or targets whose plan the engine
// refuses.
func targetPlansHeaded(drift *DeploymentDriftData) bool {
	shown := 0
	for _, g := range drift.Plans {
		if g.showsPlan() {
			shown++
		}
	}
	return shown > 1
}

// workingTargetGroups is the rollout's groups of targets that have work, each
// running a plan of its own.
func workingTargetGroups(drift *DeploymentDriftData) []DeploymentPlanGroup {
	var working []DeploymentPlanGroup
	for _, g := range drift.Plans {
		if !g.Empty() {
			working = append(working, g)
		}
	}
	return working
}

// writeNoChangesDetected closes a comment with nothing to apply. It is never
// reached while another target still has work: an empty primary plan is a
// no-op only for the primary target, so those comments render the other
// targets' plans and summary instead.
func writeNoChangesDetected(sb *strings.Builder, data PlanCommentData) {
	sb.WriteString(noChangesDetected + "\n")
	if data.RecoveredApplyOwnedCheckState {
		sb.WriteString("\n" + glyph.Info + " SchemaBot found stored PR check state for this database/environment that was still marked as an apply in progress. Because this fresh plan shows the target schema already matches this PR, SchemaBot updated the PR check to passing.\n")
	}
}

// SummarizeChanges renders a compact one-line summary of a plan's changes for
// the aggregate check's Change column, e.g. "5 creates, 3 alters, 1 drop ·
// 2 vschema updates". Each category is a pluralized noun so the phrasing stays
// consistent with the vschema clause. Zero categories are omitted. The vschema
// clause is only included for non-MySQL engines, matching the plan comment's
// summary. Returns "" only when the plan has no changes at all. The
// create/alter/drop and vschema counting is identical to the plan comment's
// summary (countStatementTypes / countChanges) so the two always agree.
func SummarizeChanges(data PlanCommentData) string {
	counts := planCounts(data)
	totalStatements, keyspaceUpdates := countChanges(data.Changes)

	parts := ui.AssemblePlanSummary(counts, totalStatements,
		func(count int, noun, op string) string {
			// Table work reads bare ("3 alters"); index and type work names
			// its noun so it never reads as table work ("1 type alter").
			if noun != "table" {
				return fmt.Sprintf("%d %s %s", count, noun, pluralize(op, count))
			}
			return fmt.Sprintf("%d %s", count, pluralize(op, count))
		},
		func(count int, other bool) string {
			prefix := ""
			if other {
				prefix = "other "
			}
			return fmt.Sprintf("%d %sDDL %s", count, prefix, pluralize("statement", count))
		},
		func(count int) string {
			return fmt.Sprintf("%d refused", count)
		})
	ddlSummary := strings.Join(parts, ", ")

	summaries := []string{}
	if ddlSummary != "" {
		summaries = append(summaries, ddlSummary)
	}
	if keyspaceUpdates > 0 {
		vschemaUpdates, finalizes := countKeyspaceUpdates(data.Changes)
		if vschemaUpdates > 0 && !data.IsMySQL {
			summaries = append(summaries, fmt.Sprintf("%d vschema %s", vschemaUpdates, pluralize("update", vschemaUpdates)))
		}
		if finalizes > 0 {
			summaries = append(summaries, fmt.Sprintf("%d %s to finalize", finalizes, pluralize("keyspace", finalizes)))
		}
	}
	return strings.Join(summaries, " · ")
}

// createdTableWithRowSecurity returns the table a script creates together
// with its row security, which the plan runs as one change and counts as one
// table to create, as the CLI does from the engine's change type.
func createdTableWithRowSecurity(parser ddl.StatementParser, keyspace, stmt string) (string, bool) {
	table, ok, err := ddl.CreatedTableWithRowSecurity(parser, stmt)
	if err != nil {
		slog.Warn("plan summary could not read a script as a table created with row security; it is counted as another statement",
			"keyspace", keyspace, "error", err)
		return "", false
	}
	return table, ok
}

// planCounts is the plan summary's counts: the statements the comment
// renders, as countStatementTypes counts them, and the refused changes that
// carry no statement, such as a schema file the engine could not plan as
// written, so the refused clause agrees with Cannot apply.
func planCounts(data PlanCommentData) ui.PlanCounts {
	counts := countStatementTypes(data.Changes, data.DatabaseType)
	for _, c := range data.BlockedChanges {
		counts.RefusedWithoutStatement += c.WithoutStatement
	}
	return counts
}

// countStatementTypes counts CREATE, ALTER, DROP, and other statements across all
// keyspaces with each dialect's parser, counting a valid greenfield create set
// as one create. It walks the statements the comment renders
// (keyspaceStatements), so a sharded keyspace is counted from its per-shard
// changes. The create/alter/drop counts are per table: when shards diverge,
// one table can render two different ALTER statements, and it is still one
// table to alter. An index build or drop on an existing table is counted in
// its own bucket, one per statement. A statement the parser rejects or a
// recognized statement outside every bucket contributes to other so the
// summary stays complete; the shared counter decides which bucket each
// classified statement lands in, so the CLI and the comment cannot disagree
// on it. A refused statement is counted as refused whatever the dialect. A
// database type with no registered parser yields no other counts, and the
// callers' raw-total fallback carries the rest of the statement count.
func countStatementTypes(changes []KeyspaceChangeData, databaseType string) ui.PlanCounts {
	var counts ui.PlanCounts
	parser, err := ddl.ParserForDialect(schema.DialectForDatabaseType(databaseType))
	if err != nil {
		slog.Warn("plan summary cannot classify statements; the summary will report the raw DDL statement total instead of create/alter/drop counts",
			"database_type", databaseType, "error", err)
		// The callers' raw-total fallback carries the count when classification
		// is unavailable, less the refused statements counted here.
		for _, ks := range changes {
			for _, stmt := range keyspaceStatements(ks) {
				if ks.Refused[stmt] {
					counts.AddRefused()
				}
			}
		}
		return counts
	}
	for _, ks := range changes {
		for _, stmt := range keyspaceStatements(ks) {
			if ks.Refused[stmt] {
				counts.AddRefused()
				continue
			}
			stmtType, table, classifyErr := parser.Classify(stmt)
			if classifyErr != nil {
				createSet, createSetErr := ddl.ParseCreateSet(parser, stmt)
				if createSetErr != nil {
					newObjects, newObjectsErr := ddl.ParseNewObjectSet(parser, stmt)
					if newObjectsErr != nil {
						if created, ok := createdTableWithRowSecurity(parser, ks.Keyspace, stmt); ok {
							counts.AddTable(ks.Keyspace, ddl.StatementTypeToOp(ddl.StatementCreateTable), created)
							continue
						}
						slog.Warn("plan summary could not classify a statement or parse it as a supported create set; it is left out of the create/alter/drop counts",
							"database_type", databaseType, "keyspace", ks.Keyspace,
							"classify_error", classifyErr, "create_set_error", createSetErr, "new_object_set_error", newObjectsErr)
						counts.AddOther()
						continue
					}
					counts.AddNewObjects(ks.Keyspace, newObjects.Types, newObjects.Tables, newObjects.Alters)
					continue
				}
				stmtType, table = createSet.Type, createSet.Table
			}
			counts.AddTable(ks.Keyspace, ddl.StatementTypeToOp(stmtType), table)
		}
	}
	return counts
}

// writeKeyspaceChanges renders each keyspace's DDL and VSchema changes, with
// the DDL blocks drawing on the comment's shared budget.
func writeKeyspaceChanges(sb *strings.Builder, data PlanCommentData, budget *ddlBlockBudget) {
	defer budget.pointAt(storedPlanRef{cliName: data.CLIName, environment: data.Environment, id: data.PlanID})()

	// The DDL blocks below format statements under the plan's own dialect so
	// they are never reformatted under another family's grammar.
	dialect := schema.DialectForDatabaseType(data.DatabaseType)

	// PostgreSQL groups changes by schema, not keyspace, so it shares MySQL's
	// "Schema Name" label and heading suppression; Vitess and Strata keep the
	// keyspace vocabulary.
	schemaNamespaces := data.IsMySQL || dialect == schema.DialectPostgres

	// Skip the schema/keyspace heading when there's only one and it matches
	// the database name — it's redundant with the metadata line.
	singleKeyspace := len(data.Changes) == 1 && schemaNamespaces && data.Changes[0].Keyspace == data.Database
	if data.namespacePerTarget && len(data.Changes) == 1 {
		singleKeyspace = true
	}

	noun := NamespaceNounFor(data.IsMySQL, data.DatabaseType)
	folds := foldKeyspaceChanges(data.Changes, !data.IsMySQL)

	// The VSchema diff budget is per comment, not per keyspace: split it
	// across the diffs that will render, one per fold of keyspaces sharing a
	// diff, so a multi-keyspace plan stays bounded.
	diffCount := 0
	for _, fold := range folds {
		if ks := fold.Item; ks.VSchemaChanged && !data.IsMySQL && ks.VSchemaDiff != "" {
			diffCount++
		}
	}
	diffBudget := vschemaDiffBudget(diffCount)
	total := 0
	for _, fold := range folds {
		total += len(fold.Namespaces)
	}
	for _, fold := range folds {
		ks := fold.Item
		hasVSchemaChanges := ks.VSchemaChanged && !data.IsMySQL
		hasDDLChanges := keyspaceHasDDL(ks)

		if !singleKeyspace {
			writeKeyspaceFoldLabel(sb, data, fold.Namespaces, presentation.NamespaceScope{Noun: noun, Total: total})
		}

		if hasVSchemaChanges {
			writeNamespaceLabel(sb, data, "VSchema", "")
			if ks.VSchemaDiff != "" {
				writeVSchemaDiffFence(sb, ks.VSchemaDiff, diffBudget)
			} else {
				sb.WriteString("_(diff not available)_\n\n")
			}
		}

		if ks.Finalize && !hasVSchemaChanges && keyspaceStatementCount(ks) == 0 {
			sb.WriteString(keyspaceFinalizeNote)
		}

		if hasDDLChanges {
			if len(ks.Shards) > 0 {
				writeShardedPlanDDL(sb, ks.Shards, dialect, budget)
			} else {
				writeLabeledPlanDDLBlocks(sb, ks.Statements, ks.Tables, ks.CatalogOnly, ks.Notes, dialect, budget)
			}
		}
	}
}

// foldKeyspaceChanges folds the keyspaces whose changes render identically,
// so a database split into many schemas that runs the same change in each
// shows that change once, headed by the schemas it runs in, and a schema whose
// change differs stands on its own rather than among copies of the rest.
// Keyspaces with nothing to render are left out; vschema says whether the
// plan renders VSchema changes. countPlanDDLBlocks folds with this too, so
// the DDL budget is shared across exactly the blocks the comment renders.
func foldKeyspaceChanges(changes []KeyspaceChangeData, vschema bool) []presentation.NamespaceFold[KeyspaceChangeData] {
	var withWork []KeyspaceChangeData
	for _, ks := range changes {
		if keyspaceHasWork(ks, vschema) {
			withWork = append(withWork, ks)
		}
	}
	return presentation.FoldNamespaces(withWork,
		func(ks KeyspaceChangeData) string { return ks.Keyspace },
		keyspaceWorkKey)
}

// keyspaceHasWork reports whether a keyspace has anything to render: DDL, a
// VSchema change when the plan renders them, or a finalize.
func keyspaceHasWork(ks KeyspaceChangeData, vschema bool) bool {
	if keyspaceHasDDL(ks) || ks.Finalize {
		return true
	}
	return vschema && ks.VSchemaChanged
}

// keyspaceHasDDL reports whether a keyspace has DDL to render, in its own
// statements or on any of its shards.
func keyspaceHasDDL(ks KeyspaceChangeData) bool {
	return len(ks.Statements) > 0 || len(ks.Shards) > 0
}

// keyspaceWorkKey is everything the comment renders for a keyspace's changes
// except the keyspace's name: its statements, what each is labelled with,
// its shards, and its VSchema change. Two keyspaces with the same key render
// the same blocks. Table sizes and collation changes are left out: they
// render in sections of their own, which name each keyspace.
func keyspaceWorkKey(ks KeyspaceChangeData) string {
	var b strings.Builder
	fmt.Fprintf(&b, "statements %q\n", ks.Statements)
	for _, sh := range ks.Shards {
		fmt.Fprintf(&b, "shard %q %t %q\n", sh.Shard, sh.Satisfied, sh.Statements)
	}
	for _, stmt := range keyspaceStatements(ks) {
		fmt.Fprintf(&b, "statement %q table %q catalog %t refused %t notes %q\n",
			stmt, ks.Tables[stmt], ks.CatalogOnly[stmt], ks.Refused[stmt], ks.Notes[stmt])
	}
	fmt.Fprintf(&b, "vschema %t %q finalize %t\n", ks.VSchemaChanged, ks.VSchemaDiff, ks.Finalize)
	return b.String()
}

// writeKeyspaceFoldLabel labels the changes of a fold of keyspaces: by name
// for one keyspace, as a list for a few, and for many as how many of the
// plan's total they are, with the names in a collapsed grid beneath.
func writeKeyspaceFoldLabel(sb *strings.Builder, data PlanCommentData, namespaces []string, scope presentation.NamespaceScope) {
	label := "Keyspace"
	if scope.Noun == presentation.SchemaNoun {
		label = "Schema Name"
	}
	if len(namespaces) == 1 {
		writeNamespaceLabel(sb, data, label, ui.CodeSpan(namespaces[0]))
		return
	}
	label = "Keyspaces"
	if scope.Noun == presentation.SchemaNoun {
		label = "Schema Names"
	}
	if len(namespaces) <= shardNamesInlineLimit {
		writeNamespaceLabel(sb, data, label, strings.Join(inlineCodeList(namespaces), ", "))
		return
	}
	writeNamespaceLabel(sb, data, label, presentation.CoveragePhrase(scope.Noun, len(namespaces), scope.Total))
	writeCollapsedNameGrid(sb, "", label, namespaces)
}

// keyspaceFinalizeNote is the plan comment's line for a keyspace whose only
// work is the finalize the engine asked for. What finalizing does
// is the engine's; the comment only says that it runs and when.
const keyspaceFinalizeNote = "_Finalized by the engine once every shard's DDL has landed._\n\n"

// countPlanDDLBlocks counts the DDL sections writeKeyspaceChanges renders for
// changes — one per unsharded keyspace with statements and one per group of
// shards that share a change — so the comment's DDL budget is shared across
// exactly those sections. A section renders its statements as separate
// blocks, but they draw on the section's share together. isMySQL is the
// plan's, so the keyspaces fold exactly as writeKeyspaceChanges folds them.
func countPlanDDLBlocks(changes []KeyspaceChangeData, isMySQL bool) int {
	count := 0
	for _, fold := range foldKeyspaceChanges(changes, !isMySQL) {
		ks := fold.Item
		if len(ks.Shards) == 0 {
			if len(ks.Statements) > 0 {
				count++
			}
			continue
		}
		for _, g := range groupKeyspaceShardsByStatements(ks.Shards) {
			if !g.Satisfied {
				count++
			}
		}
	}
	return count
}

// tableSizeEntry is one line of the size section: the table's display name
// and its sizes.
type tableSizeEntry struct {
	name string
	// namespace names the one namespace the line's table is in, on a plan
	// that sizes tables in several, and namespaceNoun is what the plan calls
	// it. Empty otherwise.
	namespace     string
	namespaceNoun presentation.Noun
	// size is the table's estimate when the line has one copy of the table.
	size TableSizeData
	// members is the table's estimate on each copy the line covers, in plan
	// order: each rollout target that changes it on a multi-target plan, or
	// each namespace that sizes it on a plan of several namespaces. Nil when
	// the line has one copy, which names no member.
	members []presentation.MemberTableSize
	// memberNoun is what members are called, set with members.
	memberNoun presentation.Noun
}

// coversMembers reports that the line covers the table on several targets or
// in several namespaces, so its size clause names them.
func (e tableSizeEntry) coversMembers() bool {
	return e.members != nil
}

// rankBytes is the figure the section ranks the table by: its estimate, or,
// for a line that covers several members, the total across the members that
// report one. Nil when no estimate is known.
func (e tableSizeEntry) rankBytes() *int64 {
	if !e.coversMembers() {
		return e.size.EstimatedBytes
	}
	total, sized := presentation.SumTableSizeBytes(e.members)
	if sized == 0 {
		return nil
	}
	return &total
}

// hasAnyEstimate reports whether the line carries a byte estimate for at
// least one member.
func (e tableSizeEntry) hasAnyEstimate() bool {
	if !e.coversMembers() {
		return hasSizeEstimate(e.size)
	}
	_, sized := presentation.SumTableSizeBytes(e.members)
	return sized > 0
}

// writeTableSizesSection renders the plan's table-size info section: one line
// per table the plan will copy, rebuild, or scan (the comment builder
// attaches sizes only to statements whose cost scales with table size),
// across every keyspace, placed directly under the DDL. A plan of only
// metadata-only statements renders no section at all, and neither does a plan
// where no table has an estimate: an engine that does not estimate sizes
// would otherwise show "unavailable" on every line, which reads as a failed
// probe when none ran. When the plan sizes tables in more than one keyspace,
// a table is listed once with its size in each keyspace that holds it, so a
// table every schema changes reads as one line rather than one per schema.
//
// Up to presentation.TableSizesInlineLimit tables are listed in plan order;
// past that the section collapses and lists the largest tables first. A rollout whose
// targets were all planned shows each table across every target that changes
// it. A rollout without per-target sizes shows the primary plan's sizes, and
// the heading names the primary target so they are not read as the whole
// rollout's.
//
// A locked comment that applies automatically renders no section: the
// operator already saw the sizes on the plan they chose to apply. A locked
// comment paused for apply-confirm keeps it, because its re-plan can carry
// statements the primary plan did not, and the operator should see the size
// of what they are confirming. The rule lives here so every renderer that
// shows a plan applies it the same way.
func writeTableSizesSection(sb *strings.Builder, data PlanCommentData) {
	if data.applyingWithoutConfirmation() {
		return
	}
	entries := tableSizeEntries(data.Changes, NamespaceNounFor(data.IsMySQL, data.DatabaseType))
	var drift *DeploymentDriftData
	switch {
	case data.DeploymentDrift != nil && len(data.DeploymentDrift.TableSizes) > 0:
		entries = targetTableSizeEntries(data.DeploymentDrift.TableSizes)
	case data.DeploymentDrift != nil:
		drift = data.DeploymentDrift
	}
	if !slices.ContainsFunc(entries, tableSizeEntry.hasAnyEstimate) {
		return
	}
	if len(entries) <= presentation.TableSizesInlineLimit {
		sb.WriteString("📊 **Table sizes**")
		if scope := primaryTargetSizeScope(drift, ui.CodeSpan); scope != "" {
			fmt.Fprintf(sb, " (%s)", scope)
		}
		sb.WriteString(":\n")
		writeTableSizeLines(sb, entries)
		sb.WriteString("\n")
		return
	}
	writeCollapsedTableSizes(sb, entries, primaryTargetSizeScope(drift, summaryCode))
}

// writeCollapsedTableSizes renders the size section for a plan with more
// tables than presentation.TableSizesInlineLimit as one collapsed block, its
// tables largest first. Past presentation.TableSizesShown the smallest tables
// are counted in a closing line rather than listed, and those of them with no
// estimate counted apart, since collapsed lines still count toward GitHub's
// comment size limit and a plan that indexes thousands of tables would
// otherwise spend on sizes the room its DDL needs.
func writeCollapsedTableSizes(sb *strings.Builder, entries []tableSizeEntry, scope string) {
	listed, unlisted, unlistedUnsized := presentation.ListTableSizes(entries, tableSizeEntry.rankBytes)
	sb.WriteString("<details>\n<summary>📊 <b>Table sizes</b>")
	if scope != "" {
		fmt.Fprintf(sb, " (%s)", scope)
	}
	sb.WriteString("</summary>\n\n")
	writeTableSizeLines(sb, listed)
	if unlisted > 0 {
		fmt.Fprintf(sb, "- %s\n", presentation.UnlistedTables(unlisted, unlistedUnsized))
	}
	sb.WriteString("\n</details>\n\n")
}

// summaryCode renders a name inside a <summary>, which GitHub reads as HTML
// rather than markdown: the name is escaped and set in a <code> tag, and
// flattened first so it cannot carry a line break out of the tag.
func summaryCode(name string) string {
	return "<code>" + html.EscapeString(flattenIdentifier(name)) + "</code>"
}

// primaryTargetSizeScope names the target whose sizes a rollout's section
// shows when the rollout carries no per-target sizes: the sizes come from the
// primary plan alone, and a reader would otherwise take them for every
// target's. The primary target is named, with code, when the rollup
// identifies it. A plan with no rollup, or a rollup of one member, has no
// other target, so its sizes need no scope. A rollup that could not be
// computed names no members, so it cannot say whether other targets exist and
// claims none.
func primaryTargetSizeScope(drift *DeploymentDriftData, code func(string) string) string {
	if drift == nil {
		return ""
	}
	if !drift.Computed || len(drift.Deployments) == 0 {
		return "one target only, because the targets could not be listed"
	}
	if len(drift.Deployments) == 1 {
		return ""
	}
	names := driftMemberNames(drift.Deployments)
	for i, d := range drift.Deployments {
		if d.Primary {
			return fmt.Sprintf("%s only", code(names[i]))
		}
	}
	return "one target only"
}

// tableSizeEntries flattens every keyspace's sized tables into section lines,
// in plan order.
//
// When more than one keyspace sizes tables, a table held in several of them is
// one line carrying its size in each, named with noun, and a table held in
// one names that keyspace. A table on a sharded keyspace keeps a line of its
// own, so its shard count stays beside its size.
func tableSizeEntries(changes []KeyspaceChangeData, noun presentation.Noun) []tableSizeEntry {
	keyspacesWithSizes := 0
	for _, ks := range changes {
		if len(ks.TableSizes) > 0 {
			keyspacesWithSizes++
		}
	}
	var entries []tableSizeEntry
	if keyspacesWithSizes <= 1 {
		for _, ks := range changes {
			for _, ts := range ks.TableSizes {
				entries = append(entries, tableSizeEntry{name: ts.Table, size: ts})
			}
		}
		return entries
	}
	for _, copies := range tableCopiesAcrossKeyspaces(changes) {
		entries = append(entries, namespacedTableSizeEntry(copies, noun))
	}
	return entries
}

// keyspaceTableSize is one keyspace's size for a table.
type keyspaceTableSize struct {
	keyspace string
	size     TableSizeData
}

// tableCopiesAcrossKeyspaces groups the sized tables by name, in the order
// each name first appears, so a table every keyspace holds is one group. A
// table on a sharded keyspace is a group of its own.
func tableCopiesAcrossKeyspaces(changes []KeyspaceChangeData) [][]keyspaceTableSize {
	at := make(map[string]int)
	var groups [][]keyspaceTableSize
	for _, ks := range changes {
		for _, ts := range ks.TableSizes {
			c := keyspaceTableSize{keyspace: ks.Keyspace, size: ts}
			i, seen := at[ts.Table]
			if seen && ts.ShardCount == 0 {
				groups[i] = append(groups[i], c)
				continue
			}
			groups = append(groups, []keyspaceTableSize{c})
			if ts.ShardCount == 0 {
				at[ts.Table] = len(groups) - 1
			}
		}
	}
	return groups
}

// namespacedTableSizeEntry is the section line for one table's copies on a
// plan that sizes tables in several namespaces.
func namespacedTableSizeEntry(copies []keyspaceTableSize, noun presentation.Noun) tableSizeEntry {
	first := copies[0]
	if len(copies) == 1 {
		return tableSizeEntry{name: first.size.Table, namespace: first.keyspace, namespaceNoun: noun, size: first.size}
	}
	members := make([]presentation.MemberTableSize, len(copies))
	for i, c := range copies {
		members[i] = presentation.MemberTableSize{Member: c.keyspace, EstimatedBytes: c.size.EstimatedBytes}
	}
	return tableSizeEntry{name: first.size.Table, members: members, memberNoun: noun}
}

// targetTableSizeEntries groups every target's sizes into one section line per
// table, in the order the tables first appear in rollout order, each line
// carrying the table's estimate on every target that changes it.
func targetTableSizeEntries(sizes []TargetTableSize) []tableSizeEntry {
	keyspaces := make(map[string]struct{})
	for _, ts := range sizes {
		keyspaces[ts.Keyspace] = struct{}{}
	}
	qualify := len(keyspaces) > 1
	type tableKey struct{ keyspace, table string }
	at := make(map[tableKey]int)
	var entries []tableSizeEntry
	for _, ts := range sizes {
		key := tableKey{ts.Keyspace, ts.Size.Table}
		i, seen := at[key]
		if !seen {
			name := ts.Size.Table
			if qualify {
				name = ts.Keyspace + "." + ts.Size.Table
			}
			i = len(entries)
			at[key] = i
			entries = append(entries, tableSizeEntry{name: name, members: []presentation.MemberTableSize{}, memberNoun: presentation.TargetNoun})
		}
		entries[i].members = append(entries[i].members, presentation.MemberTableSize{Member: ts.Target, EstimatedBytes: ts.Size.EstimatedBytes})
	}
	return entries
}

func writeTableSizeLines(sb *strings.Builder, entries []tableSizeEntry) {
	for _, e := range entries {
		fmt.Fprintf(sb, "- %s: %s\n", e.label(), formatTableSizeEntry(e))
	}
}

// label names the line's table, with its namespace when the line names one.
func (e tableSizeEntry) label() string {
	if e.namespace == "" {
		return ui.CodeSpan(e.name)
	}
	return fmt.Sprintf("%s in %s %s", ui.CodeSpan(e.name), e.namespaceNoun.Singular, ui.CodeSpan(e.namespace))
}

// formatTableSizeEntry renders a section line's size clause. A line that
// covers several targets or namespaces uses the shared rollout size clause,
// with each member in code.
func formatTableSizeEntry(e tableSizeEntry) string {
	if !e.coversMembers() {
		return formatTableSize(e.size)
	}
	return presentation.FormatMemberTableSize(e.memberNoun, e.members, ui.CodeSpan)
}

// hasSizeEstimate reports that the table's on-disk footprint is known. The
// section shows bytes alone: they track how long a copy or index build runs
// on every engine that reports a size.
func hasSizeEstimate(ts TableSizeData) bool {
	return ts.EstimatedBytes != nil
}

// formatTableSize renders one table's size clause: the estimated bytes and,
// for a sharded target, the shard span. A table with no estimate is stated
// explicitly — operators must never mistake a failed size probe for a small
// table.
func formatTableSize(ts TableSizeData) string {
	if !hasSizeEstimate(ts) {
		if ts.ShardCount > 0 {
			return fmt.Sprintf("size estimate unavailable · %d %s", ts.ShardCount, pluralize("shard", ts.ShardCount))
		}
		return "size estimate unavailable"
	}
	size := ui.FormatApproxBytes(*ts.EstimatedBytes)
	if ts.ShardCount > 0 {
		size += fmt.Sprintf(" across %d %s", ts.ShardCount, pluralize("shard", ts.ShardCount))
	}
	return size
}

// writePlanDDLBlocks writes one fenced SQL block per change, in plan order,
// so a reviewer reads each table's change on its own instead of picking it
// out of one run of every statement in the plan. A change is the run of
// consecutive statements that alter one table (planChangeStatements): an
// engine that makes a change safely in several steps, such as a NOT NULL
// added through a CHECK it validates first, shows every step in the one
// block, in the order the apply runs them. Blocks are formatted under the
// plan's own dialect and together draw one share of the comment's DDL budget.
// A greenfield create set stays one block — the table and the indexes it
// ships with — with each of its statements formatted on its own line.
// Rendering is best-effort, so a statement that is neither a single statement
// nor a valid create set is still rendered as written, and the reason is
// logged for triage.
func writePlanDDLBlocks(sb *strings.Builder, statements []string, dialect schema.Dialect, budget *ddlBlockBudget) {
	writeSQLFencedBlocks(sb, formatDDLBlocks(planChangeStatements(statements, nil, dialect), dialect), budget)
	sb.WriteString("\n")
}

// writeLabeledPlanDDLBlocks writes the blocks writePlanDDLBlocks does, with
// each change's callouts (presentation.SectionCallouts) as text beneath its
// block. They stay outside the SQL, so the block holds only what the apply
// runs (UX-10).
func writeLabeledPlanDDLBlocks(sb *strings.Builder, statements []string, tables map[string]string, catalogOnly map[string]bool, notes map[string][]string, dialect schema.Dialect, budget *ddlBlockBudget) {
	changes := planChangeStatements(statements, tables, dialect)
	sectionSteps := make([][]presentation.ChangeStep, len(changes))
	for i, change := range changes {
		steps := make([]presentation.ChangeStep, len(change))
		for j, stmt := range change {
			steps[j] = presentation.ChangeStep{CatalogOnly: catalogOnly[stmt], Notes: notes[stmt]}
		}
		sectionSteps[i] = steps
	}
	callouts := make([]string, len(changes))
	for i, lines := range presentation.SectionCallouts(sectionSteps) {
		if len(lines) > 0 {
			callouts[i] = "\n" + strings.Join(lines, "\n") + "\n"
		}
	}
	writeSQLFencedBlocksWithCallouts(sb, formatDDLBlocks(changes, dialect), callouts, budget)
	sb.WriteString("\n")
}

// planChangeStatements splits a plan's statements into its changes: each run
// of consecutive statements on one table is one change, and every other
// statement is a change of its own. A statement's table is the one the engine
// planned it under (tables), or else the one the dialect's parser reads from
// it. A statement with neither, such as a create set, stands alone.
func planChangeStatements(statements []string, tables map[string]string, dialect schema.Dialect) [][]string {
	parser, parserErr := ddl.ParserForDialect(dialect)
	if parserErr != nil {
		slog.Warn("DDL blocks cannot group statements by table; each statement will be rendered in a block of its own",
			"dialect", dialect, "error", parserErr)
	}
	changes := make([][]string, 0, len(statements))
	previous := ""
	for _, stmt := range statements {
		table := tables[stmt]
		if table == "" && parserErr == nil {
			if _, name, err := parser.Classify(stmt); err == nil {
				table = name
			}
		}
		if table != "" && table == previous {
			changes[len(changes)-1] = append(changes[len(changes)-1], stmt)
			continue
		}
		changes = append(changes, []string{stmt})
		previous = table
	}
	return changes
}

// formatDDLBlocks formats each change as the content of its own SQL block,
// as writePlanDDLBlocks describes, each statement starting a line of its own.
func formatDDLBlocks(changes [][]string, dialect schema.Dialect) []string {
	blocks := make([]string, 0, len(changes))
	parser, parserErr := ddl.ParserForDialect(dialect)
	if parserErr != nil {
		slog.Warn("DDL block cannot split create sets; multi-statement DDL will be rendered as written",
			"dialect", dialect, "error", parserErr)
	}
	for _, change := range changes {
		var formatted []string
		for _, stmt := range change {
			statementsToFormat := []string{stmt}
			if parserErr == nil {
				if _, _, classifyErr := parser.Classify(stmt); classifyErr != nil {
					statementsToFormat = createSetStatementsToFormat(parser, dialect, stmt, classifyErr)
				}
			}
			for _, statementToFormat := range statementsToFormat {
				formatted = append(formatted, ddl.FormatDDLForDialect(dialect, statementToFormat))
			}
		}
		blocks = append(blocks, strings.Join(formatted, "\n"))
	}
	return blocks
}

// createSetStatementsToFormat splits a statement the parser could not classify
// on its own into the statements of its create set or set of new objects. A
// script that is neither is rendered as written.
func createSetStatementsToFormat(parser ddl.StatementParser, dialect schema.Dialect, stmt string, classifyErr error) []string {
	createSet, createSetErr := ddl.ParseCreateSet(parser, stmt)
	if createSetErr == nil {
		return createSet.Statements
	}
	newObjects, newObjectsErr := ddl.ParseNewObjectSet(parser, stmt)
	if newObjectsErr == nil {
		return newObjects.Statements
	}
	slog.Warn("DDL block could not classify a statement or parse it as a supported create set; it will be rendered as written",
		"dialect", dialect, "classify_error", classifyErr, "create_set_error", createSetErr, "new_object_set_error", newObjectsErr)
	return []string{stmt}
}

// writeShardedPlanDDL renders a sharded keyspace's DDL grouped by change: shards
// that need the same statements share one section, so a uniform keyspace shows the
// DDL once and a divergent one shows "what applies where" — each distinct change
// set with the shards it applies to.
func writeShardedPlanDDL(sb *strings.Builder, shards []KeyspaceShardChange, dialect schema.Dialect, budget *ddlBlockBudget) {
	groups := groupKeyspaceShardsByStatements(shards)
	if len(groups) <= 1 {
		// A single group of changing shards shows the DDL once, but still names the
		// shards it applies to — a sharded plan must always show which shards are
		// affected, even when the change is uniform across them. A lone group of
		// satisfied shards means nothing is changing, so render nothing rather than
		// an empty code block.
		if len(groups) == 1 && !groups[0].Satisfied {
			writeShardGroupHeading(sb, groups[0].Shards, len(shards))
			writePlanDDLBlocks(sb, groups[0].Statements, dialect, budget)
		}
		return
	}
	sb.WriteString("Shards diverge — what applies where:\n\n")
	for _, g := range groups {
		writeShardGroupHeading(sb, g.Shards, len(shards))
		// A satisfied group already matches the desired schema; say so instead
		// of rendering an empty code block.
		if g.Satisfied {
			sb.WriteString(groupNoChanges + "\n\n")
			continue
		}
		writePlanDDLBlocks(sb, g.Statements, dialect, budget)
	}
}

type keyspaceShardGroup struct {
	Shards     []string
	Statements []string
	Satisfied  bool
}

// groupKeyspaceShardsByStatements buckets shards whose statement set and
// satisfied status are identical, so a uniform keyspace yields one group.
// Groups with work come first; within each half they keep resolved order.
func groupKeyspaceShardsByStatements(shards []KeyspaceShardChange) []keyspaceShardGroup {
	var order []string
	bySig := make(map[string]*keyspaceShardGroup)
	for _, s := range shards {
		sig := shardGroupSignature(s)
		g := bySig[sig]
		if g == nil {
			g = &keyspaceShardGroup{Statements: s.Statements, Satisfied: s.Satisfied}
			bySig[sig] = g
			order = append(order, sig)
		}
		g.Shards = append(g.Shards, s.Shard)
	}
	groups := make([]keyspaceShardGroup, 0, len(order))
	for _, sig := range order {
		groups = append(groups, *bySig[sig])
	}
	slices.SortStableFunc(groups, func(a, b keyspaceShardGroup) int {
		return compareWorkFirst(a.Satisfied, b.Satisfied)
	})
	return groups
}

// compareWorkFirst orders a group with work to run ahead of one already at the
// desired schema, and otherwise leaves the two where they were.
func compareWorkFirst(aDone, bDone bool) int {
	switch {
	case aDone == bDone:
		return 0
	case bDone:
		return -1
	default:
		return 1
	}
}

// shardGroupSignature keys shards into the same group only when they carry the
// same planned statements and the same satisfied status. Keying on Satisfied —
// not just an empty statement set — keeps a satisfied shard from ever merging
// with a changing shard, and ensures only a shard explicitly marked satisfied
// renders as "already applied".
func shardGroupSignature(s KeyspaceShardChange) string {
	status := "change"
	if s.Satisfied {
		status = "satisfied"
	}
	return status + "\x02" + strings.Join(s.Statements, "\x01")
}

// shardNamesInlineLimit caps how many member names render inline in a PR
// comment, for the shards of a keyspace and the targets of a rollout alike.
// Beyond it, listing every name reads as a wall — a wide group collapses to a
// count, with the names behind a collapsed block where the rendering has room
// for one. It is the CLI's limit too (presentation.MemberNamesInlineLimit).
const shardNamesInlineLimit = presentation.MemberNamesInlineLimit

// A plan group's members render through the same group headings whatever
// they are called, so a rollout whose targets need different work reads the
// way a keyspace whose shards do.
var (
	shardNoun      = presentation.ShardNoun
	targetNoun     = presentation.TargetNoun
	deploymentNoun = presentation.DeploymentNoun
)

// planShardList renders a group's shards as "shard `x`" or "shards `x`, `y`"
// when few enough to read inline, stating coverage beyond that — "12 of 32
// shards", or "all 32 shards" when the group spans the keyspace. Used where
// the list rides inside a line item and has no room for a collapsed name
// list; the full names stay reachable in the DDL section's collapsed
// shard-group blocks.
func planShardList(shards []string, totalShards int) string {
	return planGroupList(shardNoun, shards, totalShards)
}

func planGroupList(noun presentation.Noun, members []string, total int) string {
	if len(members) > shardNamesInlineLimit {
		return presentation.CoveragePhrase(noun, len(members), total)
	}
	quoted := inlineCodeList(members)
	if len(quoted) == 1 {
		return noun.Singular + " " + quoted[0]
	}
	return noun.Plural + " " + strings.Join(quoted, ", ")
}

// writeShardGroupHeading writes a shard group's bold heading above its DDL
// block. Few shards read inline by name; a wide group leads with how much of
// the keyspace it covers — "all 32 shards" when it covers every planned
// shard, "19 of 32 shards" for a subset — as a single collapsed line that
// expands into the full name list, so the names stay reachable without
// walling the comment.
func writeShardGroupHeading(sb *strings.Builder, shards []string, totalShards int) {
	writeGroupHeading(sb, shardNoun, shards, totalShards)
}

// writeNamespaceLabel labels one keyspace's changes, or its VSchema diff: a
// heading in a plan of its own, a bold line under a target group's heading.
// value is the keyspace the label names, empty for a bare label.
func writeNamespaceLabel(sb *strings.Builder, data PlanCommentData, label, value string) {
	switch {
	case data.namespaceLabelsInline && value != "":
		fmt.Fprintf(sb, "**%s**: %s\n\n", label, value)
	case data.namespaceLabelsInline:
		fmt.Fprintf(sb, "**%s**\n\n", label)
	case value != "":
		fmt.Fprintf(sb, "#### %s: %s\n", label, value)
	default:
		fmt.Fprintf(sb, "#### %s\n", label)
	}
}

// writeTargetGroupHeading heads the targets of a rollout that run one plan, at
// the given heading level: one level above the namespaces under it, so each
// target group reads as its own section. A lone target is named in the
// heading. A group is headed by how many targets it holds, and how many the
// rollout has when it holds only some, so the heading stays one short line
// however many targets the group holds; the names follow one per line, or as
// a collapsed grid when too many to read inline. The names stay whole, as an
// operator addresses each target.
//
// When the targets run the plan under schemas of their own, namespaces names
// each one's, parallel to members, and the names are listed beside them
// instead (writeTargetSchemaNames).
func writeTargetGroupHeading(sb *strings.Builder, level string, members []string, namespaces [][]string, total int) {
	if len(members) == 1 {
		fmt.Fprintf(sb, "%s Target %s\n\n", level, ui.CodeSpan(members[0]))
		return
	}
	count := presentation.CoveragePhrase(targetNoun, len(members), total)
	if len(members) == total {
		count = fmt.Sprintf("All %d %s", total, targetNoun.Plural)
	}
	fmt.Fprintf(sb, "%s %s\n\n", level, count)
	if len(namespaces) > 0 {
		writeTargetSchemaNames(sb, members, namespaces)
		return
	}
	if len(members) <= shardNamesInlineLimit {
		for _, name := range inlineCodeList(members) {
			fmt.Fprintf(sb, "- %s\n", name)
		}
		sb.WriteString("\n")
		return
	}
	writeCollapsedNameGrid(sb, "", "Target names", members)
}

// writeTargetSchemaNames lists each target of a group beside the schemas it
// runs the group's plan under, as a table, collapsed when there are too many
// rows to read inline. The group's DDL is the same on every target, so the
// comment shows it once and this table says where it runs. A run of targets
// whose names and schema names count up together reads as one row of ranges.
func writeTargetSchemaNames(sb *strings.Builder, members []string, namespaces [][]string) {
	label := "Schema Name"
	if slices.ContainsFunc(namespaces, func(ns []string) bool { return len(ns) > 1 }) {
		label = "Schema Names"
	}
	rows := presentation.FoldTargetSchemaRuns(members, namespaces)
	collapsed := len(rows) > shardNamesInlineLimit
	if collapsed {
		fmt.Fprintf(sb, "<details>\n<summary>%s of each target</summary>\n\n", label)
	}
	fmt.Fprintf(sb, "| Target | %s |\n|---|---|\n", label)
	for _, row := range rows {
		fmt.Fprintf(sb, "| %s | %s |\n", inlineCodeCell(row.Target), tableCellText(targetSchemaCell(row)))
	}
	sb.WriteString("\n")
	if collapsed {
		sb.WriteString("</details>\n\n")
	}
}

// targetSchemaCell is a row's schemas, saying how many targets share each
// schema when a run maps several to one.
func targetSchemaCell(row presentation.TargetSchemaRow) string {
	cell := strings.Join(inlineCodeList(row.Namespaces), ", ")
	if row.TargetsPerNamespace > 1 {
		cell += fmt.Sprintf(", %d targets each", row.TargetsPerNamespace)
	}
	return cell
}

func writeGroupHeading(sb *strings.Builder, noun presentation.Noun, members []string, total int) {
	if len(members) <= shardNamesInlineLimit {
		fmt.Fprintf(sb, "**%s**\n\n", planGroupList(noun, members, total))
		return
	}
	writeCollapsedNameGrid(sb, "", "<b>"+presentation.CoveragePhrase(noun, len(members), total)+"</b>", members)
}

// nameGridWidth is the widest a row of the member name grid grows before the
// next name starts a new row, so the grid reads without scrolling sideways
// in a PR comment.
const nameGridWidth = 80

// nameGridGap separates the grid's columns.
const nameGridGap = "  "

// writeNamespaceNameGrid lists, collapsed under an item, the namespaces its
// line counts rather than names (presentation.NamesSomeOfMany), so a reader
// can still find which namespaces the item holds in. It writes nothing when
// the line already names them or says all of them.
func writeNamespaceNameGrid(sb *strings.Builder, indent string, scope presentation.NamespaceScope, namespaces []string) {
	if presentation.NamesSomeOfMany(namespaces, scope.Total) {
		writeCollapsedNameGrid(sb, indent, presentation.NamespaceListTitle(scope.Noun), namespaces)
	}
}

// writeCollapsedNameGrid writes members' names as a grid behind a collapsed
// block whose summary line is summary, every line prefixed with indent so the
// block can sit inside a list item.
func writeCollapsedNameGrid(sb *strings.Builder, indent, summary string, members []string) {
	fmt.Fprintf(sb, "%s<details>\n%s<summary>%s</summary>\n\n", indent, indent, summary)
	var grid strings.Builder
	writeFencedBlock(&grid, "", nameGrid(members))
	for _, line := range strings.SplitAfter(grid.String(), "\n") {
		if line != "" {
			sb.WriteString(indent + line)
		}
	}
	fmt.Fprintf(sb, "\n%s</details>\n\n", indent)
}

// nameGrid lays names out in rows of equal-width columns, as many to a row as
// fit in nameGridWidth, in the order given. Names are never shortened: a wide
// group of short names such as shard key ranges packs many to a row, a group
// of long target names packs few, and a gap in a numbered or key-range
// sequence shows as a break in the column. The widest name that fits in the
// grid sets the column width for the group. A name wider than the grid ends
// the row before it and gets a row of its own, without widening the columns
// of the other names.
//
// Each name is flattened as ui.CodeSpan flattens it, so a line break or a
// format character in a name the PR author chose cannot add a row or disguise
// a name. Widths are terminal cells rather than runes, so a wide character
// such as a CJK ideograph counts twice and a combining mark not at all, and
// the columns stay aligned and within the grid.
func nameGrid(names []string) string {
	flat := make([]string, len(names))
	widths := make([]int, len(names))
	column := 0
	for i, name := range names {
		flat[i] = flattenIdentifier(name)
		widths[i] = nameGridCells.StringWidth(flat[i])
		if widths[i] <= nameGridWidth {
			column = max(column, widths[i])
		}
	}
	perRow := max(1, (nameGridWidth+len(nameGridGap))/(column+len(nameGridGap)))
	var sb strings.Builder
	inRow := 0
	for i, name := range flat {
		if widths[i] > nameGridWidth {
			if inRow > 0 {
				sb.WriteString("\n")
			}
			sb.WriteString(name + "\n")
			inRow = 0
			continue
		}
		if inRow > 0 {
			sb.WriteString(strings.Repeat(" ", column-widths[i-1]) + nameGridGap)
		}
		sb.WriteString(name)
		inRow++
		if inRow == perRow {
			sb.WriteString("\n")
			inRow = 0
		}
	}
	if inRow > 0 {
		sb.WriteString("\n")
	}
	return sb.String()
}

// nameGridCells measures names the same way on every server: characters whose
// width depends on an East Asian locale count as one cell, whatever locale the
// server runs in.
var nameGridCells = &runewidth.Condition{EastAsianWidth: false}

// BaseSchemaData describes how an environment's schema on the PR branch
// compares to the PR's base branch.
type BaseSchemaData struct {
	// BaseBranch is the branch the PR merges into.
	BaseBranch string
	// ChangedPaths are the environment's schema paths the base branch changed
	// after the PR branched off it. Empty when the branch has every change.
	ChangedPaths []string
	// Unverified means GitHub could not answer whether the base branch
	// changed the schema.
	Unverified bool
}

// HasNotice reports whether the plan comment shows a base-schema notice: the
// branch is missing newer base-branch changes, or that could not be checked.
func (b *BaseSchemaData) HasNotice() bool {
	return b != nil && (b.Unverified || len(b.ChangedPaths) > 0)
}

// AnyEnvHasBaseSchemaNotice reports whether any environment's plan shows a
// base-schema notice. A plan with nothing else to show still has to render
// it, since it says the plan may not be what merging would apply.
func AnyEnvHasBaseSchemaNotice(data MultiEnvPlanCommentData) bool {
	for _, plan := range data.Plans {
		if plan != nil && plan.BaseSchema.HasNotice() {
			return true
		}
	}
	return false
}

// writeBaseSchema warns that the plan is of a branch that is missing newer
// schema changes from its base branch. The plan diffs the branch's schema, so
// it would undo those changes, and apply refuses to run until the branch has
// them. It leads the plan, before any work it lists, so the reader knows the
// plan is not what merging would apply.
func writeBaseSchema(sb *strings.Builder, base *BaseSchemaData) {
	if base == nil {
		return
	}
	baseBranch := "the base branch"
	if base.BaseBranch != "" {
		baseBranch = ui.CodeSpan(base.BaseBranch)
	}
	switch {
	case base.Unverified:
		fmt.Fprintf(sb, "%s **Could not check whether %s has newer changes to this schema.** Apply checks again before it runs.\n\n",
			glyph.Attention, baseBranch)
	case len(base.ChangedPaths) > 0:
		fmt.Fprintf(sb, "%s **This branch is missing newer changes from %s to %s.** This plan could undo them, and apply is blocked until the branch has them. Merge %s into this branch to plan again.\n\n",
			glyph.Attention, baseBranch, strings.Join(inlineCodeList(base.ChangedPaths), ", "), baseBranch)
	}
}

// writeDeploymentDrift renders the review-time drift rollup: a single uniform
// line when every member passed its contract and none will refuse a change, or
// a per-member breakdown naming which members diverged, could not be planned or
// verified, or carry changes blocked at apply. It is a no-op for a nil rollup
// (single-target database or drift not evaluated).
//
// The two contracts get different wording throughout, because a clean rollup
// means a different thing under each. Mirrored members agree with the reviewed
// plan; independent members were never compared to it, so the uniform line says
// they were each planned rather than that they match.
func writeDeploymentDrift(sb *strings.Builder, drift *DeploymentDriftData, reviewed []KeyspaceChangeData) {
	if drift == nil {
		return
	}

	if !drift.Computed {
		sb.WriteString(glyph.Attention + " **Could not verify deployment drift** — the plan check is failing closed until it can be confirmed.\n\n")
		return
	}

	// A rollout with nothing left to apply anywhere is said once, by the
	// comment's no-changes line.
	if rolloutAtThisSchema(drift, reviewed) {
		return
	}

	// One deployment can address several targets, so the deployment name alone
	// does not always say which member a line belongs to. The shared naming rule
	// adds the target only where it disambiguates.
	//
	// A member name is assembled from server config, so it reaches this comment
	// as text SchemaBot did not choose. Rendering every one as a code span keeps
	// a name carrying a backtick or a line break from closing the span it sits
	// in and writing markdown of its own into a comment operators act on.
	names := inlineCodeList(driftMemberNames(drift.Deployments))
	switch {
	case drift.Clean && drift.Independent:
		// When targets still have work, each plan renders below under the
		// targets that run it, with any change a target will refuse disclosed
		// under that plan, which says everything this line and the per-target
		// list would.
		if RendersTargetPlans(drift) {
			return
		}
		// Independent members were deliberately never compared to each other, so
		// the mirrored headline would assert agreement the rollup did not check.
		// Without groups, all that is known is the contract.
		writeNamedRolloutLine(sb, fmt.Sprintf("Planned separately for all %d targets", len(drift.Deployments)),
			" — each target holds its own schema, so their plans are not expected to match.", names)
	case drift.Clean:
		writeNamedRolloutLine(sb, fmt.Sprintf("Same plan on all %d deployments", len(drift.Deployments)), ".", names)
	case drift.Independent:
		// A member that could not be planned blocks under either contract, but
		// only mirrored members can be out of agreement with each other. Calling
		// an independent environment's failure "drift" would send an operator to
		// reconcile targets that are supposed to differ.
		sb.WriteString(glyph.Attention + " **Some targets could not be planned** — every target must have a plan before an apply can run, so the plan check is failing closed:\n\n")
	default:
		sb.WriteString(glyph.Attention + " **Deployment drift detected** — some deployments no longer match this plan, so the plan check is failing closed:\n\n")
	}
	// A clean rollup has nothing more to say unless some member will refuse a
	// change at apply, which the per-member list below is the only place to
	// report.
	if drift.Clean && !anyDeploymentBlocked(drift.Deployments) {
		return
	}
	// A long list keeps the members an operator has to act on inline and folds
	// the ones with nothing to flag, so a large fleet does not bury them.
	fold := len(drift.Deployments) > shardNamesInlineLimit
	var quiet []string
	for i, d := range drift.Deployments {
		line := driftMemberLine(drift, d, names[i])
		if fold && !driftMemberNeedsAttention(d) {
			quiet = append(quiet, line)
			continue
		}
		sb.WriteString(line)
	}
	sb.WriteString("\n")
	if len(quiet) > 0 {
		fmt.Fprintf(sb, "<details>\n<summary>%s</summary>\n\n%s\n</details>\n\n", quietMembersSummary(drift, len(quiet)), strings.Join(quiet, ""))
	}
}

// writeNamedRolloutLine renders a clean rollout's one-line statement followed
// by the members it covers. Past the inline limit the names fold into a details
// block under the statement, the way a wide shard group's heading does, so the
// statement stays one line and the names stay reachable.
func writeNamedRolloutLine(sb *strings.Builder, statement, tail string, names []string) {
	if len(names) <= shardNamesInlineLimit {
		fmt.Fprintf(sb, "**%s** (%s)%s\n\n", statement, strings.Join(names, ", "), tail)
		return
	}
	fmt.Fprintf(sb, "<details>\n<summary><b>%s</b>%s</summary>\n\n%s\n\n</details>\n\n", statement, tail, strings.Join(names, ", "))
}

// driftMemberLine renders one member's line in the per-member drift breakdown.
func driftMemberLine(drift *DeploymentDriftData, d DeploymentDriftEntry, name string) string {
	switch d.Class {
	case "match":
		return fmt.Sprintf("- %s ✅ matches this plan%s\n", name, blockedSuffix(d.Blocked))
	case "planned":
		return fmt.Sprintf("- %s ✅ planned against its own schema%s\n", name, blockedSuffix(d.Blocked))
	case "diverged":
		return fmt.Sprintf("- %s "+glyph.Attention+" diverged%s%s\n", name, blockedSuffix(d.Blocked), driftDetailSuffix(d.Detail))
	default:
		// An errored member means different things under the two contracts:
		// a mirrored member's diff could not be confirmed against the
		// primary plan, while an independent member has no plan at all.
		reason := "could not verify"
		if drift.Independent {
			reason = "could not plan"
		}
		return fmt.Sprintf("- %s "+glyph.Failed+" %s%s%s\n", name, reason, blockedSuffix(d.Blocked), driftDetailSuffix(d.Detail))
	}
}

// driftMemberNeedsAttention reports whether a member's line carries something
// an operator has to act on: it diverged, could not be planned or verified, or
// carries a change the engine will refuse at apply.
func driftMemberNeedsAttention(d DeploymentDriftEntry) bool {
	switch d.Class {
	case "match", "planned":
		return d.Blocked > 0
	default:
		return true
	}
}

// quietMembersSummary labels the folded members of a long drift breakdown with
// how many there are and what they have in common. Every member of one rollup
// is classified under the same contract, so they share one outcome.
func quietMembersSummary(drift *DeploymentDriftData, count int) string {
	if drift.Independent {
		return fmt.Sprintf("%s ✅ planned against their own schemas", presentation.CoveragePhrase(targetNoun, count, len(drift.Deployments)))
	}
	return fmt.Sprintf("%s ✅ match this plan", presentation.CoveragePhrase(deploymentNoun, count, len(drift.Deployments)))
}

func anyDeploymentBlocked(deployments []DeploymentDriftEntry) bool {
	for _, d := range deployments {
		if d.Blocked > 0 {
			return true
		}
	}
	return false
}

// blockedSuffix renders a deployment's blocked change count as a trailing
// clause, or an empty string when the deployment refuses nothing.
func blockedSuffix(blocked int) string {
	if blocked == 0 {
		return ""
	}
	return fmt.Sprintf(" · blocked: %d", blocked)
}

// rolloutAtThisSchema reports whether a clean rollout has nothing left to apply
// on any member, so the comment's no-changes line speaks for all of them.
//
// Mirrored members run the primary plan, so the primary plan answers for all
// of them. Independent members answer only through their own grouped plans; a
// rollup that carries none has not shown that the other targets have nothing to
// run.
func rolloutAtThisSchema(drift *DeploymentDriftData, primary []KeyspaceChangeData) bool {
	if !drift.Clean || anyDeploymentBlocked(drift.Deployments) {
		return false
	}
	statements, vschema := countChanges(primary)
	if statements+vschema > 0 {
		return false
	}
	if drift.Independent {
		return len(drift.Plans) > 0 && changingTargetCount(drift) == 0
	}
	return true
}

// RendersTargetPlans reports whether the comment renders the rollout's plans one
// group of targets at a time instead of the primary plan alone: a clean
// rollout of independent targets in which some target still has work.
//
// Each such target applies its own plan, so the primary plan describes only
// the targets that share it. Rendering it alone would leave a reviewer to
// approve statements the comment never showed.
func RendersTargetPlans(drift *DeploymentDriftData) bool {
	return drift != nil && drift.Computed && drift.Clean && drift.Independent && slices.ContainsFunc(drift.Plans, DeploymentPlanGroup.showsPlan)
}

// targetPlanChanges is the plan a group of targets renders. The primary
// target's group renders the primary's plan itself, so what a reviewer reads
// for it is exactly what the plan-wide sections describe; every other group
// renders its own members' plan.
func targetPlanChanges(g DeploymentPlanGroup, data PlanCommentData) []KeyspaceChangeData {
	if g.Primary && hasChanges(data.Changes) {
		// The group's other members can refuse a statement the primary's
		// own plan runs, and the group carries their refusals.
		return WithRefusals(data.Changes, g.Changes)
	}
	return g.Changes
}

// WithRefusals is changes with every statement from also marked refused
// where also refuses it in the same keyspace. changes is not modified: each
// keyspace that gains a refusal is a copy with its own Refused map.
func WithRefusals(changes, also []KeyspaceChangeData) []KeyspaceChangeData {
	refused := make(map[string]map[string]bool)
	for _, ks := range also {
		for stmt, r := range ks.Refused {
			if !r {
				continue
			}
			if refused[ks.Keyspace] == nil {
				refused[ks.Keyspace] = make(map[string]bool)
			}
			refused[ks.Keyspace][stmt] = true
		}
	}
	if len(refused) == 0 {
		return changes
	}
	out := slices.Clone(changes)
	for i := range out {
		extra := refused[out[i].Keyspace]
		if len(extra) == 0 {
			continue
		}
		merged := maps.Clone(out[i].Refused)
		if merged == nil {
			merged = make(map[string]bool, len(extra))
		}
		maps.Copy(merged, extra)
		out[i].Refused = merged
	}
	return out
}

// targetPlanID is the stored plan a target group's DDL comes from, the one a
// reader who cannot see all of it is pointed at. The primary's group runs the
// primary's own plan and has no member plan of its own.
func targetPlanID(g DeploymentPlanGroup, data PlanCommentData) string {
	if g.Primary {
		return data.PlanID
	}
	return g.PlanID
}

// writeTargetPlans renders the rollout's plans. The operator is rolling one
// diff out everywhere, so targets are a count on the plan summary, not the
// structure of the comment: when every target with work runs the same plan,
// that plan renders once with no target heading. Only when targets run
// different plans does each plan get a heading naming the targets that run
// it, the way a sharded keyspace renders its shards. A target already at the
// desired schema gets no heading of its own; the plan summary counts it.
// collapse folds a plan with more than one change into a details block, as a
// multi-environment section does for its own plan.
func writeTargetPlans(sb *strings.Builder, data PlanCommentData, budget *ddlBlockBudget, collapse bool) {
	drift := data.DeploymentDrift
	headed := targetPlansHeaded(drift)
	// Targets with work lead, as changing shards do: they are what the apply
	// will run, and the targets already at the schema follow them. Among
	// groups with work the largest leads, since it is what most targets will
	// run; no group leads for holding the primary, as an approval covers
	// every group alike.
	plans := slices.Clone(drift.Plans)
	slices.SortStableFunc(plans, func(a, b DeploymentPlanGroup) int {
		if c := compareWorkFirst(a.Empty(), b.Empty()); c != 0 {
			return c
		}
		return len(b.Members) - len(a.Members)
	})
	// A target group sits one level above its namespaces. In a plan of its
	// own that is a section heading over namespace headings; inside an
	// environment's section it drops a level, and its namespaces become
	// bold labels so none outranks the target it sits under.
	level, namespaceLabelsInline := "###", false
	if collapse {
		level, namespaceLabelsInline = "####", true
	}
	// A plan with no target heading over it labels its namespaces as a
	// target's own plan does.
	if !headed {
		namespaceLabelsInline = data.namespaceLabelsInline
	}
	if !budget.listsTargetPlans() {
		writeTargetPlanRows(sb, data, plans, level, budget)
		return
	}
	if sections, ok := targetStatementSections(data, plans); ok {
		targetPlanWriter{sb: sb, data: data, level: level, namespaceLabelsInline: namespaceLabelsInline, budget: budget, collapse: collapse}.writeTargetStatementSections(plans, sections)
		return
	}
	for _, g := range plans {
		if !g.showsPlan() {
			if g.Primary {
				writePrimaryTargetDisclosures(sb, data, g)
			}
			continue
		}
		switch {
		case headed:
			writeTargetGroupHeading(sb, level, g.Members, eachAlone(g.MemberNamespaces), changingTargetCount(drift))
		case len(g.MemberNamespaces) > 0:
			// A sole plan has no heading to list its targets under, so the
			// schema each runs it under is listed above its DDL.
			writeTargetSchemaNames(sb, g.Members, eachAlone(g.MemberNamespaces))
		}
		group := data
		group.namespaceLabelsInline = namespaceLabelsInline
		// The DDL names the first target's schema, which is not every
		// target's, so it carries no schema label: the table above names
		// each target's own.
		group.namespacePerTarget = len(g.MemberNamespaces) > 0
		group.Changes = targetPlanChanges(g, data)
		group.PlanID = targetPlanID(g, data)
		statements, vschema := countChanges(group.Changes)
		// A cut block's marker names whose plan it points at. Under a heading
		// the heading names the group; a sole plan has none, so the marker
		// names the target itself.
		var restore func()
		if headed {
			restore = budget.forTargetGroup(g.Members)
		} else {
			restore = budget.forSoleTargetGroup(g.Members, 0)
		}
		if collapse && statements+vschema > 1 {
			writeCollapsibleKeyspaceChanges(sb, group, statements, budget)
		} else {
			writeKeyspaceChanges(sb, group, budget)
		}
		restore()
		// A refused change is disclosed under the DDL it refuses, naming the
		// targets that refuse it, so the reader sees what fails and where.
		if len(g.BlockedChanges) > 0 {
			writeBlockedChanges(sb, g.BlockedChanges, budget)
		}
		// A direct change is disclosed the same way, naming the targets that
		// run its write-blocking DDL.
		if len(g.DirectChanges) > 0 {
			writeDirectChanges(sb, g.DirectChanges, data.DatabaseType, data.IsMySQL, data.directNotesDeferCutover())
		}
		// So is an unsafe change, which `--allow-unsafe` consents to on every
		// target, wherever the reader still decides whether it runs. The
		// primary's group discloses its own with the primary plan's.
		if g.Primary {
			writePrimaryTargetDisclosures(sb, data, g)
		} else if unsafe := g.unsafeBeyondPrimaryPlan(); len(unsafe) > 0 && data.disclosesUnsafeChanges() {
			writeUnsafeWarning(sb, unsafe, nil, data.DatabaseType, data.IsMySQL, !data.applyInstructionCarriesDropSteps())
		}
		writeTargetDiscardedCopies(sb, data, g)
	}
}

// writeTargetPlanRows writes a rollout's target plans as a table with one row
// per target, for a comment too large to hold a section per target group. A
// row names the target, its schemas, what its plan changes, and the stored
// plan that holds its DDL, so the reader can still review every target from
// the comment and print any target's DDL by the ID in its row. What a section
// would disclose beyond that still follows the table under a heading for the
// group: the changes the engine refuses (RV-4), the changes that run as
// direct DDL, and the unfinished copies applying discards, which an apply
// asks consent for copy by copy (RV-3). Unsafe changes are counted in each
// row, and the primary plan's are named under its group, as its section would
// name them: they cover one plan, so they do not grow with the rollout. The
// apply instructions ask for `--allow-unsafe` for every one.
func writeTargetPlanRows(sb *strings.Builder, data PlanCommentData, plans []DeploymentPlanGroup, level string, budget *ddlBlockBudget) {
	fmt.Fprintf(sb, "%s Target plans\n\n", level)
	fmt.Fprintf(sb, "The targets' plans are too large to show in one comment, so each target is listed with what its plan changes. %s prints a target's full plan.\n\n",
		ui.CodeSpan(cliCommand(data.CLIName, "list-plans "+environmentFlag(data.Environment)+" PLAN")))
	namespaces := "Keyspaces"
	if data.IsMySQL || schema.DialectForDatabaseType(data.DatabaseType) == schema.DialectPostgres {
		namespaces = "Schemas"
	}
	fmt.Fprintf(sb, "| Target | %s | Changes | Plan |\n|---|---|---|---|\n", namespaces)
	for _, g := range plans {
		if !g.showsPlan() {
			continue
		}
		group := data
		group.Changes = targetPlanChanges(g, data)
		if !g.Primary {
			group.BlockedChanges = g.BlockedChanges
		}
		groupSchemas := tableCellText(strings.Join(inlineCodeList(planNamespaces(group.Changes)), ", "))
		plan := inlineCodeCell(targetPlanID(g, data))
		for i, member := range g.Members {
			changes := targetRowSummary(group, g, i)
			if unsafe := targetUnsafeFindingCount(data, g, member); unsafe > 0 {
				changes += fmt.Sprintf(" · %d unsafe", unsafe)
			}
			fmt.Fprintf(sb, "| %s | %s | %s | %s |\n", inlineCodeCell(member), targetRowSchemas(g, i, groupSchemas), tableCellText(changes), plan)
		}
	}
	sb.WriteString("\n")
	for _, g := range plans {
		if !targetGroupHasRowDisclosures(data, g) {
			continue
		}
		// The rows above already name each target's schema, so the heading
		// over a group's disclosures names only its targets.
		writeTargetGroupHeading(sb, level+"#", g.Members, nil, changingTargetCount(data.DeploymentDrift))
		if g.Primary {
			writePrimaryExistingCopies(sb, data, g)
		}
		if len(g.BlockedChanges) > 0 {
			writeBlockedChanges(sb, g.BlockedChanges, budget)
		}
		if len(g.DirectChanges) > 0 {
			writeDirectChanges(sb, g.DirectChanges, data.DatabaseType, data.IsMySQL, data.directNotesDeferCutover())
		}
		if g.Primary {
			writePrimaryPlanUnsafeWarning(sb, data, nil)
		}
		writeTargetDiscardedCopies(sb, data, g)
	}
}

// targetRowSummary is the Changes cell of the row for a group's i-th member.
// The group's Changes mark a statement refused when any of its members
// refuses it, so the row counts only the refusals that member's own plan
// makes, from MemberRefusals, and the refused changes with no statement that
// name it. A group without MemberRefusals is summarized as a whole.
func targetRowSummary(group PlanCommentData, g DeploymentPlanGroup, i int) string {
	if i >= len(g.MemberRefusals) {
		return SummarizeChanges(group)
	}
	member := group
	member.Changes = withOnlyRefusals(group.Changes, g.MemberRefusals[i])
	member.BlockedChanges = nil
	for _, bc := range g.BlockedChanges {
		// A refusal every member makes names no targets.
		if len(bc.Targets) == 0 || slices.Contains(bc.Targets, g.Members[i]) {
			member.BlockedChanges = append(member.BlockedChanges, bc)
		}
	}
	return SummarizeChanges(member)
}

// RefusedByNamespace lists, by namespace, the statements changes mark refused.
func RefusedByNamespace(changes []KeyspaceChangeData) map[string][]string {
	var out map[string][]string
	for _, ks := range changes {
		for _, stmt := range keyspaceStatements(ks) {
			if !ks.Refused[stmt] {
				continue
			}
			if out == nil {
				out = make(map[string][]string)
			}
			out[ks.Keyspace] = append(out[ks.Keyspace], stmt)
		}
	}
	return out
}

// withOnlyRefusals is changes with exactly the statements refused, by
// namespace, marked refused. changes is not modified.
func withOnlyRefusals(changes []KeyspaceChangeData, refused map[string][]string) []KeyspaceChangeData {
	out := slices.Clone(changes)
	for i := range out {
		out[i].Refused = nil
		for _, stmt := range refused[out[i].Keyspace] {
			if out[i].Refused == nil {
				out[i].Refused = make(map[string]bool)
			}
			out[i].Refused[stmt] = true
		}
	}
	return out
}

// targetUnsafeFindingCount counts the unsafe findings one target's own plan
// carries, as the unsafe warning counts them. Targets that share DDL can
// still differ in what is unsafe, since each verdict is read from that
// target's schema, so the primary target counts the primary plan's findings
// and every other target counts its group's findings that name it.
func targetUnsafeFindingCount(data PlanCommentData, g DeploymentPlanGroup, target string) int {
	if g.Primary && len(g.Members) > 0 && target == g.Members[0] {
		if !data.HasUnsafeChanges {
			return 0
		}
		return countUnsafeFindings(data.UnsafeChanges)
	}
	var own []UnsafeChangeData
	for _, c := range g.UnsafeChanges {
		// A change every member carries names no targets.
		if len(c.Targets) == 0 || slices.Contains(c.Targets, target) {
			own = append(own, c)
		}
	}
	return countUnsafeFindings(own)
}

// targetGroupHasRowDisclosures reports whether a target group listed by row
// has more to disclose than its rows say: refusals, direct changes, copies
// already on its targets, or the primary plan's unsafe findings.
func targetGroupHasRowDisclosures(data PlanCommentData, g DeploymentPlanGroup) bool {
	if g.Primary && (hasExistingCopies(data) || primaryPlanDisclosesUnsafe(data)) {
		return true
	}
	if len(g.BlockedChanges) > 0 || len(g.DirectChanges) > 0 {
		return true
	}
	for _, c := range data.DeploymentDrift.DiscardedCopies {
		if slices.Contains(g.Members, c.Target) {
			return true
		}
	}
	return false
}

// targetRowSchemas is the Schemas cell of the row for a group's i-th member.
// A group whose members run its DDL under schemas of their own names each
// member's schema in MemberNamespaces, since the group's Changes name only the
// first member's. Any other group's members share the schemas its Changes name.
func targetRowSchemas(g DeploymentPlanGroup, i int, groupSchemas string) string {
	if i < len(g.MemberNamespaces) && g.MemberNamespaces[i] != "" {
		return inlineCodeCell(g.MemberNamespaces[i])
	}
	return groupSchemas
}

// planNamespaces lists, in order, the namespaces a plan's changes name.
func planNamespaces(changes []KeyspaceChangeData) []string {
	var names []string
	for _, ks := range changes {
		if ks.Keyspace != "" && !slices.Contains(names, ks.Keyspace) {
			names = append(names, ks.Keyspace)
		}
	}
	return names
}

// writeTargetDiscardedCopies writes, under a target group's plan, the
// unfinished copies applying its targets' own plans discards, one section per
// target. The primary target's are written with its other disclosures. Each
// section names its target unless the group's heading already names that
// target alone.
func writeTargetDiscardedCopies(sb *strings.Builder, data PlanCommentData, g DeploymentPlanGroup) {
	for _, target := range g.Members {
		var copies []ExistingCopyData
		for _, c := range data.DeploymentDrift.DiscardedCopies {
			if c.Target == target {
				copies = append(copies, c.Copy)
			}
		}
		if len(copies) == 0 {
			continue
		}
		if !headedByItself(data.DeploymentDrift, g) {
			fmt.Fprintf(sb, "On target %s:\n\n", ui.CodeSpan(target))
		}
		writeDiscardedCopies(sb, copies, data.applyingWithoutConfirmation())
	}
}

// writePrimaryTargetDisclosures writes, under the primary target's group, the
// disclosures read from the primary target: the copies already on it and the
// unsafe changes in its plan, with any its group's other targets carry beyond
// them. Written after the last group instead, they would sit under whichever
// target's heading came last and read as that target's. Copies are read from
// the primary only, so in a group of several targets they name it.
func writePrimaryTargetDisclosures(sb *strings.Builder, data PlanCommentData, g DeploymentPlanGroup) {
	writePrimaryExistingCopies(sb, data, g)
	writePrimaryPlanUnsafeWarning(sb, data, g.unsafeBeyondPrimaryPlan())
}

// primaryPlanDisclosesUnsafe reports whether the comment names the primary
// plan's unsafe findings.
func primaryPlanDisclosesUnsafe(data PlanCommentData) bool {
	return data.HasUnsafeChanges && len(data.UnsafeChanges) > 0 && data.disclosesUnsafeChanges()
}

// writePrimaryPlanUnsafeWarning writes the primary plan's unsafe findings,
// followed by beyond, the findings the primary's group's other targets carry
// beyond them. The findings carry the same attribution notes the plan-wide
// warning would, since the attribution section folds into them on the same
// condition.
func writePrimaryPlanUnsafeWarning(sb *strings.Builder, data PlanCommentData, beyond []UnsafeChangeData) {
	if !data.disclosesUnsafeChanges() {
		return
	}
	var unsafe []UnsafeChangeData
	if data.HasUnsafeChanges {
		unsafe = append(unsafe, data.UnsafeChanges...)
	}
	unsafe = append(unsafe, beyond...)
	if len(unsafe) > 0 {
		notes, _ := unsafeAttributionNotes(data, data.HasUnsafeChanges && len(data.UnsafeChanges) > 0 && attributionStillActionable(data))
		writeUnsafeWarning(sb, unsafe, notes, data.DatabaseType, data.IsMySQL, !data.applyInstructionCarriesDropSteps())
	}
}

// writePrimaryExistingCopies writes the copies already on the primary target
// under its group. They are read from the primary alone, so under a heading
// that names several targets they name the one that holds them.
func writePrimaryExistingCopies(sb *strings.Builder, data PlanCommentData, g DeploymentPlanGroup) {
	if hasExistingCopies(data) && !headedByItself(data.DeploymentDrift, g) {
		fmt.Fprintf(sb, "On target %s:\n\n", ui.CodeSpan(g.Members[0]))
	}
	writeExistingCopies(sb, data)
}

// headedByItself reports whether a target group renders under a heading that
// names its one target, so a line about that target need not name it again.
func headedByItself(drift *DeploymentDriftData, g DeploymentPlanGroup) bool {
	return len(g.Members) == 1 && !g.Empty() && len(workingTargetGroups(drift)) > 1
}

func hasExistingCopies(data PlanCommentData) bool {
	return len(data.DiscardedCopies) > 0 || len(data.AdoptedCopies) > 0 || len(data.RunningCopies) > 0
}

// writeExistingCopies writes the copies already on the target: those applying
// would discard, resume, or join.
func writeExistingCopies(sb *strings.Builder, data PlanCommentData) {
	if len(data.DiscardedCopies) > 0 {
		writeDiscardedCopies(sb, data.DiscardedCopies, data.applyingWithoutConfirmation())
	}
	if len(data.AdoptedCopies) > 0 {
		writeAdoptedCopies(sb, data.AdoptedCopies, data.applyingWithoutConfirmation())
	}
	if len(data.RunningCopies) > 0 {
		writeRunningCopies(sb, data.RunningCopies, data.applyingWithoutConfirmation())
	}
}

// TargetPlanUnsafeChanges lists the unsafe changes the rendered target plans
// carry beyond the primary plan's own, each naming the targets that carry it,
// so the unsafe gate and its refusal cover every target an apply runs. Empty
// when the drift renders no target plans.
func TargetPlanUnsafeChanges(drift *DeploymentDriftData) []UnsafeChangeData {
	if !RendersTargetPlans(drift) {
		return nil
	}
	var out []UnsafeChangeData
	for _, g := range drift.Plans {
		for _, c := range g.unsafeBeyondPrimaryPlan() {
			if len(c.Targets) == 0 {
				c.Targets = slices.Clone(g.Members)
				c.TotalTargets = 0
			}
			out = append(out, c)
		}
	}
	return out
}

// unsafeBeyondPrimaryPlan lists the group's unsafe changes the primary plan
// does not already disclose. That is every one of a group other than the
// primary target's. The primary target's group shares its DDL, but each
// target's unsafe verdict is read from that target's own schema, so a sibling
// can find a statement unsafe that the primary target does not: those are the
// changes listed with targets that leave the primary target, its first
// member, out.
func (g DeploymentPlanGroup) unsafeBeyondPrimaryPlan() []UnsafeChangeData {
	if !g.Primary {
		return g.UnsafeChanges
	}
	if len(g.Members) == 0 {
		return nil
	}
	primary := g.Members[0]
	var out []UnsafeChangeData
	for _, c := range g.UnsafeChanges {
		// A change every member carries names no targets, and the primary
		// target is one of them.
		if len(c.Targets) == 0 || slices.Contains(c.Targets, primary) {
			continue
		}
		out = append(out, c)
	}
	return out
}

// targetPlansDiscloseDirect reports whether the rendered target plans carry
// the primary plan's direct changes under the primary target's own group, so
// the plan-wide section would only repeat them. The primary plan whose group
// carries none keeps the plan-wide section, so the comment never leaves a direct
// statement unsaid because the two sources disagree.
func targetPlansDiscloseDirect(data PlanCommentData) bool {
	if !RendersTargetPlans(data.DeploymentDrift) {
		return false
	}
	for _, g := range data.DeploymentDrift.Plans {
		if g.Primary {
			return len(g.DirectChanges) > 0
		}
	}
	return false
}

// targetPlansDiscloseBlocked reports whether the rendered target plans carry
// the plan's blocked changes under their own groups, so the plan-wide section
// would only repeat them. The primary plan with blocked changes that no group
// carries keeps the plan-wide section: a refused change is never left unsaid
// because the two sources disagree.
func targetPlansDiscloseBlocked(data PlanCommentData) bool {
	if !RendersTargetPlans(data.DeploymentDrift) {
		return false
	}
	for _, g := range data.DeploymentDrift.Plans {
		if len(g.BlockedChanges) > 0 {
			return true
		}
	}
	return len(data.BlockedChanges) == 0
}

// combinedTargetPlanChanges merges every target's plan into the one change list
// the plan summary counts, the way a sharded keyspace's summary counts each
// distinct statement once however many shards run it.
//
// A target whose only work in a keyspace is a finalize shows that finalize in
// its own plan, so the summary counts it even when another target runs DDL in
// the same keyspace: the keyspace is then listed a second time, with the
// finalize alone.
func combinedTargetPlanChanges(data PlanCommentData) []KeyspaceChangeData {
	var combined []KeyspaceChangeData
	byKeyspace := make(map[string]int)
	seen := make(map[string]map[string]struct{})
	finalizeOnly := make(map[string]bool)
	for _, g := range data.DeploymentDrift.Plans {
		if g.Empty() {
			continue
		}
		for _, ks := range targetPlanChanges(g, data) {
			i, ok := byKeyspace[ks.Keyspace]
			if !ok {
				i = len(combined)
				byKeyspace[ks.Keyspace] = i
				combined = append(combined, KeyspaceChangeData{Keyspace: ks.Keyspace})
				seen[ks.Keyspace] = make(map[string]struct{})
			}
			combined[i].VSchemaChanged = combined[i].VSchemaChanged || ks.VSchemaChanged
			if finalizeIsOnlyWork(ks) {
				finalizeOnly[ks.Keyspace] = true
			}
			for _, stmt := range keyspaceStatements(ks) {
				// A statement any target refuses is counted as refused,
				// whichever target's copy of it is kept.
				if ks.Refused[stmt] {
					if combined[i].Refused == nil {
						combined[i].Refused = make(map[string]bool)
					}
					combined[i].Refused[stmt] = true
				}
				if _, dup := seen[ks.Keyspace][stmt]; dup {
					continue
				}
				seen[ks.Keyspace][stmt] = struct{}{}
				combined[i].Statements = append(combined[i].Statements, stmt)
			}
		}
	}
	for i, n := 0, len(combined); i < n; i++ {
		ks := combined[i].Keyspace
		if !finalizeOnly[ks] {
			continue
		}
		if keyspaceStatementCount(combined[i]) == 0 && !combined[i].VSchemaChanged {
			combined[i].Finalize = true
			continue
		}
		combined = append(combined, KeyspaceChangeData{Keyspace: ks, Finalize: true})
	}
	return combined
}

// countCommentDDLBlocks counts the DDL sections a plan's comment renders: the
// primary plan's, or every target plan's when the rollout renders them.
func countCommentDDLBlocks(data PlanCommentData) int {
	if !RendersTargetPlans(data.DeploymentDrift) {
		return countPlanDDLBlocks(data.Changes, data.IsMySQL)
	}
	count := 0
	for _, g := range data.DeploymentDrift.Plans {
		if !g.Empty() {
			count += countPlanDDLBlocks(targetPlanChanges(g, data), data.IsMySQL)
		}
	}
	return count
}

// driftDetailSuffix renders a deployment's drift detail as a trailing clause, or
// an empty string when there is no detail. The detail can quote names from the
// schema files, so it is written as markdownReason writes a reason: on one
// line, with nothing in it able to start markdown of its own.
func driftDetailSuffix(detail string) string {
	if detail == "" {
		return ""
	}
	return " — " + markdownReason(detail)
}

// writeBlockedChanges writes the section for statements the engine refuses,
// naming each table and a sanitized, Markdown-safe engine reason. There is no
// opt-in flag that lets these through — the remedy is whatever each reason
// names: an unsupported shape needs a rewrite, a missing grant needs
// provisioning.
//
// A section lists at most maxRenderedBlockedChanges entries, each that fits
// what is left of the comment's shared allowance for them, and counts the
// rest, so a plan with hundreds of refusals still renders its SQL and the
// fixes it can show. Every refusal stays in the stored plan.
func writeBlockedChanges(sb *strings.Builder, changes []BlockedChangeData, budget *ddlBlockBudget) {
	n := blockedStatementCount(changes)
	fmt.Fprintf(sb, glyph.Refused+" **Cannot apply**: %d %s the engine refuses to execute\n", n, pluralize("change", n))
	listed := 0
	for _, c := range changes {
		if listed == maxRenderedBlockedChanges {
			break
		}
		table := blockedChangeLabel(c)
		if len(c.Targets) > 0 {
			table = fmt.Sprintf("%s on %s", table, planGroupList(targetNoun, c.Targets, c.TotalTargets))
		}
		var entry strings.Builder
		writeBlockedChangeItem(&entry, c, table)
		if !budget.takeBlockedEntry(entry.Len()) {
			continue
		}
		sb.WriteString(entry.String())
		listed++
	}
	if hidden := len(changes) - listed; hidden > 0 {
		fmt.Fprintf(sb, "- …and %d more %s, listed by `plan` on the command line\n", hidden, pluralize("refusal", hidden))
	}
	sb.WriteString("\n")
}

// maxRenderedBlockedChanges bounds how many refusals one Cannot apply section
// lists. The ones beyond it are counted, not dropped silently.
const maxRenderedBlockedChanges = 25

// maxBlockedChangesBytes bounds the refusals one comment lists across every
// Cannot apply section, every environment's and target group's together, well
// inside GitHub's comment limit, as maxPlanProblemsBytes does for refused
// statements.
const maxBlockedChangesBytes = 24 * 1024

// BlockedChangesData is the plan's blocked changes as the plan comment lists
// them, from the derivation the CLI plan lists too.
func BlockedChangesData(plan *apitypes.PlanResponse) []BlockedChangeData {
	var out []BlockedChangeData
	for _, bc := range plan.BlockedChanges() {
		out = append(out, BlockedChangeData{
			Namespace:   bc.Namespace,
			Table:       bc.Table,
			Reason:      bc.Reason,
			Steps:       bc.Steps,
			Shards:      bc.Shards,
			TotalShards: bc.TotalShards,
			Statements:  bc.Statements,
			Unrefused:   bc.Unrefused,

			WithoutStatement: bc.WithoutStatement,
		})
	}
	return out
}

// blockedStatementCount is how many statements the blocked changes stand for,
// counting each change's steps.
func blockedStatementCount(changes []BlockedChangeData) int {
	n := 0
	for _, c := range changes {
		n += max(c.Steps, 1)
	}
	return n
}

// blockedChangeLabel names a blocked change's table, with how many of its
// statements are refused when there are several, and the shards it is
// refused on.
func blockedChangeLabel(c BlockedChangeData) string {
	var details []string
	if c.Steps > 1 {
		details = append(details, fmt.Sprintf("%d steps", c.Steps))
	}
	if len(c.Shards) > 0 {
		details = append(details, planShardList(c.Shards, c.TotalShards))
	}
	if len(details) == 0 {
		return ui.CodeSpan(c.Table)
	}
	return fmt.Sprintf("%s (%s)", ui.CodeSpan(c.Table), strings.Join(details, "; "))
}

// directDisclosureCopy returns the direct-execution disclosure's label, how its
// header says the changes run, and the footer under the list, keyed by database
// type.
// What a direct statement does to the table while it runs is engine-specific:
// an engine that adopts direct execution adds its own copy here rather than
// inheriting another engine's semantics.
//
// The MySQL label links to the documentation, which states how a direct
// statement takes its metadata lock, the limits of the session kill, and when
// the apply fails as busy, so the comment carries no footer. Undoing a direct
// statement is the same inverse schema change as for any other MySQL change,
// none of which has a revert window, so the MySQL copy does not warn about
// reverting.
func directDisclosureCopy(databaseType string, isMySQL bool) (label, runsAs, consequence string) {
	// Strata is sharded MySQL: a direct statement there is the same native
	// MySQL DDL, executed per shard.
	databaseType = strings.TrimSpace(databaseType)
	if databaseType == storage.DatabaseTypeMySQL || databaseType == storage.DatabaseTypeStrata || isMySQL {
		return "[Direct execution](" + ui.DirectExecutionDocURL + ")", "native MySQL DDL, not through Spirit", ""
	}
	// Deliberately conservative fallback for an engine that emits direct
	// verdicts without registering its own copy above: disclose the broadest
	// impact rather than understate what the change does.
	return "Direct execution", "native DDL",
		"Each table is unavailable until its statement finishes, and the change is **not revertible**."
}

// writePausedApplyCause renders the cause in the same shape as the disclosures
// around it, so a reader scanning for warnings finds this one where they find
// the rest rather than below the plan in the footer.
func writePausedApplyCause(sb *strings.Builder, cause *PausedApplyCauseData) {
	fmt.Fprintf(sb, glyph.Attention+" **%s**\n", cause.Heading)
	for _, entry := range cause.Entries {
		fmt.Fprintf(sb, "- %s\n", entry)
	}
	sb.WriteString("\n")
}

// writeUnsafeChangesNotShown names, on a paused comment that asks for
// --allow-unsafe again, the unsafe changes the plan the flag was given against
// did not have, so the reader sees which ones the apply's opt-in never covered
// before typing the flag for them.
func writeUnsafeChangesNotShown(sb *strings.Builder, data PlanCommentData) {
	if !data.reasksUnsafeConsent() || len(data.UnsafeChangesNotShown) == 0 {
		return
	}
	drops, rest := splitDestructiveDrops(data.UnsafeChangesNotShown, data.DatabaseType)
	n := countUnsafeFindings(data.UnsafeChangesNotShown)
	fmt.Fprintf(sb, "%s **%s**: %d unsafe %s\n", glyph.Attention, unsafeChangesNotShownHeading(data), n, pluralize("change", n))
	writeUnsafeFindingList(sb, drops, rest, nil)
	sb.WriteString("\n")
}

// unsafeChangesNotShownHeading names the section that lists the unsafe
// changes the plan the apply's --allow-unsafe was given against did not have.
func unsafeChangesNotShownHeading(data PlanCommentData) string {
	return "Not in " + data.UnsafeConsentComparedWith
}

// writeDirectChanges writes the section for statements the direct execution
// policy routes to native DDL, naming each table and the planner's reason
// (the table's measured size). The footer, when there is one, says what running
// them does to the table. It mentions --defer-cutover only when the flag is or
// can still be in play: a direct statement has no cutover, so the flag leaves
// these statements alone even though it defers the rest of the plan's.
func writeDirectChanges(sb *strings.Builder, changes []DirectChangeData, databaseType string, isMySQL, deferCutover bool) {
	label, runsAs, consequence := directDisclosureCopy(databaseType, isMySQL)
	var footer []string
	if consequence != "" {
		footer = append(footer, consequence)
	}
	if deferCutover {
		footer = append(footer, "`--defer-cutover` does not apply to these direct statements: they have no cutover to defer.")
	}
	n := len(changes)
	fmt.Fprintf(sb, "⚙️ **%s**: %d %s will run as %s\n", label, n, pluralize("change", n), runsAs)
	for _, c := range changes {
		table := ui.CodeSpan(c.Table)
		if len(c.Namespaces) > 0 {
			table += " in " + presentation.NamespacesPhrase(c.NamespaceNoun, c.Namespaces, c.TotalNamespaces, ui.CodeSpan)
		}
		if len(c.Shards) > 0 {
			table = fmt.Sprintf("%s (%s)", table, planShardList(c.Shards, c.TotalShards))
		}
		if len(c.Targets) > 0 {
			table = fmt.Sprintf("%s on %s", table, planGroupList(targetNoun, c.Targets, c.TotalTargets))
		}
		writeEngineReasonItem(sb, table, c.Reason)
		writeNamespaceNameGrid(sb, "  ", presentation.NamespaceScope{Noun: c.NamespaceNoun, Total: c.TotalNamespaces}, c.Namespaces)
	}
	if len(footer) > 0 {
		sb.WriteString("\n" + strings.Join(footer, " ") + "\n")
	}
	sb.WriteString("\n")
}

// writeBlockedChangeItem lists one blocked change under label. A table that
// plans more than one statement names the ones refused: the label names a
// lone one, and several refused for one reason are listed under it, one per
// line. A line after them says how many of the table's statements are not
// refused.
func writeBlockedChangeItem(sb *strings.Builder, c BlockedChangeData, label string) {
	if len(c.Statements) == 1 {
		label = fmt.Sprintf("%s (`%s`)", label, inlineCodeStatement(c.Statements[0]))
	}
	writeEngineReasonItem(sb, label, c.Reason)
	if len(c.Statements) > 1 {
		for _, statement := range c.Statements {
			fmt.Fprintf(sb, "  - `%s`\n", inlineCodeStatement(statement))
		}
	}
	if c.Unrefused > 0 {
		fmt.Fprintf(sb, "  - %s\n", presentation.BlockedChangeOthersUnrefused(ui.CodeSpan(c.Table), c.Unrefused))
	}
}

// writeEngineReasonItem keeps one cause in the established one-line shape and
// gives each additional independent cause its own nested Markdown bullet. A
// cause the engine gave with steps lists them beneath it as a numbered list,
// so the reader sees what blocks the change on one line and what to do first
// on the next. A cause is judged empty after sanitization, so a reason made
// only of characters the sanitizer strips falls back to the bare table line
// instead of a dangling colon.
func writeEngineReasonItem(sb *strings.Builder, table, reason string) {
	causes := presentation.InlineBlockedCauses(reason)
	if len(causes) == 0 {
		fmt.Fprintf(sb, "- %s\n", table)
		return
	}
	fmt.Fprintf(sb, "- %s: %s\n", table, engineReasonMarkdown(causes[0].Headline))
	writeEngineReasonSteps(sb, "  ", causes[0].Steps)
	for _, cause := range causes[1:] {
		fmt.Fprintf(sb, "  - %s\n", engineReasonMarkdown(cause.Headline))
		writeEngineReasonSteps(sb, "    ", cause.Steps)
	}
}

// writeEngineReasonSteps lists a cause's steps as a numbered list indented
// under the bullet that names the cause.
func writeEngineReasonSteps(sb *strings.Builder, indent string, steps []string) {
	for i, step := range steps {
		fmt.Fprintf(sb, "%s%d. %s\n", indent, i+1, engineReasonMarkdown(step))
	}
}

// engineReasonMarkdown renders an engine's reason for refusing a change on one
// line of Markdown. The code spans the engine wrote around table, type, and
// relation names, and around the SQL it tells the reader to run, stay code
// spans; every character outside them is escaped as prose, since the reason
// carries names from the PR author's schema. A code span renders its contents
// literally, so a name inside one cannot start a link, an HTML tag, or a
// mention.
func engineReasonMarkdown(reason string) string {
	return mapOutsideCodeSpans(reason, escapeProse)
}

// writeUnsafeWarning lists the unsafe findings. attributionNotes carries the
// attribution for findings that undo another pull request's change, so the
// reader learns where a change came from on the finding itself. When
// dropTips is set, a tip on making each destructive drop safe follows the
// list; it is unset where the comment's apply instruction carries those steps
// instead, so the reader meets them once, beside the command they precede.
func writeUnsafeWarning(sb *strings.Builder, changes []UnsafeChangeData, attributionNotes *unsafeAttribution, databaseType string, isMySQL, dropTips bool) {
	drops, rest := splitDestructiveDrops(changes, databaseType)
	fmt.Fprintf(sb, "%s **Issues**: %s\n", glyph.Attention, unsafeCountPhrase(drops, rest))
	writeUnsafeFindingList(sb, drops, rest, attributionNotes)
	writeUnsafeAttributionDisclosure(sb, changes, attributionNotes)
	sb.WriteString("\n")
	if dropTips {
		writeUnsafeDropTips(sb, drops, databaseType, isMySQL)
	}
}

// unsafeCountPhrase counts the unsafe findings for a header, and when they
// mix destructive drops with findings that destroy nothing, how many are
// drops, so the reader knows a drop is in the list before reading it.
func unsafeCountPhrase(drops, rest []UnsafeChangeData) string {
	d := countUnsafeFindings(drops)
	n := d + countUnsafeFindings(rest)
	phrase := fmt.Sprintf("%d unsafe %s detected", n, pluralize("change", n))
	if len(drops) == 0 || len(rest) == 0 {
		return phrase
	}
	return fmt.Sprintf("%s (%d %s)", phrase, d, pluralize("drop", d))
}

// writeUnsafeFindingList writes the unsafe findings as one numbered list, one
// line per finding, so the list is exactly as long as the header's count and
// operators can reference a finding by its number. The destructive drops come
// first, so a drop never sits below dozens of advisory findings; the
// header's drop count and each finding's own text say which ones they are.
// A long list shows its first findings and folds the rest, as
// unsafeFindingsShown decides; numbering runs on into the fold.
func writeUnsafeFindingList(sb *strings.Builder, drops, rest []UnsafeChangeData, attributionNotes *unsafeAttribution) {
	var lines []string
	for _, c := range drops {
		lines = append(lines, unsafeFindingLines(c, attributionNotes)...)
	}
	dropLines := len(lines)
	for _, c := range rest {
		lines = append(lines, unsafeFindingLines(c, attributionNotes)...)
	}
	shown := unsafeFindingsShown(len(lines), dropLines)
	for i, line := range lines[:shown] {
		fmt.Fprintf(sb, "%d. %s\n", i+1, line)
	}
	hidden := len(lines) - shown
	if hidden == 0 {
		return
	}
	fmt.Fprintf(sb, "\n<details>\n<summary>%d more unsafe %s</summary>\n\n", hidden, pluralize("change", hidden))
	for i, line := range lines[shown:] {
		fmt.Fprintf(sb, "%d. %s\n", shown+i+1, line)
	}
	sb.WriteString("\n</details>\n")
}

// unsafeFindingsShown is how many of a list's findings render open: the
// first unsafeFindingsFoldThreshold, or every destructive drop when there are
// more, since a drop never folds. A fold that would hide a single finding
// shows it instead, since its summary would be as long as the line it hides.
func unsafeFindingsShown(total, drops int) int {
	shown := max(unsafeFindingsFoldThreshold, drops)
	if total-shown <= 1 {
		return total
	}
	return shown
}

// writeUnsafeAttributionDisclosure says what the attribution notes mean and
// what to do about each kind the findings carry. Merging the base branch
// brings in a named PR's change only once that PR merges into this
// repository, so a PR from another repository gets its own remedy, and a
// note whose lookup failed names none and gets the retry.
func writeUnsafeAttributionDisclosure(sb *strings.Builder, changes []UnsafeChangeData, attributionNotes *unsafeAttribution) {
	kinds := attributionNotes.noteKinds(changes)
	if kinds.sameRepository {
		sb.WriteString("\nEach open PR from this repository named above applied its change to that object before merging, and this PR's schema files differ from that change. If this PR does not mean to change that work, wait for the named PR to merge, then merge the base branch into this branch.\n")
	}
	if kinds.otherRepository {
		sb.WriteString("\nA PR named above from another repository applied its change before merging, and this PR's schema files differ from that change. Merging the base branch does not bring that change in, so if this PR does not mean to change that work, add it to this PR's schema files and plan again.\n")
	}
	if kinds.unresolved {
		sb.WriteString("\nWhere ownership could not be established, SchemaBot could not check whether another open PR applied that change. Plan again to retry the lookup.\n")
	}
}

// attributionNoteKinds is which kinds of attribution note the findings
// carry, each with its own remedy.
type attributionNoteKinds struct {
	sameRepository, otherRepository, unresolved bool
}

// noteKinds reports which kinds of attribution note the findings of changes
// carry: a named PR in the comment's repository, a named PR in another
// repository, or a lookup that could not establish ownership, which names no
// PR (noteFor).
func (n *unsafeAttribution) noteKinds(changes []UnsafeChangeData) attributionNoteKinds {
	var kinds attributionNoteKinds
	for _, c := range changes {
		for _, finding := range unsafeFindings(c) {
			owners := n.ownersFor(c, finding)
			if slices.ContainsFunc(owners, func(a AttributedChangeData) bool { return a.Unresolved }) {
				kinds.unresolved = true
				continue
			}
			for _, a := range owners {
				if n.commentRepo != "" && a.Repository == n.commentRepo {
					kinds.sameRepository = true
				} else {
					kinds.otherRepository = true
				}
			}
		}
	}
	return kinds
}

// splitDestructiveDrops separates the unsafe changes that drop a table,
// column, index or partition from the rest, each in plan order, so the drops
// lead the list and stay in view while the findings that destroy nothing
// fold.
func splitDestructiveDrops(changes []UnsafeChangeData, databaseType string) (drops, rest []UnsafeChangeData) {
	parser := dropStatementParser(databaseType)
	for _, c := range changes {
		if classifyUnsafeDrops(c, databaseType, parser).any() {
			drops = append(drops, c)
			continue
		}
		rest = append(rest, c)
	}
	return drops, rest
}

// unsafeChangeLabel names an unsafe change's table, with the shards and the
// targets that carry it when that is not all of them.
func unsafeChangeLabel(c UnsafeChangeData) string {
	table := ui.CodeSpan(c.Table)
	if c.TotalNamespaces > 0 && len(c.Namespaces) > 0 {
		table += " in " + presentation.NamespacesPhrase(c.NamespaceNoun, c.Namespaces, c.TotalNamespaces, ui.CodeSpan)
	}
	if len(c.Shards) > 0 {
		table = fmt.Sprintf("%s (%s)", table, planShardList(c.Shards, c.TotalShards))
	}
	if len(c.Targets) > 0 {
		table = fmt.Sprintf("%s on %s", table, planGroupList(targetNoun, c.Targets, c.TotalTargets))
	}
	return table
}

// unsafeAttribution is the attribution the unsafe findings carry: for each
// attributed table, every owner whose work a finding on it may undo.
type unsafeAttribution struct {
	byTable     map[string][]AttributedChangeData
	parser      ddl.StatementParser
	commentRepo string
	// planned caches each planned statement's objects, so a statement is
	// parsed once per render however many findings and owners consult it.
	planned map[string]*ddl.ObjectChanges
}

// plannedChange is what a change's statement does to its table's objects,
// read once and then reused (ReadPlannedChange).
func (n *unsafeAttribution) plannedChange(c UnsafeChangeData) *ddl.ObjectChanges {
	if change, ok := n.planned[c.DDL]; ok {
		return change
	}
	change := ReadPlannedChange(c.Table, c.DDL, n.parser)
	n.planned[c.DDL] = change
	return change
}

// ownersFor is every owner whose work one finding of a change undoes, in the
// order the lookup reported them. A change that creates its table names none:
// such a change destroys nothing, so another target's change to the same
// table, which the attribution is about, would otherwise read as the
// creation's. Nor does a finding that touches only objects an owner never did,
// since that finding is this pull request's own.
func (n *unsafeAttribution) ownersFor(c UnsafeChangeData, finding string) []AttributedChangeData {
	if n == nil || createsItsTable(c) {
		return nil
	}
	attributed := n.byTable[c.Table]
	if len(attributed) == 0 {
		return nil
	}
	column := c.FindingColumns[finding]
	planned := n.plannedChange(c)
	var owners []AttributedChangeData
	for _, a := range attributed {
		if undoesOwnerWork(a, planned, column) {
			owners = append(owners, a)
		}
	}
	return owners
}

// noteFor is the attribution note one finding of a change carries, empty when
// it carries none.
func (n *unsafeAttribution) noteFor(c UnsafeChangeData, finding string) string {
	owners := n.ownersFor(c, finding)
	if len(owners) == 0 {
		return ""
	}
	if slices.ContainsFunc(owners, func(a AttributedChangeData) bool { return a.Unresolved }) {
		return "ownership could not be established"
	}
	refs := make([]string, len(owners))
	for i, a := range owners {
		refs[i] = pullRequestRef(n.commentRepo, a.Repository, a.PullRequest)
	}
	if len(refs) == 1 {
		return "changed by open PR " + refs[0]
	}
	return "changed by open PRs " + ui.JoinWithAnd(refs)
}

// unsafeFindings is the findings of a change's unsafe reason, or one empty
// finding when the reason lists none, so every change is matched at least
// once.
func unsafeFindings(c UnsafeChangeData) []string {
	if reasons := ui.LintReasons(c.Reason); len(reasons) > 0 {
		return reasons
	}
	return []string{""}
}

// unsafeAttributionNotes returns the attribution the unsafe findings carry,
// and whether the attribution is folded into the unsafe warning. It folds only
// when that warning is shown and every attributed owner is named by a finding
// that undoes its work; otherwise the attribution keeps its own section, so no
// disclosure is lost.
func unsafeAttributionNotes(data PlanCommentData, unsafeShown bool) (*unsafeAttribution, bool) {
	if !unsafeShown || len(data.AttributedChanges) == 0 {
		return nil, false
	}
	notes := &unsafeAttribution{
		byTable:     make(map[string][]AttributedChangeData, len(data.AttributedChanges)),
		parser:      dropStatementParser(data.DatabaseType),
		commentRepo: data.Repository,
		planned:     make(map[string]*ddl.ObjectChanges, len(data.UnsafeChanges)),
	}
	for _, a := range data.AttributedChanges {
		notes.byTable[a.Table] = append(notes.byTable[a.Table], a)
	}
	for _, a := range data.AttributedChanges {
		if !notes.namesOwner(data.UnsafeChanges, a) {
			return nil, false
		}
	}
	return notes, true
}

// namesOwner reports whether some finding among changes carries the note of
// owner a.
func (n *unsafeAttribution) namesOwner(changes []UnsafeChangeData, a AttributedChangeData) bool {
	return slices.ContainsFunc(changes, func(c UnsafeChangeData) bool {
		if c.Table != a.Table {
			return false
		}
		return slices.ContainsFunc(unsafeFindings(c), func(f string) bool {
			return slices.Contains(n.ownersFor(c, f), a)
		})
	})
}

// createsItsTable reports whether an unsafe change creates its table, so the
// table is not on the target yet.
func createsItsTable(c UnsafeChangeData) bool {
	return ddl.OpToStatementType(c.ChangeType) == ddl.StatementCreateTable
}

// pullRequestRef links a pull request, by number alone when it is in the
// repository the comment is posted on and by repo#number otherwise.
func pullRequestRef(commentRepo, repo string, pr int) string {
	if commentRepo != "" && repo == commentRepo {
		return fmt.Sprintf("[#%d](%s)", pr, caller.PullRequestURL(repo, pr))
	}
	return caller.PullRequestMarkdownLink(repo, pr)
}

// unsafeFindingLines is one unnumbered line per finding in a change's unsafe
// reason: the table, the finding, and the change's attribution note when it
// carries one (unsafeAttribution.noteFor). A change with no parseable reason
// still gets a line, carrying the engine's change type when one is known so
// the finding explains itself. The table is already Markdown, as
// unsafeChangeLabel renders it; each reason is rendered here by markdownReason.
func unsafeFindingLines(c UnsafeChangeData, attributionNotes *unsafeAttribution) []string {
	table := unsafeChangeLabel(c)
	suffix := func(finding string) string {
		if note := attributionNotes.noteFor(c, finding); note != "" {
			return " (" + note + ")"
		}
		return ""
	}
	reasons := ui.LintReasons(c.Reason)
	if len(reasons) == 0 {
		if c.ChangeType != "" {
			return []string{fmt.Sprintf("%s: %s%s", table, c.ChangeType, suffix(""))}
		}
		return []string{table + suffix("")}
	}
	lines := make([]string, 0, len(reasons))
	for _, r := range reasons {
		lines = append(lines, fmt.Sprintf("%s: %s%s", table, markdownReason(r), suffix(r)))
	}
	return lines
}

// countUnsafeFindings sums the individual lint findings across changes, so
// headers count what the list below actually shows: a table whose reason
// carries several joined violations contributes each of them. A change with
// no parseable reason still counts once. The CLI's countUnsafeFindings in
// pkg/cmd/internal/templates mirrors this; the two must agree so the PR
// comment and CLI report the same count for the same plan.
func countUnsafeFindings(changes []UnsafeChangeData) int {
	n := 0
	for _, c := range changes {
		if reasons := ui.LintReasons(c.Reason); len(reasons) > 0 {
			n += len(reasons)
		} else {
			n++
		}
	}
	return n
}

// writeUnsafeDropTips writes, open beneath the drops, a tip for each step that
// makes the plan's destructive drops safe. It is the fallback for comments
// with no apply instruction to number the steps in.
func writeUnsafeDropTips(sb *strings.Builder, changes []UnsafeChangeData, databaseType string, isMySQL bool) {
	for _, step := range unsafeDropSteps(changes, databaseType, isMySQL) {
		fmt.Fprintf(sb, "%s Before allowing a destructive drop, %s.\n\n", glyph.Tip, step)
	}
}

// unsafeDropSteps is what to do before a destructive drop runs, one step per
// kind of object dropped: deploy application code that no longer uses a
// dropped table or column, and prove nothing relies on a dropped index. Each
// step is a lower-case clause with no closing period, so it reads both as a
// numbered step and after "Before allowing a destructive drop,".
func unsafeDropSteps(changes []UnsafeChangeData, databaseType string, isMySQL bool) []string {
	drops := countUnsafeDrops(changes, databaseType)
	var steps []string
	if target, ok := unsafeDropApplicationUsageTarget(drops); ok {
		steps = append(steps, fmt.Sprintf("deploy application code that no longer reads from or writes to %s", target))
	}
	if invisibleTarget, queryTarget, ok := unsafeDropIndexUsageTargets(drops); ok {
		if isMySQL {
			steps = append(steps, fmt.Sprintf("make %s invisible, then verify application queries no longer rely on %s for safe performance", invisibleTarget, queryTarget))
		} else {
			steps = append(steps, fmt.Sprintf("verify application queries no longer rely on %s for safe performance", invisibleTarget))
		}
	}
	return steps
}

func unsafeDropApplicationUsageTarget(drops unsafeDropCounts) (string, bool) {
	dropColumns, dropTables := drops.columns, drops.tables
	if dropColumns > 1 && dropTables > 1 {
		return "any dropped tables or columns", true
	}
	if dropColumns == 1 && dropTables == 1 {
		return "the dropped table and column", true
	}
	if dropColumns == 1 && dropTables > 1 {
		return "any dropped tables and the dropped column", true
	}
	if dropColumns > 1 && dropTables == 1 {
		return "the dropped table and any dropped columns", true
	}
	if dropColumns == 1 {
		return "the dropped column", true
	}
	if dropColumns > 1 {
		return "any dropped columns", true
	}
	if dropTables == 1 {
		return "the dropped table", true
	}
	if dropTables > 1 {
		return "any dropped tables", true
	}
	return "", false
}

func unsafeDropIndexUsageTargets(drops unsafeDropCounts) (invisibleTarget, queryTarget string, ok bool) {
	if drops.indexes == 1 {
		return "the dropped index", "it", true
	}
	if drops.indexes > 1 {
		return "any dropped indexes", "them", true
	}
	return "", "", false
}

// unsafeDropCounts is what the plan's unsafe changes drop, summed across
// changes, so the guidance can name the kind of object an application must
// stop relying on before the drop is allowed.
type unsafeDropCounts struct {
	columns    int
	tables     int
	indexes    int
	partitions int
}

// any reports whether the change drops anything.
func (c unsafeDropCounts) any() bool {
	return c.columns+c.tables+c.indexes+c.partitions > 0
}

func (c unsafeDropCounts) add(other unsafeDropCounts) unsafeDropCounts {
	return unsafeDropCounts{
		columns:    c.columns + other.columns,
		tables:     c.tables + other.tables,
		indexes:    c.indexes + other.indexes,
		partitions: c.partitions + other.partitions,
	}
}

// countUnsafeDrops classifies each unsafe change through the target dialect's
// parser. A change whose statement is unavailable or does not parse falls
// back to the words in its reason, so guidance still renders for plans that
// predate stored DDL.
func countUnsafeDrops(changes []UnsafeChangeData, databaseType string) unsafeDropCounts {
	parser := dropStatementParser(databaseType)
	var total unsafeDropCounts
	for _, change := range changes {
		total = total.add(classifyUnsafeDrops(change, databaseType, parser))
	}
	return total
}

// dropStatementParser is the target dialect's parser for classifying what an
// unsafe change drops, or nil when no parser serves the database type, in
// which case classification falls back to the words in each reason.
func dropStatementParser(databaseType string) ddl.StatementParser {
	parser, err := ddl.ParserForDialect(schema.DialectForDatabaseType(databaseType))
	if err != nil {
		slog.Warn("destructive drop classification falls back to the unsafe reasons because no statement parser serves the database type",
			"database_type", databaseType, "error", err)
		return nil
	}
	return parser
}

func classifyUnsafeDrops(change UnsafeChangeData, databaseType string, parser ddl.StatementParser) unsafeDropCounts {
	if parser != nil && strings.TrimSpace(change.DDL) != "" {
		targets, err := parser.DropTargets(change.DDL)
		if err == nil {
			return dropCountsWithTableFallback(unsafeDropCounts{columns: targets.Columns, tables: targets.Tables, indexes: targets.Indexes, partitions: targets.Partitions}, change.ChangeType)
		}
		slog.Warn("destructive drop guidance falls back to the unsafe reason because the statement did not parse",
			"table", change.Table, "database_type", databaseType, "error", err)
	}

	upperReason := strings.ToUpper(change.Reason)
	return dropCountsWithTableFallback(unsafeDropCounts{
		columns: strings.Count(upperReason, "DROP COLUMN"),
		tables:  strings.Count(upperReason, "DROP TABLE"),
		indexes: strings.Count(upperReason, "DROP INDEX"),
		partitions: strings.Count(upperReason, "DROP PARTITION") +
			strings.Count(upperReason, "TRUNCATE PARTITION"),
	}, change.ChangeType)
}

// dropCountsWithTableFallback counts a table drop for a change whose type is
// the table drop even when neither its statement nor its reason named one. It
// is a backstop for a stored change that reaches the renderer with neither a
// parseable statement nor a reason that spells out DROP TABLE; every engine
// stores both, so the backstop only matters when a producer omits them.
// Index drops carry their own change type, so they never take this path.
func dropCountsWithTableFallback(drops unsafeDropCounts, changeType string) unsafeDropCounts {
	if strings.EqualFold(changeType, "drop") && drops.tables == 0 {
		drops.tables++
	}
	return drops
}

// lintWarningsFoldThreshold is the warning count above which the lint section
// collapses into a details block grouped by table. Short lists stay inline so
// a single advisory finding never needs a click; long lists stop dominating
// the plan comment while the count stays visible in the header.
const lintWarningsFoldThreshold = 5

// unsafeFindingsFoldThreshold is how many unsafe findings a long Issues list
// shows before folding the rest into a details block, as the lint section
// folds. The count stays in view, destructive drops stay open above the fold,
// and the apply instruction still names every table `--allow-unsafe`
// consents to.
const unsafeFindingsFoldThreshold = lintWarningsFoldThreshold

// writeLintViolations writes advisory lint findings. Lint warnings never block
// an apply, so they render with a lighter marker than the unsafe-change Issues
// section but share its visual language: a bold count in the header, backticked
// table prefixes, identifiers as inline code, and one numbered list. The
// numbering runs on across the table and target headings and into the fold,
// so a reader or an agent can cite a finding by a number nothing else in the
// section shares.
func writeLintViolations(sb *strings.Builder, warnings []LintViolationData) {
	warnings = foldLintTies(warnings)
	writeLintSection(sb, warnings, len(warnings), "")
}

// writeLintViolationsWithin writes the lint section into its share of the
// room the comment's budget leaves for lint. Lint yields to the DDL: when the comment is over
// GitHub's limit, findings are left out from the end of the list before any
// statement is cut, because the statements are what the apply runs and the
// findings are advice. The section keeps the count of every finding and says
// how many it left out and which command lists them all. Without a limit, or
// when every finding fits, it writes what writeLintViolations writes.
func writeLintViolationsWithin(sb *strings.Builder, warnings []LintViolationData, budget *ddlBlockBudget, listAll string) {
	if len(warnings) == 0 {
		return
	}
	warnings = foldLintTies(warnings)
	render := func(shown int) string {
		var section strings.Builder
		writeLintSection(&section, warnings, shown, listAll)
		return section.String()
	}
	section := render(len(warnings))
	if budget != nil && budget.lintCapped && len(section) > budget.lintShare() {
		room := budget.lintShare()
		// The largest number of findings whose section fits. A section that
		// fits nothing still keeps its header and the note on what it left
		// out, and the fit loop cuts the DDL for what that costs.
		shown := sort.Search(len(warnings), func(n int) bool {
			return len(render(n+1)) > room
		})
		section = render(shown)
	}
	sb.WriteString(section)
	if budget != nil {
		budget.spendLint(len(section))
	}
}

// writeLintSection writes the lint section with the first shown findings in
// display order, the header counting all of them. When it shows fewer than
// all, a note after the list says how many it left out and names listAll,
// the command that lists every one.
func writeLintSection(sb *strings.Builder, warnings []LintViolationData, shown int, listAll string) {
	n := len(warnings)
	if n == 0 {
		return
	}
	count := fmt.Sprintf("%d advisory %s", n, pluralize("finding", n))

	labeled, shared := groupLintWarningsByTargets(warnings)
	list := &lintList{limit: shown}
	if n <= lintWarningsFoldThreshold {
		fmt.Fprintf(sb, "%s **Lint Warnings**: %s\n", glyph.Tip, count)
		for _, w := range labeled {
			writeLintLine(sb, list, w.Table, w)
		}
		for i, set := range shared {
			if list.full() {
				break
			}
			writeLintTargetsHeading(sb, set, i > 0 || len(labeled) > 0)
			for _, w := range set.warnings {
				writeLintLine(sb, list, w.Table, w)
			}
		}
		writeLintLeftOut(sb, n-list.written, listAll)
		sb.WriteString("\n")
		return
	}

	// GitHub renders <summary> content as HTML, not markdown, so the folded
	// header bolds with <b> tags instead of asterisks.
	fmt.Fprintf(sb, "<details>\n<summary>%s <b>Lint Warnings</b>: %s</summary>\n\n", glyph.Tip, count)
	writeLintTableGroups(sb, list, labeled)
	for _, set := range shared {
		if list.full() {
			break
		}
		writeLintTargetsHeading(sb, set, false)
		writeLintTableGroups(sb, list, set.warnings)
	}
	writeLintLeftOut(sb, n-list.written, listAll)
	sb.WriteString("</details>\n\n")
}

// lintList numbers a lint section's findings as they are written, and stops
// writing them once limit are in.
type lintList struct {
	written int
	limit   int
}

// full reports whether the list holds every finding it has room for.
func (l *lintList) full() bool {
	return l.written >= l.limit
}

// writeLintLeftOut says how many findings the section left out to fit the
// comment, and which command lists them all. It writes nothing when the
// section left none out.
func writeLintLeftOut(sb *strings.Builder, leftOut int, listAll string) {
	if leftOut <= 0 {
		return
	}
	if !strings.HasSuffix(sb.String(), "\n\n") {
		sb.WriteString("\n")
	}
	fmt.Fprintf(sb, "_%d more %s did not fit GitHub's comment size limit. %s lists every finding._\n", leftOut, pluralize("finding", leftOut), listAll)
}

// writeLintTableGroups writes folded findings under a bold heading per table.
// A blank line follows each heading: Markdown lets only a list that starts at
// 1 interrupt a paragraph, so a later group's list would otherwise run into
// its heading as text.
func writeLintTableGroups(sb *strings.Builder, list *lintList, warnings []LintViolationData) {
	for _, group := range groupLintWarningsByTable(warnings) {
		if list.full() {
			return
		}
		if group.table != "" {
			fmt.Fprintf(sb, "**%s**\n\n", ui.CodeSpan(group.table))
		}
		for _, w := range group.warnings {
			writeLintLine(sb, list, "", w)
		}
		sb.WriteString("\n")
	}
}

type lintWarningGroup struct {
	table    string
	warnings []LintViolationData
}

// lintTargetSet holds several findings raised by the same targets. Their
// lines carry no targets: the heading above them names the targets once,
// where every line would otherwise repeat the same list, which in a wide
// rollout is most of the comment.
type lintTargetSet struct {
	targets  []string
	total    int
	warnings []LintViolationData
}

// groupLintWarningsByTargets splits warnings into those that name their own
// targets on their line, and sets of findings that share the same targets.
// A finding every target raised names no targets, and a finding alone in its
// set of targets names them on its line; both stay in the order they arrive
// in. Sets of shared targets follow in first-appearance order, each keeping
// its findings' order, so a heading's findings sit together after every
// labeled line rather than between them. Two findings share a set when they
// name the same targets out of the same total, in any order; the heading
// lists them in the order the set's first finding gave.
func groupLintWarningsByTargets(warnings []LintViolationData) (labeled []LintViolationData, shared []lintTargetSet) {
	index := make(map[string]int)
	var sets []lintTargetSet
	for _, w := range warnings {
		if len(w.Targets) == 0 {
			continue
		}
		key := lintTargetSetKey(w)
		i, ok := index[key]
		if !ok {
			i = len(sets)
			index[key] = i
			sets = append(sets, lintTargetSet{targets: w.Targets, total: w.TotalTargets})
		}
		sets[i].warnings = append(sets[i].warnings, w)
	}
	for _, w := range warnings {
		if len(w.Targets) == 0 || len(sets[index[lintTargetSetKey(w)]].warnings) == 1 {
			labeled = append(labeled, w)
		}
	}
	for _, set := range sets {
		if len(set.warnings) < 2 {
			continue
		}
		for i := range set.warnings {
			set.warnings[i].Targets = nil
		}
		shared = append(shared, set)
	}
	return labeled, shared
}

// lintTargetSetKey identifies the set of targets a finding names, out of how
// many, whatever order its producer listed them in.
func lintTargetSetKey(w LintViolationData) string {
	targets := slices.Clone(w.Targets)
	slices.Sort(targets)
	return fmt.Sprintf("%d\x00%s", w.TotalTargets, strings.Join(targets, "\x00"))
}

// writeLintTargetsHeading names the targets that raised every finding under
// it, as "On targets `a`, `b`:" when few enough to read inline, and otherwise
// as their coverage with the names in a collapsed grid. A heading that follows
// other findings is set apart from them by a blank line, so it starts a list
// of its own rather than reading as an item of the list above.
func writeLintTargetsHeading(sb *strings.Builder, set lintTargetSet, afterFindings bool) {
	if afterFindings && !strings.HasSuffix(sb.String(), "\n\n") {
		sb.WriteString("\n")
	}
	fmt.Fprintf(sb, "On %s:\n\n", planGroupList(targetNoun, set.targets, set.total))
	if len(set.targets) > shardNamesInlineLimit {
		writeCollapsedNameGrid(sb, "", "Target names", set.targets)
	}
}

// writeLintLine writes one finding as the next item of the section's numbered
// list, led by its table, if given, and by the targets that raised it when not
// every target did. Targets too many to name inline read as coverage on the
// line, with their names in a collapsed grid beneath it, indented to sit
// inside the item.
func writeLintLine(sb *strings.Builder, list *lintList, table string, w LintViolationData) {
	if list.full() {
		return
	}
	list.written++
	marker := fmt.Sprintf("%d. ", list.written)
	message := markdownReason(w.Message)
	if label := lintLabel(table, w); label != "" {
		fmt.Fprintf(sb, "%s%s: %s\n", marker, label, message)
	} else {
		fmt.Fprintf(sb, "%s%s\n", marker, message)
	}
	indent := strings.Repeat(" ", len(marker))
	if len(w.TieValues) > 0 {
		fmt.Fprintf(sb, "%s%s\n", indent, presentation.LintTieSentence(w.TieValues, ui.CodeSpan))
	}
	// The linter's own advice, indented into the list item so it reads as part
	// of the finding rather than as another one. A finding SchemaBot will not
	// fix for you is only actionable with it.
	if w.Suggestion != "" {
		fmt.Fprintf(sb, "%s*%s*\n", indent, markdownReason(w.Suggestion))
	}
	writeNamespaceNameGrid(sb, indent, presentation.NamespaceScope{Noun: w.namespaceNoun, Total: w.TotalNamespaces}, w.Namespaces)
	if len(w.Targets) > shardNamesInlineLimit {
		writeCollapsedNameGrid(sb, indent, "Target names", w.Targets)
	}
}

// lintLabel is the label a lint finding's line leads with: its table, if
// given, and the targets that raised it when not every target did.
func lintLabel(table string, w LintViolationData) string {
	var label string
	if table != "" {
		label = ui.CodeSpan(table)
	}
	if w.TotalNamespaces > 0 && len(w.Namespaces) > 0 {
		namespaces := presentation.NamespacesPhrase(w.namespaceNoun, w.Namespaces, w.TotalNamespaces, ui.CodeSpan)
		if label == "" {
			label = "in " + namespaces
		} else {
			label += " in " + namespaces
		}
	}
	if len(w.Targets) == 0 {
		return label
	}
	targets := planGroupList(targetNoun, w.Targets, w.TotalTargets)
	if label == "" {
		return "on " + targets
	}
	return label + " on " + targets
}

// writePlanWideLint writes the plan's lint section, after its DDL. A plan that
// planned each target on its own discloses every target's findings here, in
// one section, rather than under each target group: almost every finding is
// about the schema all targets are brought to, so the groups would repeat it.
//
// The section draws on what the comment's budget leaves for lint, and names
// the CLI plan for the environment as the place every finding is listed: a
// stored plan does not keep its lint findings.
func writePlanWideLint(sb *strings.Builder, plan PlanCommentData, budget *ddlBlockBudget) {
	writeLintViolationsWithin(sb, planLint(plan), budget, planCommandFor(plan.CLIName, plan.Environment))
}

// planCommandFor is the CLI plan for an environment, the place a lint section
// cut to fit the comment sends the reader for every finding.
func planCommandFor(cliName, environment string) string {
	return ui.CodeSpan(cliCommand(cliName, "plan "+environmentFlag(environment)))
}

// planLint is the plan's lint findings. A rollout that planned each target on
// its own carries every target's findings, the primary's among them, whether
// or not any target has work: a target already at the desired schema can
// still raise one, such as an enum label the file dropped that stays on its
// type. Any other plan carries its own.
func planLint(plan PlanCommentData) []LintViolationData {
	drift := plan.DeploymentDrift
	lint := plan.LintViolations
	if drift != nil && len(drift.Plans) > 0 {
		lint = targetLint(drift)
	}
	return foldLintNamespaces(lint, NamespaceNounFor(plan.IsMySQL, plan.DatabaseType), lintNamespaceTotal(plan.Changes, drift, lint))
}

// targetLint merges the target groups' lint findings into one list, in
// presentation.CompareLintFindings order so a table's findings sit together. A finding every target with work
// raised names no targets, reading as a single-target plan's would. One only
// some targets raised, as drift in a table's other columns or a table's own
// AUTO_INCREMENT counter can cause, names them in rollout order. A target
// already at the desired schema has no changes to lint, so it does not keep a
// finding from naming no targets, unless the finding describes each target's
// live schema (see describesLiveSchema) or no target has work: every target
// then checked for it, and one only some targets raised names them.
func targetLint(drift *DeploymentDriftData) []LintViolationData {
	var merged []LintViolationData
	var raisers [][]string
	for _, g := range drift.Plans {
		for _, f := range g.LintViolations {
			i := slices.IndexFunc(merged, func(m LintViolationData) bool { return sameFindingInAnyNamespace(m, f) })
			if i < 0 {
				merged = append(merged, LintViolationData{
					Message:    f.Message,
					Table:      f.Table,
					Column:     f.Column,
					LinterName: f.LinterName,
					CanAutoFix: f.CanAutoFix,
					Suggestion: f.Suggestion,
					Context:    f.Context,
					Namespace:  f.Namespace,
				})
				raisers = append(raisers, nil)
				i = len(merged) - 1
			}
			merged[i].Namespaces = appendMissing(merged[i].Namespaces, groupLintNamespaces(g, f))
			raisers[i] = append(raisers[i], groupLintRaisers(g, f)...)
		}
	}
	order := driftMemberNames(drift.Deployments)
	for i := range merged {
		if raisedByEveryLintedTarget(drift.Plans, raisers[i], describesLiveSchema(merged[i])) {
			continue
		}
		targets := raisers[i]
		slices.SortStableFunc(targets, func(a, b string) int { return slices.Index(order, a) - slices.Index(order, b) })
		merged[i].Targets = slices.Compact(targets)
		merged[i].TotalTargets = len(drift.Deployments)
	}
	slices.SortStableFunc(merged, func(a, b LintViolationData) int {
		return presentation.CompareLintFindings(
			presentation.LintFindingKey{Table: a.Table, Column: a.Column, Linter: a.LinterName, Message: a.Message},
			presentation.LintFindingKey{Table: b.Table, Column: b.Column, Linter: b.LinterName, Message: b.Message})
	})
	return merged
}

// appendMissing appends each of values that list does not already hold.
func appendMissing(list, values []string) []string {
	for _, v := range values {
		if !slices.Contains(list, v) {
			list = append(list, v)
		}
	}
	return list
}

// groupLintNamespaces is the namespaces a group's finding was raised in. A
// group whose members each hold its plan under a schema of their own lists
// its findings in its first member's schema, so a finding in that schema was
// raised in the own schema of each member that raised it.
func groupLintNamespaces(g DeploymentPlanGroup, f LintViolationData) []string {
	if f.Namespace == "" {
		return nil
	}
	if len(g.MemberNamespaces) != len(g.Members) || f.Namespace != g.MemberNamespaces[0] {
		return []string{f.Namespace}
	}
	var namespaces []string
	for _, target := range groupLintRaisers(g, f) {
		if i := slices.Index(g.Members, target); i >= 0 {
			namespaces = append(namespaces, g.MemberNamespaces[i])
		}
	}
	return namespaces
}

// groupLintRaisers names the group's targets that raised a finding: those it
// names, or every target in the group when it names none.
func groupLintRaisers(g DeploymentPlanGroup, f LintViolationData) []string {
	if len(f.Targets) > 0 {
		return f.Targets
	}
	return g.Members
}

// raisedByEveryLintedTarget reports whether every target a finding speaks
// for raised it: every target with work, or every target when none has work
// or when the finding is about each target's live schema.
func raisedByEveryLintedTarget(groups []DeploymentPlanGroup, raisers []string, liveSchema bool) bool {
	skipNoWork := !liveSchema && slices.ContainsFunc(groups, func(g DeploymentPlanGroup) bool { return !g.Empty() })
	for _, g := range groups {
		if skipNoWork && g.Empty() {
			continue
		}
		for _, m := range g.Members {
			if !slices.Contains(raisers, m) {
				return false
			}
		}
	}
	return true
}

// describesLiveSchema reports whether a finding is about what a target's live
// schema holds rather than about a planned change.
func describesLiveSchema(f LintViolationData) bool {
	return presentation.LintDescribesLiveSchema(f.LinterName)
}

func sameLintFinding(a, b LintViolationData) bool {
	return slices.Equal(a.Namespaces, b.Namespaces) && a.Table == b.Table && a.Message == b.Message
}

// sameFindingInAnyNamespace reports whether two findings say the same thing
// about the same table, whichever namespace each was raised in. A database
// split into schemas raises the same finding in every schema that runs the
// same change, and the section lists it once, naming those schemas.
func sameFindingInAnyNamespace(a, b LintViolationData) bool {
	return a.Table == b.Table && a.Column == b.Column && a.Message == b.Message
}

// foldLintNamespaces folds the copies of a finding that each namespace raised
// into one finding that names them. total is how many namespaces the plan's
// findings can be raised in, which the finding's line counts its namespaces
// against, or zero when its line names none (see TotalNamespaces). Findings a
// target group already folded keep the namespaces it gathered.
func foldLintNamespaces(warnings []LintViolationData, noun presentation.Noun, total int) []LintViolationData {
	folds := presentation.FoldNamespaces(warnings,
		func(w LintViolationData) string { return w.Namespace },
		func(w LintViolationData) string {
			return fmt.Sprintf("%q %q %q %q %d %q", w.Table, w.Column, w.Message, w.Targets, w.TotalTargets, w.Namespaces)
		})
	folded := make([]LintViolationData, 0, len(folds))
	for _, fold := range folds {
		w := fold.Item
		if len(w.Namespaces) == 0 {
			w.Namespaces = fold.Namespaces
		}
		w.TotalNamespaces = total
		w.namespaceNoun = noun
		folded = append(folded, w)
	}
	return folded
}

// lintNamespaceTotal is how many namespaces a plan's lint findings can be
// raised in when the findings' lines should name theirs: when the plan, or
// one target group's plan, has work in more than one namespace. It counts
// every namespace with work and every namespace a finding names. Zero when
// each plan has work in one namespace at most, where a finding's table, and
// the targets it names, already say where it holds.
func lintNamespaceTotal(changes []KeyspaceChangeData, drift *DeploymentDriftData, lint []LintViolationData) int {
	namespaces := make(map[string]bool)
	several := countKeyspacesWithWork(changes, namespaces)
	if drift != nil {
		several = countDriftNamespaces(drift, namespaces) || several
	} else {
		several = several || lintSpansSeveralNamespaces(lint)
	}
	if !several {
		return 0
	}
	for _, w := range lint {
		addNamespaces(namespaces, append([]string{w.Namespace}, w.Namespaces...))
	}
	return len(namespaces)
}

// countKeyspacesWithWork adds to namespaces each keyspace a plan has work in,
// and reports whether it has work in more than one.
func countKeyspacesWithWork(plan []KeyspaceChangeData, namespaces map[string]bool) bool {
	work := make([]presentation.NamespaceWork, len(plan))
	for i, ks := range plan {
		work[i] = presentation.NamespaceWork{Namespace: ks.Keyspace, DDL: keyspaceHasDDL(ks), VSchemaChange: ks.VSchemaChanged, Finalize: ks.Finalize}
	}
	return presentation.CountNamespacesWithWork(work, namespaces)
}

// countDriftNamespaces adds to namespaces every namespace a target group has
// work in or holds its plan under, and reports whether one group's plan has
// work in more than one namespace or one target raised findings in more than
// one.
func countDriftNamespaces(drift *DeploymentDriftData, namespaces map[string]bool) bool {
	several := false
	for _, g := range drift.Plans {
		several = countKeyspacesWithWork(g.Changes, namespaces) || several
		addNamespaces(namespaces, g.MemberNamespaces)
		several = several || oneTargetRaisedLintInSeveralNamespaces(g)
	}
	return several
}

// addNamespaces adds each named namespace to the set.
func addNamespaces(set map[string]bool, namespaces []string) {
	for _, ns := range namespaces {
		if ns != "" {
			set[ns] = true
		}
	}
}

// oneTargetRaisedLintInSeveralNamespaces reports whether a target of the group
// raised findings in more than one namespace, so its findings need to say
// which namespace each holds in.
func oneTargetRaisedLintInSeveralNamespaces(g DeploymentPlanGroup) bool {
	for _, findings := range lintByRaiser(g) {
		if lintSpansSeveralNamespaces(findings) {
			return true
		}
	}
	return false
}

// lintByRaiser is the group's findings keyed by each target that raised them.
func lintByRaiser(g DeploymentPlanGroup) map[string][]LintViolationData {
	byTarget := make(map[string][]LintViolationData)
	for _, f := range g.LintViolations {
		for _, target := range groupLintRaisers(g, f) {
			byTarget[target] = append(byTarget[target], f)
		}
	}
	return byTarget
}

// lintSpansSeveralNamespaces reports whether findings were raised in more than
// one namespace.
func lintSpansSeveralNamespaces(findings []LintViolationData) bool {
	first := ""
	for _, f := range findings {
		if f.Namespace == "" {
			continue
		}
		if first == "" {
			first = f.Namespace
		} else if f.Namespace != first {
			return true
		}
	}
	return false
}

// lintNamespacesKey identifies the namespaces a finding holds in, so findings
// fold into one cross-table tie only when they hold in the same namespaces.
func lintNamespacesKey(w LintViolationData) string {
	if len(w.Namespaces) > 0 {
		return strings.Join(w.Namespaces, ",")
	}
	return w.Namespace
}

// groupLintWarningsByTable groups warnings by table in first-appearance order,
// preserving message order within each table. Warnings without a table come
// out as a leading group with an empty table name.
func groupLintWarningsByTable(warnings []LintViolationData) []lintWarningGroup {
	index := make(map[string]int)
	var groups []lintWarningGroup
	for _, w := range warnings {
		i, ok := index[w.Table]
		if !ok {
			i = len(groups)
			index[w.Table] = i
			groups = append(groups, lintWarningGroup{table: w.Table})
		}
		groups[i].warnings = append(groups[i].warnings, w)
	}
	// Untabled warnings read as general notes; surface them first rather
	// than wherever they happened to appear in the linter output.
	for i, g := range groups {
		if g.table == "" && i > 0 {
			groups = append([]lintWarningGroup{g}, append(groups[:i:i], groups[i+1:]...)...)
			break
		}
	}
	return groups
}

func writeErrors(sb *strings.Builder, errors []string) {
	var msgs []string
	for _, errMsg := range errors {
		if msg := presentation.InlineError(errMsg); msg != "" {
			msgs = append(msgs, msg)
		}
	}
	if len(msgs) == 0 {
		return
	}
	sb.WriteString("**Errors**:\n")
	for _, msg := range msgs {
		fmt.Fprintf(sb, "- %s\n", errorDetailMarkdown(msg))
	}
	sb.WriteString("\n")
}

func pluralize(singular string, count int) string {
	if count == 1 {
		return singular
	}
	return singular + "s"
}

// MultiEnvPlanCommentData contains data for rendering a multi-environment plan
// in a single comment. Used when `schemabot plan` is run without `-e`.
type MultiEnvPlanCommentData struct {
	Database     string
	SchemaName   string
	HeadSHA      string
	Repository   string
	DatabaseType string
	IsMySQL      bool
	RequestedBy  string
	Tenant       string

	// ScopedDatabase carries the operator's -d through to this comment's
	// copy-paste commands, on the same terms as PlanCommentData.ScopedDatabase.
	ScopedDatabase string

	// AgentHint is the deployment's configured guidance for AI agents reading
	// the plan. Empty on deployments that configure none, which render an
	// unchanged comment.
	AgentHint string

	// ApplyAuthorization lists who may run the applies the comment offers. Nil
	// when PR command authorization is off or the reader may run the applies.
	ApplyAuthorization *ApplyAuthorizationData

	// Environments in display order (staging first, production second, etc.)
	Environments []string

	// Plans per environment (nil entry means that environment had no plan result)
	Plans map[string]*PlanCommentData

	// Errors per environment (if plan execution failed)
	Errors map[string]string

	// PlanProblems lists, per failed environment, the statements in the schema
	// files its engine refused to plan. An environment with problems renders
	// them in place of its error text, and its fix is a change to those files
	// rather than a re-run.
	PlanProblems map[string]RefusedStatements

	// UnmanagedSchema lists the schema configs the PR also changes that this
	// deployment does not manage, and UnmanagedEnvironments the environments
	// it serves. Set only by an environment-scoped deployment, which posts no
	// separate notice for them; the comment closes with a note naming them.
	UnmanagedSchema       []UnmanagedSchemaConfigNoticeData
	UnmanagedEnvironments []string
}

// RenderMultiEnvPlanComment renders a combined plan comment showing all environments.
// If all environments have identical plans, deduplicates into a single section.
func RenderMultiEnvPlanComment(data MultiEnvPlanCommentData) string {
	data.Plans = withUnmatchedDropTablesInEveryPlan(data)
	note := RenderUnmanagedSchemaPlanNote(data.UnmanagedEnvironments, data.UnmanagedSchema)
	if note == "" {
		return renderMultiEnvPlanCommentWithin(data, 0)
	}
	// The note goes after the plan and before the agent hint, so the hint
	// stays the comment's last line. The size limit keeps room for both.
	hint := data.AgentHint
	if plan, ok := singleEnvironmentPlan(data); ok {
		hint = plan.AgentHint
	}
	data.AgentHint = ""
	data.Plans = withoutAgentHints(data.Plans)
	body := renderMultiEnvPlanCommentWithin(data, len(note)+len(appendAgentHint("", hint))+len("\n\n"))
	return appendAgentHint(strings.TrimRight(body, "\n")+"\n\n"+note, hint)
}

func renderMultiEnvPlanCommentWithin(data MultiEnvPlanCommentData, reserve int) string {
	if plan, ok := singleEnvironmentPlan(data); ok {
		return renderWithinCommentLimit(countCommentDDLBlocks(plan), reserve, func(budget *ddlBlockBudget) string {
			return renderPlanComment(plan, budget)
		})
	}
	return renderWithinCommentLimit(countMultiEnvPlanDDLBlocks(data), reserve, func(budget *ddlBlockBudget) string {
		return renderMultiEnvPlanComment(data, budget)
	})
}

// withoutAgentHints copies plans with each one's agent hint cleared, so a
// caller appending a section after the plan can append the hint itself.
func withoutAgentHints(plans map[string]*PlanCommentData) map[string]*PlanCommentData {
	cleared := make(map[string]*PlanCommentData, len(plans))
	for env, plan := range plans {
		if plan == nil {
			cleared[env] = nil
			continue
		}
		copied := *plan
		copied.AgentHint = ""
		cleared[env] = &copied
	}
	return cleared
}

// countEnvsWithChanges counts the environments whose plan carries a change.
// envPlanShowsChanges reports whether an environment's plan renders as a
// plan rather than as matching its files: it has work to run, or the engine
// refuses a change in it, which the section names under Cannot apply.
func envPlanShowsChanges(plan *PlanCommentData) bool {
	return hasChanges(plan.Changes) || len(plan.BlockedChanges) > 0
}

func countEnvsWithChanges(data MultiEnvPlanCommentData) int {
	envsWithChanges := 0
	for _, env := range data.Environments {
		if plan, ok := data.Plans[env]; ok && plan != nil && envPlanShowsChanges(plan) {
			envsWithChanges++
		}
	}
	return envsWithChanges
}

// multiEnvPlansRenderOnce reports whether the environments' plans are
// identical and so render as one section under a combined header.
func multiEnvPlansRenderOnce(data MultiEnvPlanCommentData) bool {
	return len(data.Errors) == 0 && countEnvsWithChanges(data) >= 2 && allPlansIdentical(data)
}

// countMultiEnvPlanDDLBlocks counts the DDL blocks a multi-environment plan
// comment renders — the shared section's blocks when the plans are identical,
// otherwise every rendered environment's own — so the comment's DDL budget is
// shared across exactly those blocks.
func countMultiEnvPlanDDLBlocks(data MultiEnvPlanCommentData) int {
	if multiEnvPlansRenderOnce(data) {
		return countCommentDDLBlocks(*data.Plans[data.Environments[0]])
	}
	count := 0
	for _, env := range data.Environments {
		if _, hasErr := data.Errors[env]; hasErr {
			continue
		}
		if plan, ok := data.Plans[env]; ok && plan != nil {
			count += countCommentDDLBlocks(*plan)
		}
	}
	return count
}

func renderMultiEnvPlanComment(data MultiEnvPlanCommentData, budget *ddlBlockBudget) string {
	var sb strings.Builder
	problemBudget := newPlanProblemBudget()

	// Header
	writeEnvironmentTitle(&sb, "Schema Change Plan", singleEnvironmentTitleEnvironment(data.Environments))

	writePlanMetadata(&sb, PlanCommentData{Database: data.Database, SchemaName: data.SchemaName, DatabaseType: data.DatabaseType, IsMySQL: data.IsMySQL, Tenant: data.Tenant})
	writePlanAttribution(&sb, PlanCommentData{
		HeadSHA:     data.HeadSHA,
		Repository:  data.Repository,
		RequestedBy: data.RequestedBy,
	})
	sb.WriteString("\n")

	envsWithChanges := countEnvsWithChanges(data)
	hasErrors := len(data.Errors) > 0

	// If no environments have changes and no errors, show simple message — unless
	// a deployment drifted, or the branch is missing newer base-branch schema
	// changes, either of which must still surface even when the reviewed
	// primary plans are clean no-ops. The ignore_namespaces disclosure still
	// renders underneath it: an all-clean result is exactly where a reviewer
	// needs to see that a namespace was withheld rather than genuinely
	// unchanged.
	if envsWithChanges == 0 && !hasErrors && !AnyEnvHasDriftToShow(data) && !AnyEnvHasBaseSchemaNotice(data) {
		sb.WriteString("✅ **No schema changes detected** for any environment.\n")
		if AnyEnvHasLintFindings(data) {
			sb.WriteString("\n")
			writeMultiEnvLint(&sb, data, budget)
		}
		if multiEnvHasIgnoredNamespaces(data) || multiEnvHasExemptTables(data) || multiEnvHasUnmatchedDropTables(data) {
			sb.WriteString("\n")
			writeMultiEnvIgnoredNamespaces(&sb, data)
			writeMultiEnvExemptTables(&sb, data)
			writeMultiEnvUnmatchedDropTables(&sb, data)
		}
		return appendAgentHint(sb.String(), data.AgentHint)
	}

	if multiEnvPlansRenderOnce(data) {
		// Identical plans: render once with combined header
		fmt.Fprintf(&sb, "### %s\n\n", capitalizeEnvNames(data.Environments))
		restore := budget.shareAcross(data.Environments)
		writeEnvironmentPlanSection(&sb, data.Plans[data.Environments[0]], budget)
		restore()
	} else {
		// Separate sections per environment. One the footer offers no apply
		// for keeps its drop steps beside its unsafe warning.
		applies := sortMultiEnvApplies(data)
		withheld := slices.Concat(applies.behindRefused, applies.behindWaiting)
		for _, env := range data.Environments {
			fmt.Fprintf(&sb, "### %s\n\n", capitalizeFirst(env))

			// An environment whose refused statements no longer fit what is
			// left of the comment's budget shows its refusal text instead, so
			// every section names something to act on.
			if problems := data.PlanProblems[env]; len(problems.Problems) > 0 && writePlanProblems(&sb, problems, problemBudget) {
				continue
			}
			if errMsg, hasErr := data.Errors[env]; hasErr {
				writeErrorBlock(&sb, glyph.Failed, errMsg)
				sb.WriteString("\n")
				continue
			}

			plan, ok := data.Plans[env]
			if !ok || plan == nil {
				sb.WriteString("No plan result.\n\n")
				continue
			}
			if slices.Contains(withheld, env) {
				withheldPlan := *plan
				withheldPlan.applyWithheld = true
				plan = &withheldPlan
			}

			writeEnvironmentPlanSection(&sb, plan, budget)
		}
	}

	var guidanceScopes []guidanceScope
	for _, env := range data.Environments {
		if plan := data.Plans[env]; plan != nil && data.Errors[env] == "" {
			guidanceScopes = append(guidanceScopes, plan.disclosesEverySeverity())
		}
	}
	writeRelatedGuidance(&sb, guidanceScopes...)

	// Footer with apply instructions
	sb.WriteString("---\n\n")
	writeMultiEnvFooter(&sb, data)

	return appendAgentHint(sb.String(), data.AgentHint)
}

func singleEnvironmentPlan(data MultiEnvPlanCommentData) (PlanCommentData, bool) {
	if len(data.Environments) != 1 || len(data.Errors) > 0 {
		return PlanCommentData{}, false
	}
	environment := data.Environments[0]
	plan, ok := data.Plans[environment]
	if !ok || plan == nil {
		return PlanCommentData{}, false
	}
	merged := *plan
	if merged.Database == "" {
		merged.Database = data.Database
	}
	if merged.SchemaName == "" {
		merged.SchemaName = data.SchemaName
	}
	if merged.Environment == "" {
		merged.Environment = environment
	}
	if merged.HeadSHA == "" {
		merged.HeadSHA = data.HeadSHA
	}
	if merged.Repository == "" {
		merged.Repository = data.Repository
	}
	if merged.DatabaseType == "" {
		merged.DatabaseType = data.DatabaseType
	}
	if !merged.IsMySQL {
		merged.IsMySQL = data.IsMySQL
	}
	if merged.RequestedBy == "" {
		merged.RequestedBy = data.RequestedBy
	}
	if merged.Tenant == "" {
		merged.Tenant = data.Tenant
	}
	if merged.AgentHint == "" {
		merged.AgentHint = data.AgentHint
	}
	if merged.ApplyAuthorization == nil {
		merged.ApplyAuthorization = data.ApplyAuthorization
	}
	return merged, true
}

func singleEnvironmentTitleEnvironment(environments []string) string {
	if len(environments) != 1 {
		return ""
	}
	return environments[0]
}

func schemaChangePlanDatabaseTypeLabel(databaseType string, isMySQL bool) string {
	databaseType = strings.TrimSpace(databaseType)
	switch databaseType {
	case storage.DatabaseTypeMySQL:
		return "MySQL"
	case storage.DatabaseTypeStrata:
		return "Strata"
	case storage.DatabaseTypeVitess:
		return "Vitess"
	case "postgres", "postgresql":
		return "PostgreSQL"
	}
	if databaseType != "" {
		if label := titleDatabaseType(databaseType); label != "" {
			return label
		}
	}
	if isMySQL {
		return "MySQL"
	}
	return "Vitess"
}

func titleDatabaseType(databaseType string) string {
	return titleLabel(databaseType)
}

// writeEnvironmentPlanSection writes the plan body for a single environment within a multi-env comment.
func writeEnvironmentPlanSection(sb *strings.Builder, plan *PlanCommentData, budget *ddlBlockBudget) {
	writeBaseSchema(sb, plan.BaseSchema)
	writePlanFreezesIfApplyOffered(sb, *plan)
	// Deployment drift is shown before the change list and before the no-changes
	// short-circuit: a non-primary deployment can drift even when this
	// environment's primary plan is a clean no-op.
	writeDeploymentDrift(sb, plan.DeploymentDrift, plan.Changes)
	targetPlans := RendersTargetPlans(plan.DeploymentDrift)
	summary := *plan
	if targetPlans {
		writeTargetPlans(sb, *plan, budget, true)
		summary.summarizeRollout(*plan)
	}

	totalStatements, keyspaceUpdates := countChanges(plan.Changes)
	totalChanges := totalStatements + keyspaceUpdates
	summaryStatements, summaryKeyspaceUpdates := countChanges(summary.Changes)

	// The ignore_namespaces disclosure renders under each environment's
	// summary (writePlanSummary) or no-changes message, because entries can
	// resolve differently per environment. A primary target with nothing to
	// run while other targets still have work summarizes their plans instead.
	if totalChanges == 0 && len(plan.BlockedChanges) == 0 {
		if targetPlans {
			writeTableSizesSection(sb, summary)
			writePlanWideLint(sb, *plan, budget)
			writePlanSummary(sb, summary, summaryStatements, summaryKeyspaceUpdates)
			if plan.MemberApplyRefusal != "" {
				writeMemberApplyRefusal(sb, plan.MemberApplyRefusalTarget, plan.MemberApplyRefusal)
				sb.WriteString("\n")
			}
			return
		}
		sb.WriteString(noChangesDetected + "\n\n")
		// A plan with nothing to run can still carry a finding, such as an
		// enum label the file dropped that stays on the type.
		writePlanWideLint(sb, *plan, budget)
		writeIgnoredNamespaces(sb, plan.IgnoredNamespaces)
		writeExemptTables(sb, plan.ExemptTables, plan.Environment)
		writeUnmatchedDropTables(sb, *plan)
		return
	}

	// Detailed changes. A single change is small enough to show inline; more
	// than one is collapsed so the DDL doesn't dominate the comment while the
	// unsafe/lint warnings and summary below stay visible at a glance.
	switch {
	case targetPlans:
	case totalChanges <= 1:
		writeKeyspaceChanges(sb, *plan, budget)
	default:
		writeCollapsibleKeyspaceChanges(sb, *plan, totalStatements, budget)
	}
	writeTableSizesSection(sb, summary)
	writeCollationChangesSection(sb, *plan)

	// Blocked changes — statements the engine refuses; the apply will fail on
	// them, so each environment's section discloses its own.
	if len(plan.BlockedChanges) > 0 && !targetPlansDiscloseBlocked(*plan) {
		writeBlockedChanges(sb, plan.BlockedChanges, budget)
	}

	// Destructive changes to tables another pull request owns — resolved per
	// environment, since the task history that attributes them is per
	// environment.
	unsafeShown := plan.HasUnsafeChanges && len(plan.UnsafeChanges) > 0
	attributionNotes, attributionFolded := unsafeAttributionNotes(*plan, unsafeShown)
	if len(plan.AttributedChanges) > 0 && !attributionFolded {
		writeAttributedChanges(sb, plan.AttributedChanges)
	}

	// Direct-execution changes — each environment's section discloses its own,
	// since the policy is configured per environment.
	if len(plan.DirectChanges) > 0 && !targetPlansDiscloseDirect(*plan) {
		writeDirectChanges(sb, plan.DirectChanges, plan.DatabaseType, plan.IsMySQL, plan.DeferCutover)
	}

	// Copies already on the target — read per environment, since each
	// environment has its own target. Target plans disclose them, and the
	// unsafe changes below, under the primary target's group.
	if !targetPlans {
		writeExistingCopies(sb, *plan)
	}

	// Unsafe changes warning
	if unsafeShown && !targetPlans {
		writeUnsafeWarning(sb, plan.UnsafeChanges, attributionNotes, plan.DatabaseType, plan.IsMySQL, !plan.applyInstructionCarriesDropSteps())
	}

	// Lint violations.
	writePlanWideLint(sb, *plan, budget)

	// Errors
	if len(plan.Errors) > 0 {
		writeErrors(sb, plan.Errors)
	}

	// Summary (after DDL, matching CLI layout). Target plans are summarized
	// together, as a sharded keyspace's shards are.
	writePlanSummary(sb, summary, summaryStatements, summaryKeyspaceUpdates)

	// An apply this section's other targets' plans would refuse is not offered
	// in the footer, so the section says why.
	if plan.MemberApplyRefusal != "" {
		writeMemberApplyRefusal(sb, plan.MemberApplyRefusalTarget, plan.MemberApplyRefusal)
		sb.WriteString("\n")
	}
}

// writeCollapsibleKeyspaceChanges renders a plan's changes — DDL, plus VSchema
// diffs for non-MySQL keyspaces — inside a collapsed <details> block. The
// summary line carries the statement count so reviewers can gauge the size of
// the change without expanding it.
func writeCollapsibleKeyspaceChanges(sb *strings.Builder, plan PlanCommentData, totalStatements int, budget *ddlBlockBudget) {
	summary := "Show changes"
	if totalStatements > 0 {
		summary = fmt.Sprintf("Show SQL (%d %s)", totalStatements, pluralize("statement", totalStatements))
	}
	fmt.Fprintf(sb, "<details>\n<summary>%s</summary>\n\n", summary)
	writeKeyspaceChanges(sb, plan, budget)
	sb.WriteString("</details>\n\n")
}

// multiEnvApplies sorts a multi-env plan's environments by what the footer
// offers each.
type multiEnvApplies struct {
	withChanges []string
	withErrors  []string
	// An environment whose apply would be refused says why in its own section,
	// so the footer neither offers its apply nor calls the PR done. The
	// environments after it wait on it: an apply of a later environment is
	// refused until every earlier one has succeeded, so offering one would
	// coach an apply the promotion order refuses.
	refused       []string
	behindRefused []string
	// An environment whose plan carries a change the engine refuses is refused
	// too, and is offered a re-plan in place of its apply.
	failOnRefusedChange []string
	// An environment whose database a running apply holds is offered the
	// notice in place of its apply. The environments with work after it wait
	// on it too, since their applies are refused until it has been applied.
	waiting       []string
	behindWaiting []string
}

func sortMultiEnvApplies(data MultiEnvPlanCommentData) multiEnvApplies {
	var a multiEnvApplies
	for _, env := range data.Environments {
		if _, hasErr := data.Errors[env]; hasErr {
			a.withErrors = append(a.withErrors, env)
		} else if plan, ok := data.Plans[env]; ok && plan != nil {
			switch {
			case environmentHasWork(plan) && len(a.refused) > 0:
				a.behindRefused = append(a.behindRefused, env)
			case environmentHasWork(plan) && plan.applyFailsOnRefusedChange():
				a.refused = append(a.refused, env)
				a.failOnRefusedChange = append(a.failOnRefusedChange, env)
			case plan.waitingOnRunningApply():
				a.waiting = append(a.waiting, env)
			case environmentHasWork(plan) && len(a.waiting) > 0:
				a.behindWaiting = append(a.behindWaiting, env)
			case environmentHasWork(plan):
				a.withChanges = append(a.withChanges, env)
			case plan.MemberApplyRefusal != "":
				a.refused = append(a.refused, env)
			}
		}
	}
	return a
}

// writeMultiEnvFooter writes the footer with apply commands and error guidance.
func writeMultiEnvFooter(sb *strings.Builder, data MultiEnvPlanCommentData) {
	applies := sortMultiEnvApplies(data)
	envsWithChanges := applies.withChanges
	envsWithErrors := applies.withErrors
	envsRefused := applies.refused
	envsBehindRefused := applies.behindRefused
	envsFailOnRefusedChange := applies.failOnRefusedChange
	envsWaiting := applies.waiting
	envsBehindWaiting := applies.behindWaiting

	command := func(baseCommand, environment string) string {
		return scopedCommand(baseCommand, environment, data.ScopedDatabase, data.Tenant)
	}
	// An environment a freeze holds is applied with --override, so the
	// command its author copies is the one the freeze lets through.
	applyCommand := func(environment string) string {
		return appendFreezeOverride(command("schemabot apply", environment), data.Plans[environment].Freezes)
	}

	// Apply instructions for environments with changes.
	switch {
	case len(envsWithChanges) >= 2:
		writeEnvApplyCommand(sb, "▶️ **To apply** these changes, start with the first environment", data.Plans[envsWithChanges[0]], applyCommand(envsWithChanges[0]))
		for i := 1; i < len(envsWithChanges); i++ {
			writeEnvApplyCommand(sb, fmt.Sprintf("\nAfter verifying %s, apply to %s", envsWithChanges[i-1], envsWithChanges[i]), data.Plans[envsWithChanges[i]], applyCommand(envsWithChanges[i]))
		}
	case len(envsWithChanges) == 1:
		if consent, ok := planUnsafeConsent(*data.Plans[envsWithChanges[0]]); ok {
			writeUnsafeConsentCommand(sb, "▶️ **To apply** these changes", consent, applyCommand(envsWithChanges[0]))
		} else {
			sb.WriteString("▶️ **To apply** these changes, comment:\n")
			fmt.Fprintf(sb, "```\n%s\n```\n", applyCommand(envsWithChanges[0]))
		}
	case len(envsWaiting) == 0 && len(envsBehindWaiting) == 0 && len(envsWithErrors) == 0 && len(envsRefused) == 0:
		sb.WriteString("No changes to apply.\n")
	}
	// Who can run the applies above, before the notices about environments
	// that cannot apply yet.
	if data.OffersApply() {
		writeWhoCanApply(sb, data.Database, data.ApplyAuthorization)
	}
	// Each environment held by a running apply, or behind one, in promotion
	// order, so a later environment's line follows the notice it waits on.
	wroteBefore := len(envsWithChanges) > 0
	held := ""
	for _, env := range data.Environments {
		isWaiting := slices.Contains(envsWaiting, env)
		if !isWaiting && !slices.Contains(envsBehindWaiting, env) {
			continue
		}
		if wroteBefore {
			sb.WriteString("\n")
		}
		wroteBefore = true
		if isWaiting {
			held = env
			writeWaitingOnRunningApply(sb, *data.Plans[env], true)
			continue
		}
		fmt.Fprintf(sb, "%s **%s** applies only after %s, and %s is waiting on a running apply (see above).\n",
			glyph.Attention, capitalizeFirst(env), held, held)
	}
	for _, env := range envsFailOnRefusedChange {
		sb.WriteString("\n")
		writeRefusedChangeReplan(sb, fmt.Sprintf("the **%s** plan", env), command("schemabot plan", env))
	}

	for _, env := range envsBehindRefused {
		if slices.Contains(envsFailOnRefusedChange, envsRefused[0]) {
			fmt.Fprintf(sb, "\n"+glyph.Attention+" **%s** applies only after %s, and %s's plan carries a change the engine refuses (see above).\n",
				capitalizeFirst(env), envsRefused[0], envsRefused[0])
			continue
		}
		fmt.Fprintf(sb, "\n"+glyph.Attention+" **%s** applies only after %s, and this PR cannot apply %s's other targets' plans (see above).\n",
			capitalizeFirst(env), envsRefused[0], envsRefused[0])
	}

	// Error guidance for failed environments
	if len(envsWithErrors) > 0 {
		sb.WriteString("\n")
		// A plan refused over statements in the files is refused again until
		// the files change, so it is offered a push, not a re-run. Those
		// environments come first and the guide follows them, so the link
		// reads as part of their guidance rather than another environment's.
		refused, failed := splitEnvsByRefusedStatements(data, envsWithErrors)
		for _, env := range refused {
			fmt.Fprintf(sb, glyph.Attention+" **%s** plans once these statements change. Fix them in the schema files and push a commit.\n", capitalizeFirst(env))
		}
		if len(refused) > 0 {
			writeSchemaFileGuide(sb, data.DatabaseType)
		}
		for _, env := range failed {
			fmt.Fprintf(sb, glyph.Attention+" **%s** failed to plan. Resolve the error above and re-run:\n", capitalizeFirst(env))
			fmt.Fprintf(sb, "```\n%s\n```\n", command("schemabot plan", env))
		}
	}
}

// splitEnvsByRefusedStatements splits envs, in order, into those whose plan
// was refused over statements in the schema files and those that failed for
// any other reason.
func splitEnvsByRefusedStatements(data MultiEnvPlanCommentData, envs []string) (refused, failed []string) {
	for _, env := range envs {
		if len(data.PlanProblems[env].Problems) > 0 {
			refused = append(refused, env)
			continue
		}
		failed = append(failed, env)
	}
	return refused, failed
}

// writeEnvApplyCommand writes one environment's apply command under the
// sentence that leads into it, with the environment's own unsafe consent, and
// the steps that make its drops safe, when its plan needs them.
func writeEnvApplyCommand(sb *strings.Builder, sentence string, plan *PlanCommentData, command string) {
	consent, ok := planUnsafeConsent(*plan)
	if ok {
		instruction := consent.instruction(false)
		if len(consent.dropSteps) > 0 {
			writeUnsafeConsentSteps(sb, sentence, consent.dropSteps, instruction, command)
			return
		}
		fmt.Fprintf(sb, "%s. %s:\n", sentence, capitalizeFirst(instruction))
	} else {
		sb.WriteString(sentence + ":\n")
	}
	fmt.Fprintf(sb, "```\n%s\n```\n", command)
}

// TenantCommand renders a pasteable PR command for one environment, carrying
// the deployment's tenant when it has one so the pasted command addresses this
// deployment. baseCommand starts with the bot's trigger word, "schemabot": a PR
// comment is read by the bot, not run as the CLI, so the command word never
// varies with cli_name.
func TenantCommand(baseCommand, environment, tenant string) string {
	return scopedCommand(baseCommand, environment, "", tenant)
}

// scopedCommand renders a pasteable command for one environment, carrying the
// database the operator named with -d and the deployment's tenant. Flags are
// ordered as an operator would type them — the target first, then the
// deployment qualifier — so a command lifted from one comment reads the same as
// one lifted from another.
func scopedCommand(baseCommand, environment, database, tenant string) string {
	command := appendDatabaseFlag(fmt.Sprintf("%s -e %s", baseCommand, environment), database)
	return AppendTenantFlag(command, tenant)
}

// ApplyCommandOptions are the flags an apply or apply-confirm command carries
// beyond its environment and database. A pasteable hint for either command has
// to repeat them, because the command reads its options from the comment that
// carries it and nothing else: a hint that drops --defer-cutover runs the
// cutover the operator chose to defer, and one that drops --target applies to
// every rollout member instead of the one the operator narrowed to.
// --allow-unsafe is the exception: it is repeated only in an apply-confirm
// hint for the plan the operator consented to, and every other hint leaves it
// out and asks for it with UnsafeReconsent. --override is repeated with a
// placeholder reason rather than the operator's own: a reason is given against
// the comment the operator reads, never pasted back, and a hint that drops the
// flag is refused by the freeze it was sent to get past. Target and Shards are
// set only for apply hints: apply-confirm takes its target from the plan it
// confirms and refuses both flags.
type ApplyCommandOptions struct {
	Target           string
	Shards           []string
	Tenant           string
	AllowUnsafe      bool
	DeferCutover     bool
	SkipRevert       bool
	Override         bool
	DropHiddenTables []string
}

// confirmCommandOptions are the options an apply-confirm hint repeats: those
// of the apply, without --allow-unsafe, which the operator types again, and
// without the narrowing flags apply-confirm refuses.
func confirmCommandOptions(opts ApplyCommandOptions) ApplyCommandOptions {
	opts.AllowUnsafe = false
	opts.Target = ""
	opts.Shards = nil
	opts.DropHiddenTables = nil
	return opts
}

// ApplyCommand renders a pasteable apply command for one environment, carrying
// the database the operator named with -d and the options they typed, so a
// refusal that asks the operator to re-run their apply names the apply they
// asked for. It leaves out --allow-unsafe: the apply plans again, and consent
// to unsafe changes is typed against a plan the operator has seen, never
// pasted from an earlier command. UnsafeReconsent is the sentence that leads
// into the command when the operator's command carried it.
func ApplyCommand(environment, database string, opts ApplyCommandOptions) string {
	opts.AllowUnsafe = false
	return scopedApplyCommand("schemabot apply", environment, database, opts)
}

// UnsafeReconsent is the consent clause that leads into an ApplyCommand built
// from a command that carried --allow-unsafe, and empty for one that did not.
// The operator types the flag again when retrying the apply.
func UnsafeReconsent(opts ApplyCommandOptions) string {
	if !opts.AllowUnsafe {
		return ""
	}
	return "with `--allow-unsafe` to confirm unsafe changes"
}

// writeRerunCommand writes lead and the apply to re-run in its own fenced
// block. A consent clause, when there is one, follows lead and leads into the
// command. gap separates the lead-in from the fence.
func writeRerunCommand(sb *strings.Builder, lead, consent, command, gap string) {
	if consent != "" {
		lead += " " + consent
	}
	fmt.Fprintf(sb, "%s:%s", lead, gap)
	writeCommandBlock(sb, command)
}

// scopedApplyCommand renders a pasteable apply or apply-confirm command for one
// environment: the target first (-e, then -d, then --target), the deployment
// qualifier, then the option flags in the order the locked plan comment lists
// them.
func scopedApplyCommand(baseCommand, environment, database string, opts ApplyCommandOptions) string {
	command := appendDatabaseFlag(fmt.Sprintf("%s -e %s", baseCommand, environment), database)
	command = appendHiddenDropFlag(command, opts.DropHiddenTables)
	command = AppendTenantFlag(appendNarrowingFlags(command, opts.Target, opts.Shards), opts.Tenant)
	if opts.AllowUnsafe {
		command += " --allow-unsafe"
	}
	if opts.DeferCutover {
		command += " --defer-cutover"
	}
	if opts.SkipRevert {
		command += " --skip-revert"
	}
	if opts.Override {
		command += " " + overridePlaceholder
	}
	return command
}

// AppendTenantFlag appends the --tenant flag to a pasteable command hint when
// tenant is set. In tenant mode, commands without an explicit tenant target
// are ignored, so every command hint a user may copy-paste must carry the
// deployment's tenant.
func AppendTenantFlag(command, tenant string) string {
	if tenant == "" {
		return command
	}
	return fmt.Sprintf("%s --tenant %s", command, tenant)
}

// appendDatabaseFlag scopes a copy-paste command to the database the operator
// named with -d, so the next command in a repository with several databases
// does not have to name it again. Empty leaves the command unchanged: an
// unscoped command is answered with an unscoped one, because the database this
// comment resolved to is SchemaBot's answer to the ambiguity rather than a
// choice the operator made, and a copy-paste line is not where to put words in
// their mouth.
func appendDatabaseFlag(command, database string) string {
	if database == "" {
		return command
	}
	return fmt.Sprintf("%s -d %s", command, database)
}

// ConfirmationRefusalData describes an apply-confirm the pending confirmation
// cannot vouch for. RequestedEnvironment and Options come from the rejected
// command, so the recovery commands repeat the database scope, tenant, and
// option flags the operator already chose. PlanEnvironment is the environment
// the pending confirmation was planned for; it is empty when no plan could be
// loaded.
type ConfirmationRefusalData struct {
	RequestedBy          string
	Database             string
	PlanEnvironment      string
	RequestedEnvironment string
	Options              ApplyCommandOptions
}

// RenderConfirmationPlanForOtherEnvironment refuses an apply-confirm whose -e
// names a different environment than the pending confirmation was planned for.
// The confirm command it offers keeps the pending confirmation, but not the
// --allow-unsafe the operator typed: that consent was aimed at the requested
// environment, so the pending plan's unsafe changes are confirmed by typing it
// again, led in by UnsafeReconsent. The apply
// command it offers for the requested environment does not: it answers to the
// environment ordering gate like any apply, and once through it releases this
// pull request's lock, so the pinned plan is gone and the requested
// environment is planned and applied in one step, pausing for apply-confirm
// only when the new plan needs one. The comment states both consequences so
// an operator who reads only the comment knows what each command costs. It is
// a comment of its own rather than a generic error, so no length clamp can cut
// the commands or the consequences however long the database name is.
func RenderConfirmationPlanForOtherEnvironment(data ConfirmationRefusalData) string {
	var sb strings.Builder

	writeConfirmationRefusalHeader(&sb, data)
	fmt.Fprintf(&sb, "The pending confirmation is for `%s`, not `%s`. Nothing was applied.\n\n", data.PlanEnvironment, data.RequestedEnvironment)
	writeRerunCommand(&sb, fmt.Sprintf("To apply the `%s` plan", data.PlanEnvironment), UnsafeReconsent(data.Options),
		scopedApplyCommand("schemabot apply-confirm", data.PlanEnvironment, data.Database, confirmCommandOptions(data.Options)), "\n\n")
	writeApplyCommandBlock(&sb, fmt.Sprintf("\nTo apply `%s` instead, dropping the pending `%s` confirmation and planning and applying `%s` in one step, subject to the environment ordering gate and pausing for `apply-confirm` only if its plan needs it",
		data.RequestedEnvironment, data.PlanEnvironment, data.RequestedEnvironment), data.RequestedEnvironment, data.Database, data.Options)
	writeConfirmationRefusalFooter(&sb, data)

	return offerSupportChannel(sb.String())
}

// RenderConfirmationPlanUnavailable refuses an apply-confirm whose pending
// confirmation pins no plan SchemaBot can load, so nothing attests which
// environment the operator reviewed. The apply command it offers for the
// requested environment answers to the environment ordering gate like any
// apply; once through, it releases this pull request's lock, replacing the
// unloadable pinned plan with a fresh one that is applied in the same step,
// pausing for apply-confirm only when the new plan needs one. Like the
// other-environment refusal, it is a comment of its own, so no length clamp
// can cut it.
func RenderConfirmationPlanUnavailable(data ConfirmationRefusalData) string {
	var sb strings.Builder

	writeConfirmationRefusalHeader(&sb, data)
	sb.WriteString("The pending confirmation is not backed by a plan SchemaBot can load, so it could not verify which environment was reviewed. Nothing was applied.\n\n")
	writeApplyCommandBlock(&sb, "To replace that confirmation with a fresh plan and apply it in one step, subject to the environment ordering gate and pausing for `apply-confirm` only if its plan needs it",
		data.RequestedEnvironment, data.Database, data.Options)
	writeConfirmationRefusalFooter(&sb, data)

	return offerSupportChannel(sb.String())
}

func writeConfirmationRefusalHeader(sb *strings.Builder, data ConfirmationRefusalData) {
	writeEnvironmentTitle(sb, glyph.Refused+" Apply-confirm Refused", data.RequestedEnvironment)
	if data.Database != "" {
		writeDBLine(sb, data.Database)
		sb.WriteString("\n")
	}
}

func writeConfirmationRefusalFooter(sb *strings.Builder, data ConfirmationRefusalData) {
	if data.RequestedBy != "" {
		fmt.Fprintf(sb, "\n_Requested by @%s_\n", data.RequestedBy)
	}
}

// writeCommandBlock writes one pasteable command in its own fenced block.
func writeCommandBlock(sb *strings.Builder, command string) {
	fmt.Fprintf(sb, "```\n%s\n```\n", command)
}

// writeApplyCommandBlock writes lead and an apply the operator is asked to run
// again in its own fenced block, led into by UnsafeReconsent when there is one.
func writeApplyCommandBlock(sb *strings.Builder, lead, environment, database string, opts ApplyCommandOptions) {
	writeRerunCommand(sb, lead, UnsafeReconsent(opts), ApplyCommand(environment, database, opts), "\n\n")
}

// allPlansIdentical returns true if all environments have identical changes.
func allPlansIdentical(data MultiEnvPlanCommentData) bool {
	var firstPlan *PlanCommentData
	for _, env := range data.Environments {
		plan, ok := data.Plans[env]
		if !ok || plan == nil || !hasChanges(plan.Changes) {
			return false
		}
		if firstPlan == nil {
			firstPlan = plan
			continue
		}
		if !plansIdentical(firstPlan, plan) {
			return false
		}
	}
	return firstPlan != nil
}

// AnyEnvHasDriftToShow reports whether any environment has drift that must be
// surfaced even when no environment plans changes: a deployment that diverged or
// could not be verified, or a rollout still converging. A clean uniform rollup
// is not "drift to show" — with no changes anywhere the simple no-changes
// message is clearer.
//
// A converging rollout passes its contract, so it is clean and says nothing here
// on that count. It is still the one case where no environment planning changes
// does not mean the fleet holds this schema: the primary target is at the
// desired schema and another target is not. Callers consult this only when
// nothing else would post a comment, so leaving it out is what decides whether
// the reviewer is told at all.
func AnyEnvHasDriftToShow(data MultiEnvPlanCommentData) bool {
	for _, env := range data.Environments {
		plan, ok := data.Plans[env]
		if !ok || plan == nil || plan.DeploymentDrift == nil {
			continue
		}
		d := plan.DeploymentDrift
		if !d.Computed || !d.Clean {
			return true
		}
		if changingTargetCount(d) > 0 {
			return true
		}
	}
	return false
}

// plansIdentical reports whether two environments' plan sections are the same
// section, so one may stand in for both under a combined header.
//
// It answers that by rendering both and comparing the bytes, because every
// disclosure in a section is a promise about one environment's target and
// standing in for the other means making that promise for a target it was never
// read from. Identical DDL does not make those promises identical: execution
// policy, the task history that attributes a change, and unfinished copies on
// the target are all resolved per environment, so a section can differ on any of
// them while the statements match. Comparing what the section says is the only
// comparison that stays right as sections gain disclosures — a field-by-field
// version silently drops each one added after it was written, and drops it from
// the comment operators apply from. The sections are compared whole, never as
// they would be cut to fit the comment: cut to the same length, two plans that
// agree up to the cut and differ after it would read as one.
func plansIdentical(a, b *PlanCommentData) bool {
	var renderedA, renderedB strings.Builder
	writeEnvironmentPlanSection(&renderedA, a, newUnboundedDDLBudget(countCommentDDLBlocks(*a)))
	writeEnvironmentPlanSection(&renderedB, b, newUnboundedDDLBudget(countCommentDDLBlocks(*b)))
	return renderedA.String() == renderedB.String()
}

// capitalizeEnvNames joins environment names with " & " and capitalizes each.
func capitalizeEnvNames(envs []string) string {
	caps := make([]string, len(envs))
	for i, env := range envs {
		caps[i] = capitalizeFirst(env)
	}
	return strings.Join(caps, " & ")
}

// environmentHasWork reports whether an environment's plan section offers an
// apply: a PR apply can run the other targets' plans the section renders, and
// its primary plan has changes, or its primary target is already at the
// desired schema while those other targets' plans do. A section whose apply
// would be refused says why in the section itself.
func environmentHasWork(plan *PlanCommentData) bool {
	if plan.MemberApplyRefusal != "" {
		return false
	}
	if hasChanges(plan.Changes) {
		return true
	}
	return RendersTargetPlans(plan.DeploymentDrift)
}

// hasChanges returns true if there are any schema changes.
func hasChanges(changes []KeyspaceChangeData) bool {
	for _, ks := range changes {
		if keyspaceStatementCount(ks) > 0 || ks.VSchemaChanged || ks.Finalize {
			return true
		}
	}
	return false
}

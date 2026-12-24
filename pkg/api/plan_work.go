package api

import (
	"maps"
	"slices"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// WorkDifference names the part of a target's work in which two plans for it
// differ, or that the plans address different primary members. The zero value,
// WorkUnchanged, means the plans run the same work.
type WorkDifference string

const (
	WorkUnchanged     WorkDifference = ""
	WorkTarget        WorkDifference = "which primary target it addresses"
	WorkStatements    WorkDifference = "its statements"
	WorkObjects       WorkDifference = "the objects its statements act on"
	WorkExecutionMode WorkDifference = "how its statements run"
	WorkUnsafe        WorkDifference = "which of its statements are unsafe"
	WorkFinalizer     WorkDifference = "which namespaces it finalizes"
	WorkVSchema       WorkDifference = "the VSchema it writes"
)

// MemberWorkDifference reports the first part of the work in which two plans
// for one target differ, or WorkUnchanged when they run the same work. It
// compares everything an apply created from the plan executes and the comment
// shows: the table changes and each shard's own changes, byte for byte, then
// the engine's record of the objects each statement acts on, then how each of
// those statements runs, then each statement's unsafe verdict and
// reason, which the target's schema decides and can change without changing
// the statement, then which namespaces end with a
// finalizer, and the VSchema each of those writes with the record of what that
// VSchema change does. A difference in spelling alone refuses too, which only
// ever sends the operator back to review.
func MemberWorkDifference(a, b *storage.Plan) WorkDifference {
	for _, field := range []struct {
		same       func(x, y storage.TableChange) bool
		difference WorkDifference
	}{{SameStatement, WorkStatements}, {sameObjects, WorkObjects}, {sameTableChange, WorkExecutionMode}, {sameUnsafeVerdict, WorkUnsafe}} {
		if !slices.EqualFunc(a.FlatDDLChanges(), b.FlatDDLChanges(), field.same) || !SameShardChanges(a.Shards, b.Shards, field.same) {
			return field.difference
		}
	}
	if !slices.Equal(a.FinalizerNamespaces(), b.FinalizerNamespaces()) {
		return WorkFinalizer
	}
	for _, namespace := range a.FinalizerNamespaces() {
		if !sameVSchemaChange(a.Namespaces[namespace], b.Namespaces[namespace]) {
			return WorkVSchema
		}
	}
	return WorkUnchanged
}

// SameShardChanges reports whether two plans' per-shard changes target the
// same shards with changes that same reports equal.
func SameShardChanges(a, b []storage.ShardPlan, same func(x, y storage.TableChange) bool) bool {
	return slices.EqualFunc(a, b, func(x, y storage.ShardPlan) bool {
		return x.Namespace == y.Namespace && x.Shard == y.Shard && slices.EqualFunc(x.Changes, y.Changes, same)
	})
}

// sameVSchemaChange reports whether two plans of one namespace write the same
// VSchema with the same recorded effect: the document the finalizer applies,
// and the diff, removals and vindex mutations the comment rendered from it.
func sameVSchemaChange(a, b *storage.NamespacePlanData) bool {
	return a.Artifacts[storage.VSchemaArtifactName] == b.Artifacts[storage.VSchemaArtifactName] && maps.Equal(a.Metadata, b.Metadata)
}

// SameStatement reports whether two table changes run the same statement on
// the same table, however each is executed.
func SameStatement(a, b storage.TableChange) bool {
	return a.Namespace == b.Namespace && a.Table == b.Table && a.Operation == b.Operation && a.DDL == b.DDL
}

// sameObjects reports whether two table changes run the same statement against
// the same objects, as the engine recorded them at plan time. An engine records
// only the identity of what a statement acts on, never anything that changes
// between two plans of the same objects, so a different record means the
// statement now reaches an object the operator did not review.
func sameObjects(a, b storage.TableChange) bool {
	return SameStatement(a, b) && maps.Equal(a.Metadata, b.Metadata)
}

// memberWorkDifferenceAndTables reports MemberWorkDifference and, only when
// the difference is WorkObjects, the tables ObjectsChangedSinceReview names.
func memberWorkDifferenceAndTables(pinned, current *storage.Plan) (WorkDifference, []string) {
	if difference := MemberWorkDifference(pinned, current); difference != WorkObjects {
		return difference, nil
	}
	return WorkObjects, ObjectsChangedSinceReview(pinned, current)
}

// ObjectsChangedSinceReview returns, sorted, the tables on which current runs a
// statement that reviewed also ran but with an engine record of its objects
// that reviewed never carried for it. A statement reviewed did not run is not
// compared: it has no record to hold it to, and the gates for new work decide
// it.
func ObjectsChangedSinceReview(reviewed, current *storage.Plan) []string {
	type statementKey struct{ namespace, shard, table, operation, ddl string }
	recorded := make(map[statementKey][]map[string]string)
	eachStatement(reviewed, func(shard string, c storage.TableChange) {
		key := statementKey{c.Namespace, shard, c.Table, c.Operation, c.DDL}
		recorded[key] = append(recorded[key], c.Metadata)
	})
	changed := make(map[string]bool)
	eachStatement(current, func(shard string, c storage.TableChange) {
		records, ran := recorded[statementKey{c.Namespace, shard, c.Table, c.Operation, c.DDL}]
		if ran && !slices.ContainsFunc(records, func(r map[string]string) bool { return maps.Equal(r, c.Metadata) }) {
			changed[c.Table] = true
		}
	})
	return slices.Sorted(maps.Keys(changed))
}

// eachStatement calls visit with each table change plan runs: a shard's own
// changes with the shard's name, and every other change with none.
func eachStatement(plan *storage.Plan, visit func(shard string, c storage.TableChange)) {
	for _, c := range plan.FlatDDLChanges() {
		visit("", c)
	}
	for _, shard := range plan.Shards {
		for _, c := range shard.Changes {
			visit(shard.Shard, c)
		}
	}
}

// sameTableChange reports whether two table changes run the same statement the
// same way.
func sameTableChange(a, b storage.TableChange) bool {
	return SameStatement(a, b) && a.ExecutionMode == b.ExecutionMode
}

// sameUnsafeVerdict reports whether two table changes run the same statement
// the same way and carry the same unsafe verdict and reason, so an opt-in given
// for one consents to exactly the consequences of the other.
func sameUnsafeVerdict(a, b storage.TableChange) bool {
	return sameTableChange(a, b) && a.IsUnsafe == b.IsUnsafe && SameUnsafeReason(a.UnsafeReason, b.UnsafeReason)
}

// SameUnsafeReason reports whether two unsafe reasons name the same findings,
// compared as the lists the comment renders from them, each on its own line,
// with order ignored. Engines that normalize their reasons already sort the
// findings, but a reason can also come from a plan stored before that, or from
// an engine that does not normalize, so the order of a reason's findings is
// never taken to mean anything. How many times a finding appears does mean
// something: the same message raised on two columns is two findings, and a
// plan that gains the second is not the plan the opt-in was given for.
func SameUnsafeReason(a, b string) bool {
	return slices.Equal(unsafeReasonFindings(a), unsafeReasonFindings(b))
}

// unsafeReasonFindings returns the findings an unsafe reason names, sorted.
func unsafeReasonFindings(reason string) []string {
	findings := ui.LintReasons(reason)
	slices.Sort(findings)
	return findings
}

// UncoveredWork is the work a confirmation does not cover, zero when it covers
// all of it: Member's work differs in Difference from what the confirmed round
// planned, or was not planned at all, or the confirmed plan is no longer
// stored. An empty Member means the primary target: member plans are keyed by
// member ID, which is never empty.
type UncoveredWork struct {
	Member               string
	Difference           WorkDifference
	Unplanned            bool
	ConfirmedPlanMissing bool
}

// Covered reports whether the confirmation covers all of the work.
func (u UncoveredWork) Covered() bool { return u == UncoveredWork{} }

// RoundCoversWork reports the work in the confirm-time round that the
// confirmed round did not plan, naming the target and the part of its work
// that differs. The primary member must still be the reviewed member, even
// when it converged while other targets still have work. With that identity
// fixed, only targets with work are compared.
//
// ConfirmationCoversMemberWork refuses a changed primary before it reads the
// member plans; the identity check here keeps the comparison complete on its
// own for any caller that has the plans already.
func RoundCoversWork(pinned, current *storage.Plan, confirmed, now map[string]*storage.Plan) UncoveredWork {
	if pinned.MemberID() != current.MemberID() {
		return UncoveredWork{Difference: WorkTarget}
	}
	if difference := MemberWorkDifference(pinned, current); current.HasWork() && difference != WorkUnchanged {
		return UncoveredWork{Difference: difference}
	}
	for _, member := range slices.Sorted(maps.Keys(now)) {
		plan := now[member]
		if !plan.HasWork() {
			continue
		}
		was, ok := confirmed[member]
		if !ok {
			return UncoveredWork{Member: member, Unplanned: true}
		}
		if difference := MemberWorkDifference(was, plan); difference != WorkUnchanged {
			return UncoveredWork{Member: member, Difference: difference}
		}
	}
	return UncoveredWork{}
}

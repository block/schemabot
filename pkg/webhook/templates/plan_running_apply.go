package templates

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// RunningApplyNotice is the apply that holds a plan's database when the plan
// was made, shown so the author knows the change is already in flight and
// that an apply of this plan is refused until that apply ends. It only
// informs: applying reads the active applies again and is the one that
// refuses.
type RunningApplyNotice struct {
	// ApplyID is the running apply's identifier.
	ApplyID string
	// State is the running apply's state, as the server stores it.
	State string
}

// runningApplyMarkLabel is the callout shown beneath a statement the running
// apply is already making.
func runningApplyMarkLabel(applyID string) string {
	return "⏳ Being applied by " + inlineCode(applyID)
}

// writePlanRunningApply writes the notice for the plan environment's database:
// which apply is running, what state it is in, that applying this plan is
// refused until it ends, and the command to run once it has. The apply ID and
// state come from the server response, so both are written as code or prose
// that cannot break the comment's markup.
func writePlanRunningApply(sb *strings.Builder, data PlanCommentData) {
	notice := data.RunningApply
	if notice == nil || notice.ApplyID == "" || !environmentHasWork(&data) {
		return
	}
	replan := AppendTenantFlag(appendTargetFlag(appendDatabaseFlag(fmt.Sprintf("schemabot plan -e %s", data.Environment), data.ScopedDatabase), data.Target), data.Tenant)
	fmt.Fprintf(sb, "⏳ **%s is %s on this database.** Applying this plan is refused until it finishes. Once it ends, run %s again.\n\n",
		inlineCode(notice.ApplyID), runningApplyStateText(notice.State), inlineCode(replan))
}

// runningApplyStateText is the state of the running apply as it reads after
// "is": the registry's label in lower case, such as "running" or "waiting for
// cutover". A state the registry does not know reads as the state itself.
func runningApplyStateText(applyState string) string {
	if strings.TrimSpace(applyState) == "" {
		return "in progress"
	}
	return escapeProse(strings.ToLower(state.Label(state.NormalizeState(applyState))))
}

// runningApplyMarks returns the running-apply callout for a change made of the
// given statements: one line naming each apply that is making any of them, in
// the order the statements first name it, and nil when none is.
func runningApplyMarks(statements []string, beingAppliedBy map[string]string) []string {
	var ids []string
	for _, stmt := range statements {
		if id := beingAppliedBy[stmt]; id != "" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	lines := make([]string, len(ids))
	for i, id := range ids {
		lines[i] = runningApplyMarkLabel(id)
	}
	return lines
}

// planBeingAppliedClause is the clause that ends the plan summary line when a
// running apply is already making some of the plan's table changes, as the CLI
// summary ends it (presentation.BeingAppliedClause). It counts the statements
// the summary counts, each once: a statement of a sharded keyspace is covered
// only when the apply makes it on every shard that runs it. The summary's own
// counts stay unchanged (UX-6).
func planBeingAppliedClause(changes []KeyspaceChangeData) string {
	var ids []string
	covered, total := 0, 0
	note := func(id string) {
		covered++
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	for _, ks := range changes {
		if len(ks.Shards) == 0 {
			for _, stmt := range ks.Statements {
				total++
				if id := ks.BeingAppliedBy[stmt]; id != "" {
					note(id)
				}
			}
			continue
		}
		for _, stmt := range keyspaceStatements(ks) {
			total++
			if id, ok := shardsMakeStatement(ks.Shards, stmt); ok {
				note(id)
			}
		}
	}
	slices.Sort(ids)
	for i, id := range ids {
		ids[i] = inlineCode(id)
	}
	return presentation.BeingAppliedClause(covered, total, ids)
}

// shardsMakeStatement reports whether one running apply is making statement on
// every shard that runs it, and which apply.
func shardsMakeStatement(shards []KeyspaceShardChange, statement string) (string, bool) {
	applyID := ""
	for _, shard := range shards {
		if !slices.Contains(shard.Statements, statement) {
			continue
		}
		id := shard.BeingAppliedBy[statement]
		if id == "" || (applyID != "" && id != applyID) {
			return "", false
		}
		applyID = id
	}
	return applyID, applyID != ""
}

package planetscale

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlerr"
	"github.com/block/schemabot/pkg/ui"
)

// A failed shard reports why in Vitess's own words, and those words quote the
// statement that failed — which is a row out of the customer's table. None of
// that text is rendered. Vitess reports through its own API rather than as a Go
// error, so the message goes to mysqlerr as text: it is read only for the error
// code it labels, and the code selects a sentence SchemaBot wrote.

// adoptedFailureReason returns the reason a progress result should record, or
// empty when this poll must not record one. A shard message is the apply's
// failure only once the deploy request reports failure too: a shard that
// stopped while the change is still live is Vitess's to retry, and promoting
// its message would report a failure the apply has not had.
//
// A deploy that ran as instant DDL can still be refused by MySQL: PlanetScale
// judges eligibility from the table definition and server version, while MySQL
// also counts how many instant changes the table has already had, and Vitess
// does not fall back to a row copy. Such a refusal gets a reason that names the
// way through, since a retry of the same deploy would be refused again.
//
// MySQL counts instant changes per physical table, so the refusal can come from
// some shards while others have already run the change. Those shards keep it —
// a dropped column is gone from them — and the reason says so, because applying
// the change again would start from shards that no longer agree.
func adoptedFailureReason(engineState engine.State, failure shardFailure, shardFailed, instant bool) string {
	if engineState != engine.StateFailed || !shardFailed {
		return ""
	}
	failed := failure.row
	if instant {
		if code, ok := mysqlerr.CodeFromText(failed.Message); ok && mysqlerr.RefusesInstantDDL(code) {
			if len(failure.completedShards) > 0 {
				return fmt.Sprintf("%s (error %d)", partialInstantRefusedReason(failed, failure.completedShards), code)
			}
			return fmt.Sprintf("%s (error %d)", instantRefusedReason, code)
		}
	}
	return mysqlerr.ReasonFromText(failed.Message)
}

// instantRefusedReason tells the operator how to run a change MySQL refused to
// run as instant DDL: --defer-cutover makes the deploy take a row copy, which
// does not need MySQL's instant support, and holds the cutover for them.
const instantRefusedReason = mysqlerr.InstantDDLRefused + " Apply it again with `--defer-cutover` to run it with a row copy instead, then run the cutover when the copy finishes."

// partialInstantRefusedReason is the refusal reason for a change that some
// shards of the keyspace already ran. It names those shards and has the
// operator check them before applying the change again.
func partialInstantRefusedReason(failed vitessMigrationRow, completed []string) string {
	ran := "It already ran on shard " + shardList(completed) + ", so that shard keeps the change"
	if len(completed) > 1 {
		ran = "It already ran on shards " + shardList(completed) + ", so those shards keep the change"
	}
	return fmt.Sprintf("The target would not run this change as instant DDL on shard %s. %s and the shards of %s now differ. "+
		"Check their schema before applying the change again with `--defer-cutover`.",
		ui.CodeSpan(failed.Shard), ran, ui.CodeSpan(failed.Keyspace))
}

// maxNamedShards bounds how many shards a reason names. A keyspace can have
// hundreds, and the server log carries the full list.
const maxNamedShards = 4

// shardList names shards for a reason: "`-80`", "`-40` and `40-80`", or
// "`-40`, `40-80`, `80-c0`, `c0-` and 3 more".
func shardList(shards []string) string {
	named := shards
	if len(named) > maxNamedShards {
		named = named[:maxNamedShards]
	}
	quoted := make([]string, len(named))
	for i, shard := range named {
		quoted[i] = ui.CodeSpan(shard)
	}
	if rest := len(shards) - len(named); rest > 0 {
		return fmt.Sprintf("%s and %d more", strings.Join(quoted, ", "), rest)
	}
	if len(quoted) == 1 {
		return quoted[0]
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " and " + quoted[len(quoted)-1]
}

// maxLoggedTargetMessageLen bounds the raw message written to the log. The
// reason sits at the front of it and the quoted statement that follows is
// unbounded — a wide table makes one failure write a log line measured in
// kilobytes — so the bound costs no triage detail.
const maxLoggedTargetMessageLen = 2000

// clampTargetMessage bounds the raw message for the server log. Unlike the
// rendered reason this keeps the target's own words: the log is where they are
// allowed to be, and where an operator goes to find them.
func clampTargetMessage(msg string) string {
	runes := []rune(msg)
	if len(runes) <= maxLoggedTargetMessageLen {
		return msg
	}
	return string(runes[:maxLoggedTargetMessageLen]) + "… (truncated)"
}

package templates

import (
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/stretchr/testify/assert"
)

// A refusal whose fix is a recipe prints the line that names what blocks the
// change, then the steps numbered beneath it, and a second cause keeps its
// own steps under its own line.
func TestBlockedChangeLinesNumberTheSteps(t *testing.T) {
	reason := engine.JoinBlockedCauses([]string{
		engine.BlockedCauseWithSteps(`statement for table "orders" is refused: a view reads the column; outside SchemaBot, in one transaction:`, []string{
			"Drop the view.", "Change the column.", "Recreate the view.", "Commit, then plan again.",
		}),
		engine.BlockedCauseWithSteps("a trigger reads the column; outside SchemaBot:", []string{"Change the trigger."}),
	})
	plan := &apitypes.PlanResponse{Database: "testapp", Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{
		{TableName: "orders", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: reason},
	}}}}

	assert.Equal(t, []string{
		`- orders: the statement is refused: a view reads the column; outside SchemaBot, in one transaction:`,
		"    1. Drop the view.",
		"    2. Change the column.",
		"    3. Recreate the view.",
		"    4. Commit, then plan again.",
		"  - a trigger reads the column; outside SchemaBot:",
		"      1. Change the trigger.",
	}, BlockedChangeLines(BlockedChangeNotices(plan)))
}

// The CLI names the one refused statement of a table whose other statements
// the engine does not refuse, on one bounded line, and says the others apply
// once it is out of the plan, as the PR comment does.
func TestBlockedChangeLinesNameTheOneRefusedStatement(t *testing.T) {
	plan := &apitypes.PlanResponse{Database: "testapp", Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{
		{TableName: "posts", DDL: "ALTER TABLE public.posts ADD COLUMN extra hstore"},
		{TableName: "posts", DDL: "ALTER TABLE public.posts\n  ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "the change needs a full copy of the table"},
	}}}}
	assert.Equal(t, []string{
		"- posts (ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()): the change needs a full copy of the table",
		"  - The other statement on posts is not refused: it applies once this one is out of the plan.",
	}, BlockedChangeLines(BlockedChangeNotices(plan)))
}

// Two statements on posts refused for the same reason are listed under it,
// one per line, and two refused for different reasons are each named beside
// their own. With more than one refused, the line about the rest says only
// that they are not refused.
func TestBlockedChangeLinesNameEveryRefusedStatement(t *testing.T) {
	const copyReason = "the change needs a full copy of the table"
	trigram := &apitypes.TableChangeResponse{TableName: "posts", DDL: "CREATE INDEX posts_title_trgm ON public.posts USING gin (title gin_trgm_ops)"}
	refuse := func(ddl, reason string) *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{TableName: "posts", DDL: ddl, ExecutionMode: engine.ExecutionModeBlocked, ModeReason: reason}
	}
	plan := func(changes ...*apitypes.TableChangeResponse) *apitypes.PlanResponse {
		return &apitypes.PlanResponse{Database: "testapp", Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: changes}}}
	}

	same := plan(refuse("ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()", copyReason),
		refuse("ALTER TABLE public.posts ADD COLUMN ref_id uuid DEFAULT uuid_generate_v4()", copyReason), trigram)
	assert.Equal(t, []string{
		"- posts (2 steps): " + copyReason,
		"  - ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()",
		"  - ALTER TABLE public.posts ADD COLUMN ref_id uuid DEFAULT uuid_generate_v4()",
		"  - The other statement on posts is not refused.",
	}, BlockedChangeLines(BlockedChangeNotices(same)))

	different := plan(refuse("ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()", copyReason),
		refuse("ALTER TABLE public.posts ALTER COLUMN id TYPE bigint", "retyping the key rewrites the table"), trigram)
	assert.Equal(t, []string{
		"- posts (ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()): " + copyReason,
		"- posts (ALTER TABLE public.posts ALTER COLUMN id TYPE bigint): retyping the key rewrites the table",
		"  - The other statement on posts is not refused.",
	}, BlockedChangeLines(BlockedChangeNotices(different)))
}

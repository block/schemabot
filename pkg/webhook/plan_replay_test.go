package webhook

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// These tests hold the replay to the webhook. Each one builds the member diffs
// the server would plan, rolls them up and renders the comment the webhook
// posts, then passes the same rollout through the plan response the CLI prints
// and replays it. The two comments must be identical, so a replay is a preview
// of the real comment rather than an approximation of it.

const replayTestSHA = "0123456789abcdef0123456789abcdef01234567"

func replayAlter(namespace, table, ddl string) *ternv1.SchemaChange {
	return &ternv1.SchemaChange{
		Namespace: namespace,
		TableChanges: []*ternv1.TableChange{{
			TableName:  table,
			Ddl:        ddl,
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
			Namespace:  namespace,
		}},
	}
}

func replayMember(target string, changes ...*ternv1.SchemaChange) api.DeploymentPlanDiff {
	return api.DeploymentPlanDiff{DatabaseType: "mysql", Deployment: "commerce", Target: target, Changes: changes}
}

// replayRoundTrip rolls diffs up and returns the comment the webhook renders
// from the rollup, the plan response the CLI would print for it, and the
// comment the replay renders from that response.
func replayRoundTrip(t *testing.T, diffs []api.DeploymentPlanDiff, planning api.MemberPlanning) (webhook string, plan *apitypes.PlanResponse, replay string) {
	t.Helper()
	rollup, err := api.RollupDeploymentDiffs(diffs, driftMembers(diffs), planning)
	require.NoError(t, err)
	rollout := api.PlanRolloutResponse(rollup)
	require.NotEmpty(t, rollout.Groups)
	rollout.UnmatchedDropTables = rollup.UnmatchedDropTables()
	rollout.IgnoredManagedNamespaces = rollup.IgnoredManagedNamespaces()

	// The CLI prints the primary plan with the rollout block beside it, and
	// leaves out the database and its type.
	plan = &apitypes.PlanResponse{
		PlanID:                   "plan-replay",
		Changes:                  rollout.Groups[0].Changes,
		Shards:                   rollout.Groups[0].Shards,
		LintResults:              lintResponses(diffs[0].LintViolations),
		UnmatchedDropTables:      diffs[0].UnmatchedDropTables,
		IgnoredManagedNamespaces: diffs[0].IgnoredManagedNamespaces,
		Rollout:                  rollout,
	}
	raw, err := json.Marshal(plan)
	require.NoError(t, err)
	var printed apitypes.PlanResponse
	require.NoError(t, json.Unmarshal(raw, &printed))

	served := printed
	served.Database = "ledger"
	served.DatabaseType = "mysql"
	schema := &ghclient.SchemaRequestResult{Database: "ledger", Type: "mysql", HeadSHA: replayTestSHA, Repository: "example/app", PullRequest: 7}
	want := buildPlanCommentData(schema, &served, "production", "", "octocat", "", "")
	want.DeploymentDrift = reviewDriftPreview(rollup)
	want.IgnoredNamespaces = excludedNamespaces(schema, &served, want.DeploymentDrift)

	got, err := replayPlanCommentData(&printed, "production", PlanReplayOptions{
		Database:     "ledger",
		DatabaseType: "mysql",
		Repository:   "example/app",
		PullRequest:  7,
		HeadSHA:      replayTestSHA,
		RequestedBy:  "octocat",
	}, true)
	require.NoError(t, err)
	// The two renders can straddle a second, so compare them without the
	// timestamp each one stamps.
	return templates.CommentContentKey(templates.RenderPlanComment(want)), &printed,
		templates.CommentContentKey(templates.RenderPlanComment(got))
}

// A target holding several schemas is the primary, and each of the other
// targets holds one schema of its own under a different name. Every other
// target runs the same DDL, so the comment groups them and lists each one's
// schema beside it.
func TestReplayMatchesWebhook_TargetsUnderSchemasOfTheirOwn(t *testing.T) {
	const ddl = "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)"
	diffs := []api.DeploymentPlanDiff{
		replayMember("ledger-001",
			replayAlter("ledger_0", "entries", ddl),
			replayAlter("ledger_1", "entries", ddl),
			replayAlter("ledger_2", "entries", ddl)),
	}
	for i := 2; i <= 5; i++ {
		diffs = append(diffs, replayMember(fmt.Sprintf("ledger-%03d", i), replayAlter(fmt.Sprintf("ledger_%d", i+1), "entries", ddl)))
	}

	webhook, plan, replay := replayRoundTrip(t, diffs, api.PlanIndependent)
	require.Len(t, plan.Rollout.Groups, 2)
	assert.Equal(t, []string{"ledger_3", "ledger_4", "ledger_5", "ledger_6"}, plan.Rollout.Groups[1].MemberNamespaces,
		"the printed plan carries each target's schema")
	assert.Equal(t, webhook, replay)
	assert.Contains(t, replay, "| `commerce/ledger-005` | `ledger_6` |", "each target is listed beside the schema it runs under")
}

// Targets whose plans differ fall into groups of their own, and members with
// nothing to change are listed as up to date. The replay must put each target
// back in the group the server put it in.
func TestReplayMatchesWebhook_SeveralGroups(t *testing.T) {
	addMemo := "ALTER TABLE `invoices` ADD COLUMN `memo` varchar(255)"
	addDue := "ALTER TABLE `invoices` ADD COLUMN `due_at` datetime"
	diffs := []api.DeploymentPlanDiff{
		replayMember("billing-001", replayAlter("billing_a", "invoices", addMemo)),
		replayMember("billing-002", replayAlter("billing_b", "invoices", addMemo)),
		replayMember("billing-003", replayAlter("billing_c", "invoices", addDue)),
		replayMember("billing-004", replayAlter("billing_d", "invoices", addDue)),
		replayMember("billing-005"),
	}

	webhook, plan, replay := replayRoundTrip(t, diffs, api.PlanIndependent)
	require.Len(t, plan.Rollout.Groups, 3, "two plans and the target with nothing to change")
	assert.Equal(t, webhook, replay)
}

// A drop_tables entry that names no table on any target is reported once for
// the database. The printed plan keeps only the entries every target left
// unmatched, and the replay hands that list back to each target so the
// comment still reports it.
func TestReplayMatchesWebhook_DropTablesEntryUnmatchedEverywhere(t *testing.T) {
	const ddl = "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)"
	var diffs []api.DeploymentPlanDiff
	for i := 1; i <= 3; i++ {
		d := replayMember(fmt.Sprintf("ledger-%03d", i), replayAlter(fmt.Sprintf("ledger_%d", i), "entries", ddl))
		d.UnmatchedDropTables = []string{"ledger.retired_entries"}
		diffs = append(diffs, d)
	}
	diffs[0].UnmatchedDropTables = append(diffs[0].UnmatchedDropTables, "ledger.archived_entries")

	webhook, plan, replay := replayRoundTrip(t, diffs, api.PlanIndependent)
	assert.Equal(t, []string{"ledger.retired_entries"}, plan.Rollout.UnmatchedDropTables)
	assert.Equal(t, webhook, replay)
	assert.Contains(t, replay, "retired_entries", "the entry no target matched is reported")
	assert.NotContains(t, replay, "archived_entries", "an entry only the primary left unmatched is not")
}

// A namespace ignore_namespaces keeps out of the plan on one target only is
// still one SchemaBot manages. The printed plan lists it once for the
// rollout, and the replayed rollup reports it as the server's did.
func TestReplayMemberDiffs_KeepsANamespaceIgnoredOnOneTarget(t *testing.T) {
	const ddl = "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)"
	diffs := []api.DeploymentPlanDiff{
		replayMember("ledger-001", replayAlter("ledger_1", "entries", ddl)),
		replayMember("ledger-002", replayAlter("ledger_2", "entries", ddl)),
	}
	diffs[1].IgnoredManagedNamespaces = []string{"ledger_archive"}

	_, plan, _ := replayRoundTrip(t, diffs, api.PlanIndependent)
	require.Equal(t, []string{"ledger_archive"}, plan.Rollout.IgnoredManagedNamespaces)
	plan.DatabaseType = "mysql"
	replayed, members, err := ReplayMemberDiffs(plan)
	require.NoError(t, err)
	rollup, err := api.RollupDeploymentDiffs(replayed, members, api.PlanIndependent)
	require.NoError(t, err)
	assert.Equal(t, []string{"ledger_archive"}, rollup.IgnoredManagedNamespaces())
}

// Targets with no table sizes keep the order the plan lists them in. A group
// whose first target sorts after another of its targets by name is still
// rebuilt with the same first target, so the replay groups them the way the
// server did.
func TestReplayMatchesWebhook_KeepsTheListedOrderWithoutTableSizes(t *testing.T) {
	addMemo := "ALTER TABLE `invoices` ADD COLUMN `memo` varchar(255)"
	addDue := "ALTER TABLE `invoices` ADD COLUMN `due_at` datetime"
	diffs := []api.DeploymentPlanDiff{
		replayMember("billing-b", replayAlter("billing_b", "invoices", addMemo)),
		replayMember("billing-d", replayAlter("billing_d", "invoices", addDue)),
		replayMember("billing-c", replayAlter("billing_c", "invoices", addMemo)),
		replayMember("billing-a", replayAlter("billing_a", "invoices", addDue)),
	}

	webhook, plan, replay := replayRoundTrip(t, diffs, api.PlanIndependent)
	require.Len(t, plan.Rollout.Groups, 2)
	assert.Equal(t, []string{"commerce/billing-d", "commerce/billing-a"}, plan.Rollout.Groups[1].Members)
	assert.Empty(t, plan.Rollout.TableSizes)
	assert.Equal(t, webhook, replay)
}

// A target that plans different changes from the primary is listed for
// attention without its changes. The replay cannot rebuild that target's
// part of the comment, so it fails rather than show the target as unplanned.
func TestReplayMemberDiffs_RefusesADivergedMember(t *testing.T) {
	diffs := []api.DeploymentPlanDiff{
		replayMember("ledger-001", replayAlter("ledger", "entries", "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)")),
		replayMember("ledger-002", replayAlter("ledger", "entries", "ALTER TABLE `entries` ADD COLUMN `due_at` datetime")),
	}
	rollup, err := api.RollupDeploymentDiffs(diffs, driftMembers(diffs), api.PlanMirrored)
	require.NoError(t, err)
	rollout := api.PlanRolloutResponse(rollup)
	require.Len(t, rollout.Attention, 1)
	require.Equal(t, apitypes.PlanMemberDiverged, rollout.Attention[0].Reason)

	plan := &apitypes.PlanResponse{PlanID: "plan-replay", DatabaseType: "mysql", Changes: rollout.Groups[0].Changes, Rollout: rollout}
	_, _, err = ReplayMemberDiffs(plan)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "member commerce/ledger-002 planned different changes")
}

// Sharded targets share one schema name, and a lint finding raised on some of
// them names those targets. The replay hands each finding back to the targets
// that raised it, so the comment says which targets each warning applies to.
func TestReplayMatchesWebhook_LintFindingsNameTheirTargets(t *testing.T) {
	ddl := "ALTER TABLE `estimates` ADD COLUMN `series_id` varchar(64)"
	charset := &ternv1.LintViolation{
		Linter:   "allow_charset",
		Table:    "estimates",
		Message:  "Character set `utf8mb3` given for table `estimates` is not allowed",
		Severity: "warning",
	}
	diffs := []api.DeploymentPlanDiff{
		replayMember("quotes-001", replayAlter("quotes", "estimates", ddl)),
		replayMember("quotes-002", replayAlter("quotes", "estimates", ddl)),
		replayMember("quotes-003", replayAlter("quotes", "estimates", ddl)),
	}
	diffs[1].LintViolations = []*ternv1.LintViolation{charset}
	diffs[2].LintViolations = []*ternv1.LintViolation{charset}

	webhook, plan, replay := replayRoundTrip(t, diffs, api.PlanIndependent)
	require.Len(t, plan.Rollout.LintResults, 1)
	assert.Equal(t, []string{"commerce/quotes-002", "commerce/quotes-003"}, plan.Rollout.LintResults[0].Targets)
	assert.Equal(t, webhook, replay)

	memberDiffs, _, err := ReplayMemberDiffs(plan)
	require.NoError(t, err)
	for _, d := range memberDiffs {
		raised := len(d.LintViolations) > 0
		assert.Equal(t, d.Target != "quotes-001", raised, "target %s", d.Target)
	}
}

// Three targets each hold schemas `a` and `b` and run the same change in both.
// One finding is raised by `ledger-002` only in `a` and by `ledger-003` only
// in `b`. The rollout lists it once, naming both targets and both schemas, and
// the replay hands each target the finding in one schema, so neither looks
// like it raised findings in two schemas, as in the live plans.
func TestReplayMatchesWebhook_FindingRaisedInOneSchemaPerTarget(t *testing.T) {
	ddl := "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)"
	finding := func(namespace string) *ternv1.LintViolation {
		return &ternv1.LintViolation{Linter: "has_index", Table: "entries", Message: "Column `memo` has no index", Severity: "warning", Namespace: namespace}
	}
	var diffs []api.DeploymentPlanDiff
	for i := 1; i <= 3; i++ {
		diffs = append(diffs, replayMember(fmt.Sprintf("ledger-%03d", i), replayAlter("a", "entries", ddl), replayAlter("b", "entries", ddl)))
	}
	diffs[1].LintViolations = []*ternv1.LintViolation{finding("a")}
	diffs[2].LintViolations = []*ternv1.LintViolation{finding("b")}

	webhook, plan, replay := replayRoundTrip(t, diffs, api.PlanIndependent)
	require.Len(t, plan.Rollout.LintResults, 1)
	assert.Equal(t, []string{"a", "b"}, plan.Rollout.LintResults[0].Namespaces)
	assert.False(t, plan.Rollout.LintInSeveralNamespaces)
	assert.Equal(t, webhook, replay)

	memberDiffs, _, err := ReplayMemberDiffs(plan)
	require.NoError(t, err)
	raisedIn := make(map[string][]string)
	for _, d := range memberDiffs {
		for _, v := range d.LintViolations {
			raisedIn[d.Target] = append(raisedIn[d.Target], v.Namespace)
		}
	}
	assert.Equal(t, map[string][]string{"ledger-002": {"a"}, "ledger-003": {"b"}}, raisedIn)
}

// The comment SchemaBot posts for a PR lists the environments the deployment
// serves in the order the repository's config names them, and a bare command
// on a PR that changes several databases has to name the one the comment is
// about.
func TestReplayMultiEnvPlanComment_EnvironmentOrderAndDatabaseScope(t *testing.T) {
	plan := func(column string) *apitypes.PlanResponse {
		return &apitypes.PlanResponse{
			PlanID: "plan-env",
			Changes: []*apitypes.SchemaChangeResponse{{
				Namespace: "ledger",
				TableChanges: []*apitypes.TableChangeResponse{{
					TableName:  "entries",
					DDL:        "ALTER TABLE `entries` ADD COLUMN `" + column + "` varchar(255)",
					ChangeType: "alter",
				}},
			}},
		}
	}
	// Environments with the same plan share one section, so each gets its own.
	plans := map[string]*apitypes.PlanResponse{"production": plan("memo"), "sandbox": plan("note")}

	body, err := ReplayMultiEnvPlanComment(plans, PlanReplayOptions{
		Database:              "ledger",
		DatabaseType:          "mysql",
		Environments:          []string{"sandbox", "production"},
		CommandScopeDatabases: 2,
	})
	require.NoError(t, err)
	sandbox, production := strings.Index(body, "### Sandbox"), strings.Index(body, "### Production")
	require.NotEqual(t, -1, sandbox)
	require.NotEqual(t, -1, production)
	assert.Less(t, sandbox, production, "environments appear in the order the options name them")
	assert.Contains(t, body, "-d ledger", "commands name the database when a bare command would reach several")

	_, err = ReplayMultiEnvPlanComment(plans, PlanReplayOptions{Database: "ledger", DatabaseType: "mysql", Environments: []string{"staging"}})
	assert.ErrorContains(t, err, "environment staging has no plan")
}

// A narrowed plan covers some targets or shards only, and the webhook never
// rolls one up, so the replay refuses it rather than render a comment the
// server would not post.
func TestReplayPlanCommentData_RefusesNarrowedPlan(t *testing.T) {
	plan := &apitypes.PlanResponse{PlanID: "plan-narrow", NarrowedTo: "commerce/ledger-002"}
	_, err := replayPlanCommentData(plan, "production", PlanReplayOptions{Database: "ledger", DatabaseType: "mysql"}, true)
	assert.ErrorContains(t, err, "narrowed")
}

// A `plan -e` comment's commands name the database its command named, however
// many databases the PR touches: a bare `plan -e staging` posts bare
// commands, and `plan -e staging -d ledger` posts commands with `-d ledger`.
func TestReplayPlanComment_NamesTheDatabaseTheCommandNamed(t *testing.T) {
	plan := &apitypes.PlanResponse{
		PlanID: "plan-scope",
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "ledger",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:  "entries",
				DDL:        "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)",
				ChangeType: "alter",
			}},
		}},
	}
	opts := PlanReplayOptions{Database: "ledger", DatabaseType: "mysql", CommandScopeDatabases: 2}

	bare, err := ReplayPlanComment(plan, "staging", opts)
	require.NoError(t, err)
	assert.Contains(t, bare, "schemabot apply -e staging")
	assert.NotContains(t, bare, "-d ledger", "a bare plan -e posts bare commands")

	opts.RequestedDatabase = "ledger"
	scoped, err := ReplayPlanComment(plan, "staging", opts)
	require.NoError(t, err)
	assert.Contains(t, scoped, "-d ledger", "commands repeat the database the command named")
}

// The namespaces ignore_namespaces kept out come from the options, since a
// plan response does not carry them, and the comment lists them.
func TestReplayPlanComment_ListsIgnoredNamespacesFromTheOptions(t *testing.T) {
	plan := &apitypes.PlanResponse{
		PlanID: "plan-ignored",
		Changes: []*apitypes.SchemaChangeResponse{{
			Namespace: "ledger",
			TableChanges: []*apitypes.TableChangeResponse{{
				TableName:  "entries",
				DDL:        "ALTER TABLE `entries` ADD COLUMN `memo` varchar(255)",
				ChangeType: "alter",
			}},
		}},
	}
	body, err := ReplayPlanComment(plan, "staging", PlanReplayOptions{
		Database: "ledger", DatabaseType: "mysql", IgnoredNamespaces: []string{"ledger_archive"},
	})
	require.NoError(t, err)
	assert.Contains(t, body, "ledger_archive")
}

// lintResponses is a member's findings as its plan reports them, the inverse
// of lintViolationsToProto.
func lintResponses(findings []*ternv1.LintViolation) []*apitypes.LintViolationResponse {
	out := make([]*apitypes.LintViolationResponse, 0, len(findings))
	for _, v := range findings {
		out = append(out, &apitypes.LintViolationResponse{
			Message:    v.GetMessage(),
			Table:      v.GetTable(),
			Column:     v.GetColumn(),
			Linter:     v.GetLinter(),
			Severity:   v.GetSeverity(),
			FixType:    v.GetFixType(),
			Suggestion: v.GetSuggestion(),
			Context:    maps.Clone(v.GetContext()),
			Namespace:  v.GetNamespace(),
		})
	}
	return out
}

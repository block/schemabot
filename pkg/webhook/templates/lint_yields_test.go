package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pedanticFindings returns n advisory findings of the length a cross-table
// consistency rule writes, one per column of the events tables, each with the
// linter's advice.
func pedanticFindings(n int) []LintViolationData {
	findings := make([]LintViolationData, 0, n)
	for i := range n {
		table := fmt.Sprintf("events_%03d", i)
		findings = append(findings, LintViolationData{
			Table:      table,
			LinterName: "type_pedantic",
			Message: fmt.Sprintf("Column `note_%03d` in table `%s` uses collation `utf8mb4_general_ci` but 33 other tables use `utf8mb4_unicode_ci` "+
				"— comparing columns with different collations of the same charset fails with ERROR 1267 (Illegal mix of collations)", i, table),
			Suggestion: fmt.Sprintf("Convert %s.note_%03d to CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci for consistency", table, i),
		})
	}
	return findings
}

// A plan whose statements fit in a comment on their own, but not alongside
// several hundred advisory findings, keeps every statement and leaves out
// findings from the end of the list instead. The section still counts every
// finding, and says how many it left out and which command lists them all.
func TestPlanCommentLintYieldsToTheDDL(t *testing.T) {
	const tables, findings = 45, 300
	data := greenfieldPlan("production", "events", tables)
	data.LintViolations = pedanticFindings(findings)

	body := RenderPlanComment(data)

	assert.LessOrEqual(t, len(body), commentBodyLimit)
	assert.NotContains(t, body, ddlTruncatedMarker, "no statement is cut while findings can yield the room")
	for i := range tables {
		assert.Contains(t, body, fmt.Sprintf("CREATE TABLE `events_%03d`", i))
	}
	assert.Contains(t, body, "<b>Lint Warnings</b>: 300 advisory findings")
	assert.Contains(t, body, "Column `note_000` in table `events_000`", "the list keeps the findings from its start")
	assert.NotContains(t, body, "Column `note_299` in table `events_299`", "the list leaves out the findings at its end")

	shown := strings.Count(body, "for consistency*")
	require.Positive(t, shown)
	require.Less(t, shown, findings)
	assert.Contains(t, body, fmt.Sprintf("_%d more findings did not fit GitHub's comment size limit; `schemabot plan -e production` lists every finding._", findings-shown),
		"each finding left out is counted, and every finding shown keeps its advice")
}

// When the statements alone are more than a comment can hold, the findings
// yield all their room before the DDL is cut: the section keeps its header and
// its note on what it left out, and the DDL takes the rest of the comment.
func TestPlanCommentLintYieldsAllItsRoomBeforeTheDDLIsCut(t *testing.T) {
	const findings = 300
	data := greenfieldPlan("staging", "events", 200)
	data.LintViolations = pedanticFindings(findings)

	body := RenderPlanComment(data)

	assert.LessOrEqual(t, len(body), commentBodyLimit)
	assert.Greater(t, len(body), commentBodyLimit-512, "the DDL takes the room the findings gave up")
	assert.Equal(t, 1, strings.Count(body, ddlTruncatedMarker))
	assert.Contains(t, body, "<b>Lint Warnings</b>: 300 advisory findings")
	assert.NotContains(t, body, "in table `events_000` uses collation", "no finding is shown while the DDL is cut")
	assert.Contains(t, body, "_300 more findings did not fit GitHub's comment size limit; `schemabot plan -e staging` lists every finding._")
}

// Findings that fit alongside the DDL render in full, with no note.
func TestPlanCommentLintThatFitsRendersInFull(t *testing.T) {
	data := greenfieldPlan("production", "events", 3)
	data.LintViolations = pedanticFindings(12)

	body := RenderPlanComment(data)

	assert.Contains(t, body, "Column `note_011` in table `events_011`")
	assert.NotContains(t, body, "did not fit GitHub's comment size limit")
}

// The findings a section leaves out are taken from the end of its numbered
// list, so the numbers it shows are the same ones the full list gives them,
// and a table heading whose findings are all left out is not written.
func TestLintSectionLeavesOutFindingsFromTheEnd(t *testing.T) {
	warnings := pedanticFindings(8)
	var full strings.Builder
	writeLintViolations(&full, warnings)

	var cut strings.Builder
	writeLintSection(&cut, warnings, 5, "`schemabot plan -e staging`")

	assert.Contains(t, cut.String(), "**`events_004`**\n\n5. Column `note_004`")
	assert.NotContains(t, cut.String(), "`events_005`")
	assert.Contains(t, cut.String(), "_3 more findings did not fit GitHub's comment size limit; `schemabot plan -e staging` lists every finding._\n</details>")
	head, _, found := strings.Cut(full.String(), "**`events_005`**")
	require.True(t, found, "the full list has a heading for every table")
	assert.True(t, strings.HasPrefix(cut.String(), head), "the shown findings render as the full list renders them")
}

// A multi-environment plan's lint sections share the room the comment leaves
// for lint, so findings in both environments yield to the DDL before either
// environment's statements are cut, and each section names its own
// environment's plan as the place every finding is listed.
func TestMultiEnvPlanCommentLintYieldsToTheDDL(t *testing.T) {
	staging := greenfieldPlan("staging", "staging_events", 22)
	staging.LintViolations = pedanticFindings(150)
	production := greenfieldPlan("production", "events", 22)
	production.LintViolations = pedanticFindings(150)

	body := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     "ledger",
		DatabaseType: "mysql",
		IsMySQL:      true,
		Environments: []string{"staging", "production"},
		Plans:        map[string]*PlanCommentData{"staging": &staging, "production": &production},
	})

	assert.LessOrEqual(t, len(body), commentBodyLimit)
	assert.NotContains(t, body, ddlTruncatedMarker, "no statement is cut while findings can yield the room")
	assert.Contains(t, body, "CREATE TABLE `staging_events_021`")
	assert.Contains(t, body, "CREATE TABLE `events_021`")
	assert.Contains(t, body, "did not fit GitHub's comment size limit; `schemabot plan -e production` lists every finding._")
}

// The fit loop never cuts DDL while any lint section still shows a finding,
// however the sections differ in size. A section with one short finding fits
// a share a section of long findings cannot, and every section cut to nothing
// still writes its header and its note on what it left out, which can hold
// the comment over the limit through the passes that only shrink the lint
// room. The last of them leaves the sections no room at all.
func TestCommentFitLeavesOutEveryFindingBeforeItCutsDDL(t *testing.T) {
	statement := "CREATE TABLE `events` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, `note` varchar(255) NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB"
	short := []LintViolationData{{Table: "events", LinterName: "has_comment", Message: "Column `id` has no comment"}}
	for _, sections := range []int{3, 4, 6} {
		for _, longFindings := range []int{8, 20} {
			for statements := 430; statements <= 450; statements++ {
				ddl := make([]string, statements)
				for i := range ddl {
					ddl[i] = statement
				}
				long := pedanticFindings(longFindings)
				body := renderWithinCommentLimit(1, 0, func(budget *ddlBlockBudget) string {
					var sb strings.Builder
					writeSQLFencedBlocks(&sb, ddl, budget)
					for i := range sections {
						findings := short
						if i%2 == 1 {
							findings = long
						}
						writeLintViolationsWithin(&sb, findings, budget, "`schemabot plan -e staging`")
					}
					return sb.String()
				})
				name := fmt.Sprintf("%d sections, %d long findings, %d statements", sections, longFindings, statements)
				require.LessOrEqual(t, len(body), commentBodyLimit, name)
				if strings.Contains(body, ddlTruncatedMarker) {
					require.NotContains(t, body, "has no comment", "%s: no short finding is shown while the DDL is cut", name)
					require.NotContains(t, body, "uses collation `utf8mb4_general_ci` but", "%s: no long finding is shown while the DDL is cut", name)
				}
			}
		}
	}
}

// A multi-environment plan whose first environment creates many tables and
// whose second creates one keeps every statement of both when the comment
// holds them alongside the findings: the room the short environment does not
// use goes to the long one, rather than the long one being cut to an equal
// share while the comment stays under the limit.
func TestMultiEnvPlanCommentGivesTheRoomAShortSectionLeavesToALongOne(t *testing.T) {
	staging := greenfieldPlan("staging", "staging_events", 50)
	staging.LintViolations = pedanticFindings(10)
	production := greenfieldPlan("production", "events", 1)
	production.LintViolations = pedanticFindings(10)
	data := MultiEnvPlanCommentData{
		Database:     "ledger",
		DatabaseType: "mysql",
		IsMySQL:      true,
		Environments: []string{"staging", "production"},
		Plans:        map[string]*PlanCommentData{"staging": &staging, "production": &production},
	}

	stagingDDL := 0
	for _, statement := range staging.Changes[0].Statements {
		stagingDDL += len(statement)
	}
	require.Greater(t, stagingDDL, commentBodyLimit/2, "the long environment's DDL is more than an equal share")

	body := RenderMultiEnvPlanComment(data)

	assert.LessOrEqual(t, len(body), commentBodyLimit)
	assert.NotContains(t, body, ddlTruncatedMarker, "no statement is cut while the comment has room for it")
	assert.Contains(t, body, "CREATE TABLE `staging_events_049`")
	assert.Contains(t, body, "CREATE TABLE `events_000`")
	assert.Contains(t, body, "Column `note_009` in table `events_009`", "every finding is shown")
	assert.NotContains(t, body, "did not fit GitHub's comment size limit")
}

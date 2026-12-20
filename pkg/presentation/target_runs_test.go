package presentation

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

// numberedRun describes count targets named db-NNN from first, each running
// the schema db_<n>_<suffix>, where n starts at firstSchema and steps up by
// one every perSchema targets.
type numberedRun struct {
	first, count, firstSchema, perSchema int
	suffix                               string
}

func (r numberedRun) build() ([]string, [][]string) {
	members := make([]string, r.count)
	namespaces := make([][]string, r.count)
	for i := range r.count {
		members[i] = fmt.Sprintf("db-%03d", r.first+i)
		namespaces[i] = []string{fmt.Sprintf("db_%d_%s", r.firstSchema+i/r.perSchema, r.suffix)}
	}
	return members, namespaces
}

type foldCase struct {
	name       string
	members    []string
	namespaces [][]string
	want       []TargetSchemaRow
}

func runFoldCases(t *testing.T, tests []foldCase) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, FoldTargetSchemaRuns(tt.members, tt.namespaces))
		})
	}
}

// Targets and schemas numbered in step fold into one row of ranges.
func TestFoldTargetSchemaRuns_FoldsNumberedRuns(t *testing.T) {
	oneEach, oneEachNS := numberedRun{first: 75, count: 9, perSchema: 1, suffix: "sandbox"}.build()
	pairs, pairsNS := numberedRun{first: 10, count: 6, firstSchema: 4, perSchema: 2, suffix: "production"}.build()
	growing, growingNS := numberedRun{first: 1, count: 12, perSchema: 1, suffix: "sandbox"}.build()

	runFoldCases(t, []foldCase{
		{
			name:       "one target per schema folds into ranges",
			members:    oneEach,
			namespaces: oneEachNS,
			want:       []TargetSchemaRow{{Target: "db-075..083", Namespaces: []string{"db_0..8_sandbox"}}},
		},
		{
			name:       "two targets per schema fold and say so",
			members:    pairs,
			namespaces: pairsNS,
			want:       []TargetSchemaRow{{Target: "db-010..015", Namespaces: []string{"db_4..6_production"}, TargetsPerNamespace: 2}},
		},
		{
			name:       "an unpadded schema number grows a digit",
			members:    growing,
			namespaces: growingNS,
			want:       []TargetSchemaRow{{Target: "db-001..012", Namespaces: []string{"db_0..11_sandbox"}}},
		},
		{
			name:       "targets sharing one schema fold onto it",
			members:    []string{"db-010", "db-011", "db-012"},
			namespaces: [][]string{{"db_4_production"}, {"db_4_production"}, {"db_4_production"}},
			want:       []TargetSchemaRow{{Target: "db-010..012", Namespaces: []string{"db_4_production"}}},
		},
	})
}

// A mapping with no numbered pattern keeps a row per target, as it would
// without folding, and a run stops where the pattern breaks.
func TestFoldTargetSchemaRuns_KeepsRowsWithoutAPattern(t *testing.T) {
	runFoldCases(t, []foldCase{
		{
			name:       "two targets stay listed",
			members:    []string{"db-001", "db-002"},
			namespaces: [][]string{{"db_0_sandbox"}, {"db_1_sandbox"}},
			want: []TargetSchemaRow{
				{Target: "db-001", Namespaces: []string{"db_0_sandbox"}},
				{Target: "db-002", Namespaces: []string{"db_1_sandbox"}},
			},
		},
		{
			name:       "names with no shared pattern stay listed",
			members:    []string{"db-013", "db-001", "db-003"},
			namespaces: [][]string{{"db_staging1"}, {"db_0_staging2"}, {"db_1_staging1"}},
			want: []TargetSchemaRow{
				{Target: "db-013", Namespaces: []string{"db_staging1"}},
				{Target: "db-001", Namespaces: []string{"db_0_staging2"}},
				{Target: "db-003", Namespaces: []string{"db_1_staging1"}},
			},
		},
		{
			name:       "a target with several schemas ends a run and keeps its row",
			members:    []string{"db-001", "db-002", "db-003", "db-004", "db-005"},
			namespaces: [][]string{{"db_0_sandbox"}, {"db_1_sandbox"}, {"db_2_sandbox"}, {"db_3_sandbox", "db_4_sandbox"}, {"db_5_sandbox"}},
			want: []TargetSchemaRow{
				{Target: "db-001..003", Namespaces: []string{"db_0..2_sandbox"}},
				{Target: "db-004", Namespaces: []string{"db_3_sandbox", "db_4_sandbox"}},
				{Target: "db-005", Namespaces: []string{"db_5_sandbox"}},
			},
		},
		{
			name:       "a gap in the target numbers starts a new run",
			members:    []string{"db-001", "db-002", "db-003", "db-007", "db-008", "db-009"},
			namespaces: [][]string{{"db_0_sandbox"}, {"db_1_sandbox"}, {"db_2_sandbox"}, {"db_3_sandbox"}, {"db_4_sandbox"}, {"db_5_sandbox"}},
			want: []TargetSchemaRow{
				{Target: "db-001..003", Namespaces: []string{"db_0..2_sandbox"}},
				{Target: "db-007..009", Namespaces: []string{"db_3..5_sandbox"}},
			},
		},
		{
			name:       "a run covers whole schemas, so a schema's targets stay on one row",
			members:    []string{"db-001", "db-002", "db-003", "db-004", "db-005"},
			namespaces: [][]string{{"db_0_sandbox"}, {"db_0_sandbox"}, {"db_1_sandbox"}, {"db_1_sandbox"}, {"db_2_sandbox"}},
			want: []TargetSchemaRow{
				{Target: "db-001..004", Namespaces: []string{"db_0..1_sandbox"}, TargetsPerNamespace: 2},
				{Target: "db-005", Namespaces: []string{"db_2_sandbox"}},
			},
		},
		{
			name:       "a schema that runs on past the end of a run leaves the run",
			members:    []string{"db-001", "db-002", "db-003", "db-004", "db-005"},
			namespaces: [][]string{{"db_0_sandbox"}, {"db_0_sandbox"}, {"db_1_sandbox"}, {"db_1_sandbox"}, {"db_1_sandbox"}},
			want: []TargetSchemaRow{
				{Target: "db-001", Namespaces: []string{"db_0_sandbox"}},
				{Target: "db-002", Namespaces: []string{"db_0_sandbox"}},
				{Target: "db-003..005", Namespaces: []string{"db_1_sandbox"}},
			},
		},
		{
			name:       "a schema the target above also runs does not start a run",
			members:    []string{"db-a", "db-010", "db-011", "db-012", "db-013", "db-014", "db-015"},
			namespaces: [][]string{{"db_1_sandbox"}, {"db_1_sandbox"}, {"db_1_sandbox"}, {"db_2_sandbox"}, {"db_2_sandbox"}, {"db_3_sandbox"}, {"db_3_sandbox"}},
			want: []TargetSchemaRow{
				{Target: "db-a", Namespaces: []string{"db_1_sandbox"}},
				{Target: "db-010", Namespaces: []string{"db_1_sandbox"}},
				{Target: "db-011", Namespaces: []string{"db_1_sandbox"}},
				{Target: "db-012..015", Namespaces: []string{"db_2..3_sandbox"}, TargetsPerNamespace: 2},
			},
		},
	})
}

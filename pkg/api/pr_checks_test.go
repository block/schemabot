package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestJudgePRChecks pins the CI gate an apply passes before it starts. It
// fails closed: an unknown conclusion fails, any status but completed is
// unfinished, and a required check that never reported blocks by name.
// SchemaBot's own checks never gate, and a reported required check narrows the
// gate to the required checks.
func TestJudgePRChecks(t *testing.T) {
	passing := PRCheck{Name: "CI / lint", Status: "completed", Conclusion: "success"}
	tests := []struct {
		name     string
		required []string
		checks   []PRCheck
		want     PRChecksVerdict
	}{
		{name: "no checks pass", want: PRChecksVerdict{}},
		{
			name: "every conclusion but success, neutral and skipped fails",
			checks: []PRCheck{
				passing,
				{Name: "informational", Status: "completed", Conclusion: "neutral"},
				{Name: "optional", Status: "completed", Conclusion: "skipped"},
				{Name: "unit", Status: "completed", Conclusion: "failure"},
				{Name: "scan", Status: "completed", Conclusion: "cancelled"},
				{Name: "slow", Status: "completed", Conclusion: "timed_out"},
				{Name: "build", Status: "completed", Conclusion: "some_future_conclusion"},
			},
			want: PRChecksVerdict{Failing: []PRCheck{
				{Name: "unit", Status: "completed", Conclusion: "failure"},
				{Name: "scan", Status: "completed", Conclusion: "cancelled"},
				{Name: "slow", Status: "completed", Conclusion: "timed_out"},
				{Name: "build", Status: "completed", Conclusion: "some_future_conclusion"},
			}},
		},
		{
			name: "every status but completed is unfinished, never failing",
			checks: []PRCheck{
				passing,
				{Name: "tests", Status: "in_progress"},
				{Name: "approval", Status: "waiting"},
				{Name: "scan", Status: "some_future_status"},
				{Name: "missing status"},
			},
			want: PRChecksVerdict{Unfinished: []PRCheck{
				{Name: "tests", Status: "in_progress"},
				{Name: "approval", Status: "waiting"},
				{Name: "scan", Status: "some_future_status"},
				{Name: "missing status"},
			}},
		},
		{
			name: "SchemaBot's own checks never gate, but a lookalike from another app does",
			checks: []PRCheck{
				{Name: "SchemaBot (production)", Status: "completed", Conclusion: "action_required", App: "schemabot-production", FromSchemaBot: true},
				{Name: "SchemaBot (staging)", Status: "in_progress", FromSchemaBot: true},
				{Name: "SchemaBot (sandbox)", Status: "completed", Conclusion: "action_required", App: "github-actions"},
			},
			want: PRChecksVerdict{Failing: []PRCheck{
				{Name: "SchemaBot (sandbox)", Status: "completed", Conclusion: "action_required", App: "github-actions"},
			}},
		},
		{
			name:     "a reported required check narrows the gate and a missing one blocks",
			required: []string{"review", "scan"},
			checks: []PRCheck{
				{Name: "review", Status: "queued"},
				{Name: "unit", Status: "completed", Conclusion: "failure"},
			},
			want: PRChecksVerdict{
				Unfinished:  []PRCheck{{Name: "review", Status: "queued"}},
				NotReported: []string{"scan"},
				Narrowed:    true,
			},
		},
		{
			name:     "required checks that all passed let the apply start",
			required: []string{"review", "scan"},
			checks: []PRCheck{
				{Name: "review", Status: "completed", Conclusion: "success"},
				{Name: "scan", Status: "completed", Conclusion: "success"},
				{Name: "unit", Status: "in_progress"},
			},
			want: PRChecksVerdict{Narrowed: true},
		},
		{
			name:     "with no required check reported, every check gates",
			required: []string{"review"},
			checks: []PRCheck{
				{Name: "unit", Status: "completed", Conclusion: "failure"},
				{Name: "tests", Status: "pending"},
			},
			want: PRChecksVerdict{
				Failing:     []PRCheck{{Name: "unit", Status: "completed", Conclusion: "failure"}},
				Unfinished:  []PRCheck{{Name: "tests", Status: "pending"}},
				NotReported: []string{"review"},
			},
		},
		{
			name:     "a required check SchemaBot reports neither narrows the gate nor goes missing",
			required: []string{"SchemaBot (staging)"},
			checks: []PRCheck{
				{Name: "SchemaBot (staging)", Status: "completed", Conclusion: "failure", FromSchemaBot: true},
				{Name: "unit", Status: "completed", Conclusion: "failure"},
			},
			want: PRChecksVerdict{Failing: []PRCheck{{Name: "unit", Status: "completed", Conclusion: "failure"}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := &ServerConfig{RequiredChecks: tt.required}
			assert.Equal(t, tt.want, config.JudgePRChecks(tt.checks))
		})
	}
	var unset *ServerConfig
	failing := PRCheck{Name: "unit", Status: "completed", Conclusion: "failure"}
	assert.Equal(t, PRChecksVerdict{Failing: []PRCheck{failing}}, unset.JudgePRChecks([]PRCheck{passing, failing}), "a server with no config still fails closed")
}

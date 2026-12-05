package commands

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
)

// The step list shows finished steps with their time and note, the running
// one with Terraform's progress and what it waits on, and the rest dimmed.
func TestAWSStepList_View(t *testing.T) {
	start := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	now := start
	steps := []awsStep{{Title: "Prepare Terraform"}, {Title: "Create SchemaBot and its database", Hint: "the database takes about ten minutes"}, {Title: "Load the shop sample"}}
	m := newAWSStepList(newAWSStyles(&bytes.Buffer{}), steps, "/tmp/create.log", func() {})
	m.now = func() time.Time { return now }

	m.Update(awsStepStartMsg{index: 0})
	m.Update(awsStepNoteMsg{note: "created the state bucket"})
	now = now.Add(8 * time.Second)
	m.Update(awsStepEndMsg{index: 0})
	m.Update(awsStepStartMsg{index: 1})
	m.Update(awsStepResourcesMsg{done: 14, total: 31, working: []awsResourceWork{
		{Label: "the PostgreSQL database", Action: "create", Started: now},
		{Label: "a secret", Action: "create", Started: now.Add(time.Minute)},
	}})
	now = now.Add(2*time.Minute + 40*time.Second)

	view := m.View()
	assert.Contains(t, view, "✓ Prepare Terraform                      8s  created the state bucket")
	assert.Contains(t, view, "8s")
	assert.Contains(t, view, "Create SchemaBot and its database")
	assert.Contains(t, view, "2m40s")
	assert.Contains(t, view, "14 of 31")
	assert.Contains(t, view, "creating the PostgreSQL database · 2m40s  +1 more")
	assert.Contains(t, view, "the database takes about ten minutes")
	assert.Contains(t, view, "○ Load the shop sample")
	assert.Contains(t, view, "log  /tmp/create.log")
	assert.Contains(t, view, "ctrl+c stops safely")

	m.Update(awsStepEndMsg{index: 1, err: errors.New("quota exceeded")})
	assert.Contains(t, m.View(), "✗ Create SchemaBot and its database")
}

// ctrl+c stops the steps by cancelling them, which interrupts Terraform
// instead of killing it, and the list says Terraform is finishing up.
func TestAWSStepList_CtrlCStopsSafely(t *testing.T) {
	cancelled := false
	m := newAWSStepList(newAWSStyles(&bytes.Buffer{}), []awsStep{{Title: "Create SchemaBot and its database"}}, "/tmp/create.log", func() { cancelled = true })
	m.Update(awsStepStartMsg{index: 0})
	m.Update(ctrlCKey())
	assert.True(t, cancelled)
	assert.Contains(t, m.View(), "Stopping. Terraform finishes the calls it started, then stops.")
}

// The tracker counts the resources the apply changes against the plan's
// total, ignores data sources, and lists the in-flight resource that has
// run longest first.
func TestAWSApplyTracker(t *testing.T) {
	var got struct {
		done, total int
		working     []awsResourceWork
	}
	report := recordingStepReport{resources: func(done, total int, working []awsResourceWork) {
		got.done, got.total, got.working = done, total, working
	}}
	clock := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	tracker := newAWSApplyTracker("mysql", report)
	tracker.now = func() time.Time { clock = clock.Add(time.Second); return clock }

	tracker.on(awsdeploy.ApplyEvent{Type: "change_summary", Planned: 3})
	tracker.on(awsdeploy.ApplyEvent{Type: "apply_start", Action: "read", Address: "data.aws_vpc.default", ResourceType: "aws_vpc"})
	tracker.on(awsdeploy.ApplyEvent{Type: "apply_start", Action: "create", Address: "db", ResourceType: "aws_db_instance"})
	tracker.on(awsdeploy.ApplyEvent{Type: "apply_start", Action: "create", Address: "role", ResourceType: "aws_iam_role"})
	assert.Equal(t, 0, got.done)
	assert.Equal(t, 3, got.total)
	require.Len(t, got.working, 2)
	assert.Equal(t, "the MySQL database", got.working[0].Label)
	assert.Equal(t, "an IAM role", got.working[1].Label)

	tracker.on(awsdeploy.ApplyEvent{Type: "apply_complete", Action: "create", Address: "role", ResourceType: "aws_iam_role"})
	assert.Equal(t, 1, got.done)
	require.Len(t, got.working, 1)
	assert.Equal(t, "the MySQL database", got.working[0].Label)
}

type recordingStepReport struct {
	resources func(done, total int, working []awsResourceWork)
}

func (r recordingStepReport) Note(string) {}
func (r recordingStepReport) Resources(done, total int, working []awsResourceWork) {
	r.resources(done, total, working)
}

// Without a terminal, each step prints a line when it starts and when it
// finishes, and the first failure stops the rest.
func TestRunAWSStepsPlain(t *testing.T) {
	var out bytes.Buffer
	ran := 0
	err := runAWSStepsPlain(t.Context(), &out, []awsStep{
		{Title: "Prepare Terraform", Run: func(_ context.Context, r awsStepReport) error { ran++; r.Note("created the state bucket"); return nil }},
		{Title: "Create SchemaBot and its database", Run: func(context.Context, awsStepReport) error { ran++; return errors.New("quota exceeded") }},
		{Title: "Load the shop sample", Run: func(context.Context, awsStepReport) error { ran++; return nil }},
	})
	require.EqualError(t, err, "quota exceeded")
	assert.Equal(t, 2, ran)
	assert.Equal(t, "→ Prepare Terraform\n✓ Prepare Terraform (0s, created the state bucket)\n→ Create SchemaBot and its database\n✗ Create SchemaBot and its database (0s)\n", out.String())
}

func TestFormatStepDuration(t *testing.T) {
	assert.Equal(t, "0s", formatStepDuration(200*time.Millisecond))
	assert.Equal(t, "42s", formatStepDuration(42*time.Second))
	assert.Equal(t, "2m05s", formatStepDuration(2*time.Minute+5*time.Second))
	assert.Equal(t, "12m00s", formatStepDuration(12*time.Minute))
}

func ctrlCKey() tea.KeyMsg { return tea.KeyMsg{Type: tea.KeyCtrlC} }

// fakeStepProgram stands in for the terminal: it fails to open, or it opens
// and runs until the steps finish.
type fakeStepProgram struct {
	failToOpen error
	started    chan struct{}
	finished   chan struct{}
}

func (p *fakeStepProgram) Run() (tea.Model, error) {
	if p.failToOpen != nil {
		return nil, p.failToOpen
	}
	close(p.started)
	<-p.finished
	return nil, nil
}

func (p *fakeStepProgram) Send(msg tea.Msg) {
	if _, ok := msg.(awsStepsFinishedMsg); ok {
		close(p.finished)
	}
}

// A screen that fails to open runs no step at all, so nothing in AWS is
// touched behind a display that never appeared.
func TestAWSStepsWaitForTheScreen(t *testing.T) {
	ran := false
	steps := []awsStep{{Title: "Prepare Terraform", Run: func(context.Context, awsStepReport) error {
		ran = true
		return nil
	}}}

	ctx, cancel := context.WithCancel(t.Context())
	failed := &fakeStepProgram{failToOpen: errors.New("no terminal"), started: make(chan struct{}), finished: make(chan struct{})}
	err := runAWSStepProgram(ctx, cancel, steps, failed.started, failed)
	require.EqualError(t, err, "draw the steps: no terminal")
	assert.False(t, ran, "no step runs when the screen fails to open")

	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	opened := &fakeStepProgram{started: make(chan struct{}), finished: make(chan struct{})}
	require.NoError(t, runAWSStepProgram(ctx, cancel, steps, opened.started, opened))
	assert.True(t, ran, "the steps run once the screen is up")
}

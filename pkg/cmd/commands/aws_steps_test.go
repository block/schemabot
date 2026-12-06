package commands

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
)

// The step list shows finished steps with their time and note, the running
// one with Terraform's progress and what it waits on, and the rest dimmed.
func TestAWSStepList_View(t *testing.T) {
	start := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	now := start
	steps := []awsStep{{Title: "Prepare Terraform"}, {Title: "Create SchemaBot and its database", Hint: "the database takes about ten minutes"}, {Title: "Load the shop sample"}}
	m := newAWSStepList(termui.New(io.Discard, false), steps, "/tmp/create.log", func() {})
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

	assert.Equal(t, `
  ✓ Prepare Terraform                     8.0s  created the state bucket
  › Create SchemaBot and its database   2m 40s
    │ ━━━━━━━━━━━───────────── 14 of 31 resources
    │ creating the PostgreSQL database · 2m 40s · 1 more
    └ the database takes about ten minutes
  · Load the shop sample

  log /tmp/create.log
  ctrl+c stop safely
`, m.render())

	m.Update(awsStepEndMsg{index: 1, err: errors.New("quota exceeded")})
	assert.Contains(t, m.render(), "✗ Create SchemaBot and its database")
}

// A resource's time and its step's time tick on the same frame: the step
// below started 17.4 seconds before the server update, and the two always
// read 17 seconds apart.
func TestAWSStepList_ResourceTimeTicksWithTheStep(t *testing.T) {
	start := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	now := start
	steps := []awsStep{{Title: "Update SchemaBot", Tracks: true}}
	m := newAWSStepList(termui.New(io.Discard, false), steps, "/tmp/create.log", func() {})
	m.now = func() time.Time { return now }
	m.Update(awsStepStartMsg{index: 0})
	m.Update(awsStepResourcesMsg{total: 1, working: []awsResourceWork{
		{Label: "the SchemaBot server", Action: "update", Started: start.Add(17400 * time.Millisecond)},
	}})
	for _, tc := range []struct {
		at             time.Duration
		step, resource string
	}{
		{46200 * time.Millisecond, "46s", "29s"},
		{46900 * time.Millisecond, "46s", "29s"},
		{47 * time.Second, "47s", "30s"},
	} {
		now = start.Add(tc.at)
		view := m.render()
		assert.Contains(t, view, "Update SchemaBot   ", tc.at)
		assert.Regexp(t, `Update SchemaBot +`+tc.step+`\n`, view, tc.at)
		assert.Contains(t, view, "updating the SchemaBot server · "+tc.resource, tc.at)
	}
}

// Before Terraform starts on any resource, the step says Terraform is
// working out what to change, so the wait has a reason.
func TestAWSStepList_SaysTerraformIsPlanning(t *testing.T) {
	steps := []awsStep{{Title: "Update SchemaBot", Tracks: true}, {Title: "Load the shop sample"}}
	m := newAWSStepList(termui.New(io.Discard, false), steps, "/tmp/create.log", func() {})
	m.Update(awsStepStartMsg{index: 0})
	assert.Contains(t, m.render(), "└ Terraform is working out what to change")
	m.Update(awsStepEndMsg{index: 0})
	m.Update(awsStepStartMsg{index: 1})
	assert.NotContains(t, m.render(), "working out", "a step that runs no apply has nothing to plan")
}

// ctrl+c stops the steps by cancelling them, which interrupts Terraform
// instead of killing it, and the list says Terraform is finishing up.
func TestAWSStepList_CtrlCStopsSafely(t *testing.T) {
	cancelled := false
	m := newAWSStepList(termui.New(io.Discard, false), []awsStep{{Title: "Create SchemaBot and its database"}}, "/tmp/create.log", func() { cancelled = true })
	m.Update(awsStepStartMsg{index: 0})
	m.Update(ctrlCKey())
	assert.True(t, cancelled)
	assert.Contains(t, m.render(), "Stopping. Terraform finishes the calls it started, then stops.")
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

func ctrlCKey() tea.KeyPressMsg { return keyCtrlC }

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

// ctrl+c is the operator stopping create, not a failure: the steps' error
// is marked as stopped, and create says what stays and the two ways on
// instead of printing an error. A step that fails on its own stays an error.
func TestAWSStepsStoppedWithCtrlCIsNotAnError(t *testing.T) {
	failed := newAWSStepList(termui.New(io.Discard, false), []awsStep{{Title: "Create SchemaBot and its database"}}, "/tmp/create.log", func() {})
	assert.NotErrorIs(t, failed.result(errors.New("apply failed")), errAWSStepsStopped)

	stopped := newAWSStepList(termui.New(io.Discard, false), []awsStep{{Title: "Create SchemaBot and its database"}}, "/tmp/create.log", func() {})
	stopped.Update(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})
	require.ErrorIs(t, stopped.result(context.Canceled), errAWSStepsStopped)
	assert.NoError(t, stopped.result(nil), "steps that finished before the stop took effect succeeded")

	var out bytes.Buffer
	printAWSStopped(&out, newAWSStyles(&bytes.Buffer{}), "schemabot aws create", "schemabot aws destroy", "/Users/alex/.schemabot/aws/schemabot/create.log")
	assert.Equal(t, "\n  Stopped. Anything create made so far stays in your AWS account.\n"+
		"  Run schemabot aws create again to finish from where it stopped, or schemabot aws destroy to remove it.\n"+
		"  The full log is in /Users/alex/.schemabot/aws/schemabot/create.log\n", out.String())
	assert.NotContains(t, out.String(), "Error")
}

// A failed step says how to finish from where it failed before the error
// itself, which the command's caller prints.
func TestAWSFailedCreateSaysHowToFinish(t *testing.T) {
	var out bytes.Buffer
	printAWSFailed(&out, newAWSStyles(&bytes.Buffer{}), "schemabot aws create", "schemabot aws destroy", "/Users/alex/.schemabot/aws/schemabot/create.log")
	assert.Equal(t, "\n  Run schemabot aws create again to finish from where it stopped, or schemabot aws destroy to remove it.\n"+
		"  The full log is in /Users/alex/.schemabot/aws/schemabot/create.log\n", out.String())
}

// With the output redirected there is no screen to read ctrl+c, so the
// signal cancels the command's context instead. A step that fails because
// of it is a stop too; a step that fails on a deadline is still a failure.
func TestAWSPlainStepsStoppedBySignalAreNotAnError(t *testing.T) {
	waits := []awsStep{{Title: "Create SchemaBot and its database", Run: func(ctx context.Context, _ awsStepReport) error {
		<-ctx.Done()
		return fmt.Errorf("terraform apply: %w", ctx.Err())
	}}}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out bytes.Buffer
	require.ErrorIs(t, runAWSStepsPlain(ctx, &out, waits), errAWSStepsStopped)

	ctx, cancelDeadline := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancelDeadline()
	err := runAWSStepsPlain(ctx, &out, waits)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotErrorIs(t, err, errAWSStepsStopped)
}

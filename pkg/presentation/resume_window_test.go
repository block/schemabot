package presentation

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

func TestReadResumeWindow(t *testing.T) {
	resumeBy := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	before := resumeBy.Add(-(26*time.Hour + 30*time.Minute))
	manila := time.FixedZone("UTC+8", 8*60*60)
	for _, tc := range []struct {
		name   string
		window apitypes.ResumeWindow
		clock  ResumeWindowClock
		want   string
	}{
		{name: "no window", want: ""},
		{
			name:   "open, without the current time",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			want:   "Resume by Sat, Jun 20, 12:00 UTC to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open, before its deadline, without a countdown",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			clock:  ResumeWindowClock{Now: before},
			want:   "Resume by Sat, Jun 20, 12:00 UTC to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open, with a countdown",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			clock:  ResumeWindowClock{Now: before, Countdown: true},
			want:   "Resume by Sat, Jun 20, 12:00 UTC (1d 2h left) to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open, in the reader's time zone",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			clock:  ResumeWindowClock{Now: before, Countdown: true, Local: manila},
			want:   "Resume by Sat, Jun 20, 20:00 local time (12:00 UTC, 1d 2h left) to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open, in a time zone on another date",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: resumeBy.Add(10 * time.Hour)},
			clock:  ResumeWindowClock{Local: manila},
			want:   "Resume by Sun, Jun 21, 06:00 local time at the latest (Sat 22:00 UTC) to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open, with a reader in UTC",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			clock:  ResumeWindowClock{Local: time.UTC},
			want:   "Resume by Sat, Jun 20, 12:00 UTC to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open at most",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: resumeBy},
			want:   "Resume by Sat, Jun 20, 12:00 UTC at the latest to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "closed",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed},
			want:   "It can no longer resume. Its checkpoint expired. Cancel it, then apply again to begin the row copy over.",
		},
		{
			name:   "past its deadline",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			clock:  ResumeWindowClock{Now: resumeBy.Add(time.Minute)},
			want:   "It can no longer resume. Its checkpoint expired at Sat, Jun 20, 12:00 UTC. Cancel it, then apply again to begin the row copy over.",
		},
		{
			name:   "past its deadline, in the reader's time zone",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			clock:  ResumeWindowClock{Now: resumeBy.Add(time.Minute), Countdown: true, Local: manila},
			want:   "It can no longer resume. Its checkpoint expired at Sat, Jun 20, 20:00 local time (12:00 UTC). Cancel it, then apply again to begin the row copy over.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ReadResumeWindow(tc.window, tc.clock).Text())
		})
	}
}

func TestResumeWindowHasClosed(t *testing.T) {
	resumeBy := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	open := apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy}
	assert.False(t, ResumeWindowHasClosed(apitypes.ResumeWindow{}, resumeBy), "no window")
	assert.False(t, ResumeWindowHasClosed(open, time.Time{}), "open, without the current time")
	assert.False(t, ResumeWindowHasClosed(open, resumeBy.Add(-time.Second)), "open, before its deadline")
	assert.True(t, ResumeWindowHasClosed(open, resumeBy), "open, at its deadline")
	assert.True(t, ResumeWindowHasClosed(apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}, time.Time{}), "closed")
}

// One start command resumes every member of a rollout, so the rollout is bound
// by the earliest member deadline, and by a closed window once any member's
// checkpoint has expired.
func TestRolloutResumeWindow(t *testing.T) {
	now := time.Date(2026, 6, 18, 12, 0, 0, 0, time.UTC)
	open := func(days int) apitypes.ResumeWindow {
		return apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: now.Add(time.Duration(days) * 24 * time.Hour)}
	}
	atMost := apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: now.Add(24 * time.Hour)}
	closed := apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}
	passed := apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: now.Add(-time.Hour)}
	for _, tc := range []struct {
		name    string
		windows []apitypes.ResumeWindow
		want    apitypes.ResumeWindow
	}{
		{"no member reported a window", []apitypes.ResumeWindow{{}, {}}, apitypes.ResumeWindow{}},
		{"the earliest deadline binds", []apitypes.ResumeWindow{open(3), open(2), {}}, open(2)},
		{"an at-most deadline keeps its wording", []apitypes.ResumeWindow{open(3), atMost}, atMost},
		{"a closed member closes the rollout", []apitypes.ResumeWindow{open(2), closed}, closed},
		{"a passed deadline closes the rollout with its time", []apitypes.ResumeWindow{closed, open(2), passed}, passed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, RolloutResumeWindow(tc.windows, now))
		})
	}
}

// The refusal of a start after the checkpoint expired names when it expired
// when the stop stored a deadline, and the apply command the surface passes.
func TestCheckpointExpiredRefusal(t *testing.T) {
	expiredAt := time.Date(2026, 1, 22, 14, 27, 0, 0, time.UTC)
	assert.Equal(t,
		"It can no longer resume. Its checkpoint expired at Thu, Jan 22, 14:27 UTC, so SchemaBot is cancelling it. Once it reads cancelled, apply again to begin the row copy over.",
		CheckpointExpiredRefusal(expiredAt, "apply again"))
	assert.Equal(t,
		"It can no longer resume. Its checkpoint expired, so SchemaBot is cancelling it. Once it reads cancelled, apply again to begin the row copy over.",
		CheckpointExpiredRefusal(time.Time{}, "apply again"))
}

package presentation

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

func TestResumeWindowNote(t *testing.T) {
	resumeBy := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	before := resumeBy.Add(-(26*time.Hour + 30*time.Minute))
	for _, tc := range []struct {
		name   string
		window apitypes.ResumeWindow
		now    time.Time
		want   string
	}{
		{name: "no window", want: ""},
		{
			name:   "open, without the current time",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			want:   "Resume it by 2026-06-20 12:00 UTC to keep the rows copied so far.",
		},
		{
			name:   "open, with the current time",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			now:    before,
			want:   "Resume it by 2026-06-20 12:00 UTC (1d 2h left) to keep the rows copied so far.",
		},
		{
			name:   "open at most",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: resumeBy},
			want:   "Resume it by 2026-06-20 12:00 UTC to keep the rows copied so far. The database can close this window sooner.",
		},
		{
			name:   "closed",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed},
			want:   "It can no longer resume. Starting it again begins the row copy over.",
		},
		{
			name:   "past its deadline",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			now:    resumeBy.Add(time.Minute),
			want:   "The window to resume it closed at 2026-06-20 12:00 UTC. Starting it again begins the row copy over.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ResumeWindowNote(tc.window, tc.now))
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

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
			want:   "Resume by Sat, Jun 20, 12:00 UTC to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open, with the current time",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			now:    before,
			want:   "Resume by Sat, Jun 20, 12:00 UTC (1d 2h left) to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "open at most",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: resumeBy},
			want:   "Resume by Sat, Jun 20, 12:00 UTC at the latest to pick up where it stopped. After that, its checkpoint expires and the row copy starts over.",
		},
		{
			name:   "closed",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed},
			want:   "It can no longer resume. Its checkpoint expired, so starting it again begins the row copy over.",
		},
		{
			name:   "past its deadline",
			window: apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy},
			now:    resumeBy.Add(time.Minute),
			want:   "It can no longer resume. Its checkpoint expired at Sat, Jun 20, 12:00 UTC, so starting it again begins the row copy over.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ReadResumeWindow(tc.window, tc.now).Text())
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

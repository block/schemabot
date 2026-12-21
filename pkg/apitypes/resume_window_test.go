package apitypes

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResumeWindowRoundTripsThroughMetadata(t *testing.T) {
	resumeBy := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	for _, w := range []ResumeWindow{
		{State: ResumeWindowOpen, ResumeBy: resumeBy},
		{State: ResumeWindowOpenAtMost, ResumeBy: resumeBy},
		{State: ResumeWindowClosed},
	} {
		t.Run(string(w.State), func(t *testing.T) {
			got, err := ParseResumeWindow(w.Metadata())
			require.NoError(t, err)
			assert.Equal(t, w, got)
		})
	}
}

func TestResumeWindowMetadataIsUTC(t *testing.T) {
	resumeBy := time.Date(2026, 6, 20, 20, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	md := ResumeWindow{State: ResumeWindowOpen, ResumeBy: resumeBy}.Metadata()
	assert.Equal(t, map[string]string{ResumeWindowMetadataKey: "open", ResumeByMetadataKey: "2026-06-20T12:00:00Z"}, md)
}

func TestParseResumeWindowWithoutAWindow(t *testing.T) {
	got, err := ParseResumeWindow(map[string]string{"phase": "copy"})
	require.NoError(t, err)
	assert.Equal(t, ResumeWindow{}, got)
}

func TestParseResumeWindowRejectsMalformedWindows(t *testing.T) {
	for name, md := range map[string]map[string]string{
		"unknown state":         {ResumeWindowMetadataKey: "ajar", ResumeByMetadataKey: "2026-06-20T12:00:00Z"},
		"open without deadline": {ResumeWindowMetadataKey: "open"},
		"unparseable deadline":  {ResumeWindowMetadataKey: "open_at_most", ResumeByMetadataKey: "next week"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := ParseResumeWindow(md)
			require.Error(t, err)
			assert.Equal(t, ResumeWindow{}, got)
		})
	}
}

package spirit

import (
	"testing"
	"time"

	spiritmigration "github.com/block/spirit/pkg/migration"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

func TestResumeWindowFromSpirit(t *testing.T) {
	resumeBy := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		spirit spiritmigration.ResumeWindow
		want   apitypes.ResumeWindow
	}{
		{spiritmigration.ResumeWindow{State: spiritmigration.ResumeWindowOpen, ResumeBy: resumeBy}, apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy}},
		{spiritmigration.ResumeWindow{State: spiritmigration.ResumeWindowRetentionUnknown, ResumeBy: resumeBy}, apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: resumeBy}},
		{spiritmigration.ResumeWindow{State: spiritmigration.ResumeWindowClosed}, apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}},
	} {
		t.Run(string(tc.spirit.State), func(t *testing.T) {
			got, err := resumeWindowFromSpirit(tc.spirit)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
	_, err := resumeWindowFromSpirit(spiritmigration.ResumeWindow{State: "ajar"})
	require.Error(t, err)
}

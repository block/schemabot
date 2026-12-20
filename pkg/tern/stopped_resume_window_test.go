package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

func TestWithStopMetadata(t *testing.T) {
	earlierStop := map[string]string{
		"phase":                          "copy",
		apitypes.ResumeWindowMetadataKey: "open",
		apitypes.ResumeByMetadataKey:     "2026-06-13T12:00:00Z",
	}
	t.Run("a new window replaces the earlier one and keeps the progress fields", func(t *testing.T) {
		got := withStopMetadata(earlierStop, map[string]string{apitypes.ResumeWindowMetadataKey: "closed"})
		assert.Equal(t, map[string]string{"phase": "copy", apitypes.ResumeWindowMetadataKey: "closed"}, got)
	})
	t.Run("a stop without a window removes the earlier one", func(t *testing.T) {
		got := withStopMetadata(earlierStop, nil)
		assert.Equal(t, map[string]string{"phase": "copy"}, got)
	})
	t.Run("nothing stored", func(t *testing.T) {
		stop := map[string]string{apitypes.ResumeWindowMetadataKey: "open", apitypes.ResumeByMetadataKey: "2026-06-20T12:00:00Z"}
		assert.Equal(t, stop, withStopMetadata(nil, stop))
	})
	assert.Equal(t, "2026-06-13T12:00:00Z", earlierStop[apitypes.ResumeByMetadataKey], "the stored map is not modified")
}

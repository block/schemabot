package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A stop request records when its latest stop was sent next to the counts it
// already carries, and the record only moves forward: a stop sent earlier
// than the one recorded leaves it as it is.
func TestStopSentAtRecordsTheLatestStop(t *testing.T) {
	first := time.Date(2026, 1, 15, 14, 30, 0, 0, time.UTC)
	later := first.Add(2 * time.Second)

	metadata, changed, err := WithStopSentAt([]byte(`{"stopped_count":3}`), first)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.JSONEq(t, `{"stopped_count":3,"sent_at":"2026-01-15T14:30:00Z"}`, string(metadata))

	req := &ApplyControlRequest{ID: 1, Operation: ControlOperationStop, Metadata: metadata}
	sentAt, found, err := req.StopSentAt()
	require.NoError(t, err)
	assert.True(t, found)
	assert.True(t, first.Equal(sentAt))

	unchanged, changed, err := WithStopSentAt(metadata, first.Add(-time.Second))
	require.NoError(t, err)
	assert.False(t, changed, "an earlier stop does not move the record back")
	assert.Equal(t, string(metadata), string(unchanged))

	unchanged, changed, err = WithStopSentAt(metadata, first)
	require.NoError(t, err)
	assert.False(t, changed, "the same time is already recorded")
	assert.Equal(t, string(metadata), string(unchanged))

	moved, changed, err := WithStopSentAt(metadata, later)
	require.NoError(t, err)
	assert.True(t, changed)
	assert.JSONEq(t, `{"stopped_count":3,"sent_at":"2026-01-15T14:30:02Z"}`, string(moved))
}

// A stop request that records no sent time, as one an older server wrote
// does, reads as having none. Metadata that does not parse is an error, so a
// start is never let through on a record that could not be read.
func TestStopSentAtReadsMissingAndMalformedRecords(t *testing.T) {
	for _, metadata := range []string{"", `{"stopped_count":3}`} {
		req := &ApplyControlRequest{ID: 1, Operation: ControlOperationStop, Metadata: []byte(metadata)}
		_, found, err := req.StopSentAt()
		require.NoError(t, err)
		assert.False(t, found, "metadata %q records no sent time", metadata)
	}

	var nilReq *ApplyControlRequest
	_, found, err := nilReq.StopSentAt()
	require.NoError(t, err)
	assert.False(t, found)

	for _, metadata := range []string{`{`, `{"sent_at":17}`, `{"sent_at":"yesterday"}`} {
		req := &ApplyControlRequest{ID: 9, Operation: ControlOperationStop, Metadata: []byte(metadata)}
		_, _, err := req.StopSentAt()
		require.Error(t, err, "metadata %q", metadata)
		assert.ErrorContains(t, err, "stop control request 9")

		_, _, err = WithStopSentAt([]byte(metadata), time.Now())
		require.Error(t, err, "a malformed record is not overwritten: metadata %q", metadata)
	}
}

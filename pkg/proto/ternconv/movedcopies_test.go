package ternconv

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
)

// Every field of a moved copy survives the trip across the gRPC hop, and no
// copies stay no copies in both directions.
func TestMovedCopiesRoundTrip(t *testing.T) {
	copies := []engine.MovedCopy{
		{SourceSchema: "app", SourceTable: "orders", QuarantineSchema: "_pending_drops", QuarantineTable: "_orders_1", DropID: "drop-1"},
		{SourceSchema: "app", SourceTable: "sessions", QuarantineSchema: "_pending_drops", QuarantineTable: "_sessions_1"},
	}
	assert.Equal(t, copies, MovedCopiesFromProto(MovedCopiesToProto(copies)))
	assert.Nil(t, MovedCopiesToProto(nil))
	assert.Nil(t, MovedCopiesFromProto(nil))
}

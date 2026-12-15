package ternconv

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// Every field of a moved copy survives the trip across the gRPC hop, and no
// copies stay no copies in both directions.
func TestMovedCopiesRoundTrip(t *testing.T) {
	movedAt := time.Date(2026, 12, 13, 4, 5, 6, 789*int(time.Millisecond), time.UTC)
	copies := []engine.MovedCopy{
		{SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_pending_drops", QuarantineTable: "20261213040506789_orders", DropID: "drop-1", QuarantinedAt: movedAt},
		{SourceNamespace: "app", SourceTable: "sessions", QuarantineNamespace: "_pending_drops", QuarantineTable: "_sessions_1"},
	}
	wire := MovedCopiesToProto(copies)
	assert.Equal(t, "2026-12-13T04:05:06.789Z", wire[0].GetQuarantinedAt(), "the time keeps the milliseconds the copy's name records")
	assert.Empty(t, wire[1].GetQuarantinedAt(), "an unknown time is sent as no time")
	assert.Equal(t, copies, MovedCopiesFromProto(wire))
	assert.Nil(t, MovedCopiesToProto(nil))
	assert.Nil(t, MovedCopiesFromProto(nil))
}

// A data plane that sends an unreadable quarantine time still has its copy
// recorded, without a time.
func TestMovedCopiesFromProtoKeepsACopyWithAnUnreadableTime(t *testing.T) {
	got := MovedCopiesFromProto([]*ternv1.MovedCopy{{
		SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_pending_drops", QuarantineTable: "20261213040506789_orders",
		DropId: "drop-1", QuarantinedAt: "yesterday",
	}})
	assert.Equal(t, []engine.MovedCopy{{
		SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_pending_drops", QuarantineTable: "20261213040506789_orders", DropID: "drop-1",
	}}, got)
}

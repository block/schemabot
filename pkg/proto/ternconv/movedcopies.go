package ternconv

import (
	"log/slog"
	"time"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// movedCopyTimeFormat is RFC 3339 with milliseconds, the precision a copy's
// name records.
const movedCopyTimeFormat = "2006-01-02T15:04:05.000Z07:00"

// MovedCopiesToProto converts the copies a task's statement moved into the
// pending drops quarantine to their wire form. It returns nil for no copies.
func MovedCopiesToProto(copies []engine.MovedCopy) []*ternv1.MovedCopy {
	if len(copies) == 0 {
		return nil
	}
	out := make([]*ternv1.MovedCopy, 0, len(copies))
	for _, c := range copies {
		moved := &ternv1.MovedCopy{
			SourceNamespace:     c.SourceNamespace,
			SourceTable:         c.SourceTable,
			QuarantineNamespace: c.QuarantineNamespace,
			QuarantineTable:     c.QuarantineTable,
			DropId:              c.DropID,
		}
		if !c.QuarantinedAt.IsZero() {
			moved.QuarantinedAt = c.QuarantinedAt.UTC().Format(movedCopyTimeFormat)
		}
		if !c.ExpiresAt.IsZero() {
			moved.ExpiresAt = c.ExpiresAt.UTC().Format(movedCopyTimeFormat)
		}
		out = append(out, moved)
	}
	return out
}

// MovedCopiesFromProto converts moved copies from their wire form. It returns
// nil for no copies. A quarantine time that is missing or does not parse
// leaves the copy's time zero, as an engine that cannot tell reports it: the
// copy itself is still recorded, and its pending drop has no time until a
// target reports one.
func MovedCopiesFromProto(copies []*ternv1.MovedCopy) []engine.MovedCopy {
	if len(copies) == 0 {
		return nil
	}
	out := make([]engine.MovedCopy, 0, len(copies))
	for _, c := range copies {
		moved := engine.MovedCopy{
			SourceNamespace:     c.GetSourceNamespace(),
			SourceTable:         c.GetSourceTable(),
			QuarantineNamespace: c.GetQuarantineNamespace(),
			QuarantineTable:     c.GetQuarantineTable(),
			DropID:              c.GetDropId(),
		}
		if raw := c.GetQuarantinedAt(); raw != "" {
			quarantinedAt, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				slog.Warn("moved copy reported an unreadable quarantine time; recording the copy without one",
					"source_namespace", moved.SourceNamespace,
					"source_table", moved.SourceTable,
					"quarantine_table", moved.QuarantineTable,
					"drop_id", moved.DropID,
					"quarantined_at", raw,
					"error", err)
			} else {
				moved.QuarantinedAt = quarantinedAt.UTC()
			}
		}
		if raw := c.GetExpiresAt(); raw != "" {
			expiresAt, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				slog.Warn("moved copy reported an unreadable expiry; recording the copy without one",
					"source_namespace", moved.SourceNamespace,
					"source_table", moved.SourceTable,
					"quarantine_table", moved.QuarantineTable,
					"drop_id", moved.DropID,
					"expires_at", raw,
					"error", err)
			} else {
				moved.ExpiresAt = expiresAt.UTC()
			}
		}
		out = append(out, moved)
	}
	return out
}

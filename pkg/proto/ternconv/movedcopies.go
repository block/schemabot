package ternconv

import (
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// MovedCopiesToProto converts the copies a task's statement moved into the
// pending drops quarantine to their wire form. It returns nil for no copies.
func MovedCopiesToProto(copies []engine.MovedCopy) []*ternv1.MovedCopy {
	if len(copies) == 0 {
		return nil
	}
	out := make([]*ternv1.MovedCopy, 0, len(copies))
	for _, c := range copies {
		out = append(out, &ternv1.MovedCopy{
			SourceSchema:     c.SourceSchema,
			SourceTable:      c.SourceTable,
			QuarantineSchema: c.QuarantineSchema,
			QuarantineTable:  c.QuarantineTable,
			DropId:           c.DropID,
		})
	}
	return out
}

// MovedCopiesFromProto converts moved copies from their wire form. It returns
// nil for no copies.
func MovedCopiesFromProto(copies []*ternv1.MovedCopy) []engine.MovedCopy {
	if len(copies) == 0 {
		return nil
	}
	out := make([]engine.MovedCopy, 0, len(copies))
	for _, c := range copies {
		out = append(out, engine.MovedCopy{
			SourceSchema:     c.GetSourceSchema(),
			SourceTable:      c.GetSourceTable(),
			QuarantineSchema: c.GetQuarantineSchema(),
			QuarantineTable:  c.GetQuarantineTable(),
			DropID:           c.GetDropId(),
		})
	}
	return out
}

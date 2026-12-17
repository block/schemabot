package sqlstore

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/block/schemabot/pkg/engine"
)

// movedCopyRecord is how a moved copy is stored in tasks.moved_copies. The
// stored keys are named here rather than taken from engine.MovedCopy's field
// names, so renaming a field in Go never changes what rows already hold.
type movedCopyRecord struct {
	SourceSchema     string `json:"source_schema"`
	SourceTable      string `json:"source_table"`
	QuarantineSchema string `json:"quarantine_schema"`
	QuarantineTable  string `json:"quarantine_table"`
	DropID           string `json:"drop_id,omitempty"`
	// QuarantinedAt is unset for a copy whose engine could not tell when it
	// was made, and in rows written before the field existed.
	QuarantinedAt *time.Time `json:"quarantined_at,omitempty"`
	// ExpiresAt is unset for a copy whose deployment reported no retention,
	// and in rows written before the field existed.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

func movedCopyRecordOf(c engine.MovedCopy) movedCopyRecord {
	record := movedCopyRecord{
		SourceSchema:     c.SourceNamespace,
		SourceTable:      c.SourceTable,
		QuarantineSchema: c.QuarantineNamespace,
		QuarantineTable:  c.QuarantineTable,
		DropID:           c.DropID,
	}
	if !c.QuarantinedAt.IsZero() {
		at := c.QuarantinedAt.UTC()
		record.QuarantinedAt = &at
	}
	if !c.ExpiresAt.IsZero() {
		at := c.ExpiresAt.UTC()
		record.ExpiresAt = &at
	}
	return record
}

func (r movedCopyRecord) movedCopy() engine.MovedCopy {
	moved := engine.MovedCopy{
		SourceNamespace:     r.SourceSchema,
		SourceTable:         r.SourceTable,
		QuarantineNamespace: r.QuarantineSchema,
		QuarantineTable:     r.QuarantineTable,
		DropID:              r.DropID,
	}
	if r.QuarantinedAt != nil {
		moved.QuarantinedAt = r.QuarantinedAt.UTC()
	}
	if r.ExpiresAt != nil {
		moved.ExpiresAt = r.ExpiresAt.UTC()
	}
	return moved
}

// encodeMovedCopies renders a task's moved copies for tasks.moved_copies. No
// copies encode as NULL, which an update reads as "keep what is recorded".
func encodeMovedCopies(copies []engine.MovedCopy) (any, error) {
	if len(copies) == 0 {
		return nil, nil
	}
	records := make([]movedCopyRecord, len(copies))
	for i, c := range copies {
		records[i] = movedCopyRecordOf(c)
	}
	encoded, err := json.Marshal(records)
	if err != nil {
		return nil, fmt.Errorf("encode %d moved copies: %w", len(copies), err)
	}
	return string(encoded), nil
}

// decodeMovedCopies reads tasks.moved_copies. A NULL column is a task that
// moved nothing.
func decodeMovedCopies(stored []byte) ([]engine.MovedCopy, error) {
	if len(stored) == 0 {
		return nil, nil
	}
	var records []movedCopyRecord
	if err := json.Unmarshal(stored, &records); err != nil {
		return nil, fmt.Errorf("decode moved copies %q: %w", stored, err)
	}
	if len(records) == 0 {
		return nil, nil
	}
	copies := make([]engine.MovedCopy, len(records))
	for i, r := range records {
		copies[i] = r.movedCopy()
	}
	return copies, nil
}

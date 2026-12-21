package templates

import "github.com/block/schemabot/pkg/apitypes"

// TableProgressFromResponse is the comment row for a table the progress API
// reports. The PR comment and the CLI both start from the API's row, so every
// progress fact reaches both surfaces from one mapping (UX-7). What only the
// comment shows, such as the task's error or a dropped table's kept copy, the
// caller adds to the returned row.
func TableProgressFromResponse(r *apitypes.TableProgressResponse) TableProgressData {
	return TableProgressData{
		TaskID:              r.TaskID,
		Namespace:           r.Keyspace,
		TableName:           r.TableName,
		DDL:                 r.DDL,
		Status:              r.Status,
		RowsCopied:          r.RowsCopied,
		RowsTotal:           r.RowsTotal,
		PercentComplete:     int(r.PercentComplete),
		ETASeconds:          r.ETASeconds,
		EstimatedBytes:      r.EstimatedBytes,
		EstimatedRows:       r.EstimatedRows,
		RowsTotalPlanned:    r.RowsTotalPlanned,
		ChecksumRowsChecked: r.ChecksumRowsChecked,
		ChecksumRowsTotal:   r.ChecksumRowsTotal,
		Throttled:           r.Throttled,
		ThrottleReason:      r.ThrottleReason,
		IsInstant:           r.IsInstant,
		ConstraintsRemoved:  r.ConstraintsRemoved,
		ChangeType:          r.ChangeType,
		Started:             r.StartedAt != "",
		PlannedShards:       int(r.PlannedShards),
	}
}

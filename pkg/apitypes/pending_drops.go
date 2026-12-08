package apitypes

// PendingDropsResponse is the response for GET /api/pending-drops/{database}:
// the tables held in the pending drops quarantine of each server the
// database's environment executes against.
type PendingDropsResponse struct {
	Database    string `json:"database"`
	Environment string `json:"environment"`
	// Targets holds one entry per execution target. Targets on one server
	// report the same copies, because the quarantine belongs to the server.
	Targets []PendingDropsTarget `json:"targets"`
}

// PendingDropsTarget is one execution target's pending drops quarantine.
type PendingDropsTarget struct {
	Deployment string `json:"deployment,omitempty"`
	Target     string `json:"target,omitempty"`
	// QuarantineEnabled reports whether the deployment that executes against
	// this target quarantines DROP TABLE. When it is false, DROP TABLE runs
	// as written and any copies listed predate the change.
	QuarantineEnabled bool `json:"quarantine_enabled"`
	// RetentionSeconds is how long a copy is kept before the cleaner drops it,
	// or zero when the deployment does not report it.
	RetentionSeconds int64 `json:"retention_seconds,omitempty"`
	// Cleanup is what the deployment's cleaner does with an expired copy:
	// PendingDropsCleanupDrops, PendingDropsCleanupDryRun, or
	// PendingDropsCleanupOff. It is empty when the deployment does not say.
	Cleanup string            `json:"cleanup,omitempty"`
	Copies  []PendingDropCopy `json:"copies"`
}

// The values of PendingDropsTarget.Cleanup.
const (
	// PendingDropsCleanupDrops means the cleaner drops expired copies.
	PendingDropsCleanupDrops = "drops"
	// PendingDropsCleanupDryRun means the reporting deployment's cleanup logs
	// expired copies and does not drop them.
	PendingDropsCleanupDryRun = "dry_run"
	// PendingDropsCleanupOff means the reporting deployment's cleanup is off,
	// so it does not drop expired copies.
	PendingDropsCleanupOff = "off"
)

// The values of PendingDropCopy.Reason.
const (
	// PendingDropReasonDrop means a DROP TABLE was quarantined, so the copy is
	// the dropped table and can be restored.
	PendingDropReasonDrop = "drop"
	// PendingDropReasonCancel means a cancelled schema change left the copy.
	// It holds the change's unfinished work, so it cannot be restored.
	PendingDropReasonCancel = "cancel"
)

// PendingDropCopy is one quarantined table.
type PendingDropCopy struct {
	// Table is the copy's name in the _pending_drops database.
	Table string `json:"table"`
	// DropID is the copy's drop identifier. It is empty for a copy the
	// quarantine log has no record of, and for one recorded before drop
	// identifiers existed.
	DropID string `json:"drop_id,omitempty"`
	// Reason is why the copy was moved: PendingDropReasonDrop or
	// PendingDropReasonCancel. It is empty for a copy the quarantine log has
	// no record of.
	Reason string `json:"reason,omitempty"`
	// QuarantinedAt is when the copy was made, in RFC 3339 UTC. ExpiresAt is
	// when the cleaner drops it. Both are empty for a copy whose name carries
	// no timestamp, which the cleaner never drops, and ExpiresAt is empty
	// when the retention is unknown.
	QuarantinedAt string `json:"quarantined_at,omitempty"`
	ExpiresAt     string `json:"expires_at,omitempty"`
	// SourceSchema and SourceTable name the table the copy was made from, and
	// ApplyID the apply that made it. For a copy a cancelled schema change
	// left, the source is that change's own working table. They are empty
	// when the quarantine log has no record of the copy.
	SourceSchema string `json:"source_schema,omitempty"`
	SourceTable  string `json:"source_table,omitempty"`
	ApplyID      string `json:"apply_id,omitempty"`
	// Rows is the server's estimate of the copy's row count, and Bytes the
	// space its data and indexes take on disk.
	Rows  int64 `json:"rows"`
	Bytes int64 `json:"bytes"`
}

// PendingDropRestoreRequest asks to restore one quarantined table of a
// database's environment to the table it was dropped from.
type PendingDropRestoreRequest struct {
	// Database may be left out when DropID names the copy: the control plane
	// finds the copy in the environment and reads the database from the apply
	// that quarantined it.
	Database    string `json:"database,omitempty"`
	Environment string `json:"environment"`
	// Table is the copy's name in the pending drops database, as the list
	// reports it. A request names the copy by Table or by DropID, not both.
	Table string `json:"table,omitempty"`
	// DropID is the copy's drop ID, as the list reports it.
	DropID string `json:"drop_id,omitempty"`
}

// PendingDropRestoreResponse reports a completed restore.
type PendingDropRestoreResponse struct {
	Database     string `json:"database"`
	Environment  string `json:"environment"`
	Deployment   string `json:"deployment,omitempty"`
	Target       string `json:"target,omitempty"`
	Table        string `json:"table"`
	DropID       string `json:"drop_id,omitempty"`
	SourceSchema string `json:"source_schema"`
	SourceTable  string `json:"source_table"`
	ApplyID      string `json:"apply_id"`
	// LogRecordKept is true when the table was restored but its quarantine log
	// record could not be deleted. The cleaner deletes it after retention.
	LogRecordKept bool `json:"log_record_kept,omitempty"`
}

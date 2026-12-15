package apitypes

import (
	"encoding/json"
	"fmt"
)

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
	// RetentionSeconds is how long a copy is kept before it expires, or zero
	// when the deployment does not report it.
	RetentionSeconds int64 `json:"retention_seconds,omitempty"`
	// Cleanup is what the deployment's background cleaner does with an
	// expired copy no control plane recorded: PendingDropsCleanupDrops,
	// PendingDropsCleanupDryRun, or PendingDropsCleanupOff. It is empty when
	// the deployment does not say. A deployment that runs no cleaner, which
	// is every current one, reports PendingDropsCleanupOff.
	Cleanup string `json:"cleanup,omitempty"`
	// Expiry is what the deployment does with a recorded copy once its
	// retention expires, in the same values as Cleanup. It is empty when the
	// deployment does not say.
	Expiry string            `json:"expiry,omitempty"`
	Copies []PendingDropCopy `json:"copies"`
}

// The values of PendingDropsTarget.Cleanup.
const (
	// PendingDropsCleanupDrops means the reporting deployment drops expired
	// copies.
	PendingDropsCleanupDrops = "drops"
	// PendingDropsCleanupDryRun means the reporting deployment's cleanup logs
	// expired copies and does not drop them.
	PendingDropsCleanupDryRun = "dry_run"
	// PendingDropsCleanupOff means the reporting deployment's cleanup is off,
	// so it does not drop expired copies.
	PendingDropsCleanupOff = "off"
)

// The values of PendingDropCopy.DropRefusal.
const (
	// PendingDropRefusalNamespaceHoldsOtherObjects means other objects share
	// the copy's quarantine namespace, so dropping the namespace would drop
	// them too.
	PendingDropRefusalNamespaceHoldsOtherObjects = "namespace_holds_other_objects"
	// PendingDropRefusalCopyHasDependents means another object depends on the
	// copy.
	PendingDropRefusalCopyHasDependents = "copy_has_dependents"
)

// PendingDropCopy is one quarantined table.
type PendingDropCopy struct {
	// QuarantineNamespace is the namespace that holds the copy, and Table the
	// copy's name in it. QuarantineNamespace is empty from a data plane that
	// does not report it.
	QuarantineNamespace string `json:"quarantine_namespace,omitempty"`
	Table               string `json:"table"`
	// DropID is the copy's drop identifier. It is empty for a copy the
	// quarantine log has no record of, and for one recorded before drop
	// identifiers existed.
	DropID string `json:"drop_id,omitempty"`
	// QuarantinedAt is when the copy was made, in RFC 3339 UTC. ExpiresAt is
	// when its retention ends. Both are empty for a copy whose name carries
	// no timestamp, which SchemaBot never drops, and ExpiresAt is empty when
	// the retention is unknown.
	QuarantinedAt string `json:"quarantined_at,omitempty"`
	ExpiresAt     string `json:"expires_at,omitempty"`
	// SourceNamespace and SourceTable name the table the copy was made from, and
	// ApplyID the apply that made it. They are empty when the quarantine log
	// has no record of the copy, as for the shadow table a cancelled schema
	// change leaves. For a copy the reporting deployment recorded, ApplyID is
	// that deployment's apply, the one its status and logs commands find,
	// even when a data plane ran the drop under an apply of its own.
	SourceNamespace string `json:"source_namespace,omitempty"`
	SourceTable     string `json:"source_table,omitempty"`
	ApplyID         string `json:"apply_id,omitempty"`
	// Rows is the server's estimate of the copy's row count, and Bytes the
	// space its data and indexes take on disk.
	Rows  int64 `json:"rows"`
	Bytes int64 `json:"bytes"`
	// Recorded is true when a control plane recorded the copy as one it
	// expires itself, so the target's Expiry, not its Cleanup, says what
	// happens to it.
	Recorded bool `json:"recorded,omitempty"`
	// DropRefusal is why the reporting deployment's last attempt to drop a
	// recorded copy was refused, when only an operator can clear the cause:
	// one of the PendingDropRefusal values. It is empty otherwise.
	DropRefusal string `json:"drop_refusal,omitempty"`
	// NextDropAttemptAt is when the reporting deployment next tries to drop
	// the copy after a refusal, in RFC 3339 UTC. It is empty when the
	// deployment has not been refused.
	NextDropAttemptAt string `json:"next_drop_attempt_at,omitempty"`
	// NamespaceObjects are the other objects in the copy's quarantine
	// namespace, and Dependents the objects that depend on the copy, each as
	// the target's engine describes it. Either keeps a drop of the copy from
	// going ahead until an operator removes it.
	NamespaceObjects []string `json:"namespace_objects,omitempty"`
	Dependents       []string `json:"dependents,omitempty"`
	// BlockersReported is true when the target read NamespaceObjects and
	// Dependents, so empty lists mean nothing keeps the copy. It is false
	// from a target that predates the field, whose empty lists say nothing.
	BlockersReported bool `json:"blockers_reported,omitempty"`
}

// pendingDropCopyFields is PendingDropCopy without its JSON methods, so they
// can encode its fields without calling themselves.
type pendingDropCopyFields PendingDropCopy

// pendingDropCopyJSON is a copy as it travels between server and CLI. Its
// source namespace is also sent and read under source_schema, the key it had
// before it was named a namespace, so a CLI and a server on either side of
// that rename still agree on where a copy came from.
type pendingDropCopyJSON struct {
	pendingDropCopyFields
	SourceSchema string `json:"source_schema,omitempty"`
}

// MarshalJSON encodes the copy with its source namespace under both keys.
func (c PendingDropCopy) MarshalJSON() ([]byte, error) {
	encoded, err := json.Marshal(pendingDropCopyJSON{pendingDropCopyFields: pendingDropCopyFields(c), SourceSchema: c.SourceNamespace})
	if err != nil {
		return nil, fmt.Errorf("encode pending drop copy %s: %w", c.Table, err)
	}
	return encoded, nil
}

// UnmarshalJSON decodes a copy, reading its source namespace from
// source_schema when a server older than the rename sent only that key.
func (c *PendingDropCopy) UnmarshalJSON(data []byte) error {
	var decoded pendingDropCopyJSON
	if err := json.Unmarshal(data, &decoded); err != nil {
		return fmt.Errorf("decode pending drop copy: %w", err)
	}
	*c = PendingDropCopy(decoded.pendingDropCopyFields)
	if c.SourceNamespace == "" {
		c.SourceNamespace = decoded.SourceSchema
	}
	return nil
}

// PendingDropRestoreRequest asks to restore a drop on every target of the
// environment that holds a copy of it. The database is read from the apply
// that made the drop, never from the caller.
type PendingDropRestoreRequest struct {
	Environment string `json:"environment"`
	// DropID names the drop, as the list reports it.
	DropID string `json:"drop_id"`
}

// PendingDropRestoreResponse reports what a restore did on each target.
type PendingDropRestoreResponse struct {
	Database    string `json:"database"`
	Environment string `json:"environment"`
	DropID      string `json:"drop_id"`
	// ApplyID is the apply whose drop was restored.
	ApplyID string `json:"apply_id"`
	// SourceTable is the table the drop dropped, as its copies record it.
	SourceTable string `json:"source_table,omitempty"`
	// Complete is true when every copy the check found was restored. When it
	// is false, each target whose outcome is PendingDropRestoreNotRestored
	// names the copies it still holds, which running the restore again
	// restores. A target whose copy expired after the check names none.
	Complete bool                       `json:"complete"`
	Targets  []PendingDropRestoreTarget `json:"targets"`
}

// PendingDropRestoreTarget is the outcome of a restore on one target.
type PendingDropRestoreTarget struct {
	Deployment string `json:"deployment,omitempty"`
	Target     string `json:"target,omitempty"`
	// Outcome is one of the PendingDropRestore values below.
	Outcome string `json:"outcome"`
	// Restored are the copies the target renamed back, as they were before
	// the rename, including any an earlier restore renamed back.
	Restored []PendingDropCopy `json:"restored,omitempty"`
	// NotRestored names the copies the target still holds, and Reason says
	// why, when Outcome is PendingDropRestoreNotRestored.
	NotRestored []string `json:"not_restored,omitempty"`
	Reason      string   `json:"reason,omitempty"`
	// LogRecordsKept names restored copies whose quarantine log records could
	// not be marked restored. The tables are restored, and a later restore
	// reads the records the same.
	LogRecordsKept []string `json:"log_records_kept,omitempty"`
}

// The values of PendingDropRestoreTarget.Outcome.
const (
	// PendingDropRestoreRestored means the target renamed its copies back.
	PendingDropRestoreRestored = "restored"
	// PendingDropRestoreNoCopy means the target holds no copy of the drop:
	// its copy expired, or the drop never reached it.
	PendingDropRestoreNoCopy = "no_copy"
	// PendingDropRestoreSameServer means the target reaches the server and
	// schemas of another target in the list, which restored the copies once.
	PendingDropRestoreSameServer = "same_server"
	// PendingDropRestoreNotRestored means the target still holds a copy.
	PendingDropRestoreNotRestored = "not_restored"
	// PendingDropRestoreAlreadyRestored means an earlier restore renamed the
	// target's copies back, as a retry finds after a restore that stopped
	// part-way. Restored lists them.
	PendingDropRestoreAlreadyRestored = "already_restored"
)

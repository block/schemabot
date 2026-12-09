package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/google/uuid"
)

// Plan, apply, task, freeze, and pending drop identifiers are opaque strings:
// nothing may parse structure out of them, so their only guarantees are a
// recognizable prefix and enough randomness that concurrent mints on any pod
// are vanishingly unlikely to collide. Creation time lives in the stored row's
// created_at column, never in the identifier. Identifiers are minted once — at
// plan, apply, task, or freeze creation — and copied verbatim everywhere else,
// so stored rows minted under earlier formats stay resolvable by exact match
// forever. A pending drop identifier is derived from its apply's identifier
// instead (see PendingDropID), so it is as random as that identifier, and is
// minted only for a record written before drop identifiers existed.

// NewPlanID mints a stored plan's identifier.
func NewPlanID() string {
	return "plan-" + randomIdentifierSuffix()
}

// NewApplyID mints a stored apply's identifier.
func NewApplyID() string {
	return "apply-" + randomIdentifierSuffix()
}

// NewTaskID mints a stored task's identifier.
func NewTaskID() string {
	return "task-" + randomIdentifierSuffix()
}

// NewFreezeID mints a stored environment freeze's identifier.
func NewFreezeID() string {
	return "freeze-" + randomIdentifierSuffix()
}

// NewFreezeOverrideID mints a freeze override request's identifier.
func NewFreezeOverrideID() string {
	return "ovr-" + randomIdentifierSuffix()
}

// PendingDropID is the identifier of what one apply's DROP TABLE did to one
// table: the same on every target the apply ran on, so one ID names the copy
// each target keeps. It is derived rather than minted, from the apply as the
// control plane that admitted it names it and the table's schema and name, so
// every pod, retry, and resumed drive arrives at the same ID without storing
// it, and it is as unguessable as the apply identifier it comes from. It is
// stored in each target's quarantine log, not in SchemaBot's own storage.
func PendingDropID(applyIdentifier, schemaName, tableName string) string {
	sum := sha256.Sum256([]byte(applyIdentifier + "\x00" + schemaName + "\x00" + tableName))
	return "drop-" + hex.EncodeToString(sum[:])[:16]
}

// NewPendingDropID mints a drop identifier for a quarantine log record
// written before drop identifiers existed. No apply derived one for it, so it
// gets one of its own, and its copy is restorable by ID like any other.
func NewPendingDropID() string {
	return "drop-" + randomIdentifierSuffix()
}

func randomIdentifierSuffix() string {
	return strings.ReplaceAll(uuid.New().String(), "-", "")[:16]
}

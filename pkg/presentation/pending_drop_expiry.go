package presentation

import "time"

// PendingDropExpiresAt returns when a copy quarantined at quarantinedAt
// expires under retention, or the zero time when either is unknown. The PR
// comment and `schemabot pending-drops` both take a copy's expiry from here,
// so the two name the same time for one drop ID.
func PendingDropExpiresAt(quarantinedAt time.Time, retention time.Duration) time.Time {
	if quarantinedAt.IsZero() || retention <= 0 {
		return time.Time{}
	}
	return quarantinedAt.Add(retention)
}

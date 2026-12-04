package webhook

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/storage"
)

// The promotion gate reads only the first line of the trusted aggregate summary.
// Older writers and incomplete evidence fall back to the check's own details.
const pendingMarkerPrefix = "<!-- schemabot:pending-databases:v1 "

var validCommandArg = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)

type pendingDatabaseDetails struct {
	Environment string   `json:"env"`
	Tenant      string   `json:"tenant,omitempty"`
	Databases   []string `json:"databases"`
}

func isPendingDatabase(c *storage.Check) bool {
	return c.Status == checkStatusCompleted && c.Conclusion == checkConclusionActionRequired && c.HasChanges && c.BlockingReason == "" && c.DatabaseType != aggregateSentinel
}

func pendingDatabaseMarker(checks []*storage.Check, tenant string) string {
	d := pendingDatabaseDetails{Tenant: tenant}
	for _, c := range checks {
		if c.Conclusion == checkConclusionSuccess {
			continue
		}
		if !isPendingDatabase(c) || (len(d.Databases) > 0 && c.Environment != d.Environment) {
			return ""
		}
		d.Environment = c.Environment
		d.Databases = append(d.Databases, c.DatabaseName)
	}
	slices.Sort(d.Databases)
	d.Databases = slices.Compact(d.Databases)
	if !d.valid() {
		return ""
	}
	data, _ := json.Marshal(d) // Only strings and a slice of strings.
	return pendingMarkerPrefix + string(data) + " -->\n"
}

func (d pendingDatabaseDetails) valid() bool {
	if !validCommandArg.MatchString(d.Environment) || (d.Tenant != "" && !validCommandArg.MatchString(d.Tenant)) || len(d.Databases) == 0 {
		return false
	}
	// Bound the expanded comment too: every table row repeats its database
	// name and may repeat a tenant. Oversized lists use the full check link.
	size := 0
	for _, name := range d.Databases {
		if !validCommandArg.MatchString(name) {
			return false
		}
		size += 2*len(name) + len(d.Tenant) + len(d.Environment) + 64
	}
	return size < maxCheckRunTextLength-1024
}

func readPendingDatabaseMarker(summary, environment string) pendingDatabaseDetails {
	line, _, _ := strings.Cut(summary, "\n")
	body, ok := strings.CutPrefix(line, pendingMarkerPrefix)
	body, closed := strings.CutSuffix(body, " -->")
	var d pendingDatabaseDetails
	if !ok || !closed || json.Unmarshal([]byte(body), &d) != nil || d.Environment != environment || !d.valid() {
		return pendingDatabaseDetails{}
	}
	return d
}

package auth

import (
	"net/http"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/metrics"
)

// Tier is the access level an API endpoint requires.
type Tier int

const (
	// TierRead is read-only / visibility access: status, progress, logs, locks
	// list, history, and reading live schema (pull). Any valid token may use it.
	TierRead Tier = iota
	// TierWrite covers everything that stages or makes a change: plan, apply,
	// locks, settings, and the control operations outside TierControl. It
	// requires membership in a deployment write group, or in some database's
	// operator groups — for operators the mutating handler then enforces the
	// per-database and per-environment scope once the target resolves. General
	// users go through the PR-comment workflow instead.
	// Planning is included deliberately — running a plan stages a change against
	// a specific database and reads its live schema, so it belongs to the change
	// workflow, not open read access. Viewing existing plan results and reading a
	// schema (pull) stay in TierRead.
	TierWrite
	// TierControl covers the commands that act on an apply someone already
	// reviewed and approved: stop, start, cutover, cancel, release, revert and
	// skip-revert. They bring in no new DDL, so a database's control groups
	// may run them without being able to plan or apply. Write groups and
	// operator groups still reach them. Every check that asks whether a
	// request mutates uses Mutates, so this tier is treated as a write
	// everywhere a control group is not configured.
	TierControl
)

// Mutates reports whether the tier changes anything. Only TierRead does not,
// so a tier added later counts as a mutation until it is classified.
func (t Tier) Mutates() bool {
	return t != TierRead
}

func (t Tier) String() string {
	switch t {
	case TierRead:
		return "read"
	case TierWrite:
		return "write"
	case TierControl:
		return "control"
	default:
		return "unknown"
	}
}

// readPaths are non-GET endpoints that are nonetheless read-only — they expose
// information without staging a change. `pull` exports a database's live schema
// for visibility; it is not a step toward modifying anything.
var readPaths = map[string]bool{
	"/api/pull": true,
}

// controlPaths are the POST endpoints in the control tier. Each acts on an
// existing apply named in the request, never on new DDL.
var controlPaths = map[string]bool{
	"/api/stop":        true,
	"/api/start":       true,
	"/api/cutover":     true,
	"/api/cancel":      true,
	"/api/release":     true,
	"/api/revert":      true,
	"/api/skip-revert": true,
}

// TierForRequest classifies an API request into the access tier it requires.
// GET/HEAD requests are read, the explicit read-only endpoints are read, POSTs
// to the control endpoints are control, and everything else is write — so a
// newly added mutating-looking endpoint fails closed (requires authorization)
// until it is classified here. Exported so the route authorization sweep test
// enforces per-database scoping against the same rule the middleware admits
// with.
func TierForRequest(method, path string) Tier {
	if readPaths[path] {
		return TierRead
	}
	switch method {
	case http.MethodGet, http.MethodHead:
		return TierRead
	case http.MethodPost:
		if controlPaths[path] {
			return TierControl
		}
		return TierWrite
	default:
		return TierWrite
	}
}

// teamSlug returns the last path segment of a group/team name. Some identity
// providers emit a bare group name (e.g. "schema-admins") while configuration
// names the org-qualified team (e.g. "org/schema-admins"); comparing slugs lets
// those line up. See groupMatches for how the bridge is bounded.
func teamSlug(s string) string {
	if i := strings.LastIndex(s, "/"); i >= 0 {
		return s[i+1:]
	}
	return s
}

// groupMatches compares one caller group against one configured group. They
// match on an exact string, or by slug only when at least one side is a bare
// slug (no "/"). The bare-slug condition is important: it bridges a provider
// that emits "schema-admins" to a configured "org/schema-admins", without
// letting "org-a/admins" match "org-b/admins" across organization boundaries.
func groupMatches(callerGroup, configured string) bool {
	if callerGroup == configured {
		return true
	}
	if !strings.Contains(callerGroup, "/") || !strings.Contains(configured, "/") {
		return teamSlug(callerGroup) == teamSlug(configured)
	}
	return false
}

// matchesAnyGroup reports whether any of the caller's groups matches any of the
// configured groups (see groupMatches).
func matchesAnyGroup(callerGroups, configured []string) bool {
	_, ok := MatchedGroup(callerGroups, configured)
	return ok
}

// MatchedGroup returns the first configured group any of the caller's groups
// matches (see groupMatches), for callers that need to report which principal
// granted access. The configured name is returned — not the caller's raw group
// string — so decisions attribute to the name an operator can find in config.
func MatchedGroup(callerGroups, configured []string) (string, bool) {
	for _, cg := range callerGroups {
		for _, want := range configured {
			if groupMatches(cg, want) {
				return want, true
			}
		}
	}
	return "", false
}

// MatchedGroups returns every configured group any of the caller's groups
// matches (see groupMatches), by configured name, sorted and deduplicated.
// It is MatchedGroup for callers that need the whole membership rather than
// one granting principal: two callers share a configured group exactly when
// their MatchedGroups against the same configured list intersect.
func MatchedGroups(callerGroups, configured []string) []string {
	matched := make([]string, 0, len(configured))
	for _, want := range configured {
		if slices.Contains(matched, want) {
			continue
		}
		if slices.ContainsFunc(callerGroups, func(cg string) bool { return groupMatches(cg, want) }) {
			matched = append(matched, want)
		}
	}
	slices.Sort(matched)
	return matched
}

// authDecision records an API auth decision metric for the request.
func authDecision(r *http.Request, tier Tier, decision, reason string) {
	metrics.RecordAuthDecision(r.Context(), tier.String(), decision, reason)
}

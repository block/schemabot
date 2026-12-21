package api

import "strings"

// PullRequest is what a code host reports about a pull request for the gates
// that decide whether a command on it may start an apply.
type PullRequest struct {
	Closed bool
	Merged bool
	Draft  bool
	// HeadRepo is the repository the head branch lives in. It differs from
	// BaseRepo for a pull request from a fork, and is empty when that fork was
	// deleted.
	HeadRepo string
	BaseRepo string
	// AuthorTrusted reports whether the code host lists the author as an
	// owner, member, or collaborator of BaseRepo.
	AuthorTrusted bool
}

// PRNotReady names why a pull request may not start an apply (AZ-15).
type PRNotReady string

const (
	PRReady  PRNotReady = ""
	PRClosed PRNotReady = "closed"
	PRMerged PRNotReady = "merged"
	PRDraft  PRNotReady = "draft"
)

// NotReadyToApply reports why the pull request may not start an apply, or
// PRReady when it may. An abandoned pull request's schema changes can never
// merge, a merged one's timeline no longer drives new applies, and a draft's
// author has not yet said its changes are ready to run against a database.
func (pr PullRequest) NotReadyToApply() PRNotReady {
	switch {
	case pr.Closed && pr.Merged:
		return PRMerged
	case pr.Closed:
		return PRClosed
	case pr.Draft:
		return PRDraft
	}
	return PRReady
}

// FromTrustedSource reports whether SchemaBot plans the pull request on its
// own and lets it start an apply (AZ-16). A head branch in the repository
// itself was pushed by someone who can already write there, and an owner,
// member, or collaborator is trusted the same way. Anyone else's pull request,
// such as one from a fork, is planned only when a trusted person asks, and
// applied only once its change is on a branch of the repository. A deleted
// fork has no head repository, so only its author's standing counts.
func (pr PullRequest) FromTrustedSource() bool {
	if pr.HeadRepo != "" && strings.EqualFold(pr.HeadRepo, pr.BaseRepo) {
		return true
	}
	return pr.AuthorTrusted
}

package api

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/storage"
)

// PullRequestApproval is a freeze approver's comment on a pull request
// approving an override request.
type PullRequestApproval struct {
	// Login is the commenter's GitHub login.
	Login string
	// Repository and PullRequest name the pull request the comment is on.
	Repository  string
	PullRequest int
	// ID is the override request the comment names.
	ID string
	// IsApprover reports whether Login may approve from a pull request. The
	// webhook supplies it, as it owns the GitHub client that reads team
	// membership. Nil, or false, refuses; an error refuses too, never failing
	// open.
	IsApprover func(ctx context.Context) (bool, error)
}

// ErrInvalidOverrideRequestID is the cause of a refusal because the ID does
// not have the shape of an override request ID.
var ErrInvalidOverrideRequestID = errors.New("not an override request ID")

// ErrNotPullRequestApprover is the cause of a refusal because the commenter
// may not approve overrides from a pull request.
var ErrNotPullRequestApprover = errors.New("the commenter is not a freeze approver")

// ErrPullRequestApproverUnchecked is the cause of a failure because the
// commenter's standing could not be read. Nothing was approved.
var ErrPullRequestApproverUnchecked = errors.New("could not check whether the commenter is a freeze approver")

// ErrPullRequestCommenterUnknown is the cause of a failure because the
// comment carried no usable login for its author. Nothing was approved, and
// the same comment fails the same way on every attempt.
var ErrPullRequestCommenterUnknown = errors.New("the commenter is unknown")

// ErrFreezeOverrideStorageUnavailable is the cause of a failure because the
// server has no freeze override storage. Nothing was approved, and no attempt
// succeeds until the server is configured with storage.
var ErrFreezeOverrideStorageUnavailable = errors.New("freeze override storage is not available")

// PullRequestApprovalRefusedError is a refusal whose Message is fit to show
// the commenter. The other errors from ApprovePullRequestOverride are
// internal failures with nothing to show.
type PullRequestApprovalRefusedError struct {
	Message string
	// Cause is the sentinel the refusal stands for, when it has one.
	Cause error
}

func (e *PullRequestApprovalRefusedError) Error() string { return e.Message }
func (e *PullRequestApprovalRefusedError) Unwrap() error { return e.Cause }

func refusedApproval(cause error, format string, args ...any) error {
	return &PullRequestApprovalRefusedError{Message: fmt.Sprintf(format, args...), Cause: cause}
}

// overrideIDPattern is the shape engine.NewFreezeOverrideID mints. It is
// checked before any storage call so that a stray word never reaches a query.
var overrideIDPattern = regexp.MustCompile(`^ovr-[0-9a-z]{1,64}$`)

// approvalAlreadyLanded returns the override request when the approval storage
// refused as already given is identity's own and has not expired, so a second
// delivery of the same approval, such as a durable re-drive after the first
// attempt's write committed, answers with the approval rather than a refusal.
// It returns nil when someone else approved the request or the approval has
// expired, which stays a refusal.
func approvalAlreadyLanded(ctx context.Context, overrides storage.FreezeOverrideStore, id, identity string, now time.Time) (*storage.FreezeOverrideRequest, error) {
	request, err := overrides.Get(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("re-read override request %s after storage reported it already approved: %w", id, err)
	}
	if request.ApprovedAt == nil || storage.CanonicalKey(request.ApprovedBy) != storage.CanonicalKey(identity) {
		return nil, nil
	}
	if !request.ExpiresAt.After(now) {
		return nil, nil
	}
	return request, nil
}

// ApprovePullRequestOverride approves the override request a pull request
// comment names, as "github:<login>", and returns the approved request.
//
// Every rule is decided here, so none depends on the caller (AZ-10):
//   - the commenter's login is set and trimmed, or the call fails with
//     ErrPullRequestCommenterUnknown;
//   - the ID has the shape of an override request ID;
//   - the server has freeze override storage, or the call fails with
//     ErrFreezeOverrideStorageUnavailable. Like the ID check, this reads no
//     team membership and so reaches any commenter; it says only that the
//     server cannot approve, which reveals nothing about any request;
//   - the commenter is a freeze approver (in.IsApprover), checked after the
//     lookup: on an aggregate repo a deployment that does not store the
//     request stays silent, and it must decide that before reading any team
//     membership. A non-approver can tell a real ID from an unknown one, which
//     reveals nothing, since IDs are random;
//   - the request was asked for on a pull request, the reverse of the HTTP
//     approval route, which takes only API and CLI requests;
//   - that pull request is this one, in this repository;
//   - storage refuses the requester and the pull request's author, a request
//     already approved and one that expired. A request this commenter already
//     approved, and whose approval has not expired, answers with that
//     approval, so a second delivery of the same comment does not read as a
//     refusal.
func (s *Service) ApprovePullRequestOverride(ctx context.Context, in PullRequestApproval) (*storage.FreezeOverrideRequest, error) {
	login := strings.TrimSpace(in.Login)
	if login == "" || in.Login != login {
		return nil, fmt.Errorf("approve override from a pull request: %w", ErrPullRequestCommenterUnknown)
	}
	if !overrideIDPattern.MatchString(in.ID) {
		// The word is the commenter's, so the reply does not repeat it.
		return nil, refusedApproval(ErrInvalidOverrideRequestID, "That is not an override request ID; they look like `ovr-1a2b3c4d5e6f7a8b`.")
	}
	if s.storage == nil || s.storage.FreezeOverrides() == nil {
		return nil, fmt.Errorf("approve override from a pull request: %w", ErrFreezeOverrideStorageUnavailable)
	}
	overrides := s.storage.FreezeOverrides()

	request, err := overrides.Get(ctx, in.ID)
	switch {
	case errors.Is(err, storage.ErrFreezeOverrideNotFound):
		return nil, refusedApproval(storage.ErrFreezeOverrideNotFound, "Override request `%s` was not found.", in.ID)
	case err != nil:
		return nil, fmt.Errorf("read override request %s: %w", in.ID, err)
	}
	if in.IsApprover == nil {
		return nil, refusedApproval(ErrNotPullRequestApprover, "@%s may not approve an override from a pull request.", login)
	}
	approver, err := in.IsApprover(ctx)
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w: %w", ErrPullRequestApproverUnchecked, err)
	case !approver:
		return nil, refusedApproval(ErrNotPullRequestApprover, "@%s may not approve an override from a pull request.", login)
	}
	switch {
	case !request.FromPullRequest():
		return nil, refusedApproval(nil, "Override request `%s` was asked for through the API or CLI, so it is not approved here. Approve it with `schemabot freeze approve %s` in the CLI.", in.ID, in.ID)
	case !strings.EqualFold(request.Repository, in.Repository) || request.PullRequest != in.PullRequest:
		return nil, refusedApproval(nil, "Override request `%s` belongs to %s#%d. Approve it there.", in.ID, request.Repository, request.PullRequest)
	}

	identity := storage.GitHubIdentity(login)
	approved, err := overrides.Approve(ctx, in.ID, identity)
	switch {
	case errors.Is(err, storage.ErrFreezeOverrideNotFound):
		return nil, refusedApproval(storage.ErrFreezeOverrideNotFound, "Override request `%s` was not found.", in.ID)
	case errors.Is(err, storage.ErrFreezeOverrideSelfApproval):
		return nil, refusedApproval(nil, "An override needs an approver other than the person who asked for it and the pull request's author.")
	case errors.Is(err, storage.ErrFreezeOverrideAlreadyApproved):
		landed, readErr := approvalAlreadyLanded(ctx, overrides, in.ID, identity, s.clock.Now())
		if readErr != nil {
			return nil, readErr
		}
		if landed != nil {
			s.logger.Info("freeze override request was already approved by this approver; answering with that approval",
				"override_request", landed.Identifier, "approver", identity, "approved_at", landed.ApprovedAt,
				"repository", landed.Repository, "pull_request", landed.PullRequest)
			return landed, nil
		}
		return nil, refusedApproval(nil, "Override request `%s` is already approved.", in.ID)
	case errors.Is(err, storage.ErrFreezeOverrideExpired):
		return nil, refusedApproval(nil, "Override request `%s` expired. The requester can ask again.", in.ID)
	case err != nil:
		return nil, fmt.Errorf("approve override request %s as %s: %w", in.ID, identity, err)
	}
	s.logger.Info("freeze override request approved from a pull request",
		"override_request", approved.Identifier, "approver", identity, "requested_by", approved.RequestedBy,
		"repository", approved.Repository, "pull_request", approved.PullRequest,
		"environment", approved.Environment, "action", approved.Action, "target_id", approved.TargetID,
		"blockers", approved.Blockers, "reason", approved.Reason)
	return approved, nil
}

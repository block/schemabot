package githubmanifest

import (
	"context"
	"fmt"
	"net/url"
	"time"
)

// testRepoTimeout bounds creating the test repository, which runs while the
// browser waits to be sent on to the Install screen.
const testRepoTimeout = 2 * time.Minute

// TestRepo is a repository created for trying SchemaBot out.
type TestRepo struct {
	FullName string
	URL      string
	ID       int64
	OwnerID  int64
}

// TestRepoOffer is the test repository the setup page offers to create.
type TestRepoOffer struct {
	// Unavailable says why the page cannot offer one, such as a gh CLI that
	// is not signed in. Empty when it can.
	Unavailable string
	// Create makes the repository under owner, the account or organization
	// that owns the new App. It runs after GitHub creates the App and
	// before the user installs it.
	Create func(ctx context.Context, owner string) (TestRepo, error)
}

// IncompleteTestRepoError reports a test repository that GitHub created but
// that setup could not finish, so it exists without the schema files.
// Trying again would create a second repository beside it.
type IncompleteTestRepoError struct {
	// Repo names the repository. Its ID and OwnerID may be unknown.
	Repo TestRepo
	Err  error
}

func (e *IncompleteTestRepoError) Error() string {
	return fmt.Sprintf("created %s but could not finish setting it up: %v", e.Repo.FullName, e.Err)
}

func (e *IncompleteTestRepoError) Unwrap() error { return e.Err }

// installURLFor is the App's Install screen with repo already selected.
func (a App) installURLFor(repo TestRepo) string {
	q := url.Values{}
	q.Set("suggested_target_id", fmt.Sprint(repo.OwnerID))
	q.Add("repository_ids[]", fmt.Sprint(repo.ID))
	return a.HTMLURL + "/installations/new/permissions?" + q.Encode()
}

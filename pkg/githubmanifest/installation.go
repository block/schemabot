package githubmanifest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/bradleyfalzon/ghinstallation/v2"
	"github.com/google/go-github/v93/github"
)

// Installation is where the user installed the App.
type Installation struct {
	ID int64
	// Account is the user or organization the App is installed on.
	Account string
	// AccountIsOrg is true when Account is an organization, and false when
	// it is the personal account of the user who installed the App.
	AccountIsOrg bool
	// AllRepos is true when the App can see every repository of Account.
	AllRepos bool
	// Repos are the full names of the repositories the App can see, when
	// the user chose them one by one. It holds at most one page of them.
	Repos []string
	// RepoCount is how many repositories the user chose, which can be more
	// than Repos names.
	RepoCount int
	// Requested is true when the user could not install the App and asked
	// an organization owner to approve the install instead.
	Requested bool
}

// SettingsURL is where the account's owner reviews the installation on
// githubURL, the GitHub the App lives on: its repositories, and permissions
// waiting to be accepted.
func (i Installation) SettingsURL(githubURL string) string {
	if i.AccountIsOrg {
		return fmt.Sprintf("%s/organizations/%s/settings/installations/%d", githubURL, i.Account, i.ID)
	}
	return fmt.Sprintf("%s/settings/installations/%d", githubURL, i.ID)
}

// RepoTotal is how many repositories the App can see when the user chose
// them one by one.
func (i Installation) RepoTotal() int {
	return max(i.RepoCount, len(i.Repos))
}

// maxShownRepos bounds how many repositories the terminal and the final page
// name, so the two say the same thing.
const maxShownRepos = 5

// ShownRepos returns the repositories to name and how many more the App can
// see beyond them.
func (i Installation) ShownRepos() (names []string, more int) {
	names = i.Repos
	if len(names) > maxShownRepos {
		names = names[:maxShownRepos]
	}
	return names, i.RepoTotal() - len(names)
}

// ErrInstallationSuspended is returned for an installation its account has
// suspended: it cannot mint tokens, so SchemaBot cannot use it.
var ErrInstallationSuspended = errors.New("the installation is suspended")

// maxListedRepos bounds how many repositories VerifyInstallation lists.
const maxListedRepos = 100

// VerifyInstallation asks GitHub, as the saved App, about installation id.
// GitHub answers only for the App's own installations, so a callback naming
// any other installation is refused. apiURL is GitHub's API origin.
func VerifyInstallation(ctx context.Context, apiURL *url.URL, saved Saved, id int64) (Installation, error) {
	appClient, appTransport, err := clientAsApp(apiURL, saved)
	if err != nil {
		return Installation{}, err
	}

	inst, _, err := appClient.Apps.GetInstallation(ctx, id)
	if err != nil {
		return Installation{}, fmt.Errorf("look up installation %d of app %s: %w", id, saved.App.Slug, err)
	}
	if inst.SuspendedAt != nil {
		return Installation{}, fmt.Errorf("installation %d of app %s on %s: %w", id, saved.App.Slug, inst.GetAccount().GetLogin(), ErrInstallationSuspended)
	}
	out := Installation{
		ID:           id,
		Account:      inst.GetAccount().GetLogin(),
		AccountIsOrg: inst.GetAccount().GetType() == "Organization",
		AllRepos:     inst.GetRepositorySelection() == "all",
	}
	if out.AllRepos {
		return out, nil
	}

	installTransport := ghinstallation.NewFromAppsTransport(appTransport, id)
	installTransport.BaseURL = appTransport.BaseURL
	installClient, err := github.NewClient(github.WithTransport(installTransport), github.WithURLs(new(apiURL.String()), nil))
	if err != nil {
		return Installation{}, fmt.Errorf("create the API client of installation %d of app %s: %w", id, saved.App.Slug, err)
	}
	repos, _, err := installClient.Apps.ListRepos(ctx, &github.ListOptions{PerPage: maxListedRepos})
	if err != nil {
		return Installation{}, fmt.Errorf("list the repositories of installation %d of app %s: %w", id, saved.App.Slug, err)
	}
	for _, repo := range repos.Repositories {
		out.Repos = append(out.Repos, repo.GetFullName())
	}
	out.RepoCount = repos.GetTotalCount()
	return out, nil
}

// clientAsApp returns a GitHub client that signs its requests as the saved
// App, and the transport that signs them.
func clientAsApp(apiURL *url.URL, saved Saved) (*github.Client, *ghinstallation.AppsTransport, error) {
	key, err := os.ReadFile(saved.PrivateKey)
	if err != nil {
		return nil, nil, fmt.Errorf("read the private key of app %s: %w", saved.App.Slug, err)
	}
	appTransport, err := ghinstallation.NewAppsTransport(http.DefaultTransport, saved.App.ID, key)
	if err != nil {
		return nil, nil, fmt.Errorf("sign as app %s: %w", saved.App.Slug, err)
	}
	appTransport.BaseURL = strings.TrimSuffix(apiURL.String(), "/")
	client, err := github.NewClient(github.WithTransport(appTransport), github.WithURLs(new(apiURL.String()), nil))
	if err != nil {
		return nil, nil, fmt.Errorf("create the API client of app %s: %w", saved.App.Slug, err)
	}
	return client, appTransport, nil
}

package githubmanifest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/google/go-github/v86/github"
)

// orgPermissions are the permissions in Permissions that GitHub grants
// only on an organization, so an installation on a personal account never
// holds them.
var orgPermissions = map[string]bool{"members": true}

// permissionLevels rank the access a permission grants.
var permissionLevels = map[string]int{"read": 1, "write": 2, "admin": 3}

// ErrAppUnknown means GitHub refused the saved App's key: the App, or the
// key, was deleted on GitHub.
var ErrAppUnknown = errors.New("GitHub does not accept the App's saved key")

// CheckApp asks GitHub, as the saved App, whether the App subscribes to
// every event in Events and asks for every permission in Permissions. It
// returns what is missing, each as a reader names it, such as "the
// merge_group event" or "Merge queues: read"; none means the App can run
// SchemaBot. apiURL is GitHub's API origin.
func CheckApp(ctx context.Context, apiURL *url.URL, saved Saved) ([]string, error) {
	client, _, err := clientAsApp(apiURL, saved)
	if err != nil {
		return nil, err
	}
	app, resp, err := client.Apps.Get(ctx, "")
	if err != nil {
		if refused(resp) {
			return nil, fmt.Errorf("check app %s: %w", saved.App.Slug, ErrAppUnknown)
		}
		return nil, fmt.Errorf("check app %s: %w", saved.App.Slug, err)
	}
	var missing []string
	for _, event := range Events {
		if !slices.Contains(app.Events, event) {
			missing = append(missing, "the "+event+" event")
		}
	}
	granted, err := permissionMap(app.GetPermissions())
	if err != nil {
		return nil, fmt.Errorf("read the permissions of app %s: %w", saved.App.Slug, err)
	}
	return append(missing, missingPermissions(granted, func(string) bool { return false })...), nil
}

// RepoAccess is whether the saved App can run SchemaBot on one repository.
type RepoAccess struct {
	// Missing says what stops it, each as a reader names it; none means
	// the App can.
	Missing []string
	// FixURL is where on GitHub the user fixes what is missing: installing
	// the App, or the installation's settings.
	FixURL string
}

// CheckRepo asks GitHub, as the saved App, whether the App is installed on
// the repository fullName (owner/name), with the installation active and
// every permission in Permissions accepted. An App that asks for a new
// permission keeps its old ones on each installation until the account's
// owner accepts it, so the App's own permissions are not enough.
func CheckRepo(ctx context.Context, apiURL *url.URL, saved Saved, fullName string) (RepoAccess, error) {
	owner, name, ok := strings.Cut(fullName, "/")
	if !ok || owner == "" || name == "" {
		return RepoAccess{}, fmt.Errorf("repository %q is not owner/name", fullName)
	}
	client, _, err := clientAsApp(apiURL, saved)
	if err != nil {
		return RepoAccess{}, err
	}
	inst, resp, err := client.Apps.FindRepositoryInstallation(ctx, owner, name)
	switch {
	case resp != nil && resp.StatusCode == http.StatusNotFound:
		return RepoAccess{
			Missing: []string{"the App is not installed on " + fullName},
			FixURL:  saved.App.InstallURL(),
		}, nil
	case err != nil && refused(resp):
		return RepoAccess{}, fmt.Errorf("check app %s on %s: %w", saved.App.Slug, fullName, ErrAppUnknown)
	case err != nil:
		return RepoAccess{}, fmt.Errorf("check app %s on %s: %w", saved.App.Slug, fullName, err)
	}
	githubURL, err := saved.App.GitHubURL()
	if err != nil {
		return RepoAccess{}, err
	}
	account := inst.GetAccount()
	access := RepoAccess{FixURL: Installation{ID: inst.GetID(), Account: account.GetLogin(), AccountIsOrg: account.GetType() == "Organization"}.SettingsURL(githubURL)}
	if inst.SuspendedAt != nil {
		access.Missing = append(access.Missing, "the installation on "+inst.GetAccount().GetLogin()+" is suspended")
	}
	granted, err := permissionMap(inst.GetPermissions())
	if err != nil {
		return RepoAccess{}, fmt.Errorf("read the permissions of app %s on %s: %w", saved.App.Slug, inst.GetAccount().GetLogin(), err)
	}
	personal := inst.GetAccount().GetType() != "Organization"
	for _, permission := range missingPermissions(granted, func(name string) bool { return personal && orgPermissions[name] }) {
		access.Missing = append(access.Missing, permission+", not yet accepted")
	}
	return access, nil
}

// missingPermissions names each permission in Permissions that granted
// lacks or holds at a lower level, in a stable order, leaving out those
// skip excludes.
func missingPermissions(granted map[string]string, skip func(string) bool) []string {
	names := make([]string, 0, len(Permissions))
	for name := range Permissions {
		names = append(names, name)
	}
	slices.Sort(names)
	var missing []string
	for _, name := range names {
		want := Permissions[name]
		if skip(name) || permissionLevels[granted[name]] >= permissionLevels[want] {
			continue
		}
		missing = append(missing, permissionTitle(name)+": "+want)
	}
	return missing
}

// permissionMap turns GitHub's permissions into names and levels, as the
// API spells them.
func permissionMap(permissions *github.InstallationPermissions) (map[string]string, error) {
	granted := map[string]string{}
	if permissions == nil {
		return granted, nil
	}
	data, err := json.Marshal(permissions)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &granted); err != nil {
		return nil, err
	}
	return granted, nil
}

// permissionTitle names a permission as GitHub's settings page does, such
// as Merge queues for merge_queues.
func permissionTitle(name string) string {
	title := strings.ReplaceAll(name, "_", " ")
	return strings.ToUpper(title[:1]) + title[1:]
}

// refused reports whether GitHub refused the App's signed request, which
// it does for an App or key that was deleted.
func refused(resp *github.Response) bool {
	return resp != nil && resp.StatusCode == http.StatusUnauthorized
}

// AccountInstallation asks GitHub, as the saved App, where the App is
// installed on account, the user or organization that owns it. found is
// false when it is not installed there.
func AccountInstallation(ctx context.Context, apiURL *url.URL, saved Saved, account string) (inst Installation, found bool, err error) {
	client, _, err := clientAsApp(apiURL, saved)
	if err != nil {
		return Installation{}, false, err
	}
	find := client.Apps.FindUserInstallation
	if saved.App.OwnerIsOrg {
		find = client.Apps.FindOrganizationInstallation
	}
	got, resp, err := find(ctx, account)
	switch {
	case resp != nil && resp.StatusCode == http.StatusNotFound:
		return Installation{}, false, nil
	case err != nil && refused(resp):
		return Installation{}, false, fmt.Errorf("find app %s on %s: %w", saved.App.Slug, account, ErrAppUnknown)
	case err != nil:
		return Installation{}, false, fmt.Errorf("find app %s on %s: %w", saved.App.Slug, account, err)
	}
	if got.SuspendedAt != nil {
		return Installation{}, false, fmt.Errorf("installation %d of app %s on %s: %w", got.GetID(), saved.App.Slug, account, ErrInstallationSuspended)
	}
	return Installation{
		ID:           got.GetID(),
		Account:      got.GetAccount().GetLogin(),
		AccountIsOrg: got.GetAccount().GetType() == "Organization",
		AllRepos:     got.GetRepositorySelection() == "all",
	}, true, nil
}

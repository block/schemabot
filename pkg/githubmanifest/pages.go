package githubmanifest

import (
	_ "embed"
	"html/template"
	"log/slog"
	"net/http"
	"net/url"
)

//go:embed logo.svg
var logoSVG string

//go:embed pages.html
var pageTemplates string

// pageData is what every setup page shows.
type pageData struct {
	// Step is 1 while the App is being created, 2 while it is being
	// installed, and 3 once it is.
	Step int
	// Address is the loopback address the setup page is served on.
	Address string
}

// startData is the page that sends the manifest to GitHub.
type startData struct {
	pageData
	Name      string
	Org       string
	Action    string
	GitHubURL string
	State     string
	Manifest  string
	Grants    []grant
	// TestRepo is the test repository option, or nil when the run offers none.
	TestRepo *testRepoView
}

// testRepoView is the start page's test repository option.
type testRepoView struct {
	// Unavailable says why the option is off; empty when it can be chosen.
	Unavailable string
}

// doneData is the page shown once the App is installed.
type doneData struct {
	pageData
	Slug    string
	Account string
	// AccountIsOrg is false for the installing user's personal account,
	// which the page calls "your account <login>".
	AccountIsOrg bool
	AllRepos     bool
	Total        int
	Repos        []string
	// More counts the repositories left off Repos.
	More int
	// TestRepo is the test repository created for the App, if any.
	TestRepo *TestRepo
	// Logo is the saved logo file to upload, and Settings the App's settings
	// page where it goes; Logo is empty when none was saved.
	Logo     string
	Settings string
}

func newDoneData(address, githubURL string, saved Saved, inst Installation) doneData {
	d := doneData{
		pageData: pageData{Step: 3, Address: address},
		Slug:     saved.App.Slug, Account: inst.Account, AccountIsOrg: inst.AccountIsOrg, AllRepos: inst.AllRepos,
		Total: inst.RepoTotal(), TestRepo: saved.TestRepo,
		Logo: saved.Logo, Settings: saved.App.SettingsURL(githubURL),
	}
	d.Repos, d.More = inst.ShownRepos()
	return d
}

// messageData is a page that explains why the setup stopped.
type messageData struct {
	pageData
	Title, Detail string
}

// grant is one requested permission as the start page explains it.
type grant struct {
	Name, Access, Why string
}

// permissionDisplay explains each permission in Permissions, in the order the
// start page lists them. TestGrantsCoverPermissions keeps the two in step.
var permissionDisplay = []struct {
	key, name, why string
}{
	{"pull_requests", "Pull requests", "Read pull requests, their changed files and reviews"},
	{"issues", "Issues", "Post plan and apply comments and react to commands"},
	{"checks", "Checks", "Hold the merge with a Check Run until the schema change is applied"},
	{"contents", "Contents", "Read schemabot.yaml and the schema files"},
	{"statuses", "Commit statuses", "Read commit statuses for the passing-checks gate"},
	{"merge_queues", "Merge queues", "Publish checks on merge-queue commits"},
	{"members", "Members", "Check team membership for reviews and PR commands"},
	{"metadata", "Metadata", "Required by GitHub for every App"},
}

func grants() []grant {
	out := make([]grant, 0, len(permissionDisplay))
	for _, p := range permissionDisplay {
		access := "Read"
		if Permissions[p.key] == "write" {
			access = "Read & write"
		}
		out = append(out, grant{Name: p.name, Access: access, Why: p.why})
	}
	return out
}

func render(w http.ResponseWriter, status int, page string, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := pages.ExecuteTemplate(w, page, data); err != nil {
		slog.Warn("render GitHub App setup page", "page", page, "error", err)
	}
}

func (f *flow) renderMessage(w http.ResponseWriter, status, step int, title, detail string) {
	render(w, status, "message", messageData{pageData: pageData{Step: step, Address: f.host}, Title: title, Detail: detail})
}

const githubMark = `<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"/></svg>`

const checkIcon = `<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M5 12.5l4.5 4.5L19 7.5"/></svg>`

var pages = template.Must(template.New("pages").Funcs(template.FuncMap{
	"logo":    func() template.HTML { return template.HTML(logoSVG) },
	"ghmark":  func() template.HTML { return template.HTML(githubMark) },
	"check":   func() template.HTML { return template.HTML(checkIcon) },
	"logoURL": func() template.URL { return template.URL(url.PathEscape(logoSVG)) },
}).Parse(pageTemplates))

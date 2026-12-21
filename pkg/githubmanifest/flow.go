package githubmanifest

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/google/go-github/v93/github"
)

const (
	// exchangeTimeout bounds the call that trades GitHub's one-time code for
	// the App's credentials.
	exchangeTimeout = 30 * time.Second
	// shutdownTimeout bounds how long the local server waits for the final
	// page to reach the browser before it closes.
	shutdownTimeout = 5 * time.Second
)

// Config is one run of the manifest flow.
type Config struct {
	Options Options
	// GitHubURL is GitHub's web origin. Empty means github.com.
	GitHubURL string
	// Client makes the API call that completes the flow. Nil means an
	// unauthenticated github.com client: the one-time code is the credential.
	Client *github.Client
	// CredentialsDir is the private directory the App's credentials are saved
	// under, in a directory of their own.
	CredentialsDir string
	// Open shows the user the given local URL, which forwards their browser
	// to GitHub with the manifest. It prints the URL before it tries to open
	// a browser, so the user can always open it by hand.
	Open func(url string) error
	// Exchanging, when set, is called once GitHub has created the App and
	// the run starts saving its credentials. Interrupting the process from
	// here on strands the App's keys, so the CLI asks the user to wait.
	Exchanging func() error
	// Installing, when set, is called once the App's credentials are saved
	// and the run waits for the user to install it. Interrupting from here
	// on is safe, so the CLI says so.
	Installing func() error
	// VerifyInstallation confirms an installation GitHub's setup redirect
	// names belongs to the new App. Nil means VerifyInstallation against
	// Client's API.
	VerifyInstallation func(ctx context.Context, saved Saved, id int64) (Installation, error)
	// TestRepo, when set, has the setup page offer a test repository. Nil
	// leaves the page without the option.
	TestRepo *TestRepoOffer
}

// outcome is how one run of the flow ended.
type outcome struct {
	saved Saved
	err   error
}

// Run creates a GitHub App from a manifest, saves its credentials, and waits
// for the user to install it. It serves a page on a loopback port that posts
// the manifest to GitHub, waits for GitHub to redirect back after the user
// clicks Create, exchanges the one-time code for the App's credentials, saves
// them, and sends the browser on to the App's installation page. After the
// user installs the App, GitHub redirects back once more and the run confirms
// the installation. It returns an error only when the App's credentials were
// not saved: once they are, ending ctx returns them without an installation.
func Run(ctx context.Context, cfg Config) (Saved, error) {
	if cfg.GitHubURL == "" {
		cfg.GitHubURL = DefaultGitHubURL
	}
	if cfg.Client == nil {
		client, err := github.NewClient()
		if err != nil {
			return Saved{}, fmt.Errorf("create GitHub API client: %w", err)
		}
		cfg.Client = client
	}
	if cfg.CredentialsDir == "" {
		return Saved{}, fmt.Errorf("credentials directory is required")
	}
	if cfg.Open == nil {
		return Saved{}, fmt.Errorf("a browser opener is required")
	}
	if cfg.VerifyInstallation == nil {
		apiURL, err := url.Parse(cfg.Client.BaseURL())
		if err != nil {
			return Saved{}, fmt.Errorf("parse GitHub API URL %q: %w", cfg.Client.BaseURL(), err)
		}
		cfg.VerifyInstallation = func(ctx context.Context, saved Saved, id int64) (Installation, error) {
			return VerifyInstallation(ctx, apiURL, saved, id)
		}
	}
	if err := cfg.Options.Validate(); err != nil {
		return Saved{}, err
	}

	state, err := randomToken()
	if err != nil {
		return Saved{}, err
	}
	// The start page carries the state, so it is served only under a second
	// secret path: another local user, or a web page that rebinds a hostname
	// to the loopback address, cannot read the state without it.
	startToken, err := randomToken()
	if err != nil {
		return Saved{}, err
	}
	// GitHub's redirect after the install carries no state, so the setup
	// URL carries a third secret: without it, another local process could
	// end the run by claiming the install was only requested.
	installToken, err := randomToken()
	if err != nil {
		return Saved{}, err
	}
	action, err := newAppURL(cfg.GitHubURL, cfg.Options.Org, state)
	if err != nil {
		return Saved{}, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return Saved{}, fmt.Errorf("listen on a loopback port: %w", err)
	}
	local := "http://" + listener.Addr().String()
	manifestJSON, err := Build(cfg.Options, local+"/callback", local+"/installed/"+installToken)
	if err != nil {
		if closeErr := listener.Close(); closeErr != nil {
			slog.Warn("close the GitHub App setup listener", "address", local, "error", closeErr)
		}
		return Saved{}, err
	}

	f := &flow{
		cfg:          cfg,
		ctx:          ctx,
		host:         listener.Addr().String(),
		state:        state,
		startToken:   startToken,
		installToken: installToken,
		action:       action,
		manifest:     string(manifestJSON),
		done:         make(chan outcome, 1),
		installed:    make(chan Installation, 1),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /start/{token}", f.start)
	mux.HandleFunc("POST /start/{token}/test-repo", f.chooseTestRepo)
	mux.HandleFunc("GET /callback", f.callback)
	mux.HandleFunc("GET /installed/{token}", f.installedCallback)
	srv := &http.Server{Handler: f.requireLoopbackHost(mux), ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(listener) }()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			slog.Warn("shut down the GitHub App setup server", "address", local, "error", err)
		}
	}()

	// The opener prints the URL before it tries the browser, so a failed
	// launch leaves the user a link to open by hand; keep waiting for it.
	startURL := local + "/start/" + startToken
	if err := cfg.Open(startURL); err != nil {
		slog.Warn("could not open the browser; open the printed URL by hand", "address", local, "error", err)
	}

	saved, err := f.waitForCreate(serveErr)
	if err != nil {
		return Saved{}, err
	}
	saved.Installation = f.waitForInstall(saved, serveErr)
	return saved, nil
}

// waitForCreate waits until GitHub has created the App and its credentials
// are saved, the exchange fails, or the run ends first.
func (f *flow) waitForCreate(serveErr <-chan error) (Saved, error) {
	select {
	case o := <-f.done:
		return o.saved, o.err
	case err := <-serveErr:
		return Saved{}, fmt.Errorf("serve the GitHub App setup page at %s: %w", f.host, err)
	case <-f.ctx.Done():
		if !f.claim() {
			// A callback got there first and is finishing: by now GitHub has
			// created the App, so report what happened to its credentials
			// rather than an interruption that hides them.
			o := <-f.done
			return o.saved, o.err
		}
		return Saved{}, fmt.Errorf("waiting for GitHub to create the App: %w", f.ctx.Err())
	}
}

// waitForInstall waits for GitHub's redirect after the user installs the App.
// The credentials are already saved, so an interruption or a server failure
// ends the wait without an installation rather than with an error.
func (f *flow) waitForInstall(saved Saved, serveErr <-chan error) *Installation {
	if err := f.ctx.Err(); err != nil {
		// The user interrupted while the credentials were being saved, so the
		// run ends here instead of asking them to wait for the install.
		slog.Info("skipped waiting for the GitHub App to be installed", "app", saved.App.Slug, "reason", err)
		return nil
	}
	if f.cfg.Installing != nil {
		if err := f.cfg.Installing(); err != nil {
			slog.Warn("could not tell the user the run is waiting for the install", "app", saved.App.Slug, "error", err)
		}
	}
	select {
	case inst := <-f.installed:
		return &inst
	case err := <-serveErr:
		slog.Warn("the GitHub App setup server stopped before the App was installed", "app", saved.App.Slug, "address", f.host, "error", err)
		return nil
	case <-f.ctx.Done():
		slog.Info("stopped waiting for the GitHub App to be installed", "app", saved.App.Slug, "reason", f.ctx.Err())
		return nil
	}
}

func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate a random token: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// flow serves one run's pages.
type flow struct {
	cfg          Config
	ctx          context.Context
	host         string
	state        string
	startToken   string
	installToken string
	action       string
	manifest     string
	done         chan outcome

	installed chan Installation

	mu         sync.Mutex
	claimed    bool
	created    *Saved
	installEnd bool
	// wantTestRepo is the user's choice on the start page.
	wantTestRepo bool
}

// claim ends the run for whichever comes first: a callback that will finish
// it, or the run giving up. It reports whether the caller won.
func (f *flow) claim() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimed {
		return false
	}
	f.claimed = true
	return true
}

// requireLoopbackHost refuses a request addressed to any host but the
// loopback address the server listens on, which is what a page rebinding its
// own hostname to 127.0.0.1 would send.
func (f *flow) requireLoopbackHost(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != f.host {
			slog.Warn("refused a GitHub App setup request for another host", "host", r.Host, "address", f.host)
			f.renderMessage(w, http.StatusMisdirectedRequest, 1, "This address is not the setup running in your terminal",
				"Open the URL the terminal printed.")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// hasStartToken reports whether the request's path carries this run's start
// token.
func (f *flow) hasStartToken(r *http.Request) bool {
	return subtle.ConstantTimeCompare([]byte(r.PathValue("token")), []byte(f.startToken)) == 1
}

// start posts the manifest to GitHub from the user's browser.
func (f *flow) start(w http.ResponseWriter, r *http.Request) {
	if !f.hasStartToken(r) {
		slog.Warn("refused a GitHub App setup page request without this run's token", "address", f.host)
		http.NotFound(w, r)
		return
	}
	var offer *testRepoView
	if f.cfg.TestRepo != nil {
		offer = &testRepoView{Unavailable: f.cfg.TestRepo.Unavailable}
	}
	render(w, http.StatusOK, "start", startData{
		TestRepo:  offer,
		pageData:  pageData{Step: 1, Address: f.host},
		Name:      f.cfg.Options.Name,
		Org:       f.cfg.Options.Org,
		Action:    f.action,
		GitHubURL: f.cfg.GitHubURL,
		State:     f.state,
		Manifest:  f.manifest,
		Grants:    grants(),
	})
}

// chooseTestRepo records whether the user asked for a test repository. The
// start page sends it just before the browser leaves for GitHub, since the
// form itself posts to GitHub and never reaches this server.
func (f *flow) chooseTestRepo(w http.ResponseWriter, r *http.Request) {
	if !f.hasStartToken(r) {
		slog.Warn("refused a test repository choice without this run's token", "address", f.host)
		http.NotFound(w, r)
		return
	}
	if f.cfg.TestRepo == nil || f.cfg.TestRepo.Unavailable != "" {
		slog.Warn("refused a test repository choice this run does not offer", "address", f.host)
		http.Error(w, "this setup does not offer a test repository", http.StatusConflict)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 8))
	if err != nil {
		slog.Warn("could not read the test repository choice", "address", f.host, "error", err)
		http.Error(w, "unreadable choice", http.StatusBadRequest)
		return
	}
	want := string(body) == "1"
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimed {
		slog.Info("test repository choice arrived after GitHub created the App; keeping the earlier choice", "address", f.host)
		http.Error(w, "the App was already created", http.StatusConflict)
		return
	}
	f.wantTestRepo = want
	slog.Debug("recorded the test repository choice", "address", f.host, "create", want)
	w.WriteHeader(http.StatusNoContent)
}

// callback receives GitHub's redirect after the user clicks Create.
func (f *flow) callback(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	if subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(f.state)) != 1 {
		slog.Warn("ignored a GitHub App setup callback whose state does not match this run", "address", r.Host)
		f.renderMessage(w, http.StatusBadRequest, 1, "This link does not belong to the setup running in your terminal",
			"Start over from the terminal.")
		return
	}
	code := query.Get("code")
	if code == "" {
		slog.Warn("GitHub App setup callback arrived without a code", "address", r.Host)
		f.renderMessage(w, http.StatusBadRequest, 1, "GitHub did not send back a code",
			"Go back to GitHub and click Create GitHub App.")
		return
	}

	if !f.claim() {
		slog.Info("GitHub App setup callback arrived after the setup finished or stopped", "address", r.Host)
		f.renderMessage(w, http.StatusConflict, 2, "This setup has already finished or stopped", "See the terminal for the result.")
		return
	}

	if f.cfg.Exchanging != nil {
		if err := f.cfg.Exchanging(); err != nil {
			slog.Warn("could not tell the user the App's credentials are being saved", "address", r.Host, "error", err)
		}
	}
	saved, err := f.complete(code)
	if err != nil {
		f.renderMessage(w, http.StatusBadGateway, 1, "SchemaBot could not finish setting up the App",
			"See the terminal for what happened and what to do next.")
		f.done <- outcome{err: err}
		return
	}
	installURL := saved.App.InstallURL()
	if f.wantsTestRepo() {
		repo, err := f.createTestRepo(saved.App)
		if err != nil {
			saved.TestRepoErr = err
		} else {
			saved.TestRepo = &repo
			installURL = saved.App.installURLFor(repo)
		}
	}
	f.mu.Lock()
	f.created = &saved
	f.mu.Unlock()
	http.Redirect(w, r, installURL, http.StatusSeeOther)
	f.done <- outcome{saved: saved}
}

func (f *flow) wantsTestRepo() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.wantTestRepo
}

// createTestRepo makes the test repository the user asked for. Like the
// code exchange, it finishes even if the run is interrupted meanwhile, so a
// repository is never left half pushed.
func (f *flow) createTestRepo(app App) (TestRepo, error) {
	if app.Owner == "" {
		slog.Warn("GitHub did not say who owns the new App; not creating a test repository", "app", app.Slug)
		return TestRepo{}, fmt.Errorf("GitHub did not say who owns App %s, so no test repository was created", app.Slug)
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), testRepoTimeout)
	defer cancel()
	repo, err := f.cfg.TestRepo.Create(ctx, app.Owner)
	var incomplete *IncompleteTestRepoError
	if errors.As(err, &incomplete) {
		slog.Warn("created the test repository but could not finish it", "app", app.Slug, "repository", incomplete.Repo.FullName, "error", incomplete.Err)
		return TestRepo{}, incomplete
	}
	if err != nil {
		slog.Warn("could not create the test repository", "app", app.Slug, "owner", app.Owner, "error", err)
		return TestRepo{}, fmt.Errorf("create a test repository under %s: %w", app.Owner, err)
	}
	slog.Debug("created the test repository", "app", app.Slug, "repository", repo.FullName)
	return repo, nil
}

// installedCallback receives GitHub's redirect after the user installs the
// App. The redirect carries no state, so the installation it names is
// confirmed with GitHub, as the App, before the run accepts it.
func (f *flow) installedCallback(w http.ResponseWriter, r *http.Request) {
	if subtle.ConstantTimeCompare([]byte(r.PathValue("token")), []byte(f.installToken)) != 1 {
		slog.Warn("refused a GitHub App install callback without this run's token", "address", f.host)
		http.NotFound(w, r)
		return
	}
	saved, ok := f.createdApp()
	if !ok {
		slog.Warn("GitHub App install callback arrived before the App was created", "address", r.Host)
		f.renderMessage(w, http.StatusConflict, 1, "Create the App first", "Open the URL the terminal printed.")
		return
	}
	query := r.URL.Query()
	if query.Get("setup_action") == "request" {
		slog.Info("GitHub App install was requested from an organization owner", "app", saved.App.Slug)
		f.renderMessage(w, http.StatusOK, 2, "Waiting for an organization owner",
			"GitHub asked the organization's owners to approve the install. SchemaBot can see its repositories once one of them does.")
		f.endInstall(Installation{Requested: true})
		return
	}
	rawID := query.Get("installation_id")
	if rawID == "" {
		slog.Warn("GitHub App install callback arrived without an installation ID", "app", saved.App.Slug)
		f.renderMessage(w, http.StatusBadRequest, 2, "GitHub did not say where SchemaBot was installed",
			"Install it from the link in your terminal.")
		return
	}
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil {
		slog.Warn("GitHub App install callback carried an unreadable installation ID", "app", saved.App.Slug, "installation_id", rawID, "error", err)
		f.renderMessage(w, http.StatusBadRequest, 2, "GitHub did not say where SchemaBot was installed",
			"Install it from the link in your terminal.")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), exchangeTimeout)
	defer cancel()
	inst, err := f.cfg.VerifyInstallation(ctx, saved, id)
	if errors.Is(err, ErrInstallationSuspended) {
		slog.Warn("the GitHub App installation is suspended", "app", saved.App.Slug, "installation_id", id, "error", err)
		f.renderMessage(w, http.StatusConflict, 2, "SchemaBot is installed but suspended",
			"Unsuspend it in the account's GitHub App settings, then reload this page.")
		return
	}
	if err != nil {
		slog.Warn("could not confirm the GitHub App installation", "app", saved.App.Slug, "installation_id", id, "error", err)
		f.renderMessage(w, http.StatusBadGateway, 2, "SchemaBot could not confirm the install",
			"Reload this page to try again, or press Ctrl-C in the terminal to finish without it.")
		return
	}
	render(w, http.StatusOK, "done", newDoneData(f.host, f.cfg.GitHubURL, saved, inst))
	f.endInstall(inst)
}

// createdApp returns the saved App once GitHub has created it.
func (f *flow) createdApp() (Saved, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.created == nil {
		return Saved{}, false
	}
	return *f.created, true
}

// endInstall reports the first confirmed install to the run; a later one,
// such as a reload of the final page, changes nothing.
func (f *flow) endInstall(inst Installation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.installEnd {
		return
	}
	f.installEnd = true
	f.installed <- inst
}

// complete trades the one-time code for the App's credentials and saves them.
// Once GitHub has created the App, a failure here leaves an App on GitHub
// whose credentials SchemaBot does not have, so each error says how to
// recover. It finishes even if the run is interrupted meanwhile: the code
// is single use, so abandoning the exchange would strand the App's keys.
func (f *flow) complete(code string) (Saved, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), exchangeTimeout)
	defer cancel()
	appConfig, _, err := f.cfg.Client.Apps.CompleteAppManifest(ctx, code)
	if err != nil {
		return Saved{}, fmt.Errorf("could not exchange GitHub's one-time code for the App's credentials (%s). "+
			"GitHub may have created the App without SchemaBot receiving its keys. Delete it from your GitHub App settings and run this again", exchangeFailure(err))
	}
	saved, err := Save(f.cfg.CredentialsDir, appConfig)
	if errors.Is(err, errAppIncomplete) {
		return Saved{}, fmt.Errorf("%w. Delete the App from your GitHub App settings and run this again", err)
	}
	if err != nil {
		app, appErr := appFromConfig(appConfig)
		if appErr != nil {
			return Saved{}, fmt.Errorf("save the App's credentials: %w", err)
		}
		return Saved{}, fmt.Errorf("GitHub created App %s but its credentials could not be saved (%w). "+
			"Generate a new private key and webhook secret at %s", app.Slug, err, app.SettingsURL(f.cfg.GitHubURL))
	}
	return saved, nil
}

// exchangeFailure describes a failed code exchange without the request URL,
// whose path carries the one-time code: an error that printed it would put a
// code GitHub may still redeem into the terminal.
func exchangeFailure(err error) string {
	var ghErr *github.ErrorResponse
	if errors.As(err, &ghErr) && ghErr.Response != nil {
		return fmt.Sprintf("GitHub answered HTTP %d", ghErr.Response.StatusCode)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "GitHub did not answer in time"
	}
	return "the request to GitHub failed"
}

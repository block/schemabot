package githubmanifest

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/google/go-github/v86/github"
)

const (
	// exchangeTimeout bounds the call that trades GitHub's one-time code for
	// the App's credentials.
	exchangeTimeout = 30 * time.Second
	// shutdownTimeout bounds how long the local server waits for the final
	// redirect to reach the browser before it closes.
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
}

// outcome is how one run of the flow ended.
type outcome struct {
	saved Saved
	err   error
}

// Run creates a GitHub App from a manifest and saves its credentials. It
// serves a page on a loopback port that posts the manifest to GitHub, waits
// for GitHub to redirect back after the user clicks Create, exchanges the
// one-time code for the App's credentials, saves them, and sends the browser
// on to the App's installation page. It returns when the credentials are
// saved, the exchange fails, or ctx ends.
func Run(ctx context.Context, cfg Config) (Saved, error) {
	if cfg.GitHubURL == "" {
		cfg.GitHubURL = DefaultGitHubURL
	}
	if cfg.Client == nil {
		cfg.Client = github.NewClient(nil)
	}
	if cfg.CredentialsDir == "" {
		return Saved{}, fmt.Errorf("credentials directory is required")
	}
	if cfg.Open == nil {
		return Saved{}, fmt.Errorf("a browser opener is required")
	}
	if err := cfg.Options.Validate(); err != nil {
		return Saved{}, err
	}

	state, err := randomState()
	if err != nil {
		return Saved{}, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return Saved{}, fmt.Errorf("listen on a loopback port: %w", err)
	}
	local := "http://" + listener.Addr().String()
	manifestJSON, err := Build(cfg.Options, local+"/callback")
	if err != nil {
		return Saved{}, err
	}
	action, err := newAppURL(cfg.GitHubURL, cfg.Options.Org, state)
	if err != nil {
		return Saved{}, err
	}

	f := &flow{
		cfg:      cfg,
		ctx:      ctx,
		state:    state,
		action:   action,
		manifest: string(manifestJSON),
		done:     make(chan outcome, 1),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", f.start)
	mux.HandleFunc("GET /callback", f.callback)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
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
	if err := cfg.Open(local + "/"); err != nil {
		slog.Warn("could not open the browser; open the printed URL by hand", "url", local+"/", "error", err)
	}

	select {
	case o := <-f.done:
		return o.saved, o.err
	case err := <-serveErr:
		return Saved{}, fmt.Errorf("serve the GitHub App setup page at %s: %w", local, err)
	case <-ctx.Done():
		return Saved{}, fmt.Errorf("waiting for GitHub to create the App: %w", ctx.Err())
	}
}

func randomState() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate state: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// flow serves one run's two pages.
type flow struct {
	cfg      Config
	ctx      context.Context
	state    string
	action   string
	manifest string
	done     chan outcome

	mu       sync.Mutex
	finished bool
}

// start posts the manifest to GitHub from the user's browser.
func (f *flow) start(w http.ResponseWriter, _ *http.Request) {
	render(w, http.StatusOK, startPage, struct {
		Action, Manifest, Name string
	}{f.action, f.manifest, f.cfg.Options.Name})
}

// callback receives GitHub's redirect after the user clicks Create.
func (f *flow) callback(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	if subtle.ConstantTimeCompare([]byte(query.Get("state")), []byte(f.state)) != 1 {
		slog.Warn("ignored a GitHub App setup callback whose state does not match this run", "address", r.Host)
		renderMessage(w, http.StatusBadRequest, "This link does not belong to the setup running in your terminal",
			"Start over from the terminal.")
		return
	}
	code := query.Get("code")
	if code == "" {
		slog.Warn("GitHub App setup callback arrived without a code", "address", r.Host)
		renderMessage(w, http.StatusBadRequest, "GitHub did not send back a code",
			"Go back to GitHub and click Create GitHub App.")
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.finished {
		slog.Info("GitHub App setup callback arrived after the setup finished", "address", r.Host)
		renderMessage(w, http.StatusConflict, "This setup has already finished", "See the terminal for the result.")
		return
	}
	f.finished = true

	saved, err := f.complete(code)
	if err != nil {
		renderMessage(w, http.StatusBadGateway, "SchemaBot could not finish setting up the App",
			"See the terminal for what happened and what to do next.")
		f.done <- outcome{err: err}
		return
	}
	http.Redirect(w, r, saved.App.InstallURL(), http.StatusSeeOther)
	f.done <- outcome{saved: saved}
}

// complete trades the one-time code for the App's credentials and saves them.
// Once GitHub has created the App, a failure here leaves an App on GitHub
// whose credentials SchemaBot does not have, so each error says how to
// recover.
func (f *flow) complete(code string) (Saved, error) {
	ctx, cancel := context.WithTimeout(f.ctx, exchangeTimeout)
	defer cancel()
	appConfig, _, err := f.cfg.Client.Apps.CompleteAppManifest(ctx, code)
	if err != nil {
		return Saved{}, fmt.Errorf("exchange GitHub's one-time code for the App's credentials: %w; "+
			"GitHub may have created the App without SchemaBot receiving its keys: delete it from your GitHub App settings and run this again", err)
	}
	saved, err := Save(f.cfg.CredentialsDir, appConfig)
	if errors.Is(err, errAppIncomplete) {
		return Saved{}, fmt.Errorf("%w; delete the App from your GitHub App settings and run this again", err)
	}
	if err != nil {
		app, appErr := appFromConfig(appConfig)
		if appErr != nil {
			return Saved{}, fmt.Errorf("save the App's credentials: %w", err)
		}
		return Saved{}, fmt.Errorf("GitHub created App %s but its credentials could not be saved: %w; "+
			"generate a new private key and webhook secret at %s", app.Slug, err, app.SettingsURL(f.cfg.GitHubURL))
	}
	return saved, nil
}

func render(w http.ResponseWriter, status int, page *template.Template, data any) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := page.Execute(w, data); err != nil {
		slog.Warn("render GitHub App setup page", "page", page.Name(), "error", err)
	}
}

func renderMessage(w http.ResponseWriter, status int, title, detail string) {
	render(w, status, messagePage, struct{ Title, Detail string }{title, detail})
}

var startPage = template.Must(template.New("start").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Create the SchemaBot GitHub App</title></head>
<body>
<form method="post" action="{{.Action}}">
<input type="hidden" name="manifest" value="{{.Manifest}}">
<p>Taking you to GitHub to create <strong>{{.Name}}</strong>.</p>
<button type="submit">Continue to GitHub</button>
</form>
<script>document.forms[0].submit()</script>
</body></html>
`))

var messagePage = template.Must(template.New("message").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>{{.Title}}</title></head>
<body><h1>{{.Title}}</h1><p>{{.Detail}}</p></body></html>
`))

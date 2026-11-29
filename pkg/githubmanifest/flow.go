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
	// Exchanging, when set, is called once GitHub has created the App and
	// the run starts saving its credentials. Interrupting the process from
	// here on strands the App's keys, so the CLI asks the user to wait.
	Exchanging func() error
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
	action, err := newAppURL(cfg.GitHubURL, cfg.Options.Org, state)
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
		if closeErr := listener.Close(); closeErr != nil {
			slog.Warn("close the GitHub App setup listener", "address", local, "error", closeErr)
		}
		return Saved{}, err
	}

	f := &flow{
		cfg:        cfg,
		ctx:        ctx,
		host:       listener.Addr().String(),
		state:      state,
		startToken: startToken,
		action:     action,
		manifest:   string(manifestJSON),
		done:       make(chan outcome, 1),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /start/{token}", f.start)
	mux.HandleFunc("GET /callback", f.callback)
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

	select {
	case o := <-f.done:
		return o.saved, o.err
	case err := <-serveErr:
		return Saved{}, fmt.Errorf("serve the GitHub App setup page at %s: %w", local, err)
	case <-ctx.Done():
		if !f.claim() {
			// A callback got there first and is finishing: by now GitHub has
			// created the App, so report what happened to its credentials
			// rather than an interruption that hides them.
			o := <-f.done
			return o.saved, o.err
		}
		return Saved{}, fmt.Errorf("waiting for GitHub to create the App: %w", ctx.Err())
	}
}

func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate a random token: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// flow serves one run's two pages.
type flow struct {
	cfg        Config
	ctx        context.Context
	host       string
	state      string
	startToken string
	action     string
	manifest   string
	done       chan outcome

	mu      sync.Mutex
	claimed bool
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
			renderMessage(w, http.StatusMisdirectedRequest, "This address is not the setup running in your terminal",
				"Open the URL the terminal printed.")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// start posts the manifest to GitHub from the user's browser.
func (f *flow) start(w http.ResponseWriter, r *http.Request) {
	if subtle.ConstantTimeCompare([]byte(r.PathValue("token")), []byte(f.startToken)) != 1 {
		slog.Warn("refused a GitHub App setup page request without this run's token", "address", f.host)
		http.NotFound(w, r)
		return
	}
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

	if !f.claim() {
		slog.Info("GitHub App setup callback arrived after the setup finished or stopped", "address", r.Host)
		renderMessage(w, http.StatusConflict, "This setup has already finished or stopped", "See the terminal for the result.")
		return
	}

	if f.cfg.Exchanging != nil {
		if err := f.cfg.Exchanging(); err != nil {
			slog.Warn("could not tell the user the App's credentials are being saved", "address", r.Host, "error", err)
		}
	}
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
// recover. It finishes even if the run is interrupted meanwhile: the code
// is single use, so abandoning the exchange would strand the App's keys.
func (f *flow) complete(code string) (Saved, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), exchangeTimeout)
	defer cancel()
	appConfig, _, err := f.cfg.Client.Apps.CompleteAppManifest(ctx, code)
	if err != nil {
		return Saved{}, fmt.Errorf("exchange GitHub's one-time code for the App's credentials: %s; "+
			"GitHub may have created the App without SchemaBot receiving its keys: delete it from your GitHub App settings and run this again", exchangeFailure(err))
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

package githubmanifest

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// flowDeadline bounds one run of the flow in a test.
const flowDeadline = 30 * time.Second

var (
	formAction    = regexp.MustCompile(`<form method="post" action="([^"]+)">`)
	formManifest  = regexp.MustCompile(`name="manifest" value="([^"]+)"`)
	noRedirects   = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	conversionURL = regexp.MustCompile(`^/app-manifests/([^/]+)/conversions$`)
)

// fakeGitHub answers the manifest conversion the way GitHub does once the user
// has clicked Create: 201 with the App's credentials for the expected code.
func fakeGitHub(t *testing.T, code string) (*github.Client, *atomic.Int32) {
	t.Helper()
	return fakeGitHubWithHook(t, code, func() {})
}

// fakeGitHubWithHook is fakeGitHub that calls hook before it answers.
func fakeGitHubWithHook(t *testing.T, code string, hook func()) (*github.Client, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		hook()
		m := conversionURL.FindStringSubmatch(r.URL.Path)
		if r.Method != http.MethodPost || m == nil || m[1] != code {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		assert.NoError(t, json.NewEncoder(w).Encode(testAppConfig()))
	}))
	t.Cleanup(srv.Close)
	client, err := github.NewClient(github.WithHTTPClient(srv.Client()), github.WithURLs(new(srv.URL+"/"), nil))
	require.NoError(t, err)
	return client, &calls
}

// loadStartPage loads the local page and returns where its form posts and the
// manifest it carries.
func loadStartPage(t *testing.T, local string) (action *url.URL, m manifest) {
	t.Helper()
	body, _ := get(t, local, http.StatusOK)
	actionMatch := formAction.FindStringSubmatch(body)
	require.NotNil(t, actionMatch, body)
	action, err := url.Parse(html.UnescapeString(actionMatch[1]))
	require.NoError(t, err)
	manifestMatch := formManifest.FindStringSubmatch(body)
	require.NotNil(t, manifestMatch, body)
	require.NoError(t, json.Unmarshal([]byte(html.UnescapeString(manifestMatch[1])), &m))
	return action, m
}

// get requests target without following redirects, requires wantStatus, and
// returns the body and the Location header.
func get(t *testing.T, target string, wantStatus int) (body, location string) {
	t.Helper()
	return getWithHost(t, target, "", wantStatus)
}

// getWithHost is get with the Host header set to host, when it is not empty.
func getWithHost(t *testing.T, target, host string, wantStatus int) (body, location string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodGet, target, nil)
	require.NoError(t, err)
	if host != "" {
		req.Host = host
	}
	resp, err := (&http.Client{CheckRedirect: noRedirects, Timeout: flowDeadline}).Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, wantStatus, resp.StatusCode, string(data))
	return string(data), resp.Header.Get("Location")
}

// A user runs the flow, their browser posts the manifest to GitHub, they click
// Create, and GitHub redirects back with a one-time code: SchemaBot trades the
// code for the App's credentials, saves them, and sends the browser on to the
// App's installation page. Once the user installs the App, GitHub redirects
// back again, and the run confirms the installation before it reports it.
func TestRunCreatesAppAndSavesCredentials(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	root := filepath.Join(t.TempDir(), "credentials")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	exchanged, installing := 0, 0
	installDone := make(chan struct{})
	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme", Org: "acme-corp"},
		Client:         client,
		CredentialsDir: root,
		Exchanging: func() error {
			exchanged++
			return nil
		},
		Installing: func() error {
			installing++
			return nil
		},
		VerifyInstallation: verifyOnly(42, Installation{ID: 42, Account: "acme-corp", AccountIsOrg: true, Repos: []string{"acme-corp/api", "acme-corp/web"}}),
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			assert.Equal(t, "/organizations/acme-corp/settings/apps/new", action.Path)
			assert.Equal(t, "schemabot-acme", m.Name)
			assert.Equal(t, origin(t, local)+"/callback", m.RedirectURL)
			assert.True(t, strings.HasPrefix(m.SetupURL, origin(t, local)+"/installed/"), m.SetupURL)
			assert.Greater(t, len(m.SetupURL), len(origin(t, local)+"/installed/"), "the setup URL carries this run's token")

			// An install redirect before the App exists is turned away.
			get(t, m.SetupURL+"?installation_id=42&setup_action=install", http.StatusConflict)

			// GitHub redirects back to the manifest's redirect URL with the
			// state it was given.
			callback := m.RedirectURL + "?" + url.Values{
				"code": {"one-time-code"}, "state": {action.Query().Get("state")},
			}.Encode()
			_, location := get(t, callback, http.StatusSeeOther)
			assert.Equal(t, "https://github.com/apps/schemabot-acme/installations/new", location)

			// After the install, GitHub redirects to the setup URL. An
			// installation GitHub does not confirm for this App is refused.
			go func() {
				defer close(installDone)
				install := func(id string, want int) string {
					req, err := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodGet,
						m.SetupURL+"?installation_id="+id+"&setup_action=install", nil)
					if !assert.NoError(t, err) {
						return ""
					}
					resp, err := (&http.Client{Timeout: flowDeadline}).Do(req)
					if !assert.NoError(t, err) {
						return ""
					}
					defer resp.Body.Close()
					assert.Equal(t, want, resp.StatusCode)
					body, err := io.ReadAll(resp.Body)
					assert.NoError(t, err)
					return string(body)
				}
				install("7", http.StatusBadGateway)
				install("not-a-number", http.StatusBadRequest)
				body := install("42", http.StatusOK)
				assert.Contains(t, body, "SchemaBot is connected")
				assert.Contains(t, body, "Watching 2 repositories")
				assert.Contains(t, body, "acme-corp/api, acme-corp/web")
			}()
			return nil
		},
	})
	require.NoError(t, err)
	<-installDone
	assert.Equal(t, 1, exchanged, "the user is told once that the credentials are being saved")
	assert.Equal(t, 1, installing, "the user is told once that the run waits for the install")
	assert.Equal(t, int64(123456), saved.App.ID)
	assert.Equal(t, filepath.Join(root, "github-app-schemabot-acme", "private-key.pem"), saved.PrivateKey)
	key, err := os.ReadFile(saved.PrivateKey)
	require.NoError(t, err)
	assert.Contains(t, string(key), "BEGIN RSA PRIVATE KEY")
	require.NotNil(t, saved.Installation)
	assert.Equal(t, Installation{ID: 42, Account: "acme-corp", AccountIsOrg: true, Repos: []string{"acme-corp/api", "acme-corp/web"}}, *saved.Installation)
}

// A user who may not install the App on their organization asks an owner to
// approve it instead: the run ends with the request noted and the credentials
// saved, since the install happens later on GitHub.
func TestRunNotesAnInstallRequest(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	requestDone := make(chan struct{})
	saved, err := Run(ctx, Config{
		Options:            Options{Name: "schemabot-acme", Org: "acme-corp"},
		Client:             client,
		CredentialsDir:     filepath.Join(t.TempDir(), "credentials"),
		VerifyInstallation: verifyOnly(0, Installation{}),
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			// Without this run's token in the path, the callback is refused.
			get(t, origin(t, local)+"/installed?setup_action=request", http.StatusNotFound)
			get(t, origin(t, local)+"/installed/wrong-token?setup_action=request", http.StatusNotFound)
			go func() {
				defer close(requestDone)
				body, _ := getAsync(t, m.SetupURL+"?setup_action=request", http.StatusOK)
				assert.Contains(t, body, "Waiting for an organization owner")
				assert.NotContains(t, body, `<main class="done">`, "nothing is installed yet")
			}()
			return nil
		},
	})
	require.NoError(t, err)
	<-requestDone
	require.NotNil(t, saved.Installation)
	assert.True(t, saved.Installation.Requested)
}

// Once the credentials are saved, ending the run before the user installs
// the App returns them without an installation instead of an error.
func TestRunReturnsCredentialsWhenStoppedBeforeInstall(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		Installing: func() error {
			cancel()
			return nil
		},
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			return nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "schemabot-acme", saved.App.Slug)
	assert.Nil(t, saved.Installation)
}

// verifyOnly confirms installation id as inst and refuses any other, the way
// GitHub answers only for the App's own installations.
func verifyOnly(id int64, inst Installation) func(context.Context, Saved, int64) (Installation, error) {
	return func(_ context.Context, _ Saved, got int64) (Installation, error) {
		if got != id {
			return Installation{}, fmt.Errorf("installation %d is not this App's", got)
		}
		return inst, nil
	}
}

// getAsync is get for use off the test goroutine: it checks with assert, so
// a failure is reported without stopping the goroutine with require.
func getAsync(t *testing.T, target string, wantStatus int) (body string, ok bool) {
	req, err := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodGet, target, nil)
	if !assert.NoError(t, err) {
		return "", false
	}
	resp, err := (&http.Client{CheckRedirect: noRedirects, Timeout: flowDeadline}).Do(req)
	if !assert.NoError(t, err) {
		return "", false
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if !assert.NoError(t, err) {
		return "", false
	}
	return string(data), assert.Equal(t, wantStatus, resp.StatusCode)
}

// A redirect that does not carry this run's state is turned away without
// touching GitHub, and the run keeps waiting for the real one.
func TestRunIgnoresCallbackWithForeignState(t *testing.T) {
	client, calls := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		Installing: func() error {
			cancel()
			return nil
		},
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			get(t, m.RedirectURL+"?code=one-time-code&state=forged", http.StatusBadRequest)
			get(t, m.RedirectURL+"?state="+action.Query().Get("state"), http.StatusBadRequest)
			assert.Equal(t, int32(0), calls.Load(), "a rejected callback never reaches GitHub")

			get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			return nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "schemabot-acme", saved.App.Slug)
}

// When GitHub refuses the code (it is single use and expires after an hour),
// the run fails with what to do next and saves nothing.
func TestRunFailsWhenGitHubRefusesCode(t *testing.T) {
	client, _ := fakeGitHub(t, "the-real-code")
	root := filepath.Join(t.TempDir(), "credentials")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	_, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: root,
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			get(t, m.RedirectURL+"?code=expired-code&state="+action.Query().Get("state"), http.StatusBadGateway)
			return nil
		},
	})
	require.ErrorContains(t, err, "delete it from your GitHub App settings and run this again")
	assert.NotContains(t, err.Error(), "expired-code", "the error never prints the one-time code")
	_, statErr := os.Stat(filepath.Join(root, "github-app-schemabot-acme"))
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}

// A run nobody completes ends when its context does.
func TestRunStopsWhenContextEnds(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithCancel(t.Context())

	_, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: t.TempDir(),
		Open: func(string) error {
			cancel()
			return nil
		},
	})
	require.ErrorIs(t, err, context.Canceled)
}

func origin(t *testing.T, local string) string {
	t.Helper()
	u, err := url.Parse(local)
	require.NoError(t, err)
	return u.Scheme + "://" + u.Host
}

// The start page carries the run's state, so only the URL the terminal
// printed serves it, and neither page answers a request addressed to another
// host, as a page rebinding its hostname to the loopback address would send.
func TestRunServesOnlyThePrintedURLOnTheLoopbackHost(t *testing.T) {
	client, calls := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		Installing: func() error {
			cancel()
			return nil
		},
		Open: func(local string) error {
			base := origin(t, local)
			get(t, base+"/", http.StatusNotFound)
			get(t, base+"/start/guess", http.StatusNotFound)
			getWithHost(t, local, "attacker.example:80", http.StatusMisdirectedRequest)

			action, m := loadStartPage(t, local)
			callback := m.RedirectURL + "?code=one-time-code&state=" + action.Query().Get("state")
			getWithHost(t, callback, "attacker.example:80", http.StatusMisdirectedRequest)
			assert.Equal(t, int32(0), calls.Load(), "a refused request never reaches GitHub")

			get(t, callback, http.StatusSeeOther)
			return nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "schemabot-acme", saved.App.Slug)
}

// When the run is interrupted after GitHub has redirected back, the exchange
// still finishes and the run reports the saved credentials: the code is
// single use, so abandoning it would strand the App's keys.
func TestRunFinishesCallbackThatBeganBeforeInterrupt(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()
	exchanging := make(chan struct{})
	release := make(chan struct{})
	client, _ := fakeGitHubWithHook(t, "one-time-code", func() {
		close(exchanging)
		<-release
	})

	var callbackDone chan struct{}
	installing := 0
	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		Installing: func() error {
			installing++
			return nil
		},
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			callback := m.RedirectURL + "?code=one-time-code&state=" + action.Query().Get("state")
			callbackDone = make(chan struct{})
			// require must not fail the test from this goroutine, so the
			// callback is checked with assert.
			go func() {
				defer close(callbackDone)
				req, err := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodGet, callback, nil)
				if !assert.NoError(t, err) {
					return
				}
				resp, err := (&http.Client{CheckRedirect: noRedirects, Timeout: flowDeadline}).Do(req)
				if !assert.NoError(t, err) {
					return
				}
				defer resp.Body.Close()
				assert.Equal(t, http.StatusSeeOther, resp.StatusCode)
			}()
			<-exchanging
			cancel()
			close(release)
			return nil
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(123456), saved.App.ID)
	assert.Nil(t, saved.Installation)
	assert.Zero(t, installing, "an interrupted run does not ask the user to wait for the install")
	<-callbackDone
}

// GitHub can redirect back for an installation that is suspended, or without
// saying which installation it made. Each page says what to do, and the
// suspended one keeps its promise: once the install is unsuspended, reloading
// the page finishes the run.
func TestRunAsksToReloadASuspendedInstall(t *testing.T) {
	client, _ := fakeGitHub(t, "one-time-code")
	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()

	var verified atomic.Int32
	installDone := make(chan struct{})
	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		VerifyInstallation: func(_ context.Context, _ Saved, id int64) (Installation, error) {
			if verified.Add(1) == 1 {
				return Installation{}, fmt.Errorf("installation %d: %w", id, ErrInstallationSuspended)
			}
			return Installation{ID: id, Account: "acme-corp", AccountIsOrg: true, AllRepos: true}, nil
		},
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			go func() {
				defer close(installDone)
				body, _ := getAsync(t, m.SetupURL+"?setup_action=install", http.StatusBadRequest)
				assert.Contains(t, body, "GitHub did not say where SchemaBot was installed")
				body, _ = getAsync(t, m.SetupURL+"?installation_id=42&setup_action=install", http.StatusConflict)
				assert.Contains(t, body, "SchemaBot is installed but suspended")
				assert.Contains(t, body, "reload this page")
				body, _ = getAsync(t, m.SetupURL+"?installation_id=42&setup_action=install", http.StatusOK)
				assert.Contains(t, body, "SchemaBot is connected")
			}()
			return nil
		},
	})
	require.NoError(t, err)
	<-installDone
	assert.Equal(t, int32(2), verified.Load())
	require.NotNil(t, saved.Installation)
	assert.Equal(t, int64(42), saved.Installation.ID)
}

// Without an injected verifier, the run confirms the install with the GitHub
// API the client points at, signing as the App it just created.
func TestRunConfirmsTheInstallWithGitHub(t *testing.T) {
	cfg := testAppConfig()
	cfg.PEM = new(string(realKeyPEM(t)))
	api := installationAPI(t, fakeInstall{selection: "selected", total: 2})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m := conversionURL.FindStringSubmatch(r.URL.Path); m != nil && r.Method == http.MethodPost && m[1] == "one-time-code" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			assert.NoError(t, json.NewEncoder(w).Encode(cfg))
			return
		}
		api(w, r)
	}))
	t.Cleanup(srv.Close)
	client, err := github.NewClient(github.WithHTTPClient(srv.Client()), github.WithURLs(new(srv.URL+"/"), nil))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), flowDeadline)
	defer cancel()
	installDone := make(chan struct{})
	saved, err := Run(ctx, Config{
		Options:        Options{Name: "schemabot-acme"},
		Client:         client,
		CredentialsDir: filepath.Join(t.TempDir(), "credentials"),
		Open: func(local string) error {
			action, m := loadStartPage(t, local)
			get(t, m.RedirectURL+"?code=one-time-code&state="+action.Query().Get("state"), http.StatusSeeOther)
			go func() {
				defer close(installDone)
				body, _ := getAsync(t, m.SetupURL+"?installation_id=42&setup_action=install", http.StatusOK)
				assert.Contains(t, body, "acme-corp/api, acme-corp/web")
			}()
			return nil
		},
	})
	require.NoError(t, err)
	<-installDone
	require.NotNil(t, saved.Installation)
	assert.Equal(t, Installation{ID: 42, Account: "acme-corp", AccountIsOrg: true, Repos: []string{"acme-corp/api", "acme-corp/web"}, RepoCount: 2}, *saved.Installation)
}

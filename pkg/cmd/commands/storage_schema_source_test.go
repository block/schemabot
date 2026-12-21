package commands

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cmdclient "github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/schema"
)

// mysqlDialect answers the dialect resolver without a database or a server,
// for the cases where resolving it is not what is under test.
func mysqlDialect() (schema.Dialect, error) { return schema.DialectMySQL, nil }

// Exactly one release is named. Naming both is refused rather than resolved by
// precedence, and naming neither is refused rather than resolved by default: a
// report whose desired side the operator did not choose is the one report that
// can be read as the opposite of what it says.
func TestStorageSchemaSourceFlags_ValidateSource(t *testing.T) {
	require.NoError(t, (&storageSchemaSourceFlags{SchemaDir: "./schema/mysql"}).validateSource())
	require.NoError(t, (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: defaultStorageSchemaRepo}).validateSource())
	require.NoError(t, (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/mirror"}).validateSource())

	unnamed := (&storageSchemaSourceFlags{}).validateSource()
	require.Error(t, unnamed, "the desired schema has no default")
	assert.Contains(t, unnamed.Error(), "missing flags")
	assert.Contains(t, unnamed.Error(), "--release")
	assert.Contains(t, unnamed.Error(), "--schema-dir")

	err := (&storageSchemaSourceFlags{SchemaDir: "./schema/mysql", Release: "v1.4.0"}).validateSource()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--release and --schema-dir can't be used together")

	err = (&storageSchemaSourceFlags{Repo: "example/mirror"}).validateSource()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--release-repo only applies with --release",
		"the flag left on the line is named rather than reported as a missing selector")

	err = (&storageSchemaSourceFlags{SchemaDir: "./schema/mysql", Repo: "example/mirror"}).validateSource()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--release-repo only applies with --release")

	// The flag carries no parser default, so typing the default value is still
	// typing the flag. Defaulting it in the parser would make the two
	// indistinguishable here and quietly accept the very combination above.
	err = (&storageSchemaSourceFlags{SchemaDir: "./schema/mysql", Repo: defaultStorageSchemaRepo}).validateSource()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--release-repo only applies with --release")
}

// A token never travels in plaintext, including on a redirect. In a real chain
// a token-carrying plaintext hop cannot arise, because leaving the first
// origin withholds the token first (see
// TestRefuseInsecureRedirect_DowngradeWithTokenInARealChain); the policy is
// called here with no chain so its backstop refusal is pinned on its own.
func TestRefuseInsecureRedirect(t *testing.T) {
	withToken := func(rawURL string) *http.Request {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rawURL, nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+"not-a-real-token")
		return request
	}

	planning := refuseInsecureRedirect(false)

	err := planning(withToken("http://api.example/repos"), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "refusing a redirect to http://api.example")
	assert.Contains(t, err.Error(), "the token would follow it in plaintext")

	require.NoError(t, planning(withToken("https://api.example/repos"), nil))

	// Without a token there is nothing to protect on the wire, so a plaintext
	// mirror is left alone — it is how a public release is fetched with no
	// credentials at all. The hop is still said out loud: the warning on the
	// configured base URL cannot speak for a host a redirect chose, and the
	// files arrive over this channel rather than that one.
	anonymous, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://api.example/repos", nil)
	require.NoError(t, err)
	stderr := captureStderr(t, func() {
		require.NoError(t, planning(anonymous, nil))
	})
	assert.Contains(t, stderr, "read from http://api.example over plaintext")

	// A hop that stays on https carries no such warning, so the one above
	// means the downgrade rather than the redirect.
	secure, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://api.example/repos", nil)
	require.NoError(t, err)
	assert.Empty(t, captureStderr(t, func() {
		require.NoError(t, planning(secure, nil))
	}))

	var chain []*http.Request
	for range maxStorageSchemaRedirects {
		chain = append(chain, anonymous)
	}
	err = planning(anonymous, chain)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stopped after 10 redirects")

	// A convergence holds every hop to the rule its configured base URL was
	// held to. Checking only the URL the operator typed would leave the policy
	// bypassable by the remote end: an https base that redirects to plaintext
	// supplies the DDL that runs against SchemaBot's own storage, over a
	// channel anything on the path can rewrite.
	converging := refuseInsecureRedirect(true)
	err = converging(anonymous, nil)
	require.Error(t, err, "a plaintext hop must fail a convergence closed, not warn it")
	assert.Contains(t, err.Error(), "refusing to converge a release redirected to http://api.example")

	// The carve-out is the same one the base URL gets: a mirror on the
	// loopback interface has no network path for anything to sit on.
	loopback, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:8080/repos", nil)
	require.NoError(t, err)
	require.NoError(t, converging(loopback, nil), "a loopback hop has no network path to protect")
	require.NoError(t, converging(secure, nil))
}

// A token-carrying fetch redirected from https to http on the same host leaves
// the origin, so the hop goes without the token and is then held to the
// plaintext rule an anonymous hop gets: a plan follows it with both warnings,
// and a convergence refuses it without claiming the request continues.
func TestRefuseInsecureRedirect_DowngradeWithTokenInARealChain(t *testing.T) {
	withToken := func(rawURL string) *http.Request {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rawURL, nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+releaseFetchToken)
		return request
	}
	first := withToken("https://api.example/repos/example/schemabot/contents/pkg")

	downgrade := withToken("http://api.example/repos/example/schemabot/contents/pkg")
	var err error
	stderr := captureStderr(t, func() {
		err = refuseInsecureRedirect(false)(downgrade, []*http.Request{first})
	})
	require.NoError(t, err, "a plan follows the downgrade, without the token")
	assert.Empty(t, downgrade.Header.Get("Authorization"))
	assert.Contains(t, stderr, "read from http://api.example over plaintext")
	assert.Contains(t, stderr, "Warning: not sending the auth token for https://api.example:443 to redirect target http://api.example:80 because the redirect chain has left that origin. The request continues unauthenticated.\n")

	downgrade = withToken("http://api.example/repos/example/schemabot/contents/pkg")
	stderr = captureStderr(t, func() {
		err = refuseInsecureRedirect(true)(downgrade, []*http.Request{first})
	})
	require.ErrorContains(t, err, "refusing to converge a release redirected to http://api.example")
	assert.NotContains(t, stderr, "The request continues unauthenticated", "a refused hop sends nothing, so nothing continues")
}

// A fetch whose token is withheld from a redirect says so on stderr, naming
// both origins, so a 401 from the second server is explainable; a fetch that
// never carried a token has nothing to warn about.
func TestReleaseFetch_WarnsWhenTokenWithheld(t *testing.T) {
	destination := newAuthRecorder(t, httptest.NewServer, answerSchemaFile(t))
	source := newAuthRecorder(t, httptest.NewServer, redirectTo(func() string { return destination.URL }))
	sourceURL, err := url.Parse(source.URL)
	require.NoError(t, err)
	destinationURL, err := url.Parse(destination.URL)
	require.NoError(t, err)

	var fetchErr error
	stderr := captureStderr(t, func() {
		fetchErr = fetchReleasePathWithToken(t, releaseFetchClient(false), source.URL)
	})
	require.NoError(t, fetchErr)
	assert.Equal(t, "Warning: not sending the auth token for "+cmdclient.RequestOrigin(sourceURL)+
		" to redirect target "+cmdclient.RequestOrigin(destinationURL)+
		" because the redirect chain has left that origin. The request continues unauthenticated.\n", stderr)

	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")
	stderr = captureStderr(t, func() {
		_, fetchErr = getReleaseContents(t.Context(), releaseFetchClient(false), "example/schemabot", "v1.4.0", "pkg/schema/mysql/applies.sql", "application/vnd.github.raw")
	})
	require.NoError(t, fetchErr)
	assert.Empty(t, stderr, "an anonymous fetch has no token to withhold")
}

// releaseFetchToken is the token the redirect tests fetch with.
const releaseFetchToken = "fetch-token"

// fetchReleasePathWithToken reads one release path through client from base,
// carrying releaseFetchToken, the way a plan reads one schema file.
func fetchReleasePathWithToken(t *testing.T, client *http.Client, base string) error {
	t.Helper()
	t.Setenv("GITHUB_API_URL", base)
	t.Setenv("GITHUB_TOKEN", releaseFetchToken)
	_, err := getReleaseContents(t.Context(), client, "example/schemabot", "v1.4.0", "pkg/schema/mysql/applies.sql", "application/vnd.github.raw")
	return err
}

// authRecorder is a server that records the Authorization header of the last
// request it answered, and whether it answered one at all.
type authRecorder struct {
	*httptest.Server
	reached bool
	auth    string
}

// newAuthRecorder starts a server that records each request's Authorization
// header and then hands the request to next, which writes the response.
func newAuthRecorder(t *testing.T, newServer func(http.Handler) *httptest.Server, next http.HandlerFunc) *authRecorder {
	t.Helper()
	recorder := &authRecorder{}
	recorder.Server = newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder.reached = true
		recorder.auth = r.Header.Get("Authorization")
		next(w, r)
	}))
	t.Cleanup(recorder.Close)
	return recorder
}

// answerSchemaFile answers with a schema file body.
func answerSchemaFile(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, err := w.Write([]byte("CREATE TABLE `applies` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)"))
		assert.NoError(t, err)
	}
}

// redirectTo answers every request with a 307 to target()+the request's path,
// so the redirected request keeps its method.
func redirectTo(target func() string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target()+r.URL.Path, http.StatusTemporaryRedirect)
	}
}

// A repository host that redirects a read to another path on itself is still
// the server the token was sent to, so the redirected read arrives
// authenticated.
func TestReleaseFetch_KeepsTokenOnSameOriginRedirect(t *testing.T) {
	var movedAuth string
	server := newAuthRecorder(t, httptest.NewServer, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/repos/") {
			http.Redirect(w, r, "/moved"+r.URL.Path, http.StatusTemporaryRedirect)
			return
		}
		movedAuth = r.Header.Get("Authorization")
		answerSchemaFile(t)(w, r)
	})

	require.NoError(t, fetchReleasePathWithToken(t, releaseFetchClient(false), server.URL))
	assert.Equal(t, "Bearer "+releaseFetchToken, movedAuth)
}

// A repository host that redirects a read to a server on another origin hands
// the request to a server the token was not sent to. The redirect is followed,
// so a public file still arrives, but the second server never sees the token.
// Another port of the same hostname and an https to http downgrade both leave
// the origin, and net/http keeps the header across both, so only the redirect
// policy withholds it.
func TestReleaseFetch_WithholdsTokenFromAnotherOrigin(t *testing.T) {
	for _, tc := range []struct {
		name      string
		newSource func(http.Handler) *httptest.Server
		// target renders the URL the source redirects to, given the
		// destination server's own URL.
		target func(destination string) string
	}{
		{
			name:      "another port",
			newSource: httptest.NewServer,
			target:    func(destination string) string { return destination },
		},
		{
			// Two servers cannot share a port, so the downgrade also
			// changes the port; the scheme alone already leaves the origin.
			name:      "https to http",
			newSource: httptest.NewTLSServer,
			target:    func(destination string) string { return destination },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := newAuthRecorder(t, httptest.NewServer, answerSchemaFile(t))
			source := newAuthRecorder(t, tc.newSource, redirectTo(func() string { return tc.target(destination.URL) }))
			client := releaseFetchClient(false)
			client.Transport = source.Client().Transport

			require.NoError(t, fetchReleasePathWithToken(t, client, source.URL))
			assert.Equal(t, "Bearer "+releaseFetchToken, source.auth, "the server the token was sent to receives it")
			assert.True(t, destination.reached, "the redirect is followed")
			assert.Empty(t, destination.auth, "a server on another origin never receives the token")
		})
	}
}

// A repository host that redirects a read to one of its own subdomains, on the
// same scheme and port, hands the request to another host. net/http keeps the
// header across a redirect to a subdomain, so only the redirect policy keeps
// the token from it; a redirect to an unrelated hostname would not test the
// policy, because net/http drops the header for that itself. The test server's
// client routes example.com and its subdomains to the server, so both hosts
// are served by it and told apart by the Host header.
func TestReleaseFetch_WithholdsTokenFromAnotherHost(t *testing.T) {
	var mu sync.Mutex
	authByHost := map[string]string{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		authByHost[r.Host] = r.Header.Get("Authorization")
		mu.Unlock()
		if r.Host == "example.com" {
			http.Redirect(w, r, "https://uploads.example.com"+r.URL.Path, http.StatusTemporaryRedirect)
			return
		}
		answerSchemaFile(t)(w, r)
	}))
	t.Cleanup(server.Close)
	client := releaseFetchClient(false)
	client.Transport = server.Client().Transport

	require.NoError(t, fetchReleasePathWithToken(t, client, "https://example.com"))
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, map[string]string{
		"example.com":         "Bearer " + releaseFetchToken,
		"uploads.example.com": "",
	}, authByHost, "the redirect reaches the other host, and only the host the token was sent to receives it")
}

// A chain that leaves the origin and comes back stays unauthenticated: the
// request arriving back at the first origin was shaped by a server the token
// was never sent to.
func TestReleaseFetch_WithholdsTokenAfterChainLeavesOrigin(t *testing.T) {
	var source *authRecorder
	detour := newAuthRecorder(t, httptest.NewServer, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, source.URL+"/back"+r.URL.Path, http.StatusTemporaryRedirect)
	})
	source = newAuthRecorder(t, httptest.NewServer, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/back/") {
			answerSchemaFile(t)(w, r)
			return
		}
		http.Redirect(w, r, detour.URL+r.URL.Path, http.StatusTemporaryRedirect)
	})

	require.NoError(t, fetchReleasePathWithToken(t, releaseFetchClient(false), source.URL))
	assert.Empty(t, detour.auth, "the detour is on another origin")
	assert.Empty(t, source.auth, "the hop back to the first origin follows a detour, so it carries no token")
}

// A subdomain is another origin. net/http keeps the header across a redirect
// to a subdomain of the first host; the policy removes it. A redirect that
// spells the first origin's default port explicitly is the same origin and
// keeps it. The policy is exercised directly, so the requests can name hosts
// and ports no test server listens on.
func TestRefuseInsecureRedirect_WithholdsTokenFromSubdomain(t *testing.T) {
	withToken := func(rawURL string) *http.Request {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rawURL, nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+releaseFetchToken)
		return request
	}
	first := withToken("https://api.example/repos/example/schemabot/contents/pkg")
	policy := refuseInsecureRedirect(false)

	subdomain := withToken("https://uploads.api.example/repos/example/schemabot/contents/pkg")
	require.NoError(t, policy(subdomain, []*http.Request{first}))
	assert.Empty(t, subdomain.Header.Get("Authorization"))

	samePort := withToken("https://API.example:443/repos/example/schemabot/contents/pkg")
	require.NoError(t, policy(samePort, []*http.Request{first}))
	assert.Equal(t, "Bearer "+releaseFetchToken, samePort.Header.Get("Authorization"))
}

// A command that names no release asks the target about its own embedded
// schema: resolving reads nothing, fetches nothing, and needs no dialect. An
// convergence that names no release is the caller that does this — the schema a convergence runs
// is then the answering binary's own, so it is asked rather than handed a copy.
func TestStorageSchemaSourceFlags_ResolveTargetsOwnSchema(t *testing.T) {
	desired, err := (&storageSchemaSourceFlags{}).resolve(t.Context(), func() (schema.Dialect, error) {
		t.Fatal("the dialect must not be resolved for the answering binary's own schema")
		return "", nil
	}, false)
	require.NoError(t, err)
	assert.Nil(t, desired, "a nil source is the answering binary's own embedded schema")
}

// A directory of .sql files is read as given, and the report attributes the
// answer to the directory by path — an operator running two diffs from two
// checkouts has to be able to tell the answers apart.
func TestStorageSchemaFromDirectory(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "applies.sql"),
		[]byte("CREATE TABLE `applies` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "checks.sql"),
		[]byte("CREATE TABLE `checks` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "README.md"), []byte("not schema"), 0o600))

	desired, err := (&storageSchemaSourceFlags{SchemaDir: dir}).resolve(t.Context(), mysqlDialect, false)
	require.NoError(t, err)
	require.NotNil(t, desired)
	assert.Equal(t, fmt.Sprintf("the schema files in %s", dir), desired.Description)
	assert.Len(t, desired.Files, 2, "only .sql files are schema")
	assert.Contains(t, desired.Files["applies.sql"], "CREATE TABLE `applies`")
	assert.NotContains(t, desired.Files, "README.md")
}

// A directory with no .sql files is refused. A diff against an empty schema
// would propose dropping every existing storage table, which reads as a
// storage database that needs destroying rather than as a mistyped path.
func TestStorageSchemaFromDirectory_RefusesEmptyDirectory(t *testing.T) {
	_, err := (&storageSchemaSourceFlags{SchemaDir: t.TempDir()}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no .sql files in --schema-dir")
	assert.Contains(t, err.Error(), "one .sql file per storage table")
}

// Pointing one level too high is the likeliest mistake, so the refusal names
// the per-dialect directories that are actually there rather than restating
// that the path was wrong.
func TestStorageSchemaFromDirectory_NamesDialectSubdirectories(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, string(schema.DialectMySQL)), 0o750))
	require.NoError(t, os.Mkdir(filepath.Join(dir, string(schema.DialectPostgres)), 0o750))

	_, err := (&storageSchemaSourceFlags{SchemaDir: dir}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), filepath.Join(dir, "mysql"))
	assert.Contains(t, err.Error(), filepath.Join(dir, "postgres"))
}

// A missing directory fails naming the path, rather than resolving to an empty
// schema.
func TestStorageSchemaFromDirectory_RefusesMissingDirectory(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "not-a-checkout")
	_, err := (&storageSchemaSourceFlags{SchemaDir: missing}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), missing)
}

// releaseSchemaServer stands in for the repository API: it serves a listing for
// the dialect's schema directory and the raw contents of each file, and records
// the refs it was asked for so a test can assert the tag was honored.
func releaseSchemaServer(t *testing.T, directory string, files map[string]string) (*httptest.Server, *[]string) {
	t.Helper()
	refs := make([]string, 0, len(files)+1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refs = append(refs, r.URL.Query().Get("ref"))
		prefix := "/repos/example/schemabot/contents/"
		path := strings.TrimPrefix(r.URL.Path, prefix)
		if path == directory {
			entries := make([]string, 0, len(files))
			for name := range files {
				entries = append(entries, fmt.Sprintf(`{"name":%q,"path":%q,"type":"file"}`, name, directory+"/"+name))
			}
			entries = append(entries, fmt.Sprintf(`{"name":"nested","path":%q,"type":"dir"}`, directory+"/nested"))
			_, err := fmt.Fprintf(w, "[%s]", strings.Join(entries, ","))
			assert.NoError(t, err)
			return
		}
		content, ok := files[strings.TrimPrefix(path, directory+"/")]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, err := w.Write([]byte(content))
		assert.NoError(t, err)
	}))
	t.Cleanup(server.Close)
	t.Setenv("GITHUB_API_URL", server.URL)
	return server, &refs
}

// A release's schema comes from the files at that tag, for the dialect the live
// storage runs — the same directory that release's binary embedded. The report
// attributes the answer to the release, never to the binary that answered.
func TestStorageSchemaFromRelease(t *testing.T) {
	_, refs := releaseSchemaServer(t, "pkg/schema/mysql", map[string]string{
		"applies.sql": "CREATE TABLE `applies` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)",
		"checks.sql":  "CREATE TABLE `checks` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)",
	})

	flags := &storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/schemabot"}
	desired, err := flags.resolve(t.Context(), mysqlDialect, false)
	require.NoError(t, err)
	require.NotNil(t, desired)
	assert.Equal(t, "the schema files of release v1.4.0 in example/schemabot", desired.Description)
	assert.Len(t, desired.Files, 2, "the listing's directory entry is not a schema file")
	assert.Contains(t, desired.Files["checks.sql"], "CREATE TABLE `checks`")
	for _, ref := range *refs {
		assert.Equal(t, "v1.4.0", ref, "every read is pinned to the tag that was asked for")
	}
}

// The dialect decides which of a release's schema directories to read, so a
// PostgreSQL storage is never diffed against MySQL DDL that happened to be
// published alongside it.
func TestStorageSchemaFromRelease_FetchesTheStorageDialectsFiles(t *testing.T) {
	releaseSchemaServer(t, "pkg/schema/postgres", map[string]string{
		"applies.sql": `CREATE TABLE "applies" (id bigserial PRIMARY KEY)`,
	})

	flags := &storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/schemabot"}
	desired, err := flags.resolve(t.Context(), func() (schema.Dialect, error) { return schema.DialectPostgres, nil }, false)
	require.NoError(t, err)
	require.NotNil(t, desired)
	assert.Contains(t, desired.Files["applies.sql"], `CREATE TABLE "applies"`)

	_, err = flags.resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err, "the MySQL directory is not published by this fixture")
	assert.Contains(t, err.Error(), "pkg/schema/mysql")
}

// A tag that does not exist is an error naming the tag. The one answer it must
// never produce is an empty schema, which diffs as "every storage table is
// surplus".
func TestStorageSchemaFromRelease_RefusesUnknownTag(t *testing.T) {
	releaseSchemaServer(t, "pkg/schema/mysql", map[string]string{})

	_, err := (&storageSchemaSourceFlags{Release: "v9.9.9", Repo: "example/schemabot"}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "v9.9.9")
	assert.Contains(t, err.Error(), "no .sql files")
}

// A repository the caller cannot read names the token to set and the offline
// alternative, because both are decisions the operator makes at the terminal
// mid-deploy.
func TestStorageSchemaFromRelease_RefusalNamesTheRemedy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(server.Close)
	t.Setenv("GITHUB_API_URL", server.URL)

	_, err := (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/private"}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "GITHUB_TOKEN")
	assert.Contains(t, err.Error(), "--schema-dir")
}

// GitHub reports a repository the caller may not read as missing, so the 404
// remediation has to name the token as well as the tag. An operator whose only
// problem is an unset GITHUB_TOKEN would otherwise spend a deploy window
// re-checking a tag that was never wrong.
func TestStorageSchemaFromRelease_NotFoundNamesTheTokenToo(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	t.Setenv("GITHUB_API_URL", server.URL)

	_, err := (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/private"}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "check the tag spelling")
	assert.Contains(t, err.Error(), "GITHUB_TOKEN")
}

// A rate limit and a permission failure arrive as the same status, and only the
// headers separate them. They get different remediations because they have
// different fixes: an operator told to re-issue a token mid-deploy will retry
// with a new one and be refused again, while waiting or authenticating for the
// larger budget is what actually clears it.
func TestStorageSchemaFromRelease_RateLimitIsNotAPermissionFailure(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		headers map[string]string
	}{
		{"primary limit spent", http.StatusForbidden, map[string]string{"X-RateLimit-Remaining": "0"}},
		{"secondary limit", http.StatusTooManyRequests, map[string]string{"Retry-After": "60"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for key, value := range tc.headers {
					w.Header().Set(key, value)
				}
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(server.Close)
			t.Setenv("GITHUB_API_URL", server.URL)

			_, err := (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/schemabot"}).resolve(t.Context(), mysqlDialect, false)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "rate-limited")
			assert.Contains(t, err.Error(), "--schema-dir")
			assert.NotContains(t, err.Error(), "not allowed to read",
				"a spent budget is not a permission the operator can grant")
		})
	}
}

// A permission failure with budget left is still a permission failure: the
// remediation is the token, not the wait.
func TestStorageSchemaFromRelease_PermissionFailureWithBudgetLeft(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "4999")
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(server.Close)
	t.Setenv("GITHUB_API_URL", server.URL)

	_, err := (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/private"}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not allowed to read")
	assert.NotContains(t, err.Error(), "rate-limited")
}

// The fetch is authorized when a token is available, so a private mirror works
// without a flag of its own.
func TestStorageSchemaFromRelease_SendsTheToken(t *testing.T) {
	var authorization string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		_, err := w.Write([]byte(`[]`))
		assert.NoError(t, err)
	}))
	t.Cleanup(server.Close)
	t.Setenv("GITHUB_API_URL", server.URL)
	t.Setenv("GITHUB_TOKEN", "fetch-token")

	_, err := (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/private"}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err, "an empty listing is still refused")
	assert.Equal(t, "Bearer fetch-token", authorization)
}

// A token is never sent to a plaintext host that is not loopback. $GITHUB_API_URL
// is whatever the operator's environment set — a mirror, an enterprise host, a
// proxy — and a bearer credential on an http:// path is readable by anyone on
// it, so the fetch is refused before the request is made rather than after the
// token is on the wire.
func TestStorageSchemaRelease_RefusesTokenOverPlaintext(t *testing.T) {
	t.Setenv("GITHUB_API_URL", "http://ghe.example")
	t.Setenv("GITHUB_TOKEN", "fetch-token")

	_, err := (&storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/private"}).resolve(t.Context(), mysqlDialect, false)
	require.Error(t, err)
	assert.ErrorIs(t, err, cmdclient.ErrInsecureTokenTransport)
	assert.Contains(t, err.Error(), "GITHUB_API_URL is http://ghe.example")
	assert.Contains(t, err.Error(), "unset GITHUB_TOKEN and GH_TOKEN")
}

// An unauthenticated fetch over plaintext is allowed and said out loud. There
// is no token to leak, and a plaintext mirror is a legitimate thing to point
// $GITHUB_API_URL at — but the desired side of the diff then arrives over a
// channel anyone on the path can rewrite, and a report built on a rewritten
// schema reads exactly like a real one.
//
// The warning is exercised where it is decided rather than through a fetch:
// an off-box hostname would make this a live DNS lookup and a dial, which the
// unit layer does not do, and a resolver that wildcards unknown names would
// hang it for the whole fetch budget. The call site is covered by
// TestStorageSchemaRelease_QuietOnLoopback, which fetches for real and asserts
// the warning stays off.
func TestStorageSchemaRelease_WarnsOnPlaintextWithoutAToken(t *testing.T) {
	t.Setenv("GITHUB_API_URL", "http://ghe.example")
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")

	stderr := captureStderr(t, func() {
		_, err := (&storageSchemaSourceFlags{Release: "v1.4.0"}).resolve(t.Context(), mysqlDialect, false)
		require.Error(t, err, "the host does not answer; the warning does not stand in for that")
	})
	assert.Contains(t, stderr, "read from http://ghe.example over plaintext")
	assert.Contains(t, stderr, "treat this report as unverified")
}

// A token turns the same host into a refusal at the request that would carry
// it, so the warning does not also fire: an operator told "treat this as
// unverified" about a fetch that never happened is being told about the wrong
// thing.
func TestStorageSchemaRelease_QuietOnPlaintextWithAToken(t *testing.T) {
	t.Setenv("GITHUB_API_URL", "http://ghe.example")
	t.Setenv("GITHUB_TOKEN", "fetch-token")

	stderr := captureStderr(t, func() {
		_, err := (&storageSchemaSourceFlags{Release: "v1.4.0"}).resolve(t.Context(), mysqlDialect, false)
		require.Error(t, err, "a token over plaintext is refused at the request, so nothing is fetched")
	})
	assert.Empty(t, stderr)
}

// A convergence over that same plaintext path is refused instead of warned.
// What a rewrite costs a diff is a misleading report; what it costs a
// convergence is the storage database, since whatever DDL arrives is what runs
// against it — and it arrives having parsed exactly as a real schema would, so
// nothing further along has anything to catch. The refusal lands before the
// fetch, and names both ways out.
func TestStorageSchemaRelease_RefusesToConvergePlaintextRelease(t *testing.T) {
	t.Setenv("GITHUB_API_URL", "http://ghe.example")
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")

	stderr := captureStderr(t, func() {
		_, err := (&storageSchemaSourceFlags{Release: "v1.4.0"}).resolve(t.Context(), mysqlDialect, true)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "refusing to converge a release read from http://ghe.example over plaintext")
		assert.Contains(t, err.Error(), "--schema-dir")
		assert.NotContains(t, err.Error(), "no such host", "the refusal lands before the fetch, not after it fails")
	})
	assert.Empty(t, stderr, "a convergence is refused, so there is nothing to warn about")
}

// The convergence refusal follows the same definition of an insecure host as
// everything else here, so a mirror on this machine converges: an operator
// fetching a release from loopback has no network path for anything to sit on.
func TestStorageSchemaRelease_ConvergesFromLoopbackMirror(t *testing.T) {
	_, refs := releaseSchemaServer(t, "pkg/schema/mysql", map[string]string{
		"applies.sql": "CREATE TABLE `applies` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)",
	})
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")

	flags := &storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/schemabot"}
	source, err := flags.resolve(t.Context(), mysqlDialect, true)
	require.NoError(t, err)
	require.NotNil(t, source)
	assert.Contains(t, source.Files, "applies.sql")
	assert.NotEmpty(t, *refs, "the fetch really ran")
}

// The warning follows the token refusal's definition of an insecure host, so a
// loopback mirror — which every test in this file runs against — does not
// carry it. There is no network path for anything to sit on.
func TestStorageSchemaRelease_QuietOnLoopback(t *testing.T) {
	_, refs := releaseSchemaServer(t, "pkg/schema/mysql", map[string]string{
		"applies.sql": "CREATE TABLE `applies` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)",
	})
	t.Setenv("GITHUB_TOKEN", "")
	t.Setenv("GH_TOKEN", "")

	stderr := captureStderr(t, func() {
		flags := &storageSchemaSourceFlags{Release: "v1.4.0", Repo: "example/schemabot"}
		source, err := flags.resolve(t.Context(), mysqlDialect, false)
		require.NoError(t, err)
		require.NotNil(t, source)
	})
	assert.Empty(t, stderr, "a loopback mirror is not a plaintext network path")
	assert.NotEmpty(t, *refs, "the fetch really ran")
}

// A repository and a path are both multi-segment, and their separators are
// structure rather than content: escaping them would point every fetch at a
// path that does not exist. A segment carrying a character the path grammar
// reserves is still encoded.
func TestEscapePathSegments(t *testing.T) {
	assert.Equal(t, "block/schemabot", escapePathSegments("block/schemabot"),
		"an owner/name repository keeps its separator")
	assert.Equal(t, "pkg/schema/mysql", escapePathSegments("pkg/schema/mysql"),
		"a directory path keeps its separators")
	assert.Equal(t, "block/schema%20bot", escapePathSegments("block/schema bot"),
		"a reserved character inside one segment is encoded")
	assert.Equal(t, "", escapePathSegments(""))
}

// Naming no schema is allowed where the command has a meaning for it — a
// convergence of the answering binary's own — while the combinations that are
// wrong on either command are still refused. The two checks are separate so
// the apply can take the first without taking the requirement the diff has.
func TestStorageSchemaSourceFlags_ValidateSourceCombination(t *testing.T) {
	require.NoError(t, (&storageSchemaSourceFlags{}).validateSourceCombination(),
		"naming nothing is a convergence of the answering binary's own schema, not an error")
	require.NoError(t, (&storageSchemaSourceFlags{Release: "v1.4.0"}).validateSourceCombination())
	require.NoError(t, (&storageSchemaSourceFlags{SchemaDir: "./schema/mysql"}).validateSourceCombination())

	both := (&storageSchemaSourceFlags{Release: "v1.4.0", SchemaDir: "./schema/mysql"}).validateSourceCombination()
	require.Error(t, both)
	assert.Contains(t, both.Error(), "--release and --schema-dir can't be used together")

	orphanRepo := (&storageSchemaSourceFlags{Repo: "example/mirror"}).validateSourceCombination()
	require.Error(t, orphanRepo)
	assert.Contains(t, orphanRepo.Error(), "--release-repo only applies with --release")
}

// namedSource reports the selector the operator used, which is what decides
// whether the convergence is of a schema the answering binary vouched for.
func TestStorageSchemaSourceFlags_NamedSource(t *testing.T) {
	assert.Empty(t, (&storageSchemaSourceFlags{}).namedSource())
	assert.Empty(t, (&storageSchemaSourceFlags{Release: "   "}).namedSource(),
		"whitespace names no release")
	assert.Equal(t, "--release", (&storageSchemaSourceFlags{Release: "v1.4.0"}).namedSource())
	assert.Equal(t, "--schema-dir", (&storageSchemaSourceFlags{SchemaDir: "./schema/mysql"}).namedSource())
}

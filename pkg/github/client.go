// Package github provides a GitHub API client for SchemaBot webhook integration.
// It uses GitHub App authentication via ghinstallation to manage PR comments,
// check runs, and fetch repository content.
package github

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/schema"
	"github.com/bradleyfalzon/ghinstallation/v2"
	gh "github.com/google/go-github/v93/github"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

// schemaDiscoveryConcurrency bounds the parallel per-namespace directory
// listings and symlink resolutions during schema discovery, matching the
// concurrency used when fetching file contents.
const schemaDiscoveryConcurrency = 10

// GitHubClientFactory creates installation-scoped GitHub clients.
// Production uses *Client (JWT auth via ghinstallation); tests use a fake with httptest.
type GitHubClientFactory interface {
	ForInstallation(installationID int64) (*InstallationClient, error)
	// InstallationIDForRepo resolves the App's installation id for a repo,
	// needed for repo-level webhook deliveries that carry no installation id.
	InstallationIDForRepo(ctx context.Context, repo string) (int64, error)
}

// Client handles GitHub App-level operations and creates per-installation clients.
type Client struct {
	appID      int64
	privateKey []byte
	logger     *slog.Logger

	// appSlug is the GitHub App's slug, fetched from GitHub at startup
	// (best-effort — may be empty if the initial fetch failed). It is
	// stored as atomic.Pointer[string] so concurrent ForInstallation and
	// InstallationClient.isOwnAppSlug calls observe consistent values
	// without holding a lock on the hot read path. The pointer is non-nil
	// after NewClient returns (holds the empty string if the fetch failed).
	appSlug atomic.Pointer[string]

	// trustedCheckAppSlugs lists sibling SchemaBot GitHub App slugs whose
	// Check Runs this deployment trusts in addition to its own App. Static
	// configuration set at construction; never mutated afterwards.
	trustedCheckAppSlugs []string

	// configDirHints supplies the configured schema directories used by
	// config discovery as probe targets when GitHub truncates the repository
	// tree and a whole-repo scan is impossible. Static configuration set at
	// construction; never mutated afterwards. Nil when the embedder has no
	// directory configuration to offer.
	configDirHints ConfigDirHints

	// listenOnlyRepos names the repositories whose GitHub writes the
	// installation transport refuses to send. Static configuration set at
	// construction; never mutated afterwards. Nil when every repository may
	// be written to.
	listenOnlyRepos ListenOnlyRepos

	// quotaReserve is the number of core REST requests each installation
	// holds back for check runs and other merge-gating work: once GitHub
	// reports no more than this many remaining, schema file and tree reads are
	// refused with ErrGitHubQuotaReserved until the quota resets. Zero
	// disables the reserve. Static configuration set at construction; never
	// mutated afterwards.
	quotaReserve int64

	// appTransportBase is the transport requests signed with the App JWT go
	// out on (the slug fetch, installation lookups, the installation list).
	// Nil means githubTransport; WithAppTransport sets it, and tests set
	// it to answer without GitHub.
	appTransportBase http.RoundTripper

	// slugFetchMu serialises slug-fetch attempts so concurrent
	// ForInstallation callers do not thundering-herd retry on startup
	// failure. lastSlugAttempt is read+written only under this mutex.
	slugFetchMu     sync.Mutex
	lastSlugAttempt time.Time

	// installations caches per-installation clients keyed by installationID
	// so the underlying http.Client, gh.Client, and
	// ghinstallation transport (and its installation-token cache) are
	// reused across webhook deliveries instead of being reconstructed on
	// every call.
	installationsMu sync.Mutex
	installations   map[int64]*InstallationClient

	// appClientOnce builds appClient, the go-github client that signs its
	// requests with the App JWT (the slug fetch, installation lookups, the
	// installation list), once per Client so those calls share one transport.
	// appClientErr holds the construction error, which only an unusable
	// private key produces and which retrying cannot fix.
	appClientOnce sync.Once
	appClient     *gh.Client
	appClientErr  error

	// ownerInstallations caches the App's installation id per repository
	// owner, keyed by the owner's lowercased login, resolved via the App JWT.
	// Repo-level webhook deliveries (unlike App-installed webhook deliveries)
	// carry no installation id in the payload, so repo-webhook dispatch and
	// the webhook reconciler must look it up. A GitHub App has at most one
	// installation per account, so every repository of one owner shares the
	// id, and one lookup serves them all however many repositories are
	// configured. ownerInstallationLookups collapses concurrent misses for one
	// owner into a single lookup.
	ownerInstallationsMu     sync.Mutex
	ownerInstallations       map[string]int64
	ownerInstallationLookups singleflight.Group

	// checkStatusSingleflight coalesces concurrent GetPRCheckStatuses
	// calls for the same (repo, sha) into a single upstream request via
	// singleflight. Shared across every InstallationClient this factory
	// produces so concurrent webhook deliveries and command bursts
	// targeting the same commit collapse to one shared GitHub read even
	// though each delivery may spawn a fresh InstallationClient.
	// Deliberately not a TTL cache: check status is mutable for a SHA
	// (reruns, late-arriving checks, branch-protection adding required
	// checks), so any memoisation window would risk converting a
	// now-failing gate into a passing one.
	checkStatusSingleflight *CheckStatusSingleflight
}

// ClientOption configures optional Client behavior at construction.
type ClientOption func(*Client)

// WithTrustedCheckAppSlugs configures the GitHub App slugs of sibling
// SchemaBot deployments whose Check Runs this deployment trusts in addition
// to its own App. Cross-deployment gates (such as the prior-environment
// promotion gate) accept Check Runs created by these Apps.
func WithTrustedCheckAppSlugs(slugs []string) ClientOption {
	return func(c *Client) {
		c.trustedCheckAppSlugs = slugs
	}
}

// WithAppTransport sets the transport that requests signed with the App
// JWT go out on, such as the delivery log reads. Nil keeps
// githubTransport.
func WithAppTransport(transport http.RoundTripper) ClientOption {
	return func(c *Client) {
		c.appTransportBase = transport
	}
}

// ConfigDirHints supplies the server-configured schema directories that
// config discovery probes when GitHub truncates the repository tree (repos
// beyond the Trees API response cap), where a whole-repo scan is impossible.
// Both methods report whether the returned directories provably cover every
// policy-valid config location for their scope; non-exhaustive hints are
// never probed, keeping discovery fail-closed.
type ConfigDirHints interface {
	// SchemaDirHintsForRepo returns the directories of every database that
	// accepts changes from repo.
	SchemaDirHintsForRepo(repo string) (dirs []string, exhaustive bool)
	// SchemaDirHintsForDatabase returns only the named database's
	// directories, for database-scoped lookups that need not pay a scan of
	// every configured directory. exhaustive is true with no directories
	// when the database does not serve the repo at all — an empty probe
	// result is then authoritative.
	SchemaDirHintsForDatabase(repo, database string) (dirs []string, exhaustive bool)
}

// WithConfigDirHints provides the configured schema directories that may serve
// a given repo. Config discovery probes these directories for schemabot.yaml
// files when GitHub truncates the repository tree, where a whole-repo scan is
// impossible.
func WithConfigDirHints(hints ConfigDirHints) ClientOption {
	return func(c *Client) {
		c.configDirHints = hints
	}
}

// WithQuotaReserve holds back the given number of core REST requests per
// installation for check runs, pull request reads, comments, and other work
// that is not a schema input read. Once GitHub reports that many or fewer
// remaining, less the requests in flight, schema file, blob, and tree reads are
// refused before they are sent with an error matching ErrGitHubQuotaReserved,
// until the quota resets. Reads made under WithCheckPublicationReads are always
// sent. Zero disables the reserve.
func WithQuotaReserve(requests int64) ClientOption {
	return func(c *Client) {
		c.quotaReserve = requests
	}
}

// loadAppSlug returns the current app slug, or empty if not yet fetched.
func (c *Client) loadAppSlug() string {
	if p := c.appSlug.Load(); p != nil {
		return *p
	}
	return ""
}

// storeAppSlug atomically updates the app slug.
func (c *Client) storeAppSlug(slug string) {
	c.appSlug.Store(&slug)
}

// slugFetchRetryCooldown is how long to wait between retry attempts when the
// app slug couldn't be fetched at startup (e.g., GitHub was temporarily down).
const slugFetchRetryCooldown = 5 * time.Second

// NewClient creates a new GitHub App client.
//
// Fetches the app's slug from GitHub. If the slug can't be fetched (e.g., GitHub
// is down), the server still starts but PR applies are blocked by the check gate
// since we can't identify our own checks.
//
// The returned Client memoises the *InstallationClient it produces by
// installationID so the underlying http.Client, gh.Client, and
// ghinstallation transport (and its installation-token cache) are reused across
// webhook deliveries. It also owns a CheckStatusSingleflight that is shared
// across every InstallationClient it produces, so concurrent webhook
// deliveries and command bursts targeting the same (repo, sha) collapse to a
// single upstream GitHub read.
func NewClient(appID int64, privateKey []byte, logger *slog.Logger, opts ...ClientOption) *Client {
	c := &Client{
		appID:                   appID,
		privateKey:              privateKey,
		logger:                  logger,
		installations:           make(map[int64]*InstallationClient),
		ownerInstallations:      make(map[string]int64),
		checkStatusSingleflight: NewCheckStatusSingleflight(),
	}
	for _, opt := range opts {
		opt(c)
	}
	// Seed the atomic with the empty string so loadAppSlug never returns
	// from a nil pointer.
	c.storeAppSlug("")

	// Fetch the app slug so we can identify our own check runs.
	// Non-fatal: if GitHub is down, the server still starts but the check gate won't
	// exclude own checks (PR applies may be blocked until the slug is fetched).
	c.fetchAppSlug(context.Background())

	return c
}

// appBaseTransport returns the transport an App-JWT client sends through, with
// the same quota tracking and metrics as installation requests.
func (c *Client) appBaseTransport() http.RoundTripper {
	base := c.appTransportBase
	if base == nil {
		base = githubTransport
	}
	return newGitHubRateLimitTransport(newGitHubMetricsTransport(base, 0, c.loadAppSlug))
}

// jwtClient returns the Client's App-JWT go-github client, building it on
// first use.
// appJWTRequestTimeout bounds one request made with the App JWT.
const appJWTRequestTimeout = 10 * time.Second

func (c *Client) jwtClient() (*gh.Client, error) {
	c.appClientOnce.Do(func() {
		appTransport, err := ghinstallation.NewAppsTransport(c.appBaseTransport(), c.appID, c.privateKey)
		if err != nil {
			c.appClientErr = fmt.Errorf("create GitHub App JWT transport for app %d: %w", c.appID, err)
			return
		}
		client, err := gh.NewClient(
			gh.WithHTTPClient(&http.Client{Transport: appTransport, Timeout: appJWTRequestTimeout}),
			gh.WithDisableRateLimitCheck(),
		)
		if err != nil {
			c.appClientErr = fmt.Errorf("create GitHub App JWT client for app %d: %w", c.appID, err)
			return
		}
		c.appClient = client
	})
	return c.appClient, c.appClientErr
}

// fetchAppSlug fetches the app slug from GitHub via GET /app, bounded by ctx
// and the App client's own timeout. On failure, logs an error and leaves
// appSlug empty.
// Documented in docs/github-app-setup.md (Rotating the Private Key);
// update it in the same change.
// Its log messages are quoted there and checked by TestKeyRotationLogLinesAreDocumented.
func (c *Client) fetchAppSlug(ctx context.Context) {
	c.slugFetchMu.Lock()
	c.lastSlugAttempt = time.Now()
	c.slugFetchMu.Unlock()

	appClient, err := c.jwtClient()
	if err != nil {
		c.logger.Error("failed to create app transport for slug fetch", "error", err)
		return
	}
	app, _, err := appClient.Apps.Get(ctx, "")
	if err != nil {
		c.logger.Error("failed to fetch app slug from GitHub — check gate will not exclude own checks",
			"app_id", c.appID, "error", err)
		return
	}
	slug := app.GetSlug()
	c.storeAppSlug(slug)
	c.logger.Info("fetched GitHub App slug", "slug", slug)
}

// newInstallationBaseTransport builds the HTTP transport an installation
// client and its token exchanges send through. The rate-limit transport wraps
// the metrics transport directly, because it reads the App and installation
// identity for its cooldown telemetry from that transport.
func newInstallationBaseTransport(installationID int64, appSlug func() string) http.RoundTripper {
	return newGitHubRateLimitTransport(newGitHubMetricsTransport(githubTransport, installationID, appSlug))
}

// newInstallationTransport builds the transport an installation client sends
// API requests through. The listen-only guard wraps the installation token
// transport rather than sitting under it, so a token exchange never reaches
// the guard. A token exchange carries the context of the API request that
// triggered it, which names that request's repository, so a guard under it
// would refuse the exchange and with it every read of a listen-only
// repository.
//
// The quota reserve also wraps the installation token transport, for a
// different reason: token exchanges are App-authenticated and report the
// App's quota, not the installation's, so the reserve must only see the API
// responses above the token transport. A refused read then never mints a
// token either.
func newInstallationTransport(appID, installationID int64, privateKey []byte, appSlug func() string, listenOnlyRepos ListenOnlyRepos, quotaReserve int64) (http.RoundTripper, error) {
	installationTransport, err := ghinstallation.New(newInstallationBaseTransport(installationID, appSlug), appID, installationID, privateKey)
	if err != nil {
		return nil, fmt.Errorf("create installation transport for installation %d: %w", installationID, err)
	}
	reserved := newQuotaReserveTransport(installationTransport, quotaReserve, installationID, appSlug)
	return newListenOnlyTransport(reserved, listenOnlyRepos, installationID, appSlug), nil
}

// ForInstallation returns a GitHub client scoped to a specific installation,
// reusing the cached client for that installationID when one already exists.
// The ghinstallation library handles JWT generation, token exchange, caching,
// and refresh automatically; reusing the InstallationClient additionally
// preserves HTTP keep-alive, the ghinstallation token cache, and any shared
// per-installation state (such as PR-info cache hits) across webhook deliveries.
//
// The cached client's appSlug is refreshed on every call so a Client that
// recovers its slug after a startup failure does not strand existing
// InstallationClients with an empty slug.
func (c *Client) ForInstallation(installationID int64) (*InstallationClient, error) {
	return c.forInstallation(context.Background(), installationID)
}

// forInstallation is ForInstallation with the slug retry bound to ctx, for a
// caller that must stop promptly once its context is canceled, such as the
// quota probe on shutdown.
func (c *Client) forInstallation(ctx context.Context, installationID int64) (*InstallationClient, error) {
	// Retry slug fetch if it failed at startup (e.g., GitHub was down).
	// Rate-limited to once per 5 seconds to avoid hammering GitHub during
	// an outage while still recovering quickly once it's back.
	if c.loadAppSlug() == "" {
		c.slugFetchMu.Lock()
		shouldRetry := time.Since(c.lastSlugAttempt) > slugFetchRetryCooldown
		c.slugFetchMu.Unlock()
		if shouldRetry {
			c.logger.Info("app slug not yet fetched, retrying")
			c.fetchAppSlug(ctx)
		}
		if c.loadAppSlug() == "" {
			c.logger.Error("app slug unavailable — check gate will block PR applies if own checks are not passing")
		}
	}

	slug := c.loadAppSlug()

	c.installationsMu.Lock()
	defer c.installationsMu.Unlock()

	if existing, ok := c.installations[installationID]; ok {
		// Refresh the cached client's slug snapshot atomically so a slug
		// recovery during the lifetime of this process propagates to
		// clients constructed before recovery — without racing concurrent
		// isOwnAppSlug reads on the same InstallationClient.
		existing.storeAppSlug(slug)
		return existing, nil
	}

	installationTransport, err := newInstallationTransport(c.appID, installationID, c.privateKey, c.loadAppSlug, c.listenOnlyRepos, c.quotaReserve)
	if err != nil {
		return nil, err
	}
	httpc := &http.Client{Transport: installationTransport, Timeout: 30 * time.Second}
	ghClient, err := gh.NewClient(gh.WithHTTPClient(httpc), gh.WithDisableRateLimitCheck())
	if err != nil {
		return nil, fmt.Errorf("create GitHub client for installation %d: %w", installationID, err)
	}
	ic := &InstallationClient{
		client:                  ghClient,
		logger:                  c.logger,
		installationID:          installationID,
		trustedCheckAppSlugs:    c.trustedCheckAppSlugs,
		configDirHints:          c.configDirHints,
		checkStatusSingleflight: c.checkStatusSingleflight,
		treeLevels:              newTreeLevelCache(),
		prETags:                 newPRETagCache(),
		blobs:                   newBlobContentCache(),
		configBlobs:             newConfigBlobIndex(),
	}
	ic.storeAppSlug(slug)
	c.installations[installationID] = ic
	c.logger.Info("constructed installation client",
		"installation_id", installationID, "app_slug", slug, "quota_reserve", c.quotaReserve)
	return ic, nil
}

// InstallationIDForRepo resolves this App's installation id for repo (in
// "owner/name" form) via the App JWT. Repo-level webhook deliveries carry no
// installation id in the payload — only App-installed webhook deliveries do —
// so repo-webhook dispatch and the webhook reconciler use this to obtain the
// id needed to mint an installation client for API calls.
//
// The id is cached per owner, so the first repository of an owner pays the
// lookup and every later one is answered from memory. A cached answer does not
// confirm the App's installation covers repo: on an installation limited to
// selected repositories, a repository outside the selection gets the owner's
// id and fails on its first installation-scoped call instead, with a 404. A
// caller that must tell "the App is not installed on this repository" apart
// from other failures through ErrAppNotInstalled needs a Client whose cache
// has not seen the owner.
func (c *Client) InstallationIDForRepo(ctx context.Context, repo string) (int64, error) {
	owner, name := splitRepo(repo)
	if owner == "" || name == "" {
		return 0, fmt.Errorf("resolve installation for %q: repository must be in owner/name form", repo)
	}
	ownerKey := strings.ToLower(owner)
	if id, ok := c.cachedOwnerInstallation(ownerKey); ok {
		return id, nil
	}

	// The shared lookup runs on a context detached from this caller's
	// cancellation and bounded by the App client's own timeout, so a caller
	// that gives up cannot fail the other callers waiting on the same owner.
	results := c.ownerInstallationLookups.DoChan(ownerKey, func() (any, error) {
		// A lookup that finished while this caller waited to enter the
		// flight has already cached the owner.
		if id, ok := c.cachedOwnerInstallation(ownerKey); ok {
			return ownerInstallationLookup{repo: repo, id: id, ownerWide: true}, nil
		}
		lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), appJWTRequestTimeout)
		defer cancel()
		return c.lookUpRepoInstallation(lookupCtx, repo, owner, name)
	})
	var result singleflight.Result
	select {
	case result = <-results:
	case <-ctx.Done():
		return 0, fmt.Errorf("resolve installation for %s: %w", repo, ctx.Err())
	}
	lookup, _ := result.Val.(ownerInstallationLookup)
	if lookup.repo != repo && !sharedLookupAnswersOwner(lookup, result.Err) {
		// The shared lookup went through another repository of this owner and
		// either failed or found an installation that does not stand for the
		// whole owner. Its outcome says nothing certain about this repository,
		// so ask GitHub about this one; the answer then depends only on the
		// repository asked about.
		c.logger.Debug("shared installation lookup does not answer for the owner; looking up this repository on its own",
			"repo", repo, "owner", owner, "shared_lookup_repo", lookup.repo, "shared_lookup_error", result.Err)
		own, err := c.lookUpRepoInstallation(ctx, repo, owner, name)
		if err != nil {
			return 0, err
		}
		return own.id, nil
	}
	if result.Err != nil {
		return 0, result.Err
	}
	return lookup.id, nil
}

// sharedLookupAnswersOwner reports whether a lookup made through one
// repository also answers for the owner's other repositories: it succeeded and
// found the installation of the owner's own account.
func sharedLookupAnswersOwner(lookup ownerInstallationLookup, err error) bool {
	return err == nil && lookup.ownerWide
}

// ownerInstallationLookup is the result of one owner's installation lookup,
// naming the repository the lookup went through. ownerWide reports that the
// installation belongs to the owner's account and was cached for it, so it
// answers every repository of the owner; otherwise it answers only repo.
// suspended reports that the owner has suspended the installation, so it
// cannot mint installation tokens until it is unsuspended.
type ownerInstallationLookup struct {
	repo      string
	id        int64
	ownerWide bool
	suspended bool
}

func (c *Client) cachedOwnerInstallation(ownerKey string) (int64, bool) {
	c.ownerInstallationsMu.Lock()
	defer c.ownerInstallationsMu.Unlock()
	id, ok := c.ownerInstallations[ownerKey]
	return id, ok
}

// lookUpRepoInstallation asks GitHub for the installation covering repo and
// caches its id under the repository's owner. A failed lookup caches nothing,
// so the next repository of the owner, or the next pass, asks again.
func (c *Client) lookUpRepoInstallation(ctx context.Context, repo, owner, name string) (ownerInstallationLookup, error) {
	failed := ownerInstallationLookup{repo: repo}
	appClient, err := c.jwtClient()
	if err != nil {
		return failed, fmt.Errorf("resolve installation for %s: %w", repo, err)
	}
	installation, _, err := appClient.Apps.GetRepositoryInstallation(ctx, owner, name)
	if err != nil {
		return failed, findInstallationError(repo, err)
	}
	id := installation.GetID()
	if id == 0 {
		return failed, fmt.Errorf("find installation for %s: GitHub returned installation id 0", repo)
	}
	account := installation.GetAccount().GetLogin()
	suspended := installation.SuspendedAt != nil
	if !strings.EqualFold(account, owner) {
		// The installation belongs to an account other than the repository's
		// owner, so it cannot stand for the owner's other repositories. The id
		// still answers this repository; it is just not cached.
		c.logger.Warn("GitHub App installation for repository belongs to another account; using it for this repository without caching it for the owner",
			"repo", repo, "owner", owner, "installation_account", account, "installation_id", id)
		return ownerInstallationLookup{repo: repo, id: id, suspended: suspended}, nil
	}
	c.ownerInstallationsMu.Lock()
	if c.ownerInstallations == nil {
		c.ownerInstallations = make(map[string]int64)
	}
	previous, cached := c.ownerInstallations[strings.ToLower(owner)]
	c.ownerInstallations[strings.ToLower(owner)] = id
	c.ownerInstallationsMu.Unlock()
	if cached && previous == id {
		c.logger.Debug("GitHub App installation for repository owner is unchanged", "repo", repo, "owner", owner, "installation_id", id)
	} else {
		c.logger.Info("resolved GitHub App installation for repository owner", "repo", repo, "owner", owner, "installation_id", id, "previous_installation_id", previous)
	}
	return ownerInstallationLookup{repo: repo, id: id, ownerWide: true, suspended: suspended}, nil
}

// ErrAppNotInstalled reports that GitHub has no installation of this App
// covering the repository: GET /repos/{owner}/{repo}/installation answered
// 404. GitHub gives the same answer when the repository does not exist, since
// an App cannot see a repository it is not installed on. Either way the App can
// neither read nor publish the repository's Check Runs until it is installed.
var ErrAppNotInstalled = errors.New("GitHub App is not installed on the repository")

// findInstallationError wraps a failed installation lookup for repo. Only a 404
// from the lookup itself carries ErrAppNotInstalled; every other failure (5xx,
// rate limit, auth, transport) stays a plain error, because the App's coverage
// of the repository is then unknown rather than known to be absent.
func findInstallationError(repo string, err error) error {
	var errResp *gh.ErrorResponse
	if errors.As(err, &errResp) && errResp.Response != nil && errResp.Response.StatusCode == http.StatusNotFound {
		return fmt.Errorf("find installation for %s: %w: %w", repo, ErrAppNotInstalled, err)
	}
	return fmt.Errorf("find installation for %s: %w", repo, err)
}

// NewInstallationClient creates an InstallationClient from a pre-configured go-github client.
// Used in tests to point at httptest.Server; production uses Client.ForInstallation().
func NewInstallationClient(client *gh.Client, logger *slog.Logger) *InstallationClient {
	return NewInstallationClientWithSlug(client, logger, "")
}

// NewInstallationClientWithSlug creates an InstallationClient with an explicit
// app slug and, optionally, trusted sibling SchemaBot App slugs.
func NewInstallationClientWithSlug(client *gh.Client, logger *slog.Logger, appSlug string, trustedCheckAppSlugs ...string) *InstallationClient {
	ic := &InstallationClient{
		client:               client,
		logger:               logger,
		trustedCheckAppSlugs: trustedCheckAppSlugs,
		treeLevels:           newTreeLevelCache(),
		prETags:              newPRETagCache(),
		blobs:                newBlobContentCache(),
		configBlobs:          newConfigBlobIndex(),
	}
	ic.storeAppSlug(appSlug)
	return ic
}

// InstallationClient wraps a go-github client scoped to a specific GitHub App installation.
type InstallationClient struct {
	client *gh.Client
	logger *slog.Logger

	installationID int64

	// appSlug is the GitHub App's slug used to identify own check runs.
	// Stored as atomic.Pointer[string] because cached InstallationClients
	// are reused across webhook deliveries and ForInstallation may refresh
	// this field after a slug recovery while concurrent isOwnAppSlug reads
	// run on other goroutines.
	appSlug atomic.Pointer[string]

	// trustedCheckAppSlugs lists sibling SchemaBot GitHub App slugs whose
	// Check Runs this deployment trusts in addition to its own App. Static
	// configuration copied from the parent Client; never mutated.
	trustedCheckAppSlugs []string

	// configDirHints supplies the configured schema directories used by
	// config discovery as probe targets when GitHub truncates the repository
	// tree. Copied from the parent Client; nil when the embedder has no
	// directory configuration to offer.
	configDirHints ConfigDirHints

	// checkStatusSingleflight is owned by the parent Client factory and
	// shared across every InstallationClient it produces so concurrent
	// fetches collapse across the short-lived InstallationClients
	// spawned per webhook delivery. It delivers identity-independent
	// rows; IsSchemaBot is re-derived per call against this client's
	// appSlug snapshot, so a shared fetch delivered to N waiters with
	// different appSlug snapshots is classified correctly for each.
	// Optional: when nil, GetPRCheckStatuses bypasses the coalescer
	// (e.g. tests).
	checkStatusSingleflight *CheckStatusSingleflight

	// branchPolicyReads shares overlapping policy lookups for this API client
	// and installation. The factory reuses the client across deliveries.
	branchPolicyReads singleflight.Group
	branchPolicies    branchPolicyCache

	// treeLevels holds tree levels read by SHA across calls, so the
	// listings and comparisons a delivery repeats read each level once.
	treeLevels *treeLevelCache

	// prETags holds the ETag of each pull request read on this installation,
	// so a repeat read of an unchanged pull request is a conditional request
	// that GitHub answers with 304 without spending primary rate limit.
	prETags *prETagCache

	// blobs holds schema file content by blob SHA, so a file whose content did
	// not change is read from GitHub once per installation, however many
	// environments, plans, and pushes read it. blobReads shares one read
	// between the callers that miss on the same blob at the same time.
	blobs     *blobContentCache
	blobReads singleflight.Group

	// configBlobs records which blob each schemabot.yaml read at a commit
	// held, so FetchConfig serves a repeat read of that path at that commit
	// from blobs. configReads shares one read between the callers that miss
	// on the same path at the same commit at the same time.
	configBlobs *configBlobIndex
	configReads singleflight.Group
}

// InstallationID returns the GitHub App installation this client is scoped
// to, so callers can schedule follow-up work (e.g. a delayed aggregate
// re-fold) that must resolve a client for the same installation later.
func (ic *InstallationClient) InstallationID() int64 {
	return ic.installationID
}

// SetInstallationIDForTest scopes a client built by NewInstallationClient to
// an installation, as ForInstallation does, so tests of work scheduled for
// the same installation can see which one it is.
func (ic *InstallationClient) SetInstallationIDForTest(installationID int64) {
	ic.installationID = installationID
}

// SetConfigDirHints provides the configured schema directories that may serve
// a repo, used by config discovery when GitHub truncates the repository tree.
// Production clients receive this from the parent Client (WithConfigDirHints);
// this setter exists for directly-constructed clients (tests, library use).
func (ic *InstallationClient) SetConfigDirHints(hints ConfigDirHints) {
	ic.configDirHints = hints
}

// loadAppSlug returns the current app slug, or empty if not yet set.
func (ic *InstallationClient) loadAppSlug() string {
	if p := ic.appSlug.Load(); p != nil {
		return *p
	}
	return ""
}

// storeAppSlug atomically updates the app slug.
func (ic *InstallationClient) storeAppSlug(slug string) {
	ic.appSlug.Store(&slug)
}

const githubSecondaryRateLimitMaxSleep = 5 * time.Second

// NewRateLimitedTransport wraps base with GitHub secondary-rate-limit
// handling (bounded sleep on a 403 secondary limit), matching the transport
// every InstallationClient uses. Exposed for App-level clients built outside
// this package that must issue GitHub calls at volume without tripping the
// secondary limit.
func NewRateLimitedTransport(base http.RoundTripper) http.RoundTripper {
	return newGitHubRateLimitTransport(base)
}

// GitHub read retries are deliberately generous: transient edge failures
// (5xx, empty-body 400s, dropped connections, short rate-limit windows) can
// last several seconds, and a failed read on a webhook path surfaces to the
// user as a ❌ comment on the PR. The exponential schedule waits roughly
// fifteen seconds end to end; the caller's context deadline still bounds the
// total wait, so a short-deadline caller gives up sooner.
const (
	githubUnavailableReadRetryMaxAttempts = 6
	githubUnavailableReadRetryMaxDelay    = 20 * time.Second
)

var githubUnavailableReadRetryDelay = 500 * time.Millisecond

// SetUnavailableReadRetryDelayForTest shrinks the read-retry backoff base so
// tests that simulate GitHub failures do not wait out the production
// schedule. It returns a restore function; a test-binary init may discard it
// to keep the override for the whole run.
func SetUnavailableReadRetryDelayForTest(delay time.Duration) (restore func()) {
	original := githubUnavailableReadRetryDelay
	githubUnavailableReadRetryDelay = delay
	return func() { githubUnavailableReadRetryDelay = original }
}

func retryGitHubUnavailableRead[T any](ctx context.Context, ic *InstallationClient, metricOperation, operation string, logAttrs []any, read func(context.Context) (T, error)) (T, error) {
	var zero T
	logger := ic.logger
	for attempt := 1; attempt <= githubUnavailableReadRetryMaxAttempts; attempt++ {
		result, err := read(ctx)
		if err == nil {
			if attempt > 1 && logger != nil {
				logger.Info("GitHub read succeeded after retry",
					append(logAttrs, "operation", operation, "attempt", attempt)...)
			}
			return result, nil
		}
		if !IsUnavailableError(err) || attempt == githubUnavailableReadRetryMaxAttempts || ctx.Err() != nil {
			return zero, err
		}
		delay := githubReadRetryDelay(attempt, err)
		if logger != nil {
			logger.Warn("retrying unavailable GitHub read",
				append(logAttrs, "operation", operation, "attempt", attempt, "max_attempts", githubUnavailableReadRetryMaxAttempts, "delay", delay, "error", err)...)
		}
		if err := waitToRetryGitHubRead(ctx, ic.readWaitMetricContext(metricOperation), delay, err); err != nil {
			return zero, fmt.Errorf("wait to retry GitHub read %s: %w", operation, err)
		}
	}
	return zero, fmt.Errorf("retry GitHub read %s: exhausted attempts", operation)
}

// githubReadRetryDelay picks the wait before the next read attempt:
// exponential backoff from the base delay, raised to any rate-limit
// retry-after hint carried by the error, and capped so a long rate-limit
// window cannot stall the caller far past what its context deadline would
// allow anyway.
func githubReadRetryDelay(attempt int, err error) time.Duration {
	delay := githubUnavailableReadRetryDelay << (attempt - 1)
	if hint, ok := githubRateLimitRetryAfter(err); ok && hint > delay {
		delay = hint
	}
	return min(delay, githubUnavailableReadRetryMaxDelay)
}

// githubRateLimitRetryAfter extracts the Retry-After wait a GitHub rate
// limit carries, when present: a REST secondary rate limit, or a GraphQL 429.
func githubRateLimitRetryAfter(err error) (time.Duration, bool) {
	var abuseErr *gh.AbuseRateLimitError
	if errors.As(err, &abuseErr) && abuseErr.RetryAfter != nil {
		return *abuseErr.RetryAfter, true
	}
	var unavailable *githubUnavailableError
	if errors.As(err, &unavailable) && unavailable.retryAfter > 0 {
		return unavailable.retryAfter, true
	}
	return 0, false
}

// AppSlug returns the GitHub App slug associated with this installation
// client, when known. It is best-effort: startup can proceed before the slug
// is fetched, so callers should tolerate an empty string.
func (ic *InstallationClient) AppSlug() string {
	return ic.loadAppSlug()
}

// IsNotFoundError checks if an error is a GitHub API 404 Not Found error.
func IsNotFoundError(err error) bool {
	if ghErr, ok := errors.AsType[*gh.ErrorResponse](err); ok {
		return ghErr.Response != nil && ghErr.Response.StatusCode == http.StatusNotFound
	}
	return false
}

// InstallationTokenStatus returns the HTTP status GitHub answered with when
// the client could not mint the installation token a request needed, and
// whether the error is such a failure. A 404 means the installation no
// longer exists. A failure to reach GitHub at all carries no status and is
// classified by IsUnavailableError instead.
func InstallationTokenStatus(err error) (int, bool) {
	var tokenErr *ghinstallation.HTTPError
	if !errors.As(err, &tokenErr) || tokenErr.Response == nil {
		return 0, false
	}
	return tokenErr.Response.StatusCode, true
}

// IsRejectedRequestError reports whether GitHub answered the request with a
// client error that repeating the same request will not change: a 4xx other
// than 404, which callers handle as "gone", and other than the statuses
// isTransientGitHubStatus counts as availability failures. Rate limits are
// distinct error types and never match.
func IsRejectedRequestError(err error) bool {
	var ghErr *gh.ErrorResponse
	if !errors.As(err, &ghErr) || ghErr.Response == nil {
		return false
	}
	status := ghErr.Response.StatusCode
	if status < http.StatusBadRequest || status >= http.StatusInternalServerError {
		return false
	}
	return status != http.StatusNotFound && !isTransientGitHubStatus(ghErr)
}

// ErrGitHubUnavailable identifies GitHub API availability failures that should
// be retried once GitHub becomes reachable again.
var ErrGitHubUnavailable = errors.New("github unavailable")

type githubUnavailableError struct {
	err error
	// retryAfter is the wait GitHub asked for, when it named one.
	retryAfter time.Duration
}

func (e *githubUnavailableError) Error() string {
	return fmt.Sprintf("%s: %v", ErrGitHubUnavailable, e.err)
}

func (e *githubUnavailableError) Unwrap() error {
	return e.err
}

func (e *githubUnavailableError) Is(target error) bool {
	return target == ErrGitHubUnavailable
}

// graphQLEndpointStatusError is the error for a non-200 answer from the
// GraphQL endpoint, classified by the rules isTransientGitHubStatus applies to
// a REST answer: a 5xx, a 429, and a 400 with an empty body are GitHub being
// unavailable, so a read retries them. A 429 keeps its Retry-After wait, so
// the retry does not spend the installation's limit sooner than GitHub asked.
func graphQLEndpointStatusError(resp *http.Response) error {
	err := fmt.Errorf("GraphQL endpoint returned %s", resp.Status)
	switch {
	case resp.StatusCode >= http.StatusInternalServerError:
		return &githubUnavailableError{err: err}
	case resp.StatusCode == http.StatusTooManyRequests:
		return &githubUnavailableError{err: err, retryAfter: retryAfterHeader(resp)}
	case resp.StatusCode == http.StatusBadRequest && responseBodyIsEmpty(resp):
		return &githubUnavailableError{err: err}
	default:
		return err
	}
}

// retryAfterHeader reads a Retry-After header given in seconds. GitHub sends
// seconds; a missing or unreadable header returns zero, which leaves the
// retry on its own backoff schedule.
func retryAfterHeader(resp *http.Response) time.Duration {
	seconds, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After")))
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// responseBodyIsEmpty reports whether a response carries no body beyond
// whitespace. It reads at most a few bytes; the caller still closes the body.
func responseBodyIsEmpty(resp *http.Response) bool {
	peek, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	return err == nil && len(bytes.TrimSpace(peek)) == 0
}

// readGraphQL posts one query to the GraphQL endpoint and decodes a 200 answer
// into out. Its errors carry the same availability marking a REST read gets,
// so retryGitHubUnavailableRead retries an outage and stops on an answer. A
// connection that drops before the response or partway through its body is
// an outage too; a body that arrives whole but is not valid JSON is not.
//
// An `errors` list in a 200 answer is left to the caller and never retried:
// GitHub reports both a primary rate limit and an unanswerable query there,
// and neither clears within a read's retry window.
func (ic *InstallationClient) readGraphQL(ctx context.Context, payload []byte, out any) error {
	endpoint, err := ic.graphQLURL()
	if err != nil {
		return fmt.Errorf("build query: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build query: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := ic.client.Client().Do(req)
	if err != nil {
		return classifyGitHubAPIError(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return graphQLEndpointStatusError(resp)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decode response: %w", classifyGitHubAPIError(err))
	}
	return nil
}

// IsUnavailableError returns true when the error chain contains a GitHub API
// availability failure such as a network failure, timeout, or 5xx response.
func IsUnavailableError(err error) bool {
	return errors.Is(err, ErrGitHubUnavailable)
}

func classifyGitHubAPIError(err error) error {
	if err == nil {
		return nil
	}
	if isGitHubUnavailable(err) {
		return &githubUnavailableError{err: err}
	}
	return err
}

func isGitHubUnavailable(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if isGitHubSecondaryRateLimited(err) {
		return true
	}
	// A connection dropped before or during the answer surfaces as an
	// end-of-file error from the request or the body.
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if isTruncatedJSONBody(err) {
		return true
	}
	if isAbortedHTTP2Answer(err) {
		return true
	}

	var ghErr *gh.ErrorResponse
	if errors.As(err, &ghErr) && ghErr.Response != nil {
		return isTransientGitHubStatus(ghErr)
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

// isTruncatedJSONBody reports whether decoding failed because the response body
// ended partway through its JSON. An answer that declares no length ends
// cleanly wherever it is cut off: an HTTP/1.1 body framed only by the
// connection closing, or an HTTP/2 stream that ends early. go-github reads the
// whole body before it decodes, so the cut surfaces as a decode error rather
// than an unexpected end of file. A whole answer that is not JSON fails with a
// different syntax error and stays final.
func isTruncatedJSONBody(err error) bool {
	var syntaxErr *json.SyntaxError
	return errors.As(err, &syntaxErr) && syntaxErr.Error() == truncatedJSONMessage
}

// truncatedJSONMessage is the message encoding/json gives a body that ends
// before its JSON does. encoding/json has no typed error for this case.
const truncatedJSONMessage = "unexpected end of JSON input"

// isGitHubSecondaryRateLimited reports whether the error is a GitHub
// secondary (abuse) rate limit. Secondary limits clear within seconds, so
// they count as availability failures; the retry delay honors the server's
// Retry-After hint via githubRateLimitRetryAfter. A primary rate limit
// (*gh.RateLimitError) is deliberately not retried here: it means the
// installation's hourly budget is exhausted, the reset is typically far
// beyond any read's context deadline, and callers with durable retry
// (webhook deliveries) recover on their own schedule instead.
func isGitHubSecondaryRateLimited(err error) bool {
	var abuseErr *gh.AbuseRateLimitError
	return errors.As(err, &abuseErr)
}

// isTransientGitHubStatus classifies an HTTP error status from the GitHub
// API as an availability failure (worth retrying) or a semantic answer
// about the request (not). 5xx and 429 are availability failures. A 400
// whose body carries no error message or details is GitHub's edge
// intermittently rejecting a valid read — a real client error always says
// what was wrong with the request. 404 stays semantic: config discovery
// depends on it meaning "this path does not exist".
func isTransientGitHubStatus(ghErr *gh.ErrorResponse) bool {
	switch status := ghErr.Response.StatusCode; {
	case status >= http.StatusInternalServerError:
		return true
	case status == http.StatusTooManyRequests:
		return true
	case status == http.StatusBadRequest && ghErr.Message == "" && len(ghErr.Errors) == 0:
		return true
	default:
		return false
	}
}

// splitRepo splits "owner/repo" into owner and repo parts.
func splitRepo(repo string) (owner, repoName string) {
	parts := strings.SplitN(repo, "/", 2)
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return repo, ""
}

// CreateIssueComment posts a comment on a PR/issue. It returns the REST
// comment ID (used for edits) and the GraphQL node ID (used to minimize the
// comment when a newer one supersedes it). A failure that GitHub may clear on
// a later request (a 5xx, a timeout, a dropped connection) satisfies
// IsUnavailableError, so a caller that can retry the post knows to.
func (ic *InstallationClient) CreateIssueComment(ctx context.Context, repo string, pr int, body string) (int64, string, error) {
	owner, repoName := splitRepo(repo)
	comment, _, err := ic.client.Issues.CreateComment(ctx, owner, repoName, pr, gh.IssueCommentRequest{
		Body: body,
	})
	if err != nil {
		return 0, "", fmt.Errorf("create issue comment: %w", classifyGitHubAPIError(err))
	}
	return comment.GetID(), comment.GetNodeID(), nil
}

// GetIssueComment returns the current body of an existing PR/issue comment.
func (ic *InstallationClient) GetIssueComment(ctx context.Context, repo string, commentID int64) (string, error) {
	owner, repoName := splitRepo(repo)
	comment, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchIssueComment, "get issue comment", []any{"repo", repo, "comment_id", commentID}, func(ctx context.Context) (*gh.IssueComment, error) {
		c, _, callErr := ic.client.Issues.GetComment(ctx, owner, repoName, commentID)
		if callErr != nil {
			return nil, classifyGitHubAPIError(callErr)
		}
		return c, nil
	})
	if err != nil {
		return "", fmt.Errorf("get issue comment %d: %w", commentID, err)
	}
	return comment.GetBody(), nil
}

// EditIssueComment edits an existing PR/issue comment and returns when GitHub
// created the comment, read from the edit response at no extra request cost.
// The time is zero when the response omits it.
func (ic *InstallationClient) EditIssueComment(ctx context.Context, repo string, commentID int64, body string) (time.Time, error) {
	owner, repoName := splitRepo(repo)
	edited, _, err := ic.client.Issues.UpdateComment(ctx, owner, repoName, commentID, gh.IssueCommentRequest{
		Body: body,
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("edit issue comment: %w", err)
	}
	return edited.GetCreatedAt().Time, nil
}

// DeleteIssueComment removes an existing PR/issue comment from the timeline.
// A comment GitHub no longer has (404) counts as deleted: retirement sweeps
// retry failed deletes, and a retry after a crash — or after a human removed
// the comment first — must converge instead of failing forever.
func (ic *InstallationClient) DeleteIssueComment(ctx context.Context, repo string, commentID int64) error {
	owner, repoName := splitRepo(repo)
	resp, err := ic.client.Issues.DeleteComment(ctx, owner, repoName, commentID)
	if err != nil {
		if resp != nil && resp.StatusCode == http.StatusNotFound {
			ic.logger.Info("issue comment already gone on GitHub; treating delete as complete",
				"repo", repo, "comment_id", commentID)
			return nil
		}
		return fmt.Errorf("delete issue comment %d: %w", commentID, err)
	}
	return nil
}

// MinimizeComment collapses a PR comment in the GitHub timeline as outdated.
// The comment stays expandable — minimizing hides it from the default view
// without editing or deleting the record. GitHub exposes this only through
// the GraphQL API, so this posts a minimizeComment mutation using the node ID
// returned when the comment was created.
func (ic *InstallationClient) MinimizeComment(ctx context.Context, repo, nodeID string) error {
	payload, err := json.Marshal(map[string]any{
		"query":     `mutation($id: ID!) { minimizeComment(input: {subjectId: $id, classifier: OUTDATED}) { minimizedComment { isMinimized } } }`,
		"variables": map[string]string{"id": nodeID},
	})
	if err != nil {
		return fmt.Errorf("minimize comment %s: marshal GraphQL request: %w", nodeID, err)
	}

	ctx = withGitHubRateLimitContext(ctx, metrics.GitHubOperationGraphQLMinimizeComment, repo)
	endpoint, err := ic.graphQLURL()
	if err != nil {
		return fmt.Errorf("minimize comment %s: %w", nodeID, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("minimize comment %s: build GraphQL request: %w", nodeID, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := ic.client.Client().Do(req)
	if err != nil {
		return fmt.Errorf("minimize comment %s: %w", nodeID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("minimize comment %s: GraphQL endpoint returned %s", nodeID, resp.Status)
	}

	// GraphQL reports failures as a 200 with an errors array; a response that
	// carries neither an error nor isMinimized=true did not minimize anything.
	var result struct {
		Data struct {
			MinimizeComment struct {
				MinimizedComment struct {
					IsMinimized bool `json:"isMinimized"`
				} `json:"minimizedComment"`
			} `json:"minimizeComment"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return fmt.Errorf("minimize comment %s: decode GraphQL response: %w", nodeID, err)
	}
	if len(result.Errors) > 0 {
		return fmt.Errorf("minimize comment %s: GraphQL error: %s", nodeID, result.Errors[0].Message)
	}
	if !result.Data.MinimizeComment.MinimizedComment.IsMinimized {
		return fmt.Errorf("minimize comment %s: GitHub did not report the comment as minimized", nodeID)
	}
	return nil
}

// graphQLURL derives the GraphQL endpoint from the configured REST base URL.
// github.com serves GraphQL at /graphql on the API host, while GitHub
// Enterprise Server serves REST under /api/v3/ and GraphQL at /api/graphql on
// the same host.
func (ic *InstallationClient) graphQLURL() (string, error) {
	base, err := url.Parse(ic.client.BaseURL())
	if err != nil {
		return "", fmt.Errorf("parse GitHub REST base URL %q: %w", ic.client.BaseURL(), err)
	}
	u := url.URL{Scheme: base.Scheme, Host: base.Host, Path: "/graphql"}
	if strings.HasSuffix(base.Path, "/api/v3/") {
		u.Path = strings.TrimSuffix(base.Path, "v3/") + "graphql"
	}
	return u.String(), nil
}

// AddReactionToComment adds a reaction emoji to a comment.
func (ic *InstallationClient) AddReactionToComment(ctx context.Context, repo string, commentID int64, reaction string) error {
	owner, repoName := splitRepo(repo)
	_, _, err := ic.client.Reactions.CreateIssueCommentReaction(ctx, owner, repoName, commentID, reaction)
	if err != nil {
		return fmt.Errorf("add reaction: %w", err)
	}
	return nil
}

// PullRequestInfo holds relevant PR metadata. The base branch is carried by
// ref only: GitHub's pull.base.sha is a snapshot from PR creation, not the
// branch tip, so callers that need the current base commit must resolve
// BaseRef themselves.
type PullRequestInfo struct {
	// NativeStack distinguishes an ordinary branch-based stack from GitHub stack metadata.
	NativeStack  bool
	StackBaseRef string
	HeadRef      string
	HeadSHA      string
	BaseRef      string
	// DefaultBranch is the default branch of the repository the PR targets,
	// read from the same response as BaseRef.
	DefaultBranch string
	User          string
	labels        []string
	// State is the PR's lifecycle state as GitHub reports it: "open" or
	// "closed" (a merged PR reads as closed).
	State string
	// Merged reports whether the PR was merged. GitHub folds merged PRs into
	// State "closed", so callers that message operators differently for a
	// merged PR versus an abandoned one must consult this alongside IsClosed.
	Merged bool
	// Draft reports whether the PR is a draft. A draft PR is open, so callers
	// that refuse work on drafts must consult this alongside IsClosed.
	Draft bool
	// BaseSHA is the base branch commit GitHub recorded for the PR. GitHub
	// does not advance it as the base branch moves, so it is not the base
	// branch's tip.
	BaseSHA string
	// AuthorAssociation is how GitHub relates the PR author to the
	// repository the PR targets, such as "OWNER", "MEMBER", "COLLABORATOR",
	// "CONTRIBUTOR", or "NONE".
	AuthorAssociation string
	// HeadRepo is the owner/name of the repository the head branch lives in.
	// It differs from BaseRepo for a PR from a fork, and is empty when that
	// fork has been deleted.
	HeadRepo string
	// BaseRepo is the owner/name of the repository the PR targets.
	BaseRepo string
}

// OpenPullRequest holds the PR metadata needed for operator scans.
type OpenPullRequest struct {
	DefaultBranch string
	NativeStack   bool
	StackBaseRef  string
	Number        int
	Title         string
	HeadRef       string
	HeadSHA       string
	BaseRef       string
	User          string
	// UpdatedAt is the PR's last-activity time. The listing orders by it
	// (newest first), so a caller sweeping a time window can stop paging once
	// a page crosses the window start.
	UpdatedAt time.Time
}

// ListOpenPullRequestsPage lists one page of open pull requests in a
// repository, newest updated first. page is 1-based (0 selects the first
// page). nextPage is 0 when no further pages exist. lastPage is the final
// page number GitHub reports for the listing (0 when this page is the last),
// letting callers derive the repository's total open-PR count for progress
// denominators. Fetching one bounded page per call lets operator scans run as
// many short requests instead of one long one.
func (ic *InstallationClient) ListOpenPullRequestsPage(ctx context.Context, repo string, page, perPage int) (prs []OpenPullRequest, nextPage, lastPage int, err error) {
	owner, repoName := splitRepo(repo)
	if page <= 0 {
		page = 1
	}
	// GitHub caps page size at 100; clamp so a caller's 0/negative/oversized
	// value behaves predictably.
	if perPage <= 0 || perPage > 100 {
		perPage = 100
	}
	opts := &gh.PullRequestListOptions{
		State:     "open",
		Sort:      "updated",
		Direction: "desc",
		ListOptions: gh.ListOptions{
			PerPage: perPage,
			Page:    page,
		},
	}
	var resp *gh.Response
	ghPRs, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationListPullRequests, "list open pull requests", []any{"repo", repo, "page", page}, func(ctx context.Context) ([]*gh.PullRequest, error) {
		endpoint := fmt.Sprintf("repos/%s/%s/pulls?state=open&sort=updated&direction=desc&per_page=%d&page=%d", owner, repoName, opts.PerPage, opts.Page)
		req, reqErr := ic.client.NewRequest(ctx, http.MethodGet, endpoint, nil)
		if reqErr != nil {
			return nil, reqErr
		}
		var list []*gh.PullRequest
		listResp, listErr := ic.client.Do(req, &list)
		if listErr != nil {
			return nil, classifyGitHubAPIError(listErr)
		}
		resp = listResp
		return list, nil
	})
	if err != nil {
		return nil, 0, 0, fmt.Errorf("list open pull requests for %s page %d: %w", repo, page, err)
	}
	for _, pr := range ghPRs {
		prs = append(prs, openPullRequestFrom(pr))
	}
	if resp != nil {
		nextPage = resp.NextPage
		lastPage = resp.LastPage
	}
	return prs, nextPage, lastPage, nil
}

// FetchOpenPullRequest reads one pull request in the shape
// ListOpenPullRequestsPage returns, so a caller that already knows which PRs
// it wants reads only those instead of paging the repository. open is false
// when the PR is closed or merged.
func (ic *InstallationClient) FetchOpenPullRequest(ctx context.Context, repo string, number int) (pr OpenPullRequest, open bool, err error) {
	owner, repoName := splitRepo(repo)
	ghPR, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchPullRequest, "get pull request", []any{"repo", repo, "pr", number}, func(ctx context.Context) (*gh.PullRequest, error) {
		req, reqErr := ic.client.NewRequest(ctx, http.MethodGet, fmt.Sprintf("repos/%s/%s/pulls/%d", owner, repoName, number), nil)
		if reqErr != nil {
			return nil, reqErr
		}
		var got gh.PullRequest
		if _, getErr := ic.client.Do(req, &got); getErr != nil {
			return nil, classifyGitHubAPIError(getErr)
		}
		return &got, nil
	})
	if err != nil {
		return OpenPullRequest{}, false, fmt.Errorf("get pull request %s#%d: %w", repo, number, err)
	}
	return openPullRequestFrom(ghPR), ghPR.GetState() == "open", nil
}

// mergeQueueRefPrefix is the branch namespace GitHub's merge queue creates a
// temporary branch in for each merge group: gh-readonly-queue/<base>/pr-<n>-<sha>.
const mergeQueueRefPrefix = "heads/gh-readonly-queue/"

// MergeQueueHead is one merge group GitHub's merge queue is testing: the
// temporary branch it created and the commit required checks must pass on.
type MergeQueueHead struct {
	// Ref is the branch name without the refs/heads/ prefix.
	Ref string
	// BaseRef is the branch the merge group lands on.
	BaseRef string
	// PR is the pull request whose entry created this merge group; 0 when the
	// branch name does not carry one.
	PR      int
	HeadSHA string
}

// ListMergeQueueHeads lists the merge groups a repository's merge queues are
// testing right now, across every base branch.
//
// A gh-readonly-queue/ branch alone does not prove the merge queue made it, so
// a branch is returned only when GitHub's merge queue for its base branch has
// an entry whose head commit is the branch's commit and whose pull request is
// the one the branch name gives. A second branch pushed at an entry's commit
// under another pull request's number is left out, so a caller never reads
// that pull request's state as the queued one's. A branch whose name does
// not say which base branch it targets cannot be checked that way and is left
// out. GitHub deletes a merge group's branch once the group merges or leaves
// the queue, so every head returned is a commit the queue is still waiting on.
//
// The cost is one request for the branches, plus one merge queue read per base
// branch that has a queued group.
func (ic *InstallationClient) ListMergeQueueHeads(ctx context.Context, repo string) ([]MergeQueueHead, error) {
	owner, repoName := splitRepo(repo)
	refs, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationListMatchingRefs, "list merge queue refs", []any{"repo", repo}, func(ctx context.Context) ([]*gh.Reference, error) {
		listed, _, listErr := ic.client.Git.ListMatchingRefs(ctx, owner, repoName, mergeQueueRefPrefix)
		if listErr != nil {
			return nil, classifyGitHubAPIError(listErr)
		}
		return listed, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list merge queue refs for %s: %w", repo, err)
	}
	entryHeadsByBase := make(map[string]map[string]int)
	heads := make([]MergeQueueHead, 0, len(refs))
	for _, ref := range refs {
		head := mergeQueueHeadFrom(strings.TrimPrefix(ref.GetRef(), "refs/"), ref.GetObject().GetSHA())
		if head.BaseRef == "" {
			ic.warnMergeQueueHeadLeftOut(repo, head, "the branch name does not say which base branch it targets, so the merge queue cannot confirm it")
			continue
		}
		entryHeads, read := entryHeadsByBase[head.BaseRef]
		if !read {
			entryHeads, err = ic.mergeQueueEntryHeads(ctx, repo, head.BaseRef)
			if err != nil {
				return nil, fmt.Errorf("confirm merge queue groups for %s: %w", repo, err)
			}
			entryHeadsByBase[head.BaseRef] = entryHeads
		}
		entryPR, queued := entryHeads[head.HeadSHA]
		if !queued {
			ic.warnMergeQueueHeadLeftOut(repo, head, "no entry in the base branch's merge queue has this commit as its head")
			continue
		}
		if entryPR != head.PR {
			ic.warnMergeQueueHeadLeftOut(repo, head, fmt.Sprintf("the merge queue entry at this commit is for pull request #%d, not the one the branch name gives", entryPR))
			continue
		}
		heads = append(heads, head)
	}
	return heads, nil
}

func (ic *InstallationClient) warnMergeQueueHeadLeftOut(repo string, head MergeQueueHead, reason string) {
	if ic.logger == nil {
		return
	}
	ic.logger.Warn("merge queue head left out: SchemaBot will not report or backfill a check on it",
		"repo", repo, "ref", head.Ref, "head_sha", head.HeadSHA, "reason", reason)
}

// mergeQueueEntryHeads returns the head commit of every entry in the merge
// queue for base, mapped to the number of the pull request the entry is for (0
// when GitHub names none). It is an error, never an empty set, when GitHub
// returns no merge queue for a base branch that has queue branches, so a
// caller cannot mistake a queue it could not read for an empty one.
func (ic *InstallationClient) mergeQueueEntryHeads(ctx context.Context, repo, base string) (map[string]int, error) {
	ctx = withGitHubRateLimitContext(ctx, metrics.GitHubOperationGraphQLMergeQueueEntries, repo)
	owner, name := splitRepo(repo)
	heads := make(map[string]int)
	cursor := ""
	for {
		variables := map[string]any{"owner": owner, "name": name, "branch": base}
		if cursor != "" {
			variables["after"] = cursor
		}
		payload, err := json.Marshal(map[string]any{
			"query":     `query($owner: String!, $name: String!, $branch: String!, $after: String) { repository(owner: $owner, name: $name) { mergeQueue(branch: $branch) { entries(first: 100, after: $after) { nodes { headCommit { oid } pullRequest { number } } pageInfo { hasNextPage endCursor } } } } }`,
			"variables": variables,
		})
		if err != nil {
			return nil, fmt.Errorf("encode merge queue query for branch %s: %w", base, err)
		}
		result, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationGraphQLMergeQueueEntries, "read merge queue entries", []any{"repo", repo, "branch", base, "after", cursor}, func(ctx context.Context) (mergeQueueEntriesResponse, error) {
			var result mergeQueueEntriesResponse
			if err := ic.readGraphQL(ctx, payload, &result); err != nil {
				return result, fmt.Errorf("read merge queue for branch %s: %w", base, err)
			}
			return result, nil
		})
		if err != nil {
			return nil, err
		}
		if len(result.Errors) > 0 {
			return nil, fmt.Errorf("read merge queue for branch %s: %s", base, result.Errors[0].Message)
		}
		if result.Data.Repository == nil {
			return nil, fmt.Errorf("merge queue query for branch %s returned no repository", base)
		}
		queue := result.Data.Repository.MergeQueue
		if queue == nil {
			return nil, fmt.Errorf("GitHub returned no merge queue for branch %s, which has merge queue branches", base)
		}
		for _, entry := range queue.Entries.Nodes {
			if entry.HeadCommit != nil && entry.HeadCommit.OID != "" {
				heads[entry.HeadCommit.OID] = entry.PullRequest.GetNumber()
			}
		}
		if !queue.Entries.PageInfo.HasNextPage {
			return heads, nil
		}
		if queue.Entries.PageInfo.EndCursor == "" {
			return nil, fmt.Errorf("merge queue query for branch %s reported another page but no cursor to read it", base)
		}
		cursor = queue.Entries.PageInfo.EndCursor
	}
}

// mergeQueueEntriesResponse is one page of GitHub's answer to the merge queue
// entries query.
type mergeQueueEntriesResponse struct {
	Data struct {
		Repository *struct {
			MergeQueue *struct {
				Entries struct {
					Nodes []struct {
						HeadCommit *struct {
							OID string `json:"oid"`
						} `json:"headCommit"`
						PullRequest *mergeQueueEntryPullRequest `json:"pullRequest"`
					} `json:"nodes"`
					PageInfo struct {
						HasNextPage bool   `json:"hasNextPage"`
						EndCursor   string `json:"endCursor"`
					} `json:"pageInfo"`
				} `json:"entries"`
			} `json:"mergeQueue"`
		} `json:"repository"`
	} `json:"data"`
	Errors []graphQLError `json:"errors"`
}

// mergeQueueEntryPullRequest is the pull request a merge queue entry is for.
type mergeQueueEntryPullRequest struct {
	Number int `json:"number"`
}

// GetNumber returns the pull request's number, or 0 when GitHub named none.
func (p *mergeQueueEntryPullRequest) GetNumber() int {
	if p == nil {
		return 0
	}
	return p.Number
}

// OpenPullRequestHeadedAt returns the number of an open pull request whose
// head commit is sha, or 0 when no open pull request has that head. A passing
// merge queue check posted on such a commit would also pass that pull
// request's own required check, so a caller about to post one asks first.
func (ic *InstallationClient) OpenPullRequestHeadedAt(ctx context.Context, repo, sha string) (int, error) {
	owner, repoName := splitRepo(repo)
	opts := &gh.ListOptions{PerPage: 100}
	for {
		var resp *gh.Response
		prs, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationListPullRequestsForCommit, "list pull requests for commit", []any{"repo", repo, "sha", sha}, func(ctx context.Context) ([]*gh.PullRequest, error) {
			listed, listResp, listErr := ic.client.PullRequests.ListPullRequestsWithCommit(ctx, owner, repoName, sha, opts)
			if listErr != nil {
				return nil, classifyGitHubAPIError(listErr)
			}
			resp = listResp
			return listed, nil
		})
		if err != nil {
			return 0, fmt.Errorf("list pull requests for commit %s in %s: %w", sha, repo, err)
		}
		for _, pr := range prs {
			if pr.GetState() == "open" && pr.GetHead().GetSHA() == sha {
				return pr.GetNumber(), nil
			}
		}
		if resp == nil || resp.NextPage == 0 {
			return 0, nil
		}
		opts.Page = resp.NextPage
	}
}

// mergeQueueHeadFrom reads the base branch and PR number out of a merge group
// branch name, heads/gh-readonly-queue/<base>/pr-<n>-<sha>. The base can itself
// contain slashes, so the PR segment is found from the end.
func mergeQueueHeadFrom(ref, sha string) MergeQueueHead {
	head := MergeQueueHead{Ref: strings.TrimPrefix(ref, "heads/"), HeadSHA: sha}
	rest := strings.TrimPrefix(ref, mergeQueueRefPrefix)
	cut := strings.LastIndex(rest, "/pr-")
	if cut < 0 {
		return head
	}
	head.BaseRef = rest[:cut]
	number, _, _ := strings.Cut(rest[cut+len("/pr-"):], "-")
	if pr, err := strconv.Atoi(number); err == nil {
		head.PR = pr
	}
	return head
}

// MergeQueuePRFromRef returns the pull request number a merge group's full ref
// (refs/heads/gh-readonly-queue/<base>/pr-<n>-<sha>) names. It returns 0 when the
// ref is not a merge queue branch or carries no pull request number.
func MergeQueuePRFromRef(ref string) int {
	ref = strings.TrimPrefix(ref, "refs/")
	if !strings.HasPrefix(ref, mergeQueueRefPrefix) {
		return 0
	}
	return max(mergeQueueHeadFrom(ref, "").PR, 0)
}

func openPullRequestFrom(pr *gh.PullRequest) OpenPullRequest {
	info := OpenPullRequest{
		DefaultBranch: pr.GetBase().GetRepo().GetDefaultBranch(),
		Number:        pr.GetNumber(),
		Title:         pr.GetTitle(),
		HeadRef:       pr.GetHead().GetRef(),
		HeadSHA:       pr.GetHead().GetSHA(),
		BaseRef:       pr.GetBase().GetRef(),
		User:          pr.GetUser().GetLogin(),
		UpdatedAt:     pr.GetUpdatedAt().Time,
	}
	if stack := pr.GetStack(); stack != nil {
		info.NativeStack = true
		info.StackBaseRef = stack.GetBase().GetRef()
	}
	return info
}

// CoreRateLimit reports the installation's remaining core REST budget. The
// /rate_limit endpoint does not consume the budget it reports, so pacing
// checks are free. resetAt is when GitHub replenishes the budget.
func (ic *InstallationClient) CoreRateLimit(ctx context.Context) (remaining, limit int, resetAt time.Time, err error) {
	limits, _, err := ic.client.RateLimit.Get(ctx)
	if err != nil {
		return 0, 0, time.Time{}, fmt.Errorf("get GitHub core rate limit: %w", err)
	}
	core := limits.GetCore()
	if core == nil {
		return 0, 0, time.Time{}, fmt.Errorf("get GitHub core rate limit: response carried no core bucket")
	}
	return core.Remaining, core.Limit, core.Reset.Time, nil
}

// IsClosed reports whether the PR is closed (merged or unmerged). Callers that
// act on a PR asynchronously — timers, reconciliation — use this to stop work
// that only makes sense on an open PR.
func (pri *PullRequestInfo) IsClosed() bool {
	return pri.State == "closed"
}

// IsOpen reports whether the PR is open. A PR whose state is neither open nor
// closed is reported by neither method, so callers that act on one answer can
// fail closed on an unrecognized state.
func (pri *PullRequestInfo) IsOpen() bool {
	return pri.State == "open"
}

// FetchPullRequest is the dedupe-friendly variant. It honours the
// request-scoped PR-info cache attached to ctx via WithPRInfoCache, so
// repeated calls for the same (repo, pr) within one webhook delivery
// collapse to a single upstream GitHub round trip. Use this for
// discovery / gate work where consistency-within-a-delivery is required
// and the cached snapshot is by construction not stale (the cache lives
// and dies with the delivery's ctx, and a new commit triggers a new
// delivery with its own fresh cache).
//
// For safety re-checks where correctness requires the *current* GitHub
// HEAD — e.g. the auto-confirm / apply-confirm revalidation, where a
// new commit pushed after discovery must downgrade to manual
// confirmation — call FetchPullRequestNoCache instead. Picking the
// right method at the call site keeps the intent explicit and avoids
// hidden ctx flags.
//
// Callers without a request-scoped cache on ctx (tests, ad-hoc usage)
// fall through to a raw fetch on every call.
func (ic *InstallationClient) FetchPullRequest(ctx context.Context, repo string, pr int) (*PullRequestInfo, error) {
	cache := prInfoCacheFromContext(ctx)
	if cache == nil {
		return ic.fetchPullRequest(ctx, repo, pr)
	}
	if info, ok := cache.get(repo, pr); ok {
		// Hand each caller its own copy so a caller mutating the returned
		// struct cannot affect another caller's view within the same scope.
		copyOf := *info
		return &copyOf, nil
	}
	info, err := ic.fetchPullRequest(ctx, repo, pr)
	if err != nil {
		return nil, err
	}
	cache.set(repo, pr, info)
	return info, nil
}

// FetchPullRequestNoCache is the revalidation-friendly variant. It always
// issues a fresh GitHub request, bypassing any request-scoped PR-info
// cache attached via WithPRInfoCache. Use this where correctness requires
// the current GitHub HEAD — for example, the apply -y auto-confirm and
// apply-confirm SHA re-checks, where a stale cached HeadSHA would let
// the apply proceed against schema files fetched at an earlier commit
// instead of downgrading to manual confirmation.
//
// Paired with FetchPullRequest (dedupe-friendly) so the call site
// declares its intent without any hidden ctx-flag magic: discovery work
// calls FetchPullRequest, safety re-checks call FetchPullRequestNoCache.
func (ic *InstallationClient) FetchPullRequestNoCache(ctx context.Context, repo string, pr int) (*PullRequestInfo, error) {
	return ic.fetchPullRequest(ctx, repo, pr)
}

// fetchPullRequest reads the pull request from GitHub. When an earlier read on
// this installation stored an ETag for it, the request is conditional: a 304
// Not Modified answer means the pull request is unchanged since that read, so
// the stored info is returned without spending primary rate limit. Any other
// answer is parsed in full and replaces the stored entry.
func (ic *InstallationClient) fetchPullRequest(ctx context.Context, repo string, pr int) (*PullRequestInfo, error) {
	owner, repoName := splitRepo(repo)
	return retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchPullRequest, "fetch pull request", []any{"repo", repo, "pr", pr}, func(ctx context.Context) (*PullRequestInfo, error) {
		req, err := ic.client.NewRequest(ctx, http.MethodGet, fmt.Sprintf("repos/%s/%s/pulls/%d", owner, repoName, pr), nil)
		if err != nil {
			return nil, fmt.Errorf("build pull request read %s#%d: %w", repo, pr, err)
		}
		cached, conditional := ic.prETags.get(repo, pr)
		if conditional {
			req.Header.Set("If-None-Match", cached.etag)
		}

		ghPR := new(gh.PullRequest)
		resp, err := ic.client.Do(req, ghPR)
		if conditional && isNotModified(resp) {
			info := cached.info
			return &info, nil
		}
		if err != nil {
			return nil, fmt.Errorf("fetch pull request %s#%d: %w", repo, pr, classifyGitHubAPIError(err))
		}

		info := pullRequestInfoFromGitHub(ghPR)
		ic.prETags.put(repo, pr, resp.Header.Get("ETag"), info)
		return &info, nil
	})
}

// pullRequestInfoFromGitHub maps a full pull request read to the fields
// SchemaBot keeps. The ETag cache stores its result, so every field it sets
// must come from the pull request response itself, never from another read.
func pullRequestInfoFromGitHub(ghPR *gh.PullRequest) PullRequestInfo {
	info := PullRequestInfo{
		HeadRef:           ghPR.GetHead().GetRef(),
		HeadSHA:           ghPR.GetHead().GetSHA(),
		BaseRef:           ghPR.GetBase().GetRef(),
		DefaultBranch:     ghPR.GetBase().GetRepo().GetDefaultBranch(),
		User:              ghPR.GetUser().GetLogin(),
		State:             ghPR.GetState(),
		Merged:            ghPR.GetMerged(),
		Draft:             ghPR.GetDraft(),
		BaseSHA:           ghPR.GetBase().GetSHA(),
		AuthorAssociation: ghPR.GetAuthorAssociation(),
		HeadRepo:          ghPR.GetHead().GetRepo().GetFullName(),
		BaseRepo:          ghPR.GetBase().GetRepo().GetFullName(),
	}
	for _, label := range ghPR.Labels {
		info.labels = append(info.labels, label.GetName())
	}
	if stack := ghPR.GetStack(); stack != nil {
		info.NativeStack = true
		info.StackBaseRef = stack.GetBase().GetRef()
	}
	return info
}

// isNotModified reports whether GitHub answered a conditional read with 304
// Not Modified. go-github returns that answer as an error, so callers check
// the response before handling the error.
func isNotModified(resp *gh.Response) bool {
	return resp != nil && resp.Response != nil && resp.StatusCode == http.StatusNotModified
}

// PRFile represents a file changed in a PR.
type PRFile struct {
	Filename         string
	PreviousFilename string
	Status           string // added, removed, modified, renamed
	// Additions and Deletions are the line counts GitHub reports for the
	// change to this file.
	Additions int
	Deletions int
	// Symlink is true when Filename names a schema symlink (see
	// isSchemaSymlink) at the head or at the base, so a change that adds,
	// repoints, removes, or replaces one counts. PreviousSymlink is true when
	// a rename's PreviousFilename named one at the base. GitHub's file
	// listings carry no file mode, so the fetchers read it from the change's
	// diff for every path that could be a symlink (see symlinkCandidates and
	// SymlinkModes). A symlink named like a schema file is a schema input by
	// name already, so it is not read.
	Symlink         bool
	PreviousSymlink bool
	// VacatedDirectoryLink is true when the path this change vacated, the
	// Filename it removes or replaces with something that is not a schema
	// symlink, or the PreviousFilename it renames away, was a schema symlink
	// at the base that declared a namespace: one to a directory holding a
	// schema file, or to a target the read could not resolve.
	VacatedDirectoryLink bool
}

// GitHub caps pull request file listings at this documented maximum and does
// not provide a separate completeness marker for larger PRs. Treat reaching
// the cap as incomplete so schema discovery fails closed instead of assuming
// there are no managed schema changes later in the list.
const maxGitHubPRFiles = 3000

// GitHub includes at most this many changed files on compare responses.
// Treat reaching the cap as incomplete so comment suppression fails open.
const maxGitHubCompareFiles = 300

// FetchPRFiles gets the list of files changed in a PR.
//
// Like FetchPullRequest, it honours the request-scoped cache attached to ctx
// via WithPRInfoCache, so the discovery, safety-check, and per-environment
// schema reads within one webhook delivery share a single listing and by
// construction see the same one. Callers without a cache on ctx fetch on every
// call. Only a complete listing is cached: a capped one is an error, and the
// caller that meets it fails closed rather than planning from it.
//
// When the PR changes more files than GitHub will report (ErrPRFilesIncomplete),
// the returned slice still carries the visible prefix of the listing alongside
// the error. That prefix must never be planned from — the withheld tail could
// hold a schema change — but callers may inspect it to describe the cap, e.g.
// whether the PR visibly touches schema at all.
func (ic *InstallationClient) FetchPRFiles(ctx context.Context, repo string, pr int) ([]PRFile, error) {
	cache := prInfoCacheFromContext(ctx)
	if cache == nil {
		return ic.fetchPRFiles(ctx, repo, pr)
	}
	if files, ok := cache.getFiles(repo, pr); ok {
		return slices.Clone(files), nil
	}
	files, err := ic.fetchPRFiles(ctx, repo, pr)
	if err != nil {
		return files, err
	}
	cache.setFiles(repo, pr, files)
	return files, nil
}

// RecentPullRequestCommits returns the SHAs of up to limit of the newest
// commits on a pull request, newest first. GitHub lists a pull request's
// commits oldest first and stops at 250, so on a longer pull request the first
// SHA returned is not the head: callers that need the commits before the head
// compare it with the head they read.
//
// It reads at most three pages: the first, to learn the page count, then the
// last and, when the last holds fewer than limit commits, the one before it.
func (ic *InstallationClient) RecentPullRequestCommits(ctx context.Context, repo string, pr, limit int) ([]string, error) {
	owner, repoName := splitRepo(repo)
	type commitsPage struct {
		commits []*gh.RepositoryCommit
		resp    *gh.Response
	}
	listPage := func(page int) (commitsPage, error) {
		return retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationListPullRequestCommits, "list pull request commits", []any{"repo", repo, "pr", pr, "page", page}, func(ctx context.Context) (commitsPage, error) {
			commits, resp, err := ic.client.PullRequests.ListCommits(ctx, owner, repoName, pr, &gh.ListOptions{PerPage: 100, Page: page})
			if err != nil {
				return commitsPage{}, classifyGitHubAPIError(err)
			}
			return commitsPage{commits: commits, resp: resp}, nil
		})
	}

	first, err := listPage(1)
	if err != nil {
		return nil, fmt.Errorf("list commits of %s#%d: %w", repo, pr, err)
	}
	commits := first.commits
	if lastPage := first.resp.LastPage; lastPage > 1 {
		last, err := listPage(lastPage)
		if err != nil {
			return nil, fmt.Errorf("list commits of %s#%d page %d: %w", repo, pr, lastPage, err)
		}
		commits = last.commits
		if len(commits) < limit {
			previous := first
			if lastPage > 2 {
				previous, err = listPage(lastPage - 1)
				if err != nil {
					return nil, fmt.Errorf("list commits of %s#%d page %d: %w", repo, pr, lastPage-1, err)
				}
			}
			commits = append(previous.commits, commits...)
		}
	}

	shas := make([]string, 0, limit)
	for i := len(commits) - 1; i >= 0 && len(shas) < limit; i-- {
		shas = append(shas, commits[i].GetSHA())
	}
	return shas, nil
}

func (ic *InstallationClient) fetchPRFiles(ctx context.Context, repo string, pr int) ([]PRFile, error) {
	owner, repoName := splitRepo(repo)
	opts := &gh.ListOptions{PerPage: 100}
	var allFiles []PRFile

	for {
		readResult, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationListPRFiles, "list PR files", []any{"repo", repo, "pr", pr, "page", opts.Page}, func(ctx context.Context) (struct {
			files []*gh.CommitFile
			resp  *gh.Response
		}, error) {
			ghFiles, resp, err := ic.client.PullRequests.ListFiles(ctx, owner, repoName, pr, opts)
			if err != nil {
				return struct {
					files []*gh.CommitFile
					resp  *gh.Response
				}{}, fmt.Errorf("list PR files: %w", classifyGitHubAPIError(err))
			}
			return struct {
				files []*gh.CommitFile
				resp  *gh.Response
			}{files: ghFiles, resp: resp}, nil
		})
		if err != nil {
			return nil, err
		}
		for _, f := range readResult.files {
			allFiles = append(allFiles, PRFile{
				Filename:         f.GetFilename(),
				PreviousFilename: f.GetPreviousFilename(),
				Status:           f.GetStatus(),
				Additions:        f.GetAdditions(),
				Deletions:        f.GetDeletions(),
			})
		}
		if len(allFiles) >= maxGitHubPRFiles {
			return allFiles, fmt.Errorf("list PR files for %s#%d reached GitHub API limit: %w", repo, pr, ErrPRFilesIncomplete)
		}
		if readResult.resp.NextPage == 0 {
			break
		}
		opts.Page = readResult.resp.NextPage
	}

	scope := ic.managedConfigScope(repo)
	if !slices.ContainsFunc(allFiles, func(file PRFile) bool { return mayBeSchemaSymlink(file, scope) }) {
		// Every path is named like a schema input, changed by more than one
		// line, or outside every configured schema directory, so none can be
		// a schema symlink and no mode is read.
		return allFiles, nil
	}
	prInfo, err := ic.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("read PR %s#%d to find which changed files are symlinks: %w", repo, pr, err)
	}
	// The listing diffs the head against its merge base with the base
	// branch, so a path's mode before the change is read there.
	tip, err := ic.prBaseCommit(ctx, repo, pr, prInfo)
	if err != nil {
		return nil, err
	}
	mergeBase, err := ic.MergeBaseSHA(ctx, repo, tip, prInfo.HeadSHA)
	if err != nil {
		return nil, fmt.Errorf("find the merge base of PR %s#%d to read which changed files are symlinks: %w", repo, pr, err)
	}
	change := ChangeRange{PR: pr, Base: mergeBase, Head: prInfo.HeadSHA}
	if err := ic.markSymlinks(ctx, repo, change, allFiles, scope); err != nil {
		return nil, fmt.Errorf("find which files PR %s#%d changes are symlinks: %w", repo, pr, err)
	}
	return allFiles, nil
}

// FetchChangedFilesBetween gets the files changed between two refs.
func (ic *InstallationClient) FetchChangedFilesBetween(ctx context.Context, repo string, base, head string) ([]PRFile, error) {
	owner, repoName := splitRepo(repo)
	readResult, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationCompareCommits, "compare commits", []any{"repo", repo, "base", base, "head", head}, func(ctx context.Context) (*gh.CommitsComparison, error) {
		comparison, _, err := ic.client.Repositories.CompareCommits(ctx, owner, repoName, base, head, nil)
		if err != nil {
			return nil, fmt.Errorf("compare commits %s...%s: %w", base, head, classifyGitHubAPIError(err))
		}
		return comparison, nil
	})
	if err != nil {
		return nil, err
	}
	status := readResult.GetStatus()
	if status != "ahead" && status != "identical" {
		return nil, fmt.Errorf("compare commits %s...%s for %s cannot prove linear history: status %q", base, head, repo, status)
	}

	files := make([]PRFile, 0, len(readResult.Files))
	for _, f := range readResult.Files {
		files = append(files, PRFile{
			Filename:         f.GetFilename(),
			PreviousFilename: f.GetPreviousFilename(),
			Status:           f.GetStatus(),
			Additions:        f.GetAdditions(),
			Deletions:        f.GetDeletions(),
		})
	}
	if len(files) >= maxGitHubCompareFiles {
		return nil, fmt.Errorf("compare commits %s...%s for %s reached GitHub API file limit: %w", base, head, repo, ErrPRFilesIncomplete)
	}
	// The comparison is linear, so base is the commit the change was made
	// from.
	if err := ic.markSymlinks(ctx, repo, ChangeRange{Base: base, Head: head}, files, ic.managedConfigScope(repo)); err != nil {
		return nil, fmt.Errorf("find which files changed between %s and %s in %s are symlinks: %w", base, head, repo, err)
	}
	return files, nil
}

// prBaseCommit returns the base-side commit the PR's merge base is computed
// from. An open PR uses the base branch's current tip. A merged PR uses the
// base commit GitHub recorded for it instead: a merge commit puts the head
// itself on the base branch, so the tip's merge base with the head is the
// head, and nothing the PR removed would be read at it.
func (ic *InstallationClient) prBaseCommit(ctx context.Context, repo string, pr int, prInfo *PullRequestInfo) (string, error) {
	if prInfo.Merged && prInfo.BaseSHA != "" {
		ic.logger.Debug("PR is merged, so its changed files' base modes are read from its recorded base commit",
			"repo", repo, "pr", pr, "base_sha", prInfo.BaseSHA, "head_sha", prInfo.HeadSHA)
		return prInfo.BaseSHA, nil
	}
	tip, err := ic.branchTipSHA(ctx, repo, prInfo.BaseRef)
	if err != nil {
		return "", fmt.Errorf("resolve base branch %s of PR %s#%d: %w", prInfo.BaseRef, repo, pr, err)
	}
	return tip, nil
}

// pathScope is the set of directories a changed path must sit in or under
// to be a schema symlink. An unbounded scope admits every path.
type pathScope struct {
	dirs    []string
	bounded bool
}

func (s pathScope) contains(p string) bool {
	return !s.bounded || pathInsideAny(p, s.dirs)
}

// rulesOutConfigsAbove reports whether no config this server manages can sit
// at or above p: the server's directories bound every config location for the
// repository, and p lies outside all of them. A scope with no directories rules
// out nothing, because then no database the repository may manage names a
// directory, and the source policy keeps every config the repository holds.
func (s pathScope) rulesOutConfigsAbove(p string) bool {
	return s.bounded && len(s.dirs) > 0 && !pathInsideAny(p, s.dirs)
}

// managedConfigScope returns the directories a config this server manages can
// live in for repo. Every config directory a database accepts from the repo
// lies in one of the database's configured schema directories, and a schema
// symlink sits in a config directory or under its schema root, which stays
// inside the config directory. So when the server's directory configuration
// provably covers every config location for the repo, a path outside those
// directories is not a schema symlink, its mode is never read, and a walk up
// from a removed schema file there finds no config this server manages (see
// FindConfigsForPRFiles). Without such configuration every path is admitted.
func (ic *InstallationClient) managedConfigScope(repo string) pathScope {
	if ic.configDirHints == nil {
		return pathScope{}
	}
	dirs, exhaustive := ic.configDirHints.SchemaDirHintsForRepo(repo)
	if !exhaustive {
		ic.logger.Debug("a database accepts configs from the repository outside any configured schema directory, so every changed path that could be a symlink is read and every directory above a changed schema file is probed",
			"repo", repo, "schema_dirs", len(dirs))
		return pathScope{}
	}
	return pathScope{dirs: dirs, bounded: true}
}

// mayBeSchemaSymlink reports whether any of a changed file's paths could name
// a schema symlink (see schemaSymlinkCandidates).
func mayBeSchemaSymlink(file PRFile, scope pathScope) bool {
	atHead, atBase, previousAtBase := schemaSymlinkCandidates(file, scope)
	return atHead || atBase || previousAtBase
}

// schemaSymlinkCandidates narrows symlinkCandidates to the paths inside
// scope, where a symlink can be a schema input.
func schemaSymlinkCandidates(file PRFile, scope pathScope) (atHead, atBase, previousAtBase bool) {
	atHead, atBase, previousAtBase = symlinkCandidates(file)
	if !scope.contains(file.Filename) {
		atHead, atBase = false, false
	}
	if !scope.contains(file.PreviousFilename) {
		previousAtBase = false
	}
	return atHead, atBase, previousAtBase
}

// symlinkCandidates reports which of a changed file's paths could name a
// symlink: its current path at the head, the same path at the base, and the
// path a rename vacated, at the base. A symlink's content is its target on
// one line, so a path that is a symlink after the change has at most one line
// added, and one that was a symlink before it has at most one line deleted.
// An added symlink adds its target line and a removed one deletes it, so an
// added file with no line added, or a removed one with no line deleted, is a
// binary file. Every other path is skipped without reading its mode. A path
// named like a schema input is one already.
func symlinkCandidates(file PRFile) (atHead, atBase, previousAtBase bool) {
	if file.Filename != "" && !isSchemaInputFile(file.Filename) {
		removed, renamed, added := isRemovedPRFile(file.Status), isRenamedPRFile(file.Status), isAddedPRFile(file.Status)
		atHead = !removed && file.Additions <= 1 && (!added || file.Additions != 0)
		atBase = !renamed && !added && file.Deletions <= 1 && (!removed || file.Deletions != 0)
	}
	if isRenamedPRFile(file.Status) && file.PreviousFilename != "" && !isSchemaInputFile(file.PreviousFilename) {
		previousAtBase = file.Deletions <= 1
	}
	return atHead, atBase, previousAtBase
}

// markSymlinks sets Symlink, PreviousSymlink, and VacatedDirectoryLink on
// every file in files whose paths name a schema symlink (see PRFile). The
// modes of every path schemaSymlinkCandidates admits (the current path at
// head and at the base, and a vacated path at the base) come from one
// SymlinkModes call, so the cost does not grow with the number of candidates.
// Only a path that is a symlink is then read from the tree, to classify its
// target. A path absent at its commit is not a symlink.
func (ic *InstallationClient) markSymlinks(ctx context.Context, repo string, change ChangeRange, files []PRFile, scope pathScope) error {
	var probes []SymlinkProbe
	for _, file := range files {
		atHead, atBase, previousAtBase := schemaSymlinkCandidates(file, scope)
		if atHead || atBase {
			probes = append(probes, SymlinkProbe{Path: file.Filename, AtHead: atHead, AtBase: atBase})
		}
		if previousAtBase {
			probes = append(probes, SymlinkProbe{Path: file.PreviousFilename, AtBase: true})
		}
	}
	if len(probes) == 0 {
		ic.logger.Debug("no changed file could be a schema symlink, so no file modes are read",
			"repo", repo, "pr", change.PR, "base_sha", change.Base, "head_sha", change.Head, "scoped_to_schema_dirs", scope.bounded)
		return nil
	}
	modes, err := ic.SymlinkModes(ctx, repo, change, probes, scope.bounded)
	if err != nil {
		return fmt.Errorf("read the modes of %d changed paths: %w", len(probes), err)
	}

	levelCache := make(map[string][]TreeEntry)
	// classify reads a path the diff showed as a symlink from the tree, to
	// learn whether it can name a schema root or a namespace.
	classify := func(ref, filePath string, symlink bool) (schemaSymlinkKind, string, error) {
		if !symlink {
			return notSchemaSymlink, "", nil
		}
		kind, targetDir, err := ic.schemaSymlinkKind(ctx, repo, ref, filePath, levelCache)
		if err != nil {
			return notSchemaSymlink, "", fmt.Errorf("classify symlink %s at %s: %w", filePath, ref, err)
		}
		return kind, targetDir, nil
	}
	// vacates reports whether the change takes a directory symlink at the
	// base out of the namespaces the base declared.
	vacates := func(linkPath string, kind schemaSymlinkKind, targetDir string) (bool, error) {
		if kind != directorySchemaSymlink {
			return false, nil
		}
		return ic.directoryLinkDeclaresNamespace(ctx, repo, change.Base, linkPath, targetDir, levelCache)
	}
	for i := range files {
		file := &files[i]
		atHead, atBase, previousAtBase := schemaSymlinkCandidates(*file, scope)
		if atHead {
			kind, _, err := classify(change.Head, file.Filename, modes[file.Filename].Head)
			if err != nil {
				return err
			}
			file.Symlink = kind != notSchemaSymlink
		}
		if !file.Symlink && atBase {
			kind, targetDir, err := classify(change.Base, file.Filename, modes[file.Filename].Base)
			if err != nil {
				return err
			}
			file.Symlink = kind != notSchemaSymlink
			if file.VacatedDirectoryLink, err = vacates(file.Filename, kind, targetDir); err != nil {
				return err
			}
		}
		if previousAtBase {
			kind, targetDir, err := classify(change.Base, file.PreviousFilename, modes[file.PreviousFilename].Base)
			if err != nil {
				return err
			}
			file.PreviousSymlink = kind != notSchemaSymlink
			if file.VacatedDirectoryLink, err = vacates(file.PreviousFilename, kind, targetDir); err != nil {
				return err
			}
		}
		if file.Symlink || file.PreviousSymlink {
			ic.logger.Debug("changed file is or was a schema symlink, so it counts as a schema input",
				"repo", repo, "path", file.Filename, "previous_path", file.PreviousFilename, "status", file.Status,
				"symlink", file.Symlink, "previous_symlink", file.PreviousSymlink, "vacated_directory_link", file.VacatedDirectoryLink)
		}
	}
	return nil
}

// schemaSymlinkKind classifies what a path's tree entry can do to the schema
// an environment plans.
type schemaSymlinkKind int

const (
	// notSchemaSymlink is a path that is absent, not a symlink, or a symlink
	// to a file outside an environment position.
	notSchemaSymlink schemaSymlinkKind = iota
	// directorySchemaSymlink is a symlink to a directory, or to a target the
	// read cannot resolve, so it may name an environment's schema root or a
	// namespace.
	directorySchemaSymlink
	// environmentSchemaSymlink is a symlink to a file directly in a config
	// directory, where an environment's schema root is named. Planning fails
	// on it rather than reading it as a schema root.
	environmentSchemaSymlink
)

// maxSymlinkHops bounds how many symlinks schemaSymlinkKind follows to reach
// a target. A longer chain is treated as unresolved.
const maxSymlinkHops = 8

// schemaSymlinkKind reports whether filePath at ref is a schema symlink: one
// that names an environment's schema root or a namespace, or sits where one
// would. Both sit under a config directory: an environment's schema root
// symlink directly in it, and a namespace symlink directly in a schema root,
// which schema.ResolveEnvironmentSchemaRoot keeps inside the config
// directory. A symlink with no config file in any directory above it is
// therefore not one, and its target is never read. Environment and namespace
// symlinks name directories, so a symlink whose target is a file, such as a
// link between two documentation files or a tool's bin link, is not one,
// unless it sits directly in a config directory, where planning reads it as
// an environment's schema root and fails. A target that cannot be resolved
// (outside the repository, missing, reached through another symlinked
// directory, or behind a long chain) is treated as a directory, so an
// unreadable link is never mistaken for one that changes nothing.
//
// targetDir is the repository-relative directory a directorySchemaSymlink
// resolves to, or "" when the target could not be resolved.
func (ic *InstallationClient) schemaSymlinkKind(ctx context.Context, repo, ref, filePath string, levelCache map[string][]TreeEntry) (kind schemaSymlinkKind, targetDir string, err error) {
	entry, found, err := ic.resolveGitTreeEntry(ctx, repo, ref, filePath, levelCache)
	if errors.Is(err, errGitPathThroughNonTree) {
		// A path below a file is not an entry of its own at ref.
		return notSchemaSymlink, "", nil
	}
	if err != nil {
		return notSchemaSymlink, "", err
	}
	if !found || entry.Mode != gitSymlinkMode {
		return notSchemaSymlink, "", nil
	}

	configDir, underConfigDir, err := ic.nearestConfigDir(ctx, repo, ref, path.Dir(filePath), levelCache)
	if err != nil {
		return notSchemaSymlink, "", err
	}
	if !underConfigDir {
		ic.logger.Debug("changed symlink has no config file above it, so it is not a schema input and its target is not read",
			"repo", repo, "ref", ref, "path", filePath)
		return notSchemaSymlink, "", nil
	}

	targetIsDirectory, targetDir, err := ic.symlinkTargetIsDirectory(ctx, repo, ref, filePath, entry, levelCache)
	if err != nil {
		return notSchemaSymlink, "", err
	}
	if targetIsDirectory {
		return directorySchemaSymlink, targetDir, nil
	}
	if configDir == path.Dir(filePath) {
		return environmentSchemaSymlink, "", nil
	}
	ic.logger.Debug("changed symlink points to a file and sits below, not in, a config directory, so it is not a schema input",
		"repo", repo, "ref", ref, "path", filePath, "config_dir", configDir)
	return notSchemaSymlink, "", nil
}

// nearestConfigDir returns the closest directory at or above dir that holds
// a config file at ref, walking up to the repository root. Every level on the
// way is one shallow tree read, cached for the rest of the change, so the
// walk costs nothing once a sibling path has been resolved.
func (ic *InstallationClient) nearestConfigDir(ctx context.Context, repo, ref, dir string, levelCache map[string][]TreeEntry) (configDir string, found bool, err error) {
	for dir = path.Clean(dir); ; dir = path.Dir(dir) {
		_, _, found, err := ic.resolveGitObjectSHA(ctx, repo, ref, path.Join(dir, ConfigFileName), levelCache)
		if err != nil {
			return "", false, fmt.Errorf("look for %s in %s: %w", ConfigFileName, dir, err)
		}
		if found {
			return dir, true, nil
		}
		if dir == "." {
			return "", false, nil
		}
	}
}

// symlinkTargetIsDirectory follows the symlink entry at linkPath to its
// target and reports whether that is a directory, or a target the read
// cannot resolve (see schemaSymlinkKind). targetDir is the resolved
// directory, or "" when the target could not be resolved.
func (ic *InstallationClient) symlinkTargetIsDirectory(ctx context.Context, repo, ref, linkPath string, entry TreeEntry, levelCache map[string][]TreeEntry) (isDirectory bool, targetDir string, err error) {
	for range maxSymlinkHops {
		// Links that name the same target share one blob, so a read is kept
		// by SHA for every link in the change and for later passes.
		target, err := ic.cachedBlobContent(ctx, repo, entry.SHA, func(ctx context.Context) (string, error) {
			return ic.FetchBlobContent(ctx, repo, entry.SHA)
		})
		if err != nil {
			return false, "", fmt.Errorf("read the target of symlink %s: %w", linkPath, err)
		}
		resolved := path.Clean(path.Join(path.Dir(linkPath), target))
		if path.IsAbs(target) || resolved == ".." || strings.HasPrefix(resolved, "../") {
			ic.logger.Debug("symlink target leaves the repository, so it is treated as a directory",
				"repo", repo, "ref", ref, "path", linkPath, "target", target)
			return true, "", nil
		}
		next, found, err := ic.resolveGitTreeEntry(ctx, repo, ref, resolved, levelCache)
		if errors.Is(err, errGitPathThroughNonTree) {
			ic.logger.Debug("symlink target is reached through another symlink, so it is treated as a directory",
				"repo", repo, "ref", ref, "path", linkPath, "target", resolved)
			return true, "", nil
		}
		if err != nil {
			return false, "", fmt.Errorf("resolve the target %s of symlink %s: %w", resolved, linkPath, err)
		}
		switch {
		case !found:
			ic.logger.Debug("symlink target is missing, so it is treated as a directory",
				"repo", repo, "ref", ref, "path", linkPath, "target", resolved)
			return true, "", nil
		case next.Type == "tree":
			return true, resolved, nil
		case next.Mode == gitSymlinkMode:
			linkPath, entry = resolved, next
		default:
			return false, "", nil
		}
	}
	ic.logger.Debug("symlink chain is longer than the hop limit, so it is treated as a directory",
		"repo", repo, "ref", ref, "path", linkPath, "max_hops", maxSymlinkHops)
	return true, "", nil
}

// directoryLinkDeclaresNamespace reports whether the directory symlink at
// linkPath declared a namespace at ref: whether targetDir held a schema file
// directly inside it, which is what discovery reads through a namespace
// symlink. Removing a link whose target held none empties no namespace, so
// planning must not read the removal as one, or it would propose dropping
// every table in a namespace the base never declared. A target that could not
// be resolved (targetDir "") counts as declaring one, so an unreadable link is
// never mistaken for one that changes nothing.
func (ic *InstallationClient) directoryLinkDeclaresNamespace(ctx context.Context, repo, ref, linkPath, targetDir string, levelCache map[string][]TreeEntry) (bool, error) {
	if targetDir == "" {
		ic.logger.Debug("vacated directory symlink has an unresolved target, so it is treated as declaring a namespace",
			"repo", repo, "ref", ref, "path", linkPath)
		return true, nil
	}
	treeSHA, found, err := ic.resolveGitTreeSHA(ctx, repo, ref, targetDir, levelCache)
	if err != nil {
		return false, fmt.Errorf("resolve the target %s of symlink %s: %w", targetDir, linkPath, err)
	}
	if !found {
		return false, fmt.Errorf("resolve the target %s of symlink %s: it resolved to a directory but is no longer one", targetDir, linkPath)
	}
	entries, err := ic.treeLevel(ctx, repo, treeSHA, levelCache)
	if err != nil {
		return false, fmt.Errorf("list the target %s of symlink %s: %w", targetDir, linkPath, err)
	}
	for _, entry := range entries {
		if entry.Type == "blob" && entry.Mode != gitSymlinkMode && isManagedSchemaFile(entry.Path) {
			return true, nil
		}
	}
	ic.logger.Debug("vacated directory symlink pointed at a directory with no schema file, so it declared no namespace",
		"repo", repo, "ref", ref, "path", linkPath, "target", targetDir)
	return false, nil
}

// SchemaPathsChangedSinceMergeBase returns the schema paths that have a
// different Git object on the current tip of the PR's base branch than they had
// at the PR's merge base, in the order given. Paths may name directories or
// symlinks. Comparing
// object IDs keeps the guard scoped to schema inputs: commits elsewhere in a
// busy repository do not make the PR stale.
//
// A path's object does not cover the content it names through a symlink, so
// the symlinks discovery reads through are followed as well: the path itself
// when it is a symlink, and each symlink directly inside the schema root it
// names, which discovery reads as a namespace. Those links are taken from the
// base tip and from headSHA, because discovery reads the head and a pull
// request can add or repoint a link, and each link's target is compared
// between the merge base and the base tip by the same rule. A path is
// reported changed when its own object or any of its links' targets changed,
// even when another path shares that target. Discovery skips the symlinks
// inside a namespace directory, so they are not followed.
//
// changedLinkTargets names, for each path reported changed only because a link's
// target changed, the repository-relative target that changed. A path whose
// own object changed has no entry, since the path is where the change is. The
// map is nil when no path has one.
//
// The base branch is identified by ref, never by the PR object's base SHA:
// GitHub snapshots pull.base.sha when the PR is created and does not advance
// it as the base branch moves, so the snapshot typically equals the merge base
// and can never observe commits that landed after the PR diverged. The ref is
// resolved to a pinned tip SHA up front — returned for operator logs — so a
// base branch advancing mid-check cannot make the merge-base lookup and the
// tree reads observe different commits.
//
// A read that fails on one path still returns the paths already found
// changed, beside the error: a path proven changed makes the branch stale
// whatever the paths after it would have shown. A path that runs through a
// symlink, a link discovery reads that points outside the repository, and
// more distinct links than maxSchemaSymlinkReads are errors too.
func (ic *InstallationClient) SchemaPathsChangedSinceMergeBase(ctx context.Context, repo, baseRef, headSHA string, schemaPaths []string) (changed []string, changedLinkTargets map[string]string, baseTipSHA string, err error) {
	baseTipSHA, err = ic.branchTipSHA(ctx, repo, baseRef)
	if err != nil {
		return nil, nil, "", err
	}
	mergeBaseSHA, err := ic.MergeBaseSHA(ctx, repo, baseTipSHA, headSHA)
	if err != nil {
		return nil, nil, baseTipSHA, err
	}

	follow := &schemaSymlinkFollower{
		ic: ic, repo: repo, mergeBaseSHA: mergeBaseSHA, baseTipSHA: baseTipSHA, headSHA: headSHA,
		levelCache: make(map[string][]TreeEntry), symlinkText: make(map[string]string),
	}
	for _, schemaPath := range schemaPaths {
		mergeBase, err := follow.sideAt(ctx, mergeBaseSHA, schemaPath)
		if err != nil {
			return changed, changedLinkTargets, baseTipSHA, fmt.Errorf("resolve schema path %s at merge base %s: %w", schemaPath, mergeBaseSHA, err)
		}
		baseTip, err := follow.sideAt(ctx, baseTipSHA, schemaPath)
		if err != nil {
			return changed, changedLinkTargets, baseTipSHA, fmt.Errorf("resolve schema path %s at base tip %s: %w", schemaPath, baseTipSHA, err)
		}
		if !sameGitObject(mergeBase, baseTip) {
			changed = append(changed, schemaPath)
			continue
		}
		changedTarget, targetChanged, err := follow.linkTargetsChanged(ctx, schemaPath, baseTip)
		if err != nil {
			return changed, changedLinkTargets, baseTipSHA, fmt.Errorf("follow symlinks of schema path %s: %w", schemaPath, err)
		}
		if targetChanged {
			changed = append(changed, schemaPath)
			if changedLinkTargets == nil {
				changedLinkTargets = make(map[string]string)
			}
			changedLinkTargets[schemaPath] = changedTarget
		}
	}
	return changed, changedLinkTargets, baseTipSHA, nil
}

// schemaSymlinkFollower compares the targets of the symlinks discovery reads
// for a schema path between the merge base and the base tip, for
// SchemaPathsChangedSinceMergeBase. Its caches are shared by every schema
// path of one comparison, so a tree level or link read for one path is not
// read again for another.
type schemaSymlinkFollower struct {
	ic                                *InstallationClient
	repo                              string
	mergeBaseSHA, baseTipSHA, headSHA string
	levelCache                        map[string][]TreeEntry
	// symlinkText caches each symlink's target text by blob SHA; its size is
	// the number of distinct symlinks read, bounded by maxSchemaSymlinkReads.
	symlinkText map[string]string
}

// sideAt resolves p at ref. A path that runs through a file or symlink is an
// error, as in the review gate's comparer: the content it names lies beyond
// that link, so it can be proved neither absent nor unchanged.
func (f *schemaSymlinkFollower) sideAt(ctx context.Context, ref, p string) (gitSide, error) {
	entry, found, err := f.ic.resolveGitTreeEntry(ctx, f.repo, ref, p, f.levelCache)
	if err != nil {
		return gitSide{}, err
	}
	return gitSide{entry: entry, found: found}, nil
}

// linkTargetsChanged reports whether a target of a link discovery reads for
// schemaPath, at the base tip or at the head, differs between the merge base
// and the base tip, and returns the first such target. The decision is the
// boolean, never the target text. baseTip is schemaPath at the base tip,
// which the caller has found identical at the merge base.
func (f *schemaSymlinkFollower) linkTargetsChanged(ctx context.Context, schemaPath string, baseTip gitSide) (string, bool, error) {
	head, err := f.sideAt(ctx, f.headSHA, schemaPath)
	if err != nil {
		return "", false, fmt.Errorf("resolve at head %s: %w", f.headSHA, err)
	}
	// Targets are compared once per schema path, so a path whose links share
	// a target with another path's is still reported changed itself.
	compared := make(map[string]bool)
	for _, side := range []struct {
		ref   string
		entry gitSide
	}{{f.baseTipSHA, baseTip}, {f.headSHA, head}} {
		if !side.entry.found {
			f.ic.logger.Debug("base schema freshness: schema path is absent at this commit, so it has no symlinks to follow there",
				"repo", f.repo, "schema_path", schemaPath, "commit", side.ref)
			continue
		}
		links, err := f.discoveredLinks(ctx, side.ref, schemaPath, side.entry.entry)
		if err != nil {
			return "", false, fmt.Errorf("list symlinks at %s: %w", side.ref, err)
		}
		for _, link := range links {
			target, err := f.symlinkTarget(ctx, link)
			if err != nil {
				return "", false, err
			}
			if compared[target] {
				continue
			}
			compared[target] = true
			targetChanged, err := f.targetChanged(ctx, link.Path, target)
			if err != nil {
				return "", false, err
			}
			if targetChanged {
				f.ic.logger.Info("base schema freshness: symlink target changed on base branch",
					"repo", f.repo, "schema_path", schemaPath, "symlink", link.Path, "symlink_commit", side.ref,
					"target", target, "merge_base_sha", f.mergeBaseSHA, "base_tip_sha", f.baseTipSHA, "head_sha", f.headSHA)
				return target, true, nil
			}
		}
	}
	return "", false, nil
}

// discoveredLinks returns the symlinks schema discovery reads through for
// schemaPath at ref, whose entry there is entry: the path itself when it is a
// symlink to the schema root, and the symlinks directly inside the schema
// root, which discovery reads as namespaces.
func (f *schemaSymlinkFollower) discoveredLinks(ctx context.Context, ref, schemaPath string, entry TreeEntry) ([]TreeEntry, error) {
	switch {
	case entry.Type == "tree":
		return f.directSymlinks(ctx, schemaPath, entry.SHA)
	case entry.Mode == gitSymlinkMode:
		link := TreeEntry{Path: schemaPath, Mode: entry.Mode, Type: entry.Type, SHA: entry.SHA}
		root, err := f.symlinkTarget(ctx, link)
		if err != nil {
			return nil, err
		}
		rootSide, err := f.sideAt(ctx, ref, root)
		if err != nil {
			return nil, fmt.Errorf("resolve symlink %s target %s: %w", schemaPath, root, err)
		}
		if !rootSide.found || rootSide.entry.Type != "tree" {
			f.ic.logger.Debug("base schema freshness: schema path symlink does not name a directory at this commit, so only its own target is compared",
				"repo", f.repo, "schema_path", schemaPath, "target", root, "commit", ref, "target_found", rootSide.found)
			return []TreeEntry{link}, nil
		}
		namespaces, err := f.directSymlinks(ctx, root, rootSide.entry.SHA)
		if err != nil {
			return nil, err
		}
		return append([]TreeEntry{link}, namespaces...), nil
	default:
		return nil, nil
	}
}

// directSymlinks lists the symlinks directly inside the tree treeSHA at dir
// with one shallow, cached tree read.
func (f *schemaSymlinkFollower) directSymlinks(ctx context.Context, dir, treeSHA string) ([]TreeEntry, error) {
	entries, err := f.ic.treeLevel(ctx, f.repo, treeSHA, f.levelCache)
	if err != nil {
		return nil, fmt.Errorf("list %s in repo %s: %w", dir, f.repo, err)
	}
	var links []TreeEntry
	for _, entry := range entries {
		if entry.Mode == gitSymlinkMode {
			entry.Path = path.Join(dir, entry.Path)
			links = append(links, entry)
		}
	}
	return links, nil
}

// targetChanged reports whether target, the target of the symlink at
// linkPath, has a different Git object at the base tip than at the merge
// base.
func (f *schemaSymlinkFollower) targetChanged(ctx context.Context, linkPath, target string) (bool, error) {
	mergeBase, err := f.sideAt(ctx, f.mergeBaseSHA, target)
	if err != nil {
		return false, fmt.Errorf("resolve symlink %s target %s at merge base %s: %w", linkPath, target, f.mergeBaseSHA, err)
	}
	baseTip, err := f.sideAt(ctx, f.baseTipSHA, target)
	if err != nil {
		return false, fmt.Errorf("resolve symlink %s target %s at base tip %s: %w", linkPath, target, f.baseTipSHA, err)
	}
	return !sameGitObject(mergeBase, baseTip), nil
}

// symlinkTarget returns link's repo-relative target, reading its text once
// per distinct blob within maxSchemaSymlinkReads, through the installation's
// blob cache.
func (f *schemaSymlinkFollower) symlinkTarget(ctx context.Context, link TreeEntry) (string, error) {
	text, ok := f.symlinkText[link.SHA]
	if !ok {
		if len(f.symlinkText) >= maxSchemaSymlinkReads {
			return "", fmt.Errorf("schema paths in repo %s hold more than the %d distinct symlinks a comparison reads", f.repo, maxSchemaSymlinkReads)
		}
		var err error
		text, err = f.ic.cachedBlobContent(ctx, f.repo, link.SHA, func(ctx context.Context) (string, error) {
			return f.ic.FetchBlobContent(ctx, f.repo, link.SHA)
		})
		if err != nil {
			return "", fmt.Errorf("read symlink %s in repo %s: %w", link.Path, f.repo, err)
		}
		f.symlinkText[link.SHA] = text
	}
	return symlinkTargetPath(f.repo, link.Path, text)
}

// maxSchemaSymlinkReads bounds how many distinct symlinks a schema change
// comparison reads, so a directory full of links or a chain of them cannot
// turn one comparison into an unbounded number of GitHub reads. Links with
// the same target text share one read. The value is a safety valve, not a
// measured limit: schema directories normally hold a handful of links (an
// environment link, a few shared namespaces), so it leaves wide headroom
// while keeping a comparison's reads small. A comparison that passes half of
// it logs a warning, so a repository growing toward it is visible before its
// earlier approvals stop counting.
const maxSchemaSymlinkReads = 64

// maxSchemaStatementComparisons bounds how many schema files a schema change
// comparison reads to compare their statements, each costing up to four blob
// reads. Only files that both the pull request and the base branch edited are
// compared this way, which a rebase normally produces for a handful of files,
// so the value leaves wide headroom. Past it, a file counts as changed.
const maxSchemaStatementComparisons = 16

// SchemaFileChangeComparer reports whether a pull request's edit to the
// schema file at filePath generates the same schema change on two bases:
// approvedBase to approved at the approved commit, and headBase to head at
// the head. The
// change is the same when the head generates only DDL the approved commit
// generates, and skips only DDL the head's base already made. It is supplied
// by the database's dialect, since only the dialect can understand the file,
// and it may run the files on the database's target to do so. same is false,
// with reason saying why for operator logs, when the head generates DDL the
// approved commit does not, or skips approved DDL its base has not made. An
// error means the files could not be compared, which proves nothing.
type SchemaFileChangeComparer func(ctx context.Context, filePath, approvedBase, approved, headBase, head string) (same bool, reason string, err error)

// SchemaChangeComparison is the outcome of PRSchemaChangeUnchangedSince.
type SchemaChangeComparison struct {
	// Unchanged is true when the pull request's change to the schema paths is
	// the same at both commits.
	Unchanged bool
	// DifferingPath names the first path where the change differs.
	DifferingPath string
	// DifferingPathBaseOnly means that path has the same object at the
	// approved commit and the head, but different objects at their merge
	// bases. The rejection must not claim the file itself changed.
	DifferingPathBaseOnly bool
	// BaseTipSHA, ApprovedMergeBaseSHA, and HeadMergeBaseSHA are the commits
	// the comparison was measured against, for operator logs.
	BaseTipSHA           string
	ApprovedMergeBaseSHA string
	HeadMergeBaseSHA     string
	// BaseMovedForward is true when the head's merge base is the approved
	// commit's merge base or a descendant of it.
	BaseMovedForward bool
	// BaseIsDefaultBranch is true when the pull request targets the
	// repository's default branch. It is false when the default branch is
	// unknown, so unknown base content is never trusted.
	BaseIsDefaultBranch bool
	// StatementComparedPaths are the schema files whose content differs
	// between the approved commit and the head but whose statements were
	// proved the same, for operator logs.
	StatementComparedPaths []string
	// DifferingFile names the differing path's blob at each side, so a
	// caller can show how the pull request's change to it differs. It is nil
	// when the path is a directory or a symlink at any side.
	DifferingFile *SchemaFileBlobs
}

// SchemaFileBlobs names a schema file's blob at the approved commit, the
// head, and the merge base of each. An empty SHA means the file is absent
// there. Content holds the text of the blobs the comparison already read,
// keyed by blob SHA, so a caller reads only the rest.
type SchemaFileBlobs struct {
	ApprovedBase, Approved, HeadBase, Head string
	Content                                map[string]string
}

// PRSchemaChangeUnchangedSince reports whether the change a pull request
// makes to paths is the same at approvedSHA as at headSHA, so an approval of
// approvedSHA still describes the change at the head.
//
// Each commit is measured against its merge base with the base branch's
// current tip: the base branch content it was built on. A path is unchanged
// when the pull request turns the same base content into the same result at
// both commits, or when it leaves the path as its base branch has it at both
// commits, so any difference came from the base branch rather than from the
// pull request. A path the pull request no longer touches at the head is also
// unchanged when the base branch changed it since the approved commit's base:
// what the pull request did there has been replaced by base branch content,
// as when a stacked pull request below this one merges and this one is
// rebased. Both rules hold only when baseRef is defaultBranch, the
// repository's default branch, whose changes are expected to have had their
// own review, and only when the head's base content is newer than the
// approved commit's: the head's merge base must descend from the approved
// commit's. A head rebuilt on older base content would otherwise carry an
// older version of a path the pull request never touched, which nobody
// approved for this change. Identical content on different bases is not
// unchanged either: the head would undo or overwrite the base branch's
// change. Rebasing onto, or merging in, a newer base branch therefore leaves
// the change unchanged; a
// path the pull request edits, adds, deletes, or resolves differently at the
// head does not. Directories that satisfy neither are compared entry by entry.
//
// A schema file the pull request and the base branch both edited, as a
// rebase that combines the two in one file produces, still differs by
// content. When compareStatements is set, such a file is unchanged if the
// dialect proves the head generates only DDL the approved commit generates,
// and skips only DDL the head's base already made (see
// SchemaFileChangeComparer). The file must be a schema file (a .sql file or a
// vschema.json) that is a regular file at all four commits, or one the pull
// request adds, absent at both bases. When the two bases differ the same
// default-branch rule applies, since the head's DDL then rests on base
// content. A nil compareStatements, an ineligible file, a comparer that
// cannot prove the change is the same, or more such files than
// maxSchemaStatementComparisons all leave the file changed.
//
// Git objects are content-addressed, so content is compared by object SHA,
// type, and mode, and a path absent at a commit is compared as absent. A
// symlink's object holds only its target, so every symlink at or inside a
// path is followed and its target compared by the same rule. A symlink whose
// target differs between the commits is compared by the regular file it
// resolves to at each commit instead, so one a rebase repointed at a renamed
// directory keeps the approval when it still resolves to the same change; a
// target that is not a regular file leaves the symlink changed.
//
// An error means the comparison could not be completed and proves nothing:
// GitHub was unavailable, a commit or tree could not be read, a directory was
// too large to list completely, a path runs through a symlink, a symlink
// points outside the repository, or there were more distinct symlinks to read
// than maxSchemaSymlinkReads.
func (ic *InstallationClient) PRSchemaChangeUnchangedSince(ctx context.Context, repo, baseRef, defaultBranch, approvedSHA, headSHA string, paths []string, compareStatements SchemaFileChangeComparer) (SchemaChangeComparison, error) {
	result := SchemaChangeComparison{BaseIsDefaultBranch: defaultBranch != "" && baseRef == defaultBranch}
	baseTipSHA, err := ic.branchTipSHA(ctx, repo, baseRef)
	if err != nil {
		return result, err
	}
	result.BaseTipSHA = baseTipSHA
	if result.ApprovedMergeBaseSHA, err = ic.MergeBaseSHA(ctx, repo, baseTipSHA, approvedSHA); err != nil {
		return result, err
	}
	if result.HeadMergeBaseSHA, err = ic.MergeBaseSHA(ctx, repo, baseTipSHA, headSHA); err != nil {
		return result, err
	}
	if result.BaseMovedForward, err = ic.isAncestorOrSame(ctx, repo, result.ApprovedMergeBaseSHA, result.HeadMergeBaseSHA); err != nil {
		return result, err
	}

	comparer := &schemaChangeComparer{
		ic:                  ic,
		repo:                repo,
		commits:             [4]string{approvedSHA, result.ApprovedMergeBaseSHA, headSHA, result.HeadMergeBaseSHA},
		baseContentReviewed: result.BaseIsDefaultBranch && result.BaseMovedForward,
		levelCache:          make(map[string][]TreeEntry),
		symlinkText:         make(map[string]string),
		compareStatements:   compareStatements,
		blobText:            make(map[string]string),
	}
	differingPath, err := comparer.compare(ctx, paths)
	result.StatementComparedPaths = comparer.statementComparedPaths
	if err != nil {
		return result, fmt.Errorf("compare schema change in %s between approved commit %s and head %s: %w", repo, approvedSHA, headSHA, err)
	}
	result.DifferingPath = differingPath
	result.DifferingPathBaseOnly = comparer.differingPathBaseOnly
	result.DifferingFile = comparer.differingFile
	result.Unchanged = differingPath == ""
	return result, nil
}

// Sides of a schema change comparison, indexing schemaChangeComparer.commits.
const (
	sideApproved = iota
	sideApprovedBase
	sideHead
	sideHeadBase
)

// gitSide is a path's tree entry at one commit; found is false when the path
// is absent there.
type gitSide struct {
	entry TreeEntry
	found bool
}

func sameGitObject(x, y gitSide) bool {
	if x.found != y.found {
		return false
	}
	return !x.found || (x.entry.SHA == y.entry.SHA && x.entry.Type == y.entry.Type && x.entry.Mode == y.entry.Mode)
}

type schemaChangeComparer struct {
	ic      *InstallationClient
	repo    string
	commits [4]string
	// baseContentReviewed is true when the pull request targets the default
	// branch and the head's merge base descends from the approved commit's, so
	// base content that differs between the two is newer default branch
	// content that had its own review.
	baseContentReviewed bool
	levelCache          map[string][]TreeEntry
	// symlinkText caches each symlink object's target text by blob SHA, so
	// links with the same target text cost one read.
	symlinkText map[string]string
	// warnedSymlinkBudget is set once the comparison has logged that it read
	// more than half of maxSchemaSymlinkReads.
	warnedSymlinkBudget bool
	// compareStatements is the dialect's statement comparison, or nil when
	// files are compared by content alone.
	compareStatements SchemaFileChangeComparer
	// blobText caches schema file content by blob SHA for statement
	// comparisons.
	blobText map[string]string
	// statementComparedPaths are the files proved unchanged by their
	// statements; each one used up part of maxSchemaStatementComparisons.
	statementComparedPaths []string
	differingPathBaseOnly  bool
	differingFile          *SchemaFileBlobs
}

type schemaChangeItem struct {
	path  string
	sides [4]gitSide
	// resolved is false for a top-level path or symlink target, whose sides
	// are resolved from the commits when the item is processed.
	resolved bool
	// throughSymlink is true when a symlink at path was replaced by its
	// target on at least one side, so the sides are not the path's own.
	throughSymlink bool
}

// compare walks paths and returns the first one where the pull request's
// change differs, or "" when it is unchanged everywhere.
func (c *schemaChangeComparer) compare(ctx context.Context, paths []string) (string, error) {
	var pending []schemaChangeItem
	for _, p := range paths {
		pending = append(pending, schemaChangeItem{path: path.Clean(p)})
	}
	visited := make(map[string]bool)
	var unchangedDirs []string
	for len(pending) > 0 {
		item := pending[0]
		pending = pending[1:]
		if !item.resolved {
			// An unchanged directory's verdict holds for everything inside it.
			if visited[item.path] || pathInsideAny(item.path, unchangedDirs) {
				continue
			}
			visited[item.path] = true
			for i, commit := range c.commits {
				entry, found, err := c.ic.resolveGitTreeEntry(ctx, c.repo, commit, item.path, c.levelCache)
				if err != nil {
					return "", fmt.Errorf("resolve %s at %s: %w", item.path, commit, err)
				}
				item.sides[i] = gitSide{entry: entry, found: found}
			}
		}

		s := item.sides
		identical := sameGitObject(s[sideApproved], s[sideHead])
		switch {
		case c.pathUnchanged(s):
			sides := []gitSide{s[sideHead]}
			if !identical {
				sides = append(sides, s[sideApproved])
			}
			targets, err := c.symlinkTargets(ctx, item.path, sides)
			if err != nil {
				return "", err
			}
			for _, target := range targets {
				pending = append(pending, schemaChangeItem{path: target})
			}
			if s[sideHead].entry.Type == "tree" || s[sideApproved].entry.Type == "tree" {
				unchangedDirs = append(unchangedDirs, item.path)
			}
		case onlyTrees(s):
			children, err := c.children(ctx, item.path, s)
			if err != nil {
				return "", err
			}
			pending = append(pending, children...)
		default:
			followed, ok, err := c.followSymlinkSides(ctx, item)
			if err != nil {
				return "", err
			}
			if ok {
				// The followed sides are already resolved: re-resolving the
				// path would read the symlinks again, and a top-level path is
				// already visited, so it would be skipped uncompared.
				followed.resolved = true
				followed.throughSymlink = true
				pending = append(pending, followed)
				continue
			}
			same, err := c.sameStatements(ctx, item)
			if err != nil {
				return "", err
			}
			if !same {
				// Equal objects on equal bases already passed pathUnchanged.
				c.differingPathBaseOnly = identical
				c.differingFile = c.fileBlobs(item)
				return item.path, nil
			}
		}
	}
	return "", nil
}

// sameStatements reports whether a file whose content differs between the
// approved commit and the head still generates the same schema change
// statements (see PRSchemaChangeUnchangedSince). Anything short of proof
// returns false, so any doubt counts as a change; an error means GitHub could
// not serve the file's content, or the evaluation was cancelled while the
// dialect compared the file.
func (c *schemaChangeComparer) sameStatements(ctx context.Context, item schemaChangeItem) (bool, error) {
	logAttrs := []any{"repo", c.repo, "path", item.path,
		"approved_sha", c.commits[sideApproved], "head_sha", c.commits[sideHead]}
	if c.compareStatements == nil {
		c.ic.logger.Debug("review gate comparison: schema path differs and its dialect has no statement comparison", logAttrs...)
		return false, nil
	}
	if !statementComparable(item) {
		c.ic.logger.Debug("review gate comparison: schema path differs and is not a regular schema file at every commit, so its statements are not compared", logAttrs...)
		return false, nil
	}
	if !sameGitObject(item.sides[sideApprovedBase], item.sides[sideHeadBase]) && !c.baseContentReviewed {
		c.ic.logger.Info("review gate comparison: schema file differs on two bases that are not both default branch content in order, so its statements are not compared", logAttrs...)
		return false, nil
	}
	if len(c.statementComparedPaths) >= maxSchemaStatementComparisons {
		c.ic.logger.Warn("review gate comparison reached its statement comparison budget; the schema file counts as changed and the approval on the earlier commit does not count",
			append(logAttrs, "statement_comparison_budget", maxSchemaStatementComparisons)...)
		return false, nil
	}
	var contents [4]string
	for i, side := range item.sides {
		// A base the file is absent from is passed as "", which the dialect
		// reads as a file the pull request adds.
		if !side.found {
			continue
		}
		text, ok := c.blobText[side.entry.SHA]
		if !ok {
			var err error
			text, err = c.ic.FetchBlobContent(ctx, c.repo, side.entry.SHA)
			if err != nil {
				return false, fmt.Errorf("read schema file %s at %s in repo %s: %w", item.path, c.commits[i], c.repo, err)
			}
			c.blobText[side.entry.SHA] = text
		}
		contents[i] = text
	}
	same, reason, err := c.compareStatements(ctx, item.path, contents[sideApprovedBase], contents[sideApproved], contents[sideHeadBase], contents[sideHead])
	if err != nil {
		// A comparison cut short by the evaluation's own cancellation proves
		// nothing about the file, so the evaluation fails instead of
		// recording the file as changed.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, fmt.Errorf("compare statements of schema file %s in repo %s: evaluation cancelled: %w",
				item.path, c.repo, errors.Join(ctxErr, err))
		}
		c.ic.logger.Info("review gate comparison: cannot compare a schema file's statements, so it counts as changed",
			append(logAttrs, "error", err)...)
		return false, nil
	}
	if !same {
		c.ic.logger.Info("review gate comparison: schema file generates different statements at the approved commit and the head",
			append(logAttrs, "reason", reason)...)
		return false, nil
	}
	c.ic.logger.Info("review gate comparison: schema file's content differs but it generates the same statements at the approved commit and the head", logAttrs...)
	c.statementComparedPaths = append(c.statementComparedPaths, item.path)
	return true, nil
}

// statementComparable reports whether item is a schema file whose content at
// each commit is one the dialect can parse: a regular file at all
// four commits, or a file the pull request adds, absent at both bases and a
// regular file at the approved commit and the head.
func statementComparable(item schemaChangeItem) bool {
	if !isManagedSchemaFile(item.path) {
		return false
	}
	added := !item.sides[sideApprovedBase].found && !item.sides[sideHeadBase].found
	for i, side := range item.sides {
		if added && (i == sideApprovedBase || i == sideHeadBase) {
			continue
		}
		if !regularFile(side) {
			return false
		}
	}
	return true
}

// regularFile reports whether side is a regular file, not a directory, a
// symlink, or absent.
func regularFile(side gitSide) bool {
	return side.found && side.entry.Type == "blob" && side.entry.Mode != gitSymlinkMode
}

// fileBlobs names the blob at each side of a path that is a regular file or
// absent at every side, with the text of those the comparison already read.
// It returns nil when the path is a directory or a symlink at any side,
// including a symlink whose sides were replaced by its target's.
func (c *schemaChangeComparer) fileBlobs(item schemaChangeItem) *SchemaFileBlobs {
	if item.throughSymlink {
		return nil
	}
	var shas [4]string
	content := make(map[string]string)
	for i, side := range item.sides {
		if !side.found {
			continue
		}
		if !regularFile(side) {
			return nil
		}
		shas[i] = side.entry.SHA
		if text, ok := c.blobText[side.entry.SHA]; ok {
			content[side.entry.SHA] = text
		}
	}
	return &SchemaFileBlobs{
		ApprovedBase: shas[sideApprovedBase],
		Approved:     shas[sideApproved],
		HeadBase:     shas[sideHeadBase],
		Head:         shas[sideHead],
		Content:      content,
	}
}

// pathUnchanged reports whether the pull request's change to a path is the
// same at the approved commit and the head, or differs only by base branch
// content that had its own review: the pull request makes the same change on
// the same base, it leaves the path alone at both commits, or it no longer
// touches a path the base branch has changed since the approval. The last two
// trust base branch content, so they hold only when that content is newer
// default branch content (see baseContentReviewed).
//
// supersededByBase never decides a directory on every side: inside it, a file
// the pull request dropped without the base branch changing it must still
// count as a change, so the directory is compared entry by entry instead.
func (c *schemaChangeComparer) pathUnchanged(s [4]gitSide) bool {
	if sameChange(s) {
		return true
	}
	if !c.baseContentReviewed {
		return false
	}
	return untouchedByPR(s) || (supersededByBase(s) && !onlyTrees(s))
}

// sameChange reports whether the pull request turns the same base content
// into the same result at both commits. Identical results on different bases
// are not the same change: the head would then undo, or overwrite, what the
// base branch changed there.
func sameChange(sides [4]gitSide) bool {
	return sameGitObject(sides[sideApprovedBase], sides[sideHeadBase]) && sameGitObject(sides[sideApproved], sides[sideHead])
}

// untouchedByPR reports whether the pull request leaves the path as its base
// branch has it at both commits, so any difference between them came from the
// base branch.
func untouchedByPR(sides [4]gitSide) bool {
	return sameGitObject(sides[sideApproved], sides[sideApprovedBase]) && sameGitObject(sides[sideHead], sides[sideHeadBase])
}

// supersededByBase reports whether the pull request leaves the path as its
// base branch has it at the head, and the base branch has changed the path
// since the approved commit's base. Whatever the pull request did to the path
// when it was approved has been replaced by base branch content that reached
// the base branch through its own review, as when a stacked pull request
// below this one merges and this one is rebased onto it. A path the pull
// request stopped changing that the base branch did not change is not
// superseded: dropping part of a change is a different change.
func supersededByBase(sides [4]gitSide) bool {
	return sameGitObject(sides[sideHead], sides[sideHeadBase]) && !sameGitObject(sides[sideApprovedBase], sides[sideHeadBase])
}

// onlyTrees reports whether every side where the path exists is a directory,
// so its entries can be compared one by one.
func onlyTrees(sides [4]gitSide) bool {
	for _, side := range sides {
		if side.found && side.entry.Type != "tree" {
			return false
		}
	}
	return true
}

// children lists dir's entries on every side and pairs them by name, so each
// entry is compared at all four commits.
func (c *schemaChangeComparer) children(ctx context.Context, dir string, sides [4]gitSide) ([]schemaChangeItem, error) {
	byName := make(map[string]*schemaChangeItem)
	var names []string
	for i, side := range sides {
		if !side.found {
			continue
		}
		entries, cached := c.levelCache[side.entry.SHA]
		if !cached {
			var err error
			entries, _, err = c.ic.fetchGitTreeShallow(ctx, c.repo, side.entry.SHA)
			if err != nil {
				return nil, fmt.Errorf("list %s at %s: %w", dir, c.commits[i], err)
			}
			c.levelCache[side.entry.SHA] = entries
		}
		for _, entry := range entries {
			child, ok := byName[entry.Path]
			if !ok {
				child = &schemaChangeItem{path: path.Join(dir, entry.Path), resolved: true}
				byName[entry.Path] = child
				names = append(names, entry.Path)
			}
			child.sides[i] = gitSide{entry: entry, found: true}
		}
	}
	sort.Strings(names)
	items := make([]schemaChangeItem, 0, len(names))
	for _, name := range names {
		items = append(items, *byName[name])
	}
	return items, nil
}

// followSymlinkSides returns item with every symlink side replaced by the
// regular file its target names at that side's commit, so a symlink the pull
// request repointed is compared by the file it resolves to, as when a rebase
// moves the target to a directory the base branch renamed. ok is false, and
// the item is compared as it is, when no side is a symlink or a target is not
// a regular file at its commit: absent, a directory, another symlink, or a
// path that runs through one.
func (c *schemaChangeComparer) followSymlinkSides(ctx context.Context, item schemaChangeItem) (schemaChangeItem, bool, error) {
	followed := item
	hasSymlink := false
	for i, side := range item.sides {
		if !side.found || side.entry.Mode != gitSymlinkMode {
			continue
		}
		hasSymlink = true
		targets, err := c.resolveSymlinks(ctx, []TreeEntry{{Path: item.path, Mode: side.entry.Mode, Type: side.entry.Type, SHA: side.entry.SHA}})
		if err != nil {
			return item, false, err
		}
		logAttrs := []any{"repo", c.repo, "path", item.path, "target", targets[0], "commit", c.commits[i],
			"approved_sha", c.commits[sideApproved], "head_sha", c.commits[sideHead]}
		entry, found, err := c.ic.resolveGitTreeEntry(ctx, c.repo, c.commits[i], targets[0], c.levelCache)
		if errors.Is(err, errGitPathThroughNonTree) {
			c.ic.logger.Debug("review gate comparison: schema symlink's target runs through another symlink, so the symlink is compared as it is", logAttrs...)
			return item, false, nil
		}
		if err != nil {
			return item, false, fmt.Errorf("resolve symlink %s target %s at %s in repo %s: %w", item.path, targets[0], c.commits[i], c.repo, err)
		}
		target := gitSide{entry: entry, found: found}
		if !regularFile(target) {
			c.ic.logger.Debug("review gate comparison: schema symlink's target is not a regular file, so the symlink is compared as it is",
				append(logAttrs, "target_found", found, "target_type", entry.Type, "target_mode", entry.Mode)...)
			return item, false, nil
		}
		followed.sides[i] = target
	}
	return followed, hasSymlink, nil
}

// symlinkTargets returns the repo-relative target of the symlink at p, or of
// every symlink inside the directory at p, on each of sides.
func (c *schemaChangeComparer) symlinkTargets(ctx context.Context, p string, sides []gitSide) ([]string, error) {
	var links []TreeEntry
	listed := make(map[string]bool)
	for _, side := range sides {
		if !side.found || listed[side.entry.SHA] {
			continue
		}
		listed[side.entry.SHA] = true
		switch {
		case side.entry.Type == "tree":
			dirLinks, err := c.ic.symlinksInTree(ctx, c.repo, p, side.entry.SHA)
			if err != nil {
				return nil, err
			}
			links = append(links, dirLinks...)
		case side.entry.Mode == gitSymlinkMode:
			links = append(links, TreeEntry{Path: p, Mode: side.entry.Mode, Type: side.entry.Type, SHA: side.entry.SHA})
		}
	}
	return c.resolveSymlinks(ctx, links)
}

// resolveSymlinks returns the repo-relative target of each link. Every link
// whose target text has not been read yet costs a blob read, so the budget is
// checked for all of them before any is read.
func (c *schemaChangeComparer) resolveSymlinks(ctx context.Context, links []TreeEntry) ([]string, error) {
	unread := make(map[string]bool)
	for _, link := range links {
		if _, ok := c.symlinkText[link.SHA]; !ok {
			unread[link.SHA] = true
		}
	}
	distinct := len(c.symlinkText) + len(unread)
	if distinct > maxSchemaSymlinkReads {
		return nil, fmt.Errorf("schema paths in repo %s hold %d distinct symlinks, more than the %d a comparison reads",
			c.repo, distinct, maxSchemaSymlinkReads)
	}
	if distinct > maxSchemaSymlinkReads/2 && !c.warnedSymlinkBudget {
		c.warnedSymlinkBudget = true
		c.ic.logger.Warn("review gate comparison read more than half of its symlink budget; past the budget, approvals on earlier commits stop counting",
			"repo", c.repo, "approved_sha", c.commits[sideApproved], "head_sha", c.commits[sideHead],
			"distinct_symlinks", distinct, "symlink_budget", maxSchemaSymlinkReads)
	}
	targets := make([]string, 0, len(links))
	for _, link := range links {
		text, ok := c.symlinkText[link.SHA]
		if !ok {
			var err error
			text, err = c.ic.FetchBlobContent(ctx, c.repo, link.SHA)
			if err != nil {
				return nil, fmt.Errorf("read symlink %s in repo %s: %w", link.Path, c.repo, err)
			}
			c.symlinkText[link.SHA] = text
		}
		target, err := symlinkTargetPath(c.repo, link.Path, text)
		if err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, nil
}

// repositoryDefaultBranch returns the name of repo's default branch.
func (ic *InstallationClient) repositoryDefaultBranch(ctx context.Context, repo string) (string, error) {
	owner, repoName := splitRepo(repo)
	repository, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchRepository, "resolve repository default branch", []any{"repo", repo}, func(ctx context.Context) (*gh.Repository, error) {
		repository, _, err := ic.client.Repositories.Get(ctx, owner, repoName)
		if err != nil {
			return nil, fmt.Errorf("get repository: %w", classifyGitHubAPIError(err))
		}
		return repository, nil
	})
	if err != nil {
		return "", err
	}
	defaultBranch := repository.GetDefaultBranch()
	if defaultBranch == "" {
		return "", fmt.Errorf("repository %s reports no default branch", repo)
	}
	return defaultBranch, nil
}

// branchTipSHA resolves branch to the commit it points at now.
func (ic *InstallationClient) branchTipSHA(ctx context.Context, repo, branch string) (string, error) {
	owner, repoName := splitRepo(repo)
	tip, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchRef, "resolve branch tip", []any{"repo", repo, "branch", branch}, func(ctx context.Context) (*gh.Reference, error) {
		ref, _, err := ic.client.Git.GetRef(ctx, owner, repoName, "heads/"+branch)
		if err != nil {
			return nil, fmt.Errorf("get ref heads/%s: %w", branch, classifyGitHubAPIError(err))
		}
		return ref, nil
	})
	if err != nil {
		return "", err
	}
	tipSHA := tip.GetObject().GetSHA()
	if tipSHA == "" {
		return "", fmt.Errorf("ref heads/%s for %s resolved to no commit", branch, repo)
	}
	return tipSHA, nil
}

// isAncestorOrSame reports whether ancestorSHA is descendantSHA or one of its
// ancestors: their merge base is ancestorSHA itself.
func (ic *InstallationClient) isAncestorOrSame(ctx context.Context, repo, ancestorSHA, descendantSHA string) (bool, error) {
	if ancestorSHA == descendantSHA {
		return true, nil
	}
	mergeBase, err := ic.MergeBaseSHA(ctx, repo, ancestorSHA, descendantSHA)
	if err != nil {
		return false, err
	}
	return mergeBase == ancestorSHA, nil
}

// MergeBaseSHA returns the merge base of baseSHA and headSHA.
func (ic *InstallationClient) MergeBaseSHA(ctx context.Context, repo, baseSHA, headSHA string) (string, error) {
	owner, repoName := splitRepo(repo)
	comparison, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationCompareCommits, "find merge base", []any{"repo", repo, "base_sha", baseSHA, "head_sha", headSHA}, func(ctx context.Context) (*gh.CommitsComparison, error) {
		comparison, _, err := ic.client.Repositories.CompareCommits(ctx, owner, repoName, baseSHA, headSHA, &gh.ListOptions{PerPage: 1})
		if err != nil {
			return nil, fmt.Errorf("compare commits %s...%s: %w", baseSHA, headSHA, classifyGitHubAPIError(err))
		}
		return comparison, nil
	})
	if err != nil {
		return "", err
	}
	mergeBase := comparison.GetMergeBaseCommit().GetSHA()
	if mergeBase == "" {
		return "", fmt.Errorf("compare commits %s...%s for %s returned no merge base", baseSHA, headSHA, repo)
	}
	return mergeBase, nil
}

// symlinksInTree lists the directory tree treeSHA at dir and returns every
// symlink inside it, with repo-relative paths.
func (ic *InstallationClient) symlinksInTree(ctx context.Context, repo, dir, treeSHA string) ([]TreeEntry, error) {
	entries, truncated, err := ic.FetchGitTree(ctx, repo, treeSHA)
	if err != nil {
		return nil, fmt.Errorf("list schema path %s in repo %s: %w", dir, repo, err)
	}
	if truncated {
		return nil, fmt.Errorf("list schema path %s in repo %s: %w", dir, repo, ErrGitTreeTruncated)
	}
	var symlinks []TreeEntry
	for _, entry := range entries {
		if entry.Mode == gitSymlinkMode {
			entry.Path = path.Join(dir, entry.Path)
			symlinks = append(symlinks, entry)
		}
	}
	return symlinks, nil
}

// symlinkTargetPath returns the target of the symlink at linkPath, whose
// object holds text, as a repo-relative path. A target is relative to the
// directory holding the link; one that is absolute or escapes the repository
// is an error.
func symlinkTargetPath(repo, linkPath, text string) (string, error) {
	target := strings.TrimSpace(text)
	if target == "" {
		return "", fmt.Errorf("symlink %s in repo %s has an empty target", linkPath, repo)
	}
	if strings.HasPrefix(target, "/") {
		return "", fmt.Errorf("symlink %s in repo %s points to absolute path %s", linkPath, repo, target)
	}
	resolved := path.Clean(path.Join(path.Dir(linkPath), target))
	if resolved == ".." || strings.HasPrefix(resolved, "../") {
		return "", fmt.Errorf("symlink %s in repo %s points outside the repository: %s", linkPath, repo, target)
	}
	return resolved, nil
}

// pathInsideAny reports whether p is one of dirs or lies beneath one.
func pathInsideAny(p string, dirs []string) bool {
	for _, dir := range dirs {
		if dir == "." || p == dir || strings.HasPrefix(p, dir+"/") {
			return true
		}
	}
	return false
}

// ResolveDefaultBranchTip reads the exact commit used to scope proposed files.
func (ic *InstallationClient) ResolveDefaultBranchTip(ctx context.Context, repo string) (string, error) {
	owner, repoName := splitRepo(repo)
	defaultBranch, err := ic.repositoryDefaultBranch(ctx, repo)
	if err != nil {
		return "", err
	}

	// Pin the tip up front so a commit landing on the default branch mid-pass
	// cannot leave some files compared against one commit and some against the
	// next.
	tip, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchRef, "resolve default branch tip", []any{"repo", repo, "default_branch", defaultBranch}, func(ctx context.Context) (*gh.Reference, error) {
		ref, _, err := ic.client.Git.GetRef(ctx, owner, repoName, "heads/"+defaultBranch)
		if err != nil {
			return nil, fmt.Errorf("get ref heads/%s: %w", defaultBranch, classifyGitHubAPIError(err))
		}
		return ref, nil
	})
	if err != nil {
		return "", err
	}
	defaultTipSHA := tip.GetObject().GetSHA()
	if defaultTipSHA == "" {
		return "", fmt.Errorf("ref heads/%s for %s resolved to no commit", defaultBranch, repo)
	}

	return defaultTipSHA, nil
}

// PRFilesProposedAgainstDefaultBranch narrows a pull request's changed files to
// the ones it actually proposes, and returns the pinned default branch tip the
// narrowing was measured against for operator logs.
//
// GitHub computes a pull request's file list against its base branch, so a
// branch whose base lags — or briefly points at the wrong branch, as a stacked
// pull request's does while it is being restacked — carries files that belong
// to the history it has not caught up with, not to the change under review.
// Discovery treats one changed schema file as enough to make a pull request
// that database's pull request, so an inherited file is enough to plan a
// database the author never touched.
//
// A file is kept when its object at headSHA differs from the object at the
// default branch tip, which is what "this pull request proposes it" means: if
// the content already matches what the default branch declares, merging changes
// nothing for that file. A rename is also kept when it vacates a schema or
// config path the default branch still holds, since merging it stops declaring
// that file's tables or that config's database. The default branch is the
// right yardstick because it is the one SchemaBot already privileges — the
// post-merge reconcile runs for it alone, and a registered repository cannot be
// pointed at another ref.
//
// Every kept file is one of files, unchanged except that a rename the default
// branch already holds has its PreviousFilename cleared, so this can only ever
// narrow discovery: it cannot surface a database that was not already
// discovered.
// Only the files discovery keys on are compared, so a pull request that touches
// no schema costs no API calls.
func (ic *InstallationClient) PRFilesProposedAgainstDefaultBranch(ctx context.Context, repo, headSHA string, files []PRFile) (proposed []PRFile, defaultTipSHA string, err error) {
	if !HasDiscoveryInputFiles(files) {
		return files, "", nil
	}

	defaultTipSHA, err = ic.ResolveDefaultBranchTip(ctx, repo)
	if err != nil {
		return nil, "", err
	}

	// One cache serves both refs: it is keyed by tree SHA, and the two refs
	// share the subtrees they have in common.
	levelCache := make(map[string][]TreeEntry)
	// Every current path is compared up front, together, so the comparison
	// takes as long as the deepest path rather than as long as every level
	// read one after another. The vacated paths below are rare and walk the
	// levels this already cached.
	currentDiffers, err := ic.pathsDifferFromDefaultBranch(ctx, repo, headSHA, defaultTipSHA, comparedCurrentPaths(files), levelCache)
	if err != nil {
		return nil, defaultTipSHA, err
	}
	proposed = make([]PRFile, 0, len(files))
	for _, file := range files {
		if !isDiscoveryInputPRFile(file) {
			proposed = append(proposed, file)
			continue
		}
		// The current path and the vacated path are separate claims, so each
		// is measured on its own: a pull request can edit the destination of a
		// rename the default branch already holds without proposing the
		// removal again.
		keep := false
		if comparesCurrentPath(file) {
			keep = currentDiffers[file.Filename]
		}
		// A rename proposes vacating its previous schema or config path only
		// when the head lacks that path and the default branch still declares
		// it; a rename the default branch already holds is inherited history,
		// so its previous path is cleared and discovery does not resolve the
		// config that managed it.
		if vacated, ok := renamedAwayDiscoveryInputPath(file); ok {
			removes, err := ic.pathRemovedFromDefaultBranch(ctx, repo, headSHA, defaultTipSHA, vacated, levelCache)
			if err != nil {
				return nil, defaultTipSHA, err
			}
			if removes {
				keep = true
			} else {
				file.PreviousFilename = ""
			}
		}
		if keep {
			proposed = append(proposed, file)
		}
	}
	return proposed, defaultTipSHA, nil
}

// comparesCurrentPath reports whether a discovery input's current path is
// compared with the default branch tip: a schema file or config, or a symlink,
// which can stand in for either.
func comparesCurrentPath(file PRFile) bool {
	return file.Symlink || isDiscoveryInputFile(file.Filename)
}

// comparedCurrentPaths returns the current path of every changed file
// comparesCurrentPath measures.
func comparedCurrentPaths(files []PRFile) []string {
	var paths []string
	for _, file := range files {
		if isDiscoveryInputPRFile(file) && comparesCurrentPath(file) {
			paths = append(paths, file.Filename)
		}
	}
	return paths
}

// renamedAwayDiscoveryInputPath reports the path a rename vacated when that
// path is a discovery input other than the file's current path: a schema file,
// as renamedAwaySchemaPath reports, or a SchemaBot config. Moving a config
// away stops the default branch declaring the database it configured, so the
// narrowing measures that vacated path the same way as a schema file's.
func renamedAwayDiscoveryInputPath(file PRFile) (string, bool) {
	if vacated, ok := renamedAwaySchemaPath(file); ok {
		return vacated, true
	}
	if isRenamedPRFile(file.Status) && isConfigFile(file.PreviousFilename) && file.PreviousFilename != file.Filename {
		return file.PreviousFilename, true
	}
	return "", false
}

// pathDiffersFromDefaultBranch reports whether objectPath at headSHA differs
// from the default branch tip: added, deleted, changed in content or type, or
// turned into or out of a symlink, so a regular file turned into a symlink
// with the same bytes differs.
func (ic *InstallationClient) pathDiffersFromDefaultBranch(ctx context.Context, repo, headSHA, defaultTipSHA, objectPath string, levelCache map[string][]TreeEntry) (bool, error) {
	headEntry, headFound, err := ic.resolveComparableTreeEntry(ctx, repo, headSHA, objectPath, levelCache)
	if err != nil {
		return false, fmt.Errorf("resolve %s at head %s: %w", objectPath, headSHA, err)
	}
	defaultEntry, defaultFound, err := ic.resolveComparableTreeEntry(ctx, repo, defaultTipSHA, objectPath, levelCache)
	if err != nil {
		return false, fmt.Errorf("resolve %s at default branch tip %s: %w", objectPath, defaultTipSHA, err)
	}
	if headFound != defaultFound {
		// Added by this pull request, or deleted by it.
		return true, nil
	}
	if !headFound {
		return false, nil
	}
	return headEntry.SHA != defaultEntry.SHA || headEntry.Type != defaultEntry.Type || symlinkModeChanged(headEntry, defaultEntry), nil
}

// symlinkModeChanged reports whether exactly one of two tree entries is a
// symlink. A symlink and a regular file holding the same bytes share a blob
// SHA, so only the mode tells them apart. Other mode changes, such as making
// a schema file executable, change nothing a plan reads.
func symlinkModeChanged(a, b TreeEntry) bool {
	return (a.Mode == gitSymlinkMode) != (b.Mode == gitSymlinkMode)
}

// resolveComparableTreeEntry resolves objectPath at ref like
// resolveGitTreeEntry, reporting a path that runs through a file or symlink
// as absent, as resolveGitObjectSHA does.
func (ic *InstallationClient) resolveComparableTreeEntry(ctx context.Context, repo, ref, objectPath string, levelCache map[string][]TreeEntry) (TreeEntry, bool, error) {
	entry, found, err := ic.resolveGitTreeEntry(ctx, repo, ref, objectPath, levelCache)
	if errors.Is(err, errGitPathThroughNonTree) {
		return TreeEntry{}, false, nil
	}
	return entry, found, err
}

// pathRemovedFromDefaultBranch reports whether merging headSHA removes
// objectPath: the default branch tip holds it and the head does not.
func (ic *InstallationClient) pathRemovedFromDefaultBranch(ctx context.Context, repo, headSHA, defaultTipSHA, objectPath string, levelCache map[string][]TreeEntry) (bool, error) {
	_, _, headFound, err := ic.resolveGitObjectSHA(ctx, repo, headSHA, objectPath, levelCache)
	if err != nil {
		return false, fmt.Errorf("resolve vacated %s at head %s: %w", objectPath, headSHA, err)
	}
	if headFound {
		return false, nil
	}
	_, _, defaultFound, err := ic.resolveGitObjectSHA(ctx, repo, defaultTipSHA, objectPath, levelCache)
	if err != nil {
		return false, fmt.Errorf("resolve vacated %s at default branch tip %s: %w", objectPath, defaultTipSHA, err)
	}
	return defaultFound, nil
}

// CheckRunOptions contains options for creating or updating a GitHub Check Run.
type CheckRunOptions struct {
	Name       string
	Status     string // "queued", "in_progress", "completed"
	Conclusion string // "success", "failure", "neutral", "action_required"
	Output     *CheckRunOutput
	Actions    []CheckRunAction
}

// CheckRunOutput is the detailed output of a check run.
type CheckRunOutput struct {
	Title   string
	Summary string
	Text    string
}

// CheckRunAction is a clickable action button in a check run.
type CheckRunAction struct {
	Label       string
	Description string
	Identifier  string
}

// CreateCheckRun creates a GitHub Check Run. Returns the check run ID.
func (ic *InstallationClient) CreateCheckRun(ctx context.Context, repo, headSHA string, opts CheckRunOptions) (int64, error) {
	owner, repoName := splitRepo(repo)

	createOpts := gh.CreateCheckRunOptions{
		Name:    opts.Name,
		HeadSHA: headSHA,
		Status:  new(opts.Status),
	}

	if opts.Status == "completed" {
		createOpts.Conclusion = new(opts.Conclusion)
	}

	if opts.Output != nil {
		createOpts.Output = &gh.CheckRunOutput{
			Title:   new(opts.Output.Title),
			Summary: new(opts.Output.Summary),
		}
		if opts.Output.Text != "" {
			createOpts.Output.Text = new(opts.Output.Text)
		}
	}

	for _, action := range opts.Actions {
		createOpts.Actions = append(createOpts.Actions, &gh.CheckRunAction{
			Label:       action.Label,
			Description: action.Description,
			Identifier:  action.Identifier,
		})
	}

	result, _, err := ic.client.Checks.CreateCheckRun(ctx, owner, repoName, createOpts)
	if err != nil {
		return 0, fmt.Errorf("create check run: %w", err)
	}
	return result.GetID(), nil
}

// UpdateCheckRun updates an existing GitHub Check Run.
func (ic *InstallationClient) UpdateCheckRun(ctx context.Context, repo string, checkRunID int64, opts CheckRunOptions) error {
	owner, repoName := splitRepo(repo)

	updateOpts := gh.UpdateCheckRunOptions{
		Name: opts.Name,
	}

	if opts.Status != "" {
		updateOpts.Status = new(opts.Status)
	}

	if opts.Status == "completed" {
		updateOpts.Conclusion = new(opts.Conclusion)
	}

	if opts.Output != nil {
		updateOpts.Output = &gh.CheckRunOutput{
			Title:   new(opts.Output.Title),
			Summary: new(opts.Output.Summary),
		}
		if opts.Output.Text != "" {
			updateOpts.Output.Text = new(opts.Output.Text)
		}
	}

	for _, action := range opts.Actions {
		updateOpts.Actions = append(updateOpts.Actions, &gh.CheckRunAction{
			Label:       action.Label,
			Description: action.Description,
			Identifier:  action.Identifier,
		})
	}

	_, _, err := ic.client.Checks.UpdateCheckRun(ctx, owner, repoName, checkRunID, updateOpts)
	if err != nil {
		return fmt.Errorf("update check run: %w", err)
	}
	return nil
}

// CheckRunResult holds the key fields from a GitHub Check Run.
type CheckRunResult struct {
	ID         int64
	Name       string
	Status     string // "queued", "in_progress", "completed"
	Conclusion string // "success", "failure", "neutral", "action_required"
	// Title is the run's output title; empty when the run has none.
	Title   string
	Summary string
	// StartedAt is when the Check Run was started; zero when GitHub did not
	// report a start time. Lets callers judge how long a run that never
	// completed has been sitting.
	StartedAt time.Time
}

// FindCheckRunByName searches for a check run on a specific commit by name.
// Only check runs created by a trusted SchemaBot GitHub App are considered:
// this deployment's own App plus any configured trusted sibling deployment
// Apps. A same-named check run created by any other app (for example a GitHub
// Actions job configured with a matching name) can never satisfy a gate that
// relies on this lookup; the slugs of such apps are returned so callers can
// tell "no check exists" apart from "a check exists but its App is not
// trusted" and surface the right remediation. When multiple trusted-app runs
// share the name, the most recently created one (highest check run ID) is
// returned.
//
// Returns a nil run if no trusted-app check run matches. Returns an error
// when the own app slug is unknown and no trusted sibling slugs are
// configured — check run ownership cannot be verified against anything, and
// callers must fail closed instead of trusting a same-named run.
func (ic *InstallationClient) FindCheckRunByName(ctx context.Context, repo, headSHA, checkName string) (*CheckRunResult, []string, error) {
	if ic.loadAppSlug() == "" && len(ic.trustedCheckAppSlugs) == 0 {
		return nil, nil, fmt.Errorf("find check run %q on %s@%s: GitHub App slug is unavailable and no trusted sibling App slugs are configured, check run ownership cannot be verified", checkName, repo, headSHA)
	}

	owner, repoName := splitRepo(repo)
	ctx = withGitHubRateLimitContext(ctx, metrics.GitHubOperationListCheckRunsForRef, repo)
	opts := &gh.ListCheckRunsOptions{
		CheckName: new(checkName),
		ListOptions: gh.ListOptions{
			PerPage: 100,
		},
	}

	var newest *CheckRunResult
	var untrustedApps []string
	seenUntrusted := make(map[string]struct{})
	for {
		var resp *gh.Response
		result, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationListCheckRunsForRef, "list check runs by name", []any{"repo", repo, "head_sha", headSHA, "check_name", checkName}, func(ctx context.Context) (*gh.ListCheckRunsResults, error) {
			res, listResp, listErr := ic.client.Checks.ListCheckRunsForRef(ctx, owner, repoName, headSHA, opts)
			if listErr != nil {
				return nil, classifyGitHubAPIError(listErr)
			}
			resp = listResp
			return res, nil
		})
		if err != nil {
			return nil, nil, fmt.Errorf("list check runs named %q on %s@%s: %w", checkName, repo, headSHA, err)
		}
		if result != nil {
			for _, run := range result.CheckRuns {
				if !ic.isTrustedCheckAppSlug(run.GetApp().GetSlug()) {
					ic.logger.Warn("ignoring same-named check run created by an untrusted GitHub App",
						"repo", repo, "head_sha", headSHA, "check_name", checkName,
						"check_run_id", run.GetID(), "app_slug", run.GetApp().GetSlug())
					slug := run.GetApp().GetSlug()
					if _, seen := seenUntrusted[slug]; !seen {
						seenUntrusted[slug] = struct{}{}
						untrustedApps = append(untrustedApps, slug)
					}
					continue
				}
				if newest == nil || run.GetID() > newest.ID {
					newest = &CheckRunResult{
						ID:         run.GetID(),
						Name:       run.GetName(),
						Status:     run.GetStatus(),
						Conclusion: run.GetConclusion(),
						Title:      run.GetOutput().GetTitle(),
						Summary:    run.GetOutput().GetSummary(),
						StartedAt:  run.GetStartedAt().Time,
					}
				}
			}
		}
		if resp == nil || resp.NextPage == 0 {
			break
		}
		opts.Page = resp.NextPage
	}

	return newest, untrustedApps, nil
}

// PRCheckStatus represents the status of a single PR check (check run or commit
// status). Status is "completed" once the check has concluded; any other value
// ("in_progress", "queued", "pending", "waiting", "requested", or one GitHub
// adds later) means it has not, and callers must treat it as unfinished rather
// than match a fixed list.
type PRCheckStatus struct {
	Name        string
	Status      string // "completed", or any other status GitHub reports for an unfinished check
	Conclusion  string // "success", "failure", "neutral", "skipped", etc.
	AppSlug     string // creating GitHub App slug; empty for commit statuses
	IsSchemaBot bool   // true if this check was created by a trusted SchemaBot GitHub App
}

// isOwnAppSlug returns true if the given slug belongs to this SchemaBot
// instance. An empty slug never matches — both to handle StatusContext rows
// (which have no App) and to fail closed when ic.appSlug has not yet been
// fetched, so cached rows are never misclassified as SchemaBot's own.
func (ic *InstallationClient) isOwnAppSlug(slug string) bool {
	if slug == "" {
		return false
	}
	own := ic.loadAppSlug()
	if own == "" {
		return false
	}
	return strings.EqualFold(slug, own)
}

// isTrustedCheckAppSlug returns true if the given slug belongs to a SchemaBot
// deployment this instance trusts: its own App or a configured trusted sibling
// deployment App. An empty slug never matches, so StatusContext rows (which
// have no App) and unverifiable rows fail closed.
func (ic *InstallationClient) isTrustedCheckAppSlug(slug string) bool {
	if slug == "" {
		return false
	}
	if ic.isOwnAppSlug(slug) {
		return true
	}
	for _, trusted := range ic.trustedCheckAppSlugs {
		if strings.EqualFold(slug, trusted) {
			return true
		}
	}
	return false
}

// GetPRCheckStatuses fetches check runs and commit statuses for a ref via REST.
// SchemaBot check runs are identified via the GitHub App slug (more reliable
// than name matching): this deployment's own App plus any configured trusted
// sibling deployment Apps. Sibling deployments' aggregate checks are governed
// by SchemaBot's own promotion and merge gates, so they are classified as
// SchemaBot checks rather than treated as external CI.
//
// Concurrent calls for the same (repo, ref) collapse to a single upstream
// GitHub read via the Client-shared singleflight (when configured), so
// a webhook delivery or command burst that fans out to multiple gate
// checks for the same commit shares the upstream work — even across the
// short-lived InstallationClients spawned per delivery.
//
// requiredChecks is optional. When provided, commit statuses are fetched first;
// if they contain every configured required check, check runs are not fetched.
// This keeps status-only gates from depending on unrelated check-run access.
//
// The singleflight delivers identity-independent rows; IsSchemaBot is re-derived
// per call against this client's appSlug snapshot so a shared fetch delivered to
// N waiters with different appSlug snapshots is classified correctly for each.
func (ic *InstallationClient) GetPRCheckStatuses(ctx context.Context, repo string, ref string, requiredChecks []string) ([]PRCheckStatus, error) {
	var (
		rows []CheckStatusRow
		err  error
	)
	if ic.checkStatusSingleflight == nil {
		rows, err = ic.fetchPRCheckStatuses(ctx, repo, ref, requiredChecks)
	} else {
		// The singleflight supplies its own ctx to the fetch so a
		// caller cancelling cannot abort the shared GitHub request and
		// fail unrelated waiters.
		rows, err = ic.checkStatusSingleflight.Do(ctx, repo, checkStatusSingleflightKey(ref, requiredChecks), func(fetchCtx context.Context) ([]CheckStatusRow, error) {
			return ic.fetchPRCheckStatuses(fetchCtx, repo, ref, requiredChecks)
		})
	}
	if err != nil {
		return nil, err
	}

	out := make([]PRCheckStatus, len(rows))
	for i, r := range rows {
		out[i] = PRCheckStatus{
			Name:        r.Name,
			Status:      r.Status,
			Conclusion:  r.Conclusion,
			AppSlug:     r.AppSlug,
			IsSchemaBot: ic.isTrustedCheckAppSlug(r.AppSlug),
		}
	}
	return out, nil
}

// CheckStatusAccessDiagnostic captures what SchemaBot can prove about the
// installation token's ability to read the REST resources underlying the PR
// check-status gate.
type CheckStatusAccessDiagnostic struct {
	ChecksReadable         bool
	CommitStatusesReadable bool
	ChecksError            string
	CommitStatusesError    string
	MissingPermissions     []string
}

// DiagnoseCheckStatusAccess probes REST endpoints used to reconstruct a PR's
// checks/statuses. It is intended for error reporting after check-status reads
// fail, not for the hot success path.
func (ic *InstallationClient) DiagnoseCheckStatusAccess(ctx context.Context, repo string, ref string) CheckStatusAccessDiagnostic {
	owner, repoName := splitRepo(repo)
	d := CheckStatusAccessDiagnostic{}

	checksCtx := withGitHubRateLimitContext(ctx, metrics.GitHubOperationListCheckRunsForRef, repo)
	if _, _, err := ic.client.Checks.ListCheckRunsForRef(checksCtx, owner, repoName, ref, &gh.ListCheckRunsOptions{ListOptions: gh.ListOptions{PerPage: 1}}); err != nil {
		d.ChecksError = err.Error()
		if isResourceNotAccessible(err) {
			d.MissingPermissions = append(d.MissingPermissions, "Checks: Read")
		}
	} else {
		d.ChecksReadable = true
	}

	statusesCtx := withGitHubRateLimitContext(ctx, metrics.GitHubOperationGetCombinedStatus, repo)
	if _, _, err := ic.client.Repositories.GetCombinedStatus(statusesCtx, owner, repoName, ref, &gh.ListOptions{PerPage: 1}); err != nil {
		d.CommitStatusesError = err.Error()
		if isResourceNotAccessible(err) {
			d.MissingPermissions = append(d.MissingPermissions, "Commit statuses: Read")
		}
	} else {
		d.CommitStatusesReadable = true
	}

	return d
}

func isResourceNotAccessible(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Resource not accessible")
}

// fetchPRCheckStatuses performs the actual REST reads for GetPRCheckStatuses,
// returning identity-independent rows suitable for sharing across
// InstallationClients with different appSlug snapshots.
func (ic *InstallationClient) fetchPRCheckStatuses(ctx context.Context, repo string, ref string, requiredChecks []string) ([]CheckStatusRow, error) {
	owner, repoName := splitRepo(repo)

	var out []CheckStatusRow
	statusRows, err := ic.fetchCommitStatusRows(ctx, owner, repoName, repo, ref)
	if err != nil {
		return nil, err
	}
	out = append(out, statusRows...)

	if len(requiredChecks) > 0 && checkRowsContainRequiredChecks(statusRows, requiredChecks) {
		return out, nil
	}

	checkRows, err := ic.fetchCheckRunRows(ctx, owner, repoName, repo, ref)
	if err != nil {
		return nil, err
	}
	out = append(out, checkRows...)
	return out, nil
}

func (ic *InstallationClient) fetchCommitStatusRows(ctx context.Context, owner, repoName, repo, ref string) ([]CheckStatusRow, error) {
	ctx = withGitHubRateLimitContext(ctx, metrics.GitHubOperationGetCombinedStatus, repo)
	opts := &gh.ListOptions{PerPage: 100}
	var out []CheckStatusRow
	for {
		var resp *gh.Response
		combined, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationGetCombinedStatus, "get combined commit status", []any{"repo", repo, "ref", ref}, func(ctx context.Context) (*gh.CombinedStatus, error) {
			res, statusResp, statusErr := ic.client.Repositories.GetCombinedStatus(ctx, owner, repoName, ref, opts)
			if statusErr != nil {
				return nil, classifyGitHubAPIError(statusErr)
			}
			resp = statusResp
			return res, nil
		})
		if err != nil {
			return nil, fmt.Errorf("get combined commit status for %s@%s: %w", repo, ref, err)
		}
		if combined != nil {
			for _, status := range combined.Statuses {
				state, conclusion := mapLegacyStatusState(status.GetState())
				out = append(out, CheckStatusRow{
					Name:       status.GetContext(),
					Status:     state,
					Conclusion: conclusion,
				})
			}
		}
		if resp == nil || resp.NextPage == 0 {
			break
		}
		opts.Page = resp.NextPage
	}
	return out, nil
}

func (ic *InstallationClient) fetchCheckRunRows(ctx context.Context, owner, repoName, repo, ref string) ([]CheckStatusRow, error) {
	ctx = withGitHubRateLimitContext(ctx, metrics.GitHubOperationListCheckRunsForRef, repo)
	filter := "latest"
	opts := &gh.ListCheckRunsOptions{Filter: &filter, ListOptions: gh.ListOptions{PerPage: 100}}
	var out []CheckStatusRow
	for {
		var resp *gh.Response
		result, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationListCheckRunsForRef, "list check runs", []any{"repo", repo, "ref", ref}, func(ctx context.Context) (*gh.ListCheckRunsResults, error) {
			res, listResp, listErr := ic.client.Checks.ListCheckRunsForRef(ctx, owner, repoName, ref, opts)
			if listErr != nil {
				return nil, classifyGitHubAPIError(listErr)
			}
			resp = listResp
			return res, nil
		})
		if err != nil {
			return nil, fmt.Errorf("list check runs for %s@%s: %w", repo, ref, err)
		}
		if result != nil {
			for _, run := range result.CheckRuns {
				out = append(out, CheckStatusRow{
					Name:       run.GetName(),
					Status:     strings.ToLower(run.GetStatus()),
					Conclusion: strings.ToLower(run.GetConclusion()),
					AppSlug:    run.GetApp().GetSlug(),
				})
			}
		}
		if resp == nil || resp.NextPage == 0 {
			break
		}
		opts.Page = resp.NextPage
	}
	return out, nil
}

func checkRowsContainRequiredChecks(rows []CheckStatusRow, requiredChecks []string) bool {
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		seen[row.Name] = true
	}
	for _, required := range requiredChecks {
		if !seen[required] {
			return false
		}
	}
	return true
}

func checkStatusSingleflightKey(ref string, requiredChecks []string) string {
	if len(requiredChecks) == 0 {
		return ref
	}
	sortedRequiredChecks := append([]string(nil), requiredChecks...)
	sort.Strings(sortedRequiredChecks)
	return ref + "\x00" + strings.Join(sortedRequiredChecks, "\x00")
}

// mapLegacyStatusState maps a commit status state (EXPECTED, ERROR, FAILURE,
// PENDING, SUCCESS) to the (status, conclusion) pair used by PRCheckStatus, so
// downstream filters can treat check runs and legacy statuses uniformly.
func mapLegacyStatusState(state string) (status, conclusion string) {
	switch strings.ToUpper(state) {
	case "PENDING", "EXPECTED":
		return "in_progress", ""
	case "SUCCESS":
		return "completed", "success"
	case "FAILURE":
		return "completed", "failure"
	case "ERROR":
		return "completed", "error"
	default:
		return "completed", strings.ToLower(state)
	}
}

// TreeEntry represents a single entry in a Git tree.
type TreeEntry struct {
	Path string
	Mode string
	Type string // "blob" for files, "tree" for directories
	SHA  string
	Size int
}

// gitSymlinkMode is the git tree file mode for a symbolic link. Symlinks appear
// as "blob" tree entries with this mode; their content is the target path.
const gitSymlinkMode = "120000"

// gitTreeMode is the git tree file mode for a directory.
const gitTreeMode = "040000"

// FetchGitTree fetches the entire directory tree in one API call using recursive mode.
func (ic *InstallationClient) FetchGitTree(ctx context.Context, repo, treeSHA string) ([]TreeEntry, bool, error) {
	owner, repoName := splitRepo(repo)
	ghTree, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchGitTree, "fetch git tree", []any{"repo", repo, "tree_sha", treeSHA}, func(ctx context.Context) (*gh.Tree, error) {
		ghTree, _, err := ic.client.Git.GetTree(ctx, owner, repoName, treeSHA, true)
		if err != nil {
			return nil, fmt.Errorf("fetch git tree: %w", classifyGitHubAPIError(err))
		}
		return ghTree, nil
	})
	if err != nil {
		return nil, false, err
	}

	entries := make([]TreeEntry, len(ghTree.Entries))
	for i, entry := range ghTree.Entries {
		entries[i] = TreeEntry{
			Path: entry.GetPath(),
			Mode: entry.GetMode(),
			Type: entry.GetType(),
			SHA:  entry.GetSHA(),
			Size: entry.GetSize(),
		}
	}
	return entries, ghTree.GetTruncated(), nil
}

// fetchGitTreeShallow fetches a single tree level without recursing. One
// level stays far below the Trees API caps that truncate whole-repo recursive
// listings, so it can resolve paths inside repositories whose full tree is
// truncated. If GitHub ever truncates even a single level, this fails rather
// than let the caller act on an incomplete listing.
func (ic *InstallationClient) fetchGitTreeShallow(ctx context.Context, repo, treeSHA string) ([]TreeEntry, string, error) {
	owner, repoName := splitRepo(repo)
	ghTree, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchGitTree, "fetch git tree level", []any{"repo", repo, "tree_sha", treeSHA}, func(ctx context.Context) (*gh.Tree, error) {
		ghTree, _, err := ic.client.Git.GetTree(ctx, owner, repoName, treeSHA, false)
		if err != nil {
			return nil, fmt.Errorf("fetch git tree level: %w", classifyGitHubAPIError(err))
		}
		return ghTree, nil
	})
	if err != nil {
		return nil, "", err
	}
	if ghTree.GetTruncated() {
		return nil, "", fmt.Errorf("fetch git tree level %s in repo %s: %w", treeSHA, repo, ErrGitTreeTruncated)
	}

	entries := make([]TreeEntry, len(ghTree.Entries))
	for i, entry := range ghTree.Entries {
		entries[i] = TreeEntry{
			Path: entry.GetPath(),
			Mode: entry.GetMode(),
			Type: entry.GetType(),
			SHA:  entry.GetSHA(),
			Size: entry.GetSize(),
		}
	}
	return entries, ghTree.GetSHA(), nil
}

// FetchGitSubtree fetches the recursive tree of the directory dir at ref.
// It resolves dir one path segment at a time with shallow tree fetches, so
// resolution works even when the repository's full recursive listing is
// truncated; only the directory's own subtree must fit under the Trees API
// cap. Entry paths are relative to dir. found is false when dir does not
// exist (or is not a directory) at ref. The error wraps ErrGitTreeTruncated
// when the subtree itself is too large to list completely.
func (ic *InstallationClient) FetchGitSubtree(ctx context.Context, repo, ref, dir string) (entries []TreeEntry, found bool, err error) {
	return ic.fetchGitSubtreeCached(ctx, repo, ref, dir, nil)
}

// fetchGitSubtreeCached is FetchGitSubtree with an optional memo for the
// shallow per-level fetches, keyed by tree SHA. Callers resolving several
// directories at the same ref pass one map so shared path-prefix levels (and
// the root tree) cost a single API call per scan; nil disables memoization.
func (ic *InstallationClient) fetchGitSubtreeCached(ctx context.Context, repo, ref, dir string, levelCache map[string][]TreeEntry) (entries []TreeEntry, found bool, err error) {
	treeSHA, found, err := ic.resolveGitTreeSHA(ctx, repo, ref, dir, levelCache)
	if err != nil || !found {
		return nil, found, err
	}

	entries, truncated, err := ic.FetchGitTree(ctx, repo, treeSHA)
	if err != nil {
		return nil, false, fmt.Errorf("fetch subtree %s in repo %s ref %s: %w", dir, repo, ref, err)
	}
	if truncated {
		return nil, false, fmt.Errorf("fetch subtree %s in repo %s ref %s: %w", dir, repo, ref, ErrGitTreeTruncated)
	}
	return entries, true, nil
}

// resolveGitTreeSHA resolves dir to its tree object without listing that
// directory recursively. The ref itself is the root tree when dir is repo
// root. found is false when any path segment is absent or is not a tree.
func (ic *InstallationClient) resolveGitTreeSHA(ctx context.Context, repo, ref, dir string, levelCache map[string][]TreeEntry) (treeSHA string, found bool, err error) {
	objectSHA, objectType, found, err := ic.resolveGitObjectSHA(ctx, repo, ref, dir, levelCache)
	if err != nil || !found {
		return "", found, err
	}
	if objectType != "tree" {
		return "", false, nil
	}
	return objectSHA, true, nil
}

func (ic *InstallationClient) resolveGitObjectSHA(ctx context.Context, repo, ref, objectPath string, levelCache map[string][]TreeEntry) (objectSHA, objectType string, found bool, err error) {
	entry, found, err := ic.resolveGitTreeEntry(ctx, repo, ref, objectPath, levelCache)
	if errors.Is(err, errGitPathThroughNonTree) {
		return "", "", false, nil
	}
	if err != nil || !found {
		return "", "", found, err
	}
	return entry.SHA, entry.Type, true, nil
}

// errGitPathThroughNonTree reports that a path cannot be resolved in the git
// tree because a segment before its last is a file or symlink, not a
// directory. The path may still reach content through that symlink, so it is
// not the same answer as "absent".
var errGitPathThroughNonTree = errors.New("path passes through a non-directory entry")

// resolveGitTreeEntry resolves objectPath at ref to the tree entry naming it,
// mode included, walking one shallow tree level per path segment. The repo
// root resolves to a synthetic tree entry for the ref's root tree. found is
// false when any path segment is absent. A non-final segment that is not a
// tree is errGitPathThroughNonTree.
func (ic *InstallationClient) resolveGitTreeEntry(ctx context.Context, repo, ref, objectPath string, levelCache map[string][]TreeEntry) (entry TreeEntry, found bool, err error) {
	cleanPath := path.Clean(objectPath)
	if cleanPath == "." {
		_, rootTreeSHA, err := ic.fetchGitTreeShallow(ctx, repo, ref)
		if err != nil {
			return TreeEntry{}, false, fmt.Errorf("resolve repo root in repo %s ref %s: %w", repo, ref, err)
		}
		if rootTreeSHA == "" {
			return TreeEntry{}, false, fmt.Errorf("resolve repo root in repo %s ref %s: GitHub returned no tree SHA", repo, ref)
		}
		return TreeEntry{Path: ".", Mode: gitTreeMode, Type: "tree", SHA: rootTreeSHA}, true, nil
	}
	if path.IsAbs(cleanPath) || cleanPath == ".." || strings.HasPrefix(cleanPath, "../") {
		return TreeEntry{}, false, fmt.Errorf("schema path %q is not repo-relative", objectPath)
	}

	treeSHA := ref
	segments := strings.Split(cleanPath, "/")
	for i, segment := range segments {
		levelEntries, err := ic.treeLevel(ctx, repo, treeSHA, levelCache)
		if err != nil {
			return TreeEntry{}, false, fmt.Errorf("resolve %s under %s in repo %s ref %s: %w", segment, objectPath, repo, ref, err)
		}
		var matched *TreeEntry
		for _, levelEntry := range levelEntries {
			if levelEntry.Path == segment {
				entryCopy := levelEntry
				matched = &entryCopy
				break
			}
		}
		if matched == nil {
			return TreeEntry{}, false, nil
		}
		if i == len(segments)-1 {
			return *matched, true, nil
		}
		if matched.Type != "tree" {
			return TreeEntry{}, false, fmt.Errorf("resolve %s in repo %s ref %s: %s is a %s: %w", objectPath, repo, ref, path.Join(segments[:i+1]...), matched.Type, errGitPathThroughNonTree)
		}
		treeSHA = matched.SHA
	}
	return TreeEntry{}, false, nil
}

// treeLevel returns the entries directly in the tree treeSHA names (a tree
// SHA, or a ref for its root tree), from the per-change levelCache, then the
// client's cache of immutable tree levels, then one shallow tree read.
func (ic *InstallationClient) treeLevel(ctx context.Context, repo, treeSHA string, levelCache map[string][]TreeEntry) ([]TreeEntry, error) {
	if levelEntries, cached := ic.cachedTreeLevel(repo, treeSHA, levelCache); cached {
		return levelEntries, nil
	}
	levelEntries, _, err := ic.fetchGitTreeShallow(ctx, repo, treeSHA)
	if err != nil {
		return nil, err
	}
	ic.storeTreeLevel(repo, treeSHA, levelEntries, levelCache)
	return levelEntries, nil
}

// FetchBlobContent fetches file content using the Git Blob API.
func (ic *InstallationClient) FetchBlobContent(ctx context.Context, repo, blobSHA string) (string, error) {
	owner, repoName := splitRepo(repo)
	blob, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchBlob, "fetch blob", []any{"repo", repo, "blob_sha", blobSHA}, func(ctx context.Context) (*gh.Blob, error) {
		blob, _, err := ic.client.Git.GetBlob(ctx, owner, repoName, blobSHA)
		if err != nil {
			return nil, fmt.Errorf("fetch blob: %w", classifyGitHubAPIError(err))
		}
		return blob, nil
	})
	if err != nil {
		return "", err
	}

	content := blob.GetContent()
	if blob.GetEncoding() == "base64" {
		decoded, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(content, "\n", ""))
		if err != nil {
			return "", fmt.Errorf("decode base64 blob: %w", err)
		}
		return string(decoded), nil
	}
	return content, nil
}

// FetchFileContent gets file content from GitHub Contents API at a specific ref.
func (ic *InstallationClient) FetchFileContent(ctx context.Context, repo, filePath, ref string) (string, error) {
	owner, repoName := splitRepo(repo)
	opts := &gh.RepositoryContentGetOptions{Ref: ref}
	fileContent, err := retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchFileContent, "fetch file content", []any{"repo", repo, "path", filePath, "ref", ref}, func(ctx context.Context) (*gh.RepositoryContent, error) {
		fileContent, _, _, err := ic.client.Repositories.GetContents(ctx, owner, repoName, filePath, opts)
		if err != nil {
			return nil, fmt.Errorf("fetch file content: %w", classifyGitHubAPIError(err))
		}
		return fileContent, nil
	})
	if err != nil {
		return "", err
	}
	if fileContent == nil {
		return "", fmt.Errorf("file not found: %s", filePath)
	}
	content, err := fileContent.GetContent()
	if err != nil {
		return "", fmt.Errorf("decode file content: %w", err)
	}
	return content, nil
}

// GitHub caps the Contents API directory listing at this documented maximum and
// does not paginate or provide a completeness marker for larger directories.
// Treat reaching the cap as incomplete so schema discovery fails closed instead
// of silently dropping the lexicographic tail, which would surface as spurious
// DROP TABLE proposals or missed changes in the declarative differ.
const maxGitHubDirEntries = 1000

func (ic *InstallationClient) fetchDirectoryContents(ctx context.Context, repo, dirPath, ref string) ([]*gh.RepositoryContent, error) {
	result, err := ic.getRepositoryContents(ctx, repo, dirPath, ref, "fetch directory content")
	if err != nil {
		return nil, err
	}
	if result.fileContent != nil {
		return nil, fmt.Errorf("expected directory at %s, found file", dirPath)
	}
	if len(result.directoryContent) >= maxGitHubDirEntries {
		return nil, fmt.Errorf("list schema directory %s in repo %s ref %s reached GitHub Contents API limit: %w", dirPath, repo, ref, ErrDirListingCapped)
	}
	return result.directoryContent, nil
}

// repositoryContents bundles the two-shaped result of the GitHub Contents API:
// GetContents returns a file when the path is a file and a directory listing
// when it is a directory, with the other value nil.
type repositoryContents struct {
	fileContent      *gh.RepositoryContent
	directoryContent []*gh.RepositoryContent
}

// getRepositoryContents performs a retried GitHub Contents API read at
// contentPath on ref, returning both the file and directory results. operation
// labels the read for retry logs and error context.
func (ic *InstallationClient) getRepositoryContents(ctx context.Context, repo, contentPath, ref, operation string) (repositoryContents, error) {
	owner, repoName := splitRepo(repo)
	opts := &gh.RepositoryContentGetOptions{Ref: ref}
	return retryGitHubUnavailableRead(ctx, ic, metrics.GitHubOperationFetchFileContent, operation, []any{"repo", repo, "path", contentPath, "ref", ref}, func(ctx context.Context) (repositoryContents, error) {
		fileContent, directoryContent, _, err := ic.client.Repositories.GetContents(ctx, owner, repoName, contentPath, opts)
		if err != nil {
			return repositoryContents{}, fmt.Errorf("%s at %s: %w", operation, contentPath, classifyGitHubAPIError(err))
		}
		return repositoryContents{fileContent: fileContent, directoryContent: directoryContent}, nil
	})
}

// GitHubFile represents a file fetched from GitHub API.
type GitHubFile struct {
	Name    string
	Content string
	Path    string
}

// fileResult holds the result of a parallel file fetch.
type fileResult struct {
	file GitHubFile
	err  error
}

// FetchSchemaFilesOptimized fetches schema files by walking the configured schema directory.
// Accepts both flat files (single namespace) and namespace subdirectories (multiple namespaces).
//
// Supported layouts (see docs/namespaces.md):
//
//	MySQL — single namespace:
//	  schema/payments/schemabot.yaml        ← config can live inside namespace dir
//	  schema/payments/transactions.sql
//
//	MySQL — multiple namespaces:
//	  schema/schemabot.yaml                 ← config at schema root
//	  schema/payments/transactions.sql
//	  schema/payments_audit/audit_log.sql
//
//	Vitess — multiple keyspaces:
//	  schema/schemabot.yaml                 ← config at schema root
//	  schema/commerce/orders.sql
//	  schema/customers/users.sql
func (ic *InstallationClient) FetchSchemaFilesOptimized(ctx context.Context, repo string, headSHA, schemaPath, dbType string) ([]GitHubFile, error) {
	locators, err := ic.schemaFileLocators(ctx, repo, headSHA, schemaPath)
	if err != nil {
		if IsNotFoundError(err) {
			return ic.fetchSchemaFilesFromTree(ctx, repo, headSHA, schemaPath)
		}
		return nil, fmt.Errorf("list schema files under %s in repo %s ref %s: %w", schemaPath, repo, headSHA, err)
	}

	var filesToFetch []schemaFileLocator
	for _, loc := range locators {
		if !isManagedSchemaFile(loc.displayPath) {
			continue
		}
		filesToFetch = append(filesToFetch, loc)
	}

	if len(filesToFetch) == 0 {
		return []GitHubFile{}, nil
	}

	// Fetch all file contents in parallel with concurrency limit. Content is
	// fetched from fetchPath (the real path on the branch — the symlink target
	// for files reached through a symlinked namespace, since the Contents API
	// does not traverse symlinked directories), but each file is labeled with
	// displayPath so namespace grouping uses the symlink name.
	results := make(chan fileResult, len(filesToFetch))
	var wg sync.WaitGroup
	semaphore := make(chan struct{}, 10)

	for _, loc := range filesToFetch {
		wg.Go(func() {
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			// The listing and the read name the same commit only when the ref
			// is a full commit SHA; a branch could move between them and
			// return other content than the listed blob, so it is not cached.
			blobSHA := ""
			if fullObjectSHA.MatchString(headSHA) {
				blobSHA = loc.blobSHA
			}
			content, err := ic.cachedBlobContent(ctx, repo, blobSHA, func(ctx context.Context) (string, error) {
				return ic.FetchFileContent(ctx, repo, loc.fetchPath, headSHA)
			})
			if err != nil {
				results <- fileResult{err: fmt.Errorf("fetch %s: %w", loc.fetchPath, err)}
				return
			}
			results <- fileResult{
				file: GitHubFile{
					Name:    path.Base(loc.displayPath),
					Content: content,
					Path:    loc.displayPath,
				},
			}
		})
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	var files []GitHubFile
	var fetchErr error
	for result := range results {
		if result.err != nil {
			fetchErr = result.err
			continue
		}
		files = append(files, result.file)
	}
	if fetchErr != nil {
		return nil, fetchErr
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].Path < files[j].Path
	})
	return files, nil
}

func (ic *InstallationClient) fetchSchemaFilesFromTree(ctx context.Context, repo string, headSHA, schemaPath string) ([]GitHubFile, error) {
	schemaPathPrefix := schemaPath + "/"
	entries, truncated, err := ic.FetchGitTree(ctx, repo, headSHA)
	if err != nil {
		return nil, fmt.Errorf("fetch git tree: %w", err)
	}
	if truncated {
		// A repo-root schema path cannot be recovered by a subtree fetch —
		// the root tree IS the truncated listing — so keep the truncation
		// error rather than misreport "no schema files".
		if schemaPath == "" || schemaPath == "." {
			return nil, fmt.Errorf("fetch schema files from repo root of %s ref %s: %w", repo, headSHA, ErrGitTreeTruncated)
		}
		// The whole-repo listing exceeds the Trees API cap, but the schema
		// directory's own subtree can still be listed completely. Prefix the
		// subtree's relative paths back to repo-relative so the filtering
		// below sees the same shape as the full-tree listing.
		subtreeEntries, found, subtreeErr := ic.FetchGitSubtree(ctx, repo, headSHA, schemaPath)
		if subtreeErr != nil {
			return nil, fmt.Errorf("fetch schema files from %s in repo %s ref %s: %w", schemaPath, repo, headSHA, subtreeErr)
		}
		if !found {
			ic.logger.Debug("schema path does not exist at ref; no schema files to fetch",
				"repo", repo, "ref", headSHA, "schema_path", schemaPath)
			return nil, nil
		}
		entries = make([]TreeEntry, len(subtreeEntries))
		for i, entry := range subtreeEntries {
			entry.Path = schemaPathPrefix + entry.Path
			entries[i] = entry
		}
	}

	var filesToFetch []TreeEntry
	for _, entry := range entries {
		if entry.Type != "blob" {
			continue
		}
		if !strings.HasPrefix(entry.Path, schemaPathPrefix) {
			continue
		}
		// A symbolic link under the schema root (such as a symlinked namespace
		// directory) is recorded in the git tree as a blob whose content is the
		// target path, not the target's files — which live elsewhere in the tree
		// and outside schemaPathPrefix. The tree fallback cannot resolve it, so
		// fail closed rather than silently dropping the symlinked schema. The
		// Contents API path (schemaFileLocators) resolves these.
		if entry.Mode == gitSymlinkMode {
			return nil, fmt.Errorf("schema path %s in repo %s ref %s contains a symlink the git-tree fallback cannot resolve: %s", schemaPath, repo, headSHA, entry.Path)
		}
		if !isManagedSchemaFile(entry.Path) {
			continue
		}

		relativePath := strings.TrimPrefix(entry.Path, schemaPathPrefix)
		hasNamespaceDir := strings.Contains(relativePath, "/")
		if !hasNamespaceDir || strings.Count(relativePath, "/") == 1 {
			filesToFetch = append(filesToFetch, entry)
		}
	}

	results := make(chan fileResult, len(filesToFetch))
	var wg sync.WaitGroup
	semaphore := make(chan struct{}, 10)
	for _, entry := range filesToFetch {
		wg.Go(func() {
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			content, err := ic.cachedBlobContent(ctx, repo, entry.SHA, func(ctx context.Context) (string, error) {
				return ic.FetchBlobContent(ctx, repo, entry.SHA)
			})
			if err != nil {
				results <- fileResult{err: fmt.Errorf("fetch %s: %w", entry.Path, err)}
				return
			}
			results <- fileResult{
				file: GitHubFile{
					Name:    path.Base(entry.Path),
					Content: content,
					Path:    entry.Path,
				},
			}
		})
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	var files []GitHubFile
	var fetchErr error
	for result := range results {
		if result.err != nil {
			fetchErr = result.err
			continue
		}
		files = append(files, result.file)
	}
	if fetchErr != nil {
		return nil, fetchErr
	}

	sort.Slice(files, func(i, j int) bool {
		return files[i].Path < files[j].Path
	})
	return files, nil
}

// schemaFileLocator points at one schema file. fetchPath is where its content
// lives on the branch (used to GET content); displayPath is the path under the
// schema root used for namespace grouping. The two differ only when the file is
// reached through a symlinked namespace directory: fetchPath is the real symlink
// target, displayPath keeps the symlink (keyspace) name.
type schemaFileLocator struct {
	fetchPath   string
	displayPath string
	// blobSHA is the file's blob SHA from the directory listing, which keys
	// its content in the installation's blob cache. Empty when the listing
	// did not report one; the file is then read without the cache.
	blobSHA string
}

// schemaFileLocators lists every schema file directly under the schema root and
// its namespace subdirectories. A namespace entry may be a real directory or a
// symlink to a directory elsewhere in the repository; symlinked namespaces are
// resolved so their files are discovered under the symlink's name. This is the
// server-side equivalent of the CLI following symlinks on the local filesystem.
func (ic *InstallationClient) schemaFileLocators(ctx context.Context, repo, ref, schemaPath string) ([]schemaFileLocator, error) {
	rootEntries, err := ic.fetchDirectoryContents(ctx, repo, schemaPath, ref)
	if err != nil {
		return nil, err
	}

	// Flat files under the schema root need no extra fetch. Namespace entries
	// (real directories or symlinks to directories) each require their own
	// Contents API call(s) to enumerate; resolve them concurrently since a
	// database can have many keyspaces and the calls are independent.
	var locators []schemaFileLocator
	var namespaceEntries []*gh.RepositoryContent
	for _, entry := range rootEntries {
		switch entry.GetType() {
		case "file":
			locators = append(locators, schemaFileLocator{fetchPath: entry.GetPath(), displayPath: entry.GetPath(), blobSHA: entry.GetSHA()})
		case "dir", "symlink":
			namespaceEntries = append(namespaceEntries, entry)
		default:
			ic.logger.Debug("skipping unsupported schema entry type",
				"repo", repo, "ref", ref, "path", entry.GetPath(), "type", entry.GetType())
		}
	}

	namespaceLocators := make([][]schemaFileLocator, len(namespaceEntries))
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(schemaDiscoveryConcurrency)
	for i, entry := range namespaceEntries {
		g.Go(func() error {
			var nsLocators []schemaFileLocator
			var err error
			switch entry.GetType() {
			case "dir":
				nsLocators, err = ic.directoryFileLocators(gCtx, repo, ref, entry.GetPath())
			case "symlink":
				nsLocators, err = ic.symlinkedNamespaceLocators(gCtx, repo, ref, schemaPath, entry)
			}
			if err != nil {
				return err
			}
			namespaceLocators[i] = nsLocators
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	for _, nsLocators := range namespaceLocators {
		locators = append(locators, nsLocators...)
	}

	sort.Slice(locators, func(i, j int) bool {
		return locators[i].displayPath < locators[j].displayPath
	})
	return locators, nil
}

// directoryFileLocators lists a real namespace directory and returns a locator
// for each schema file directly inside it.
func (ic *InstallationClient) directoryFileLocators(ctx context.Context, repo, ref, dirPath string) ([]schemaFileLocator, error) {
	subEntries, err := ic.fetchDirectoryContents(ctx, repo, dirPath, ref)
	if err != nil {
		return nil, fmt.Errorf("fetch schema namespace directory %s: %w", dirPath, err)
	}
	locators := make([]schemaFileLocator, 0, len(subEntries))
	for _, sub := range subEntries {
		if sub.GetType() != "file" {
			ic.logger.Debug("skipping non-file entry in schema namespace directory",
				"repo", repo, "ref", ref, "path", sub.GetPath(), "type", sub.GetType())
			continue
		}
		locators = append(locators, schemaFileLocator{fetchPath: sub.GetPath(), displayPath: sub.GetPath(), blobSHA: sub.GetSHA()})
	}
	return locators, nil
}

// symlinkedNamespaceLocators resolves a symlinked namespace directory under the
// schema root and returns a locator for each file inside the symlink target,
// keyed under the symlink's own name. The target must be a repository-relative
// directory that stays inside the repository; absolute targets and targets that
// escape the repository root are rejected.
func (ic *InstallationClient) symlinkedNamespaceLocators(ctx context.Context, repo, ref, schemaPath string, entry *gh.RepositoryContent) ([]schemaFileLocator, error) {
	symlinkName := path.Base(entry.GetPath())
	target := strings.TrimSpace(entry.GetTarget())
	if target == "" {
		// The Contents API does not populate a symlink's target in a directory
		// listing — only when the symlink path is fetched directly. Resolve it
		// with a follow-up fetch before giving up.
		content, _, err := ic.fetchRepositoryContents(ctx, repo, entry.GetPath(), ref)
		if err != nil {
			return nil, fmt.Errorf("resolve schema namespace symlink %s target: %w", entry.GetPath(), err)
		}
		if content != nil {
			target = strings.TrimSpace(content.GetTarget())
		}
	}
	if target == "" {
		return nil, fmt.Errorf("schema namespace symlink %s has empty target", entry.GetPath())
	}
	if strings.HasPrefix(target, "/") {
		return nil, fmt.Errorf("schema namespace symlink %s points to absolute path %s", entry.GetPath(), target)
	}
	resolved := path.Clean(path.Join(schemaPath, target))
	if !schema.PathWithinDirectory(".", resolved) {
		return nil, fmt.Errorf("schema namespace symlink %s points outside the repository: %s", entry.GetPath(), target)
	}
	if resolved == "." || resolved == path.Clean(schemaPath) || resolved == path.Clean(entry.GetPath()) {
		return nil, fmt.Errorf("schema namespace symlink %s must point to a distinct directory, not the repository root, its own schema root, or itself: %s", entry.GetPath(), target)
	}

	targetEntries, err := ic.fetchDirectoryContents(ctx, repo, resolved, ref)
	if err != nil {
		return nil, fmt.Errorf("resolve schema namespace symlink %s target %s: %w", entry.GetPath(), resolved, err)
	}

	locators := make([]schemaFileLocator, 0, len(targetEntries))
	for _, sub := range targetEntries {
		if sub.GetType() != "file" {
			ic.logger.Debug("skipping non-file entry in symlinked schema namespace target",
				"repo", repo, "ref", ref, "symlink", entry.GetPath(), "target_path", sub.GetPath(), "type", sub.GetType())
			continue
		}
		locators = append(locators, schemaFileLocator{
			fetchPath:   sub.GetPath(),
			displayPath: path.Join(schemaPath, symlinkName, path.Base(sub.GetPath())),
			blobSHA:     sub.GetSHA(),
		})
	}
	return locators, nil
}

func isManagedSchemaFile(filePath string) bool {
	return strings.HasSuffix(filePath, ".sql") || path.Base(filePath) == "vschema.json"
}

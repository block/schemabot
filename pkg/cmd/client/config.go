package client

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"time"

	"github.com/block/spirit/pkg/utils"
	"gopkg.in/yaml.v3"

	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/filelock"
)

// Config represents the global SchemaBot CLI configuration.
type Config struct {
	// revision binds a save to the bytes loaded, so concurrent setup or login
	// cannot overwrite a newer profile configuration.
	revision [32]byte
	loaded   bool

	DefaultProfile string             `yaml:"default_profile,omitempty"`
	Profiles       map[string]Profile `yaml:"profiles"`
}

// Profile represents a named configuration profile.
type Profile struct {
	// LocalRuntime names an explicitly provisioned runtime. Endpoint and credentials
	// are resolved together; unreachable remote profiles never enable local mode.
	LocalRuntime string `yaml:"local_runtime,omitempty"`
	Endpoint     string `yaml:"endpoint"`
	// Token is the cached Bearer token for this profile's endpoint, written by
	// `schemabot login`. Scoping it to a profile keeps a token bound to the
	// server it was issued for, so it is never sent to a different endpoint.
	Token string `yaml:"token,omitempty"`
	// RefreshToken renews Token without another browser login. TokenExpiry is the
	// Unix time (seconds) Token expires; 0 means unknown (no proactive refresh).
	RefreshToken string `yaml:"refresh_token,omitempty"`
	TokenExpiry  int64  `yaml:"token_expiry,omitempty"`
	// TokenIssuer and TokenClientID record the OIDC issuer and client ID that
	// `schemabot login` obtained Token and RefreshToken from. A refresh token is
	// valid only at the issuer and for the client that issued it, so refresh uses
	// this pair rather than the oidc settings, which login flags can override.
	TokenIssuer   string `yaml:"token_issuer,omitempty"`
	TokenClientID string `yaml:"token_client_id,omitempty"`
	// OIDC holds the public-client settings `schemabot login` uses to run the
	// browser auth-code flow for this profile's server. Optional; absent until a
	// server has OIDC enabled.
	OIDC *OIDCLogin `yaml:"oidc,omitempty"`
}

// OIDCLogin holds the OIDC public-client settings for `schemabot login`. The
// values mirror the server's OIDC provider registration: the issuer URL, the
// CLI public client ID, and the loopback port of the redirect URI registered
// for that client.
type OIDCLogin struct {
	Issuer       string `yaml:"issuer"`
	ClientID     string `yaml:"client_id"`
	RedirectPort int    `yaml:"redirect_port,omitempty"`
}

// tokenSource returns the OIDC issuer and client ID to renew the cached token
// with, and whether the token came from an OIDC login at all. The pair recorded
// at login wins; a profile that records neither half falls back to its oidc
// settings. A profile that records only one half cannot say where its refresh
// token came from, so it returns an error instead of falling back to an issuer
// that may not have issued it.
func (p *Profile) tokenSource() (LoginConfig, bool, error) {
	recordedIssuer, recordedClientID := p.TokenIssuer != "", p.TokenClientID != ""
	if recordedIssuer && recordedClientID {
		return LoginConfig{Issuer: p.TokenIssuer, ClientID: p.TokenClientID}, true, nil
	}
	if recordedIssuer != recordedClientID {
		return LoginConfig{}, true, fmt.Errorf("profile records only one of token_issuer and token_client_id")
	}
	if p.OIDC != nil {
		return LoginConfig{Issuer: p.OIDC.Issuer, ClientID: p.OIDC.ClientID}, true, nil
	}
	return LoginConfig{}, false, nil
}

// ConfigPath returns the path to the config file (~/.schemabot/config.yaml).
func ConfigPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("get home directory: %w", err)
	}
	return filepath.Join(home, ".schemabot", "config.yaml"), nil
}

// LoadConfig loads the global configuration from ~/.schemabot/config.yaml.
// Returns an empty config if the file doesn't exist.
func LoadConfig() (*Config, error) {
	path, err := ConfigPath()
	if err != nil {
		return nil, err
	}

	// Open once and read the permission bits from the same file descriptor we
	// read the token from, so the credential check below applies to the exact
	// file loaded — not a different file swapped in between a separate stat and
	// read.
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return &Config{Profiles: make(map[string]Profile), revision: sha256.Sum256(nil), loaded: true}, nil
		}
		return nil, fmt.Errorf("open config %s: %w", path, err)
	}
	defer utils.CloseAndLog(f)

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat config %s: %w", path, err)
	}

	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg Config
	cfg.revision = sha256.Sum256(data)
	cfg.loaded = true
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}

	if cfg.Profiles == nil {
		cfg.Profiles = make(map[string]Profile)
	}

	// A config that caches a token is a credential file: refuse to use it if it
	// is accessible by other users, so a leaked-permission token fails closed.
	if configHasToken(&cfg) {
		if err := requireSecureConfigMode(path, info.Mode()); err != nil {
			return nil, err
		}
	}

	return &cfg, nil
}

// configHasToken reports whether any profile carries a cached token.
func configHasToken(cfg *Config) bool {
	for _, p := range cfg.Profiles {
		if p.Token != "" || p.RefreshToken != "" {
			return true
		}
	}
	return false
}

// requireSecureConfigMode verifies the config file is not readable or writable
// by group or other users. The mode comes from an fstat on the open file the
// token was read from, so the check applies to that exact file. On Windows the
// reported mode is synthetic, so file ACLs are relied on instead and the check
// is skipped.
func requireSecureConfigMode(path string, mode os.FileMode) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	if perm := mode.Perm(); perm&0o077 != 0 {
		return fmt.Errorf("config file %s caches a token but is accessible by other users (mode %#o). Restrict it with: chmod 600 %s", path, perm, path)
	}
	return nil
}

// ErrConfigChanged means another command saved configuration after it was read.
var ErrConfigChanged = errors.New("CLI configuration changed. Retry the command")

var ErrConfigBusy = errors.New("CLI configuration is busy. Retry the command")

// UpdateConfig reapplies a small edit to the latest configuration after a concurrent
// writer wins. The edit must not prompt or perform external work: credentials and
// user choices are collected once, before entering this bounded save loop.
func UpdateConfig(ctx context.Context, edit func(*Config) error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		cfg, err := LoadConfig()
		if err != nil {
			return err
		}
		if err := edit(cfg); err != nil {
			return err
		}
		err = SaveConfig(cfg)
		if !errors.Is(err, ErrConfigChanged) && !errors.Is(err, ErrConfigBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("save configuration after concurrent updates: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// SaveConfig atomically saves configuration. Configurations returned by
// LoadConfig are saved only if their on-disk revision has not changed.
func SaveConfig(cfg *Config) error {
	path, err := ConfigPath()
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	lease, err := filelock.Lock(path + ".lock")
	if errors.Is(err, filelock.ErrBusy) {
		return fmt.Errorf("%w: %w", ErrConfigBusy, err)
	}
	if err != nil {
		return fmt.Errorf("lock the CLI configuration: %w", err)
	}
	defer utils.CloseAndLog(lease)
	current, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("read current config: %w", err)
	}
	if cfg.loaded && sha256.Sum256(current) != cfg.revision {
		return ErrConfigChanged
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".config-*")
	if err != nil {
		return fmt.Errorf("create config file: %w", err)
	}
	defer func() {
		if err := os.Remove(tmp.Name()); err != nil && !os.IsNotExist(err) {
			slog.Warn("remove temporary CLI configuration", "error", err)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		utils.CloseAndLog(tmp)
		return fmt.Errorf("write config: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		utils.CloseAndLog(tmp)
		return fmt.Errorf("sync config: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close config: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("publish config: %w", err)
	}
	cfg.revision = sha256.Sum256(data)
	cfg.loaded = true
	return nil
}

// ProfileSource identifies where the selected profile name came from.
type ProfileSource uint8

const (
	ProfileSourceUnspecified ProfileSource = iota
	ProfileSourceFallback
	ProfileSourceFlag
	ProfileSourceEnvironment
	ProfileSourceConfig
)

// ProfileSelection keeps the selected name and its source together.
type ProfileSelection struct {
	Name   string
	Source ProfileSource
}

// Explicit reports whether a missing selection must be rejected by profile lookup.
// An unspecified source fails closed rather than allowing an implicit fallback.
func (selection ProfileSelection) Explicit() bool {
	return selection.Source != ProfileSourceFallback && selection.Source != ProfileSourceConfig
}

// Configured reports whether runtime selection must reject a missing profile.
// Only the conventional fallback is unconfigured; unknown sources fail closed.
func (selection ProfileSelection) Configured() bool {
	return selection.Source != ProfileSourceFallback
}

// ResolveProfile selects a name using flag, environment, configured default,
// then "default" precedence. It does not check that the profile exists.
func ResolveProfile(cfg *Config, profileFlag string) ProfileSelection {
	if profileFlag != "" {
		return ProfileSelection{Name: profileFlag, Source: ProfileSourceFlag}
	}
	if env := os.Getenv("SCHEMABOT_PROFILE"); env != "" {
		return ProfileSelection{Name: env, Source: ProfileSourceEnvironment}
	}
	if cfg.DefaultProfile != "" {
		return ProfileSelection{Name: cfg.DefaultProfile, Source: ProfileSourceConfig}
	}
	return ProfileSelection{Name: "default", Source: ProfileSourceFallback}
}

// ResolveProfileName returns the name selected by ResolveProfile.
func ResolveProfileName(cfg *Config, profileFlag string) string {
	return ResolveProfile(cfg, profileFlag).Name
}

// GetProfile loads and returns the resolved profile (see ResolveProfile for
// the name precedence, which includes the final fallback to "default"). An
// explicitly requested profile (via --profile or SCHEMABOT_PROFILE) that does
// not exist is an error; an unrequested missing profile yields an empty Profile.
func GetProfile(profileFlag string) (*Profile, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}

	selection := ResolveProfile(cfg, profileFlag)
	profile, ok := cfg.Profiles[selection.Name]
	if !ok {
		if selection.Explicit() {
			return nil, fmt.Errorf("unknown profile %q", selection.Name)
		}
		return &Profile{}, nil
	}

	return &profile, nil
}

// ResolveEndpointWithProfile returns the endpoint to use, checking in order:
// 1. Explicit --endpoint flag
// 2. SCHEMABOT_ENDPOINT environment variable
// 3. Profile endpoint (from --profile flag, SCHEMABOT_PROFILE env, or default profile)
// 4. schemabot.yaml endpoint (if provided)
func ResolveEndpointWithProfile(endpointFlag, profileFlag string, configEndpoint ...string) (string, error) {
	// 1. Explicit flag
	if endpointFlag != "" {
		return trimSlash(endpointFlag), nil
	}

	// 2. Environment variable
	if env := os.Getenv("SCHEMABOT_ENDPOINT"); env != "" {
		return trimSlash(env), nil
	}

	// 3. Profile
	profile, err := GetProfile(profileFlag)
	if err != nil {
		return "", err
	}
	if profile.Endpoint != "" {
		return trimSlash(profile.Endpoint), nil
	}

	// 4. Config file (schemabot.yaml)
	if len(configEndpoint) > 0 && configEndpoint[0] != "" {
		return trimSlash(configEndpoint[0]), nil
	}

	return "", nil
}

// ResolveToken returns the Bearer token to authenticate with, checking in order:
// 1. Explicit --token flag
// 2. SCHEMABOT_TOKEN environment variable
// 3. Cached token on the resolved profile (from `schemabot login`)
// An empty result means no token is configured, which is correct against a
// server with auth disabled.
//
// A cached profile token is bound to the endpoint it was issued for. The
// endpoint override (--endpoint flag or SCHEMABOT_ENDPOINT) is passed in so the
// profile token is attached only when the request is actually going to that
// profile's endpoint: an override pointing elsewhere must never receive a token
// issued for a different server. An explicit --token / SCHEMABOT_TOKEN always
// wins, since the caller is supplying a credential for whatever endpoint they
// chose.
func ResolveToken(tokenFlag, endpointFlag, profileFlag string) (string, error) {
	if tokenFlag != "" {
		return tokenFlag, nil
	}
	if env := os.Getenv("SCHEMABOT_TOKEN"); env != "" {
		return env, nil
	}
	profile, err := GetProfile(profileFlag)
	if err != nil {
		return "", err
	}
	return profileToken(profile, endpointFlag), nil
}

// profileToken returns the cached token to send to endpointFlag, or "" when no
// token is cached or an endpoint override points away from the profile's own
// endpoint — a token must never be sent to a server it was not issued for.
func profileToken(profile *Profile, endpointFlag string) string {
	if profile.Token == "" {
		return ""
	}
	endpointOverride := endpointFlag
	if endpointOverride == "" {
		endpointOverride = os.Getenv("SCHEMABOT_ENDPOINT")
	}
	if endpointOverride != "" && trimSlash(endpointOverride) != trimSlash(profile.Endpoint) {
		return ""
	}
	return profile.Token
}

// tokenRefreshSkew renews a token slightly before its real expiry so a request
// is not sent with a token that lapses mid-flight.
const tokenRefreshSkew = 60 * time.Second

// unixExpiry converts a token expiry to the stored Unix-seconds form, returning
// 0 ("unknown, do not proactively refresh") when the provider omits an expiry.
func unixExpiry(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

// ResolveBearerToken resolves the Bearer token like ResolveToken, but renews an
// expired profile-cached token when a refresh token and its OIDC issuer and
// client ID are known, persisting the rotated token. Flag/env tokens are
// returned as-is.
//
// Error contract for the caller: a non-empty token with a non-nil error is a
// non-fatal warning (the returned token is the best available — e.g. a stale
// token when refresh failed — so the command can still run and the user can
// re-authenticate); an empty token with a non-nil error is a hard failure.
func ResolveBearerToken(ctx context.Context, tokenFlag, endpointFlag, profileFlag string) (string, error) {
	if tokenFlag != "" {
		return tokenFlag, nil
	}
	if env := os.Getenv("SCHEMABOT_TOKEN"); env != "" {
		return env, nil
	}

	cfg, err := LoadConfig()
	if err != nil {
		return "", err
	}
	selection := ResolveProfile(cfg, profileFlag)
	profileName := selection.Name
	profile, ok := cfg.Profiles[profileName]
	if !ok {
		// Mirror GetProfile: an explicitly requested missing profile is an error;
		// an unrequested missing profile simply has no token.
		if selection.Explicit() {
			return "", fmt.Errorf("unknown profile %q", profileName)
		}
		return "", nil
	}

	token := profileToken(&profile, endpointFlag)
	if token == "" {
		return "", nil
	}

	source, fromOIDC, sourceErr := profile.tokenSource()

	var expiry time.Time
	var expiryErr error
	// OIDC profiles may carry an access-token expiry cached by an older CLI.
	// Read the actual bearer credential; a malformed hint requests repair via
	// the refresh grant instead of trusting a stale cached expiry.
	if fromOIDC {
		expiry, expiryErr = idTokenExpiry(token)
	} else if profile.TokenExpiry != 0 {
		expiry = time.Unix(profile.TokenExpiry, 0)
	}

	if expiryErr == nil {
		if !tokenNeedsRefresh(expiry, time.Now()) {
			return token, nil
		}
	}
	if profile.RefreshToken == "" || !fromOIDC {
		if expiryErr != nil {
			return token, fmt.Errorf("read cached ID token expiry for profile %q (run `%s login`): %w", profileName, cliname.Name(), expiryErr)
		}
		return token, fmt.Errorf("token for profile %q is expired or about to expire according to this computer and cannot be refreshed. Check the local clock, or run `%s login`", profileName, cliname.Name())
	}
	if sourceErr != nil {
		return token, fmt.Errorf("token for profile %q cannot be refreshed (run `%s login`): %w", profileName, cliname.Name(), sourceErr)
	}

	result, err := RefreshToken(ctx, source, profile.RefreshToken)
	if err != nil {
		return token, fmt.Errorf("could not refresh the token for profile %q (run `%s login`): %w", profileName, cliname.Name(), err)
	}

	// Save the completed grant against the latest config, without repeating the
	// network exchange or overwriting a newer session for the same profile.
	if err := UpdateConfig(context.WithoutCancel(ctx), func(latest *Config) error {
		current, exists := latest.Profiles[profileName]
		if !exists || !reflect.DeepEqual(current, profile) {
			return fmt.Errorf("profile %q changed during token refresh. The newer profile was preserved", profileName)
		}
		current.Token = result.IDToken
		current.RefreshToken = result.RefreshToken
		current.TokenExpiry = unixExpiry(result.Expiry)
		latest.Profiles[profileName] = current
		return nil
	}); err != nil {
		return result.IDToken, fmt.Errorf("could not persist the refreshed token for profile %q: %w", profileName, err)
	}
	if !result.Expiry.After(time.Now()) {
		return result.IDToken, fmt.Errorf("refreshed ID token for profile %q is already expired according to this computer. Check the local clock and the provider's ID token lifetime", profileName)
	}
	return result.IDToken, nil
}

// tokenNeedsRefresh applies the proactive refresh window to a known expiry.
func tokenNeedsRefresh(expiry, now time.Time) bool {
	return !expiry.IsZero() && !expiry.After(now.Add(tokenRefreshSkew))
}

func trimSlash(s string) string {
	if len(s) > 0 && s[len(s)-1] == '/' {
		return s[:len(s)-1]
	}
	return s
}

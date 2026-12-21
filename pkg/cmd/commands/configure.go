package commands

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strings"

	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
)

// ConfigureCmd configures CLI settings.
type ConfigureCmd struct {
	Setup ConfigureSetupCmd `cmd:"" default:"withargs" hidden:"" help:"Configure a profile interactively" group:"commands"`
	Show  ConfigureShowCmd  `cmd:"" help:"Show current configuration" group:"commands"`
}

// ConfigureSetupCmd is the default configure command (interactive profile setup).
type ConfigureSetupCmd struct {
	input io.Reader
}

// Run executes the configure command (interactive profile setup).
func (cmd *ConfigureSetupCmd) Run(g *Globals) error {
	profileName := g.Profile
	if profileName == "" {
		profileName = "default"
	}

	// Load existing config
	cfg, err := client.LoadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// Get existing profile values for defaults
	existingProfile, existed := cfg.Profiles[profileName]

	input := cmd.input
	if input == nil {
		input = os.Stdin
	}
	reader := bufio.NewReader(input)

	// Prompt for endpoint
	defaultEndpoint := existingProfile.Endpoint
	if defaultEndpoint == "" {
		defaultEndpoint = "http://localhost:13370"
	}
	fmt.Printf("SchemaBot endpoint [%s]: ", defaultEndpoint)
	endpoint, err := reader.ReadString('\n')
	// EOF after an answer is still an answer (printf https://... | schemabot configure).
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read the endpoint for profile %q: %w", profileName, err)
	}
	if errors.Is(err, io.EOF) && endpoint == "" {
		// Input closed before any answer, as from the null device: nobody
		// chose the default, so save nothing.
		fmt.Println()
		command := cliname.Name() + " configure"
		if g.Profile != "" {
			command += " --profile " + shellQuoteArg(g.Profile)
		}
		return fmt.Errorf("profile %q was not saved because the input closed before an endpoint was given. Run `%s` and type the endpoint at the prompt, or pipe it in with `echo %s | %s`", profileName, command, shellQuoteArg(defaultEndpoint), command)
	}
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		endpoint = defaultEndpoint
	}

	var loginCleared bool
	if err := client.UpdateConfig(context.Background(), func(latest *client.Config) error {
		current, exists := latest.Profiles[profileName]
		if exists != existed || !sameEndpoint(current.Endpoint, existingProfile.Endpoint) || current.LocalRuntime != existingProfile.LocalRuntime || !reflect.DeepEqual(current.OIDC, existingProfile.OIDC) {
			return fmt.Errorf("profile %q changed its connection while configure was open. Your newer settings were preserved. Run `%s configure` again to review them", profileName, cliname.Name())
		}
		var profile client.Profile
		profile, loginCleared = reconfiguredProfile(current, endpoint)
		latest.Profiles[profileName] = profile
		if latest.DefaultProfile == "" || profileName == "default" {
			latest.DefaultProfile = profileName
		}
		cfg = latest
		return nil
	}); err != nil {
		return fmt.Errorf("save config: %w", err)
	}
	if loginCleared {
		fmt.Printf("\nEndpoint changed, so the cached login was cleared. Run `%s login` to sign in to the new endpoint.\n", cliname.Name())
	}

	configPath, _ := client.ConfigPath()
	fmt.Printf("\nProfile '%s' saved to %s\n", profileName, configPath)

	if cfg.DefaultProfile == profileName {
		fmt.Printf("\nThis is your default profile. You can now run:\n")
		fmt.Printf("  %s plan -s ./schema -e staging\n", cliname.Name())
	} else {
		fmt.Printf("\nTo use this profile:\n")
		fmt.Printf("  %s plan -s ./schema -e staging --profile %s\n", cliname.Name(), profileName)
		fmt.Printf("\nOr set as default:\n")
		fmt.Printf("  export SCHEMABOT_PROFILE=%s\n", profileName)
	}

	return nil
}

// reconfiguredProfile returns the profile to save once the operator has chosen
// an endpoint, and reports whether a cached login was dropped. Everything
// `login` wrote survives an unchanged endpoint. A changed endpoint drops the
// cached token, its refresh token, its expiry, and the issuer and client ID it
// came from: a token is bound to the server that issued it and must never be
// sent to a different one. The oidc
// settings are kept either way, since `login` can still use or override them.
func reconfiguredProfile(existing client.Profile, endpoint string) (profile client.Profile, loginCleared bool) {
	profile = existing
	profile.Endpoint = endpoint
	hasLogin := existing.Token != "" || existing.RefreshToken != ""
	if hasLogin && !sameEndpoint(existing.Endpoint, endpoint) {
		profile.Token = ""
		profile.RefreshToken = ""
		profile.TokenExpiry = 0
		profile.TokenIssuer = ""
		profile.TokenClientID = ""
		loginCleared = true
	}
	return profile, loginCleared
}

// sameEndpoint reports whether two configured endpoints address the same
// server. It exists because the operator retypes the endpoint at the prompt,
// so the same server routinely arrives spelled differently — with or without a
// trailing slash, with the host in a different case — and an exact string
// compare would read those as a move and sign the operator out of a server
// they never left.
//
// It only collapses differences the URL grammar says are not part of the
// address: the scheme and host are case-insensitive, and a trailing slash is
// not a path segment. Everything else, including the port, still counts as a
// different server. An endpoint that will not parse falls back to exact
// equality, which errs toward clearing a login rather than carrying a token to
// a server that did not issue it.
func sameEndpoint(a, b string) bool {
	if a == b {
		return true
	}
	normalizedA, okA := normalizeEndpoint(a)
	normalizedB, okB := normalizeEndpoint(b)
	if !okA || !okB {
		return false
	}
	return normalizedA == normalizedB
}

// normalizeEndpoint rewrites an endpoint into the form sameEndpoint compares,
// reporting false when it cannot be parsed as a URL.
func normalizeEndpoint(raw string) (string, bool) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return parsed.String(), true
}

// ConfigureShowCmd displays the current configuration.
type ConfigureShowCmd struct{}

// Run executes the configure show command.
func (cmd *ConfigureShowCmd) Run(g *Globals) error {
	cfg, err := client.LoadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	configPath, _ := client.ConfigPath()

	selection := client.ResolveProfile(cfg, g.Profile)

	fmt.Println("SchemaBot Configuration")
	fmt.Println()
	fmt.Printf("  Config file: %s\n", configPath)
	fmt.Println()

	// Show how profile was determined
	fmt.Printf("  Active profile: %s", selection.Name)
	switch selection.Source {
	case client.ProfileSourceFlag:
		fmt.Printf(" (from --profile flag)\n")
	case client.ProfileSourceEnvironment:
		fmt.Printf(" (from SCHEMABOT_PROFILE env)\n")
	case client.ProfileSourceConfig:
		fmt.Printf(" (from config default_profile)\n")
	default:
		fmt.Printf(" (default)\n")
	}

	// Show endpoint resolution
	endpoint, _ := client.ResolveEndpointWithProfile("", g.Profile)
	if envEndpoint := os.Getenv("SCHEMABOT_ENDPOINT"); envEndpoint != "" {
		fmt.Printf("  Endpoint: %s (from SCHEMABOT_ENDPOINT env)\n", envEndpoint)
	} else if endpoint != "" {
		fmt.Printf("  Endpoint: %s (from profile)\n", endpoint)
	} else {
		fmt.Printf("  Endpoint: (not configured)\n")
	}

	// List all profiles
	fmt.Println()
	fmt.Println("  Profiles:")
	if len(cfg.Profiles) == 0 {
		fmt.Println("    (none configured)")
	} else {
		// Sort profile names for consistent output
		names := make([]string, 0, len(cfg.Profiles))
		for name := range cfg.Profiles {
			names = append(names, name)
		}
		sort.Strings(names)

		for _, name := range names {
			profile := cfg.Profiles[name]
			marker := "  "
			if name == selection.Name {
				marker = "* "
			}
			fmt.Printf("    %s%s: %s\n", marker, name, profile.Endpoint)
			// The recorded pair, not the oidc settings, is where refresh goes,
			// so show it: otherwise an edit to oidc that has no effect on the
			// session is visible only by reading the config file.
			if profile.TokenIssuer != "" || profile.TokenClientID != "" {
				fmt.Printf("        refreshes at %s as client %s (recorded at login)\n", profile.TokenIssuer, profile.TokenClientID)
			}
		}
	}

	return nil
}

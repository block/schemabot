// Package commands implements CLI commands for SchemaBot.
package commands

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// Globals holds flags shared by all commands.
type Globals struct {
	Endpoint string `help:"SchemaBot API endpoint (overrides profile)"`
	Profile  string `help:"Configuration profile"`
	Token    string `help:"Bearer token for authenticating to an auth-enabled server (or set SCHEMABOT_TOKEN)"`
	// CLIName is declared so kong accepts the flag at any position; main.go
	// consumes the value from the raw args before parsing, since it feeds
	// kong's own usage text.
	CLIName string `name:"cli-name" hidden:"" help:"Tool name rendered in command hints (for CLI wrappers)"`

	// ProfileFromProject reports that the schemabot.yaml of the command's
	// schema directory picked Profile (see SelectProjectProfile).
	ProfileFromProject bool `kong:"-"`

	// Build info (set by main.go from ldflags)
	Version string `kong:"-"`
	Commit  string `kong:"-"`
	Date    string `kong:"-"`
}

// Resolve resolves the API endpoint from the global flags.
func (g *Globals) Resolve() (string, error) {
	return resolveEndpoint(g.Endpoint, g.Profile)
}

// RouteFlags returns the global flags that select which server a command
// talks to, as the operator passed them, for cliname.SetRoute. Call it after
// parsing and before anything rewrites Endpoint with a resolved one. The token
// is never included, and the endpoint is stripped of any credentials, query,
// or fragment, because hints are printed to the terminal and to CI logs.
func (g *Globals) RouteFlags() []cliname.Flag {
	var flags []cliname.Flag
	if g.Profile != "" {
		flags = append(flags, cliname.Flag{Name: "--profile", Value: g.Profile})
	}
	if endpoint := endpointForHint(g.Endpoint); endpoint != "" {
		flags = append(flags, cliname.Flag{Name: "--endpoint", Value: endpoint})
	}
	return flags
}

// endpointForHint is the endpoint as a hint may print it: scheme, host, and
// path only. An endpoint that does not parse as a URL is left out rather than
// printed, since there is no way to tell which part of it is a credential.
// The parse error is not logged for the same reason: it quotes the endpoint.
func endpointForHint(endpoint string) string {
	if endpoint == "" {
		return ""
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		slog.Debug("leaving an unparseable endpoint out of command hints")
		return ""
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

// ControlFlags holds flags for commands that target a specific schema change.
type ControlFlags struct {
	ApplyID     string `arg:"" optional:"" help:"Apply ID to target"`
	Database    string `kong:"-"`
	Environment string `short:"e" help:"Target environment"`
}

// Resolve resolves the endpoint and verifies the explicit control-operation scope.
func (cf *ControlFlags) Resolve(g *Globals) (string, error) {
	return resolveControlFlags(g.Endpoint, g.Profile, cf.ApplyID, cf.Environment)
}

// RequireApplyID returns an error if ApplyID is not set.
func (cf *ControlFlags) RequireApplyID() error {
	if cf.ApplyID == "" {
		return applyIDRequired()
	}
	return nil
}

// usageError is a command run without something it needs. Its message is
// SchemaBot's own sentences and ends in what to run instead.
type usageError struct{ message string }

func (e *usageError) Error() string       { return e.message }
func (e *usageError) UserMessage() string { return usermsg.EndSentence(e.message) }

// applyIDRequired is the refusal of a command that acts on an apply and was
// not told which one.
func applyIDRequired() error {
	return &usageError{message: fmt.Sprintf("an apply ID is required. Find it with `%s`.",
		cliname.Command("status", "-d", "<database>"))}
}

// ErrSilent is returned when an error condition has already been displayed
// and no additional "Error:" message should be printed.
var ErrSilent = errors.New("silent error")

// reportedInJSONResponse marks err as already reported by a --json command
// whose response on stdout carries the failure, so main writes no second JSON
// document after it. The message and the exit status are still err's.
func reportedInJSONResponse(err error) error {
	if err == nil {
		return nil
	}
	return &reportedError{err: err}
}

// reportedError is an error a command has already written in full. It reads
// as the error it wraps and matches ErrSilent as well.
type reportedError struct{ err error }

func (e *reportedError) Error() string   { return e.err.Error() }
func (e *reportedError) Unwrap() []error { return []error{ErrSilent, e.err} }

// InJSONResponse marks the error as one a --json response on stdout carries,
// which main still writes on stderr for the person at the terminal.
func (e *reportedError) InJSONResponse() bool { return true }

// CLIConfig represents the schemabot.yaml configuration file for CLI commands.
// Database and Type are row-identity keys: LoadCLIConfig folds them with
// storage.CanonicalKey so the CLI names the same identity the server stores,
// whatever case the file was written in.
type CLIConfig struct {
	Database string `yaml:"database"`
	Type     string `yaml:"type"`
	// Profile names the CLI profile plan and apply use for this directory
	// when neither --profile nor SCHEMABOT_PROFILE selects one. Only
	// init --sample writes it: a sample project is tied to the machine that
	// runs its sample, so the next plan reaches that sample rather than
	// whatever profile is the default. The server does not read it.
	Profile string `yaml:"profile,omitempty"`
	// IgnoreNamespaces lists namespace subdirectories of the schema root that
	// SchemaBot must not reconcile against the live database.
	IgnoreNamespaces []string `yaml:"ignore_namespaces"`
	// IgnoreTables lists live tables SchemaBot must not reconcile, by name or,
	// wrapped in slashes, by a regular expression over the whole name. Without
	// the exclusion a live table no schema file declares is planned as DROP
	// TABLE, which blocks the merge.
	IgnoreTables []string `yaml:"ignore_tables"`
	// DropTables lists live tables no schema file declares that the plan
	// should drop, each by its exact name.
	DropTables []string `yaml:"drop_tables"`
	// Agents is the database's agent policy. The CLI does not act on it; it
	// is declared and validated so plan and apply read a file that carries
	// it, and refuse one an agent could misread, as the server does.
	Agents    *schema.Agents `yaml:"agents,omitempty"`
	SchemaDir string         `yaml:"-"` // Set by LoadCLIConfig, not from YAML
}

// PlanExclusions returns the config's declared exclusions, and its drop_tables,
// in the form the plan API takes them. The lists are passed as one value so a
// caller cannot hand the plan its tables as its namespaces.
func (c *CLIConfig) PlanExclusions() client.PlanExclusions {
	return client.PlanExclusions{Namespaces: c.IgnoreNamespaces, Tables: c.IgnoreTables, DropTables: c.DropTables}
}

// LoadCLIConfig loads configuration from schemabot.yaml in the given directory.
// The config file is required for plan and apply commands.
func LoadCLIConfig(dir string) (*CLIConfig, error) {
	if dir == "" {
		dir = "."
	}

	configPath := filepath.Join(dir, "schemabot.yaml")
	data, err := os.ReadFile(configPath)
	if err != nil {
		if os.IsNotExist(err) {
			absDir, _ := filepath.Abs(dir)
			return nil, fmt.Errorf("schemabot.yaml not found in %s\n\nUse -s to specify the schema directory:\n  %s plan -s ./path/to/schema\n  %s apply -s ./path/to/schema -e staging", absDir, cliname.Name(), cliname.Name())
		}
		return nil, fmt.Errorf("read config file: %w", err)
	}

	var cfg CLIConfig
	decoder := yaml.NewDecoder(strings.NewReader(string(data)))
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse config file: %w", err)
	}
	cfg.Database = storage.CanonicalKey(cfg.Database)
	cfg.Type = storage.CanonicalKey(cfg.Type)

	if cfg.Database == "" {
		return nil, fmt.Errorf("schemabot.yaml: database is required")
	}
	if err := schema.ValidateIgnoreNamespaces(cfg.IgnoreNamespaces); err != nil {
		return nil, fmt.Errorf("schemabot.yaml: %w", err)
	}
	if err := schema.ValidateIgnoreTables(cfg.IgnoreTables); err != nil {
		return nil, fmt.Errorf("schemabot.yaml: %w", err)
	}
	if _, err := engine.NewDroppedTables(cfg.DropTables); err != nil {
		return nil, fmt.Errorf("schemabot.yaml: %w", err)
	}
	if err := schema.ValidateAgents(cfg.Agents); err != nil {
		return nil, fmt.Errorf("schemabot.yaml: %w", err)
	}
	// Schema files are in the same directory as schemabot.yaml
	cfg.SchemaDir = dir
	if cfg.Type == "" {
		cfg.Type = "mysql" // Default
	}

	return &cfg, nil
}

// projectProfile returns the profile a command run against cfg's directory
// uses: --profile, then SCHEMABOT_PROFILE, then the profile schemabot.yaml
// names. fromConfig reports the last case, so the command can say which
// profile it picked up from the directory. An empty name leaves the choice to
// the CLI's configured default (see client.ResolveProfile).
func projectProfile(flag string, cfg *CLIConfig) (name string, fromConfig bool) {
	if flag != "" {
		return flag, false
	}
	if env := os.Getenv("SCHEMABOT_PROFILE"); env != "" {
		return env, false
	}
	if cfg != nil && cfg.Profile != "" {
		return cfg.Profile, true
	}
	return "", false
}

// writeProjectProfile names the profile a command picked up from
// schemabot.yaml when it is not the one the CLI would otherwise select, so an
// operator sees that the command reached a different server than a bare
// invocation elsewhere would. A local runtime's profile is left out: its name
// is a generated identifier, and the server it reaches runs on this machine
// for this project, so naming it tells the operator nothing. When the CLI
// configuration cannot be read the line is written anyway, since it is true
// either way.
func writeProjectProfile(w io.Writer, profile string) {
	cfg, err := client.LoadConfig()
	switch {
	case err != nil:
		slog.Warn("could not read the CLI configuration to compare the schemabot.yaml profile with the default; naming the profile", "profile", profile, "error", err)
	case client.ResolveProfileName(cfg, "") == profile:
		slog.Debug("schemabot.yaml names the default profile; not naming it", "profile", profile)
		return
	case cfg.Profiles[profile].LocalRuntime != "":
		slog.Debug("schemabot.yaml names a local runtime profile; not naming it", "profile", profile)
		return
	}
	_, _ = fmt.Fprintf(w, "Profile: %s (from schemabot.yaml)\n\n", profile)
}

// SelectProjectProfile records on g the profile a command run against
// schemaDir uses (see projectProfile). main calls it before it resolves the
// local runtime, the token, and the endpoint, so all three come from that one
// profile. A schemabot.yaml that cannot be read leaves g as it is: the command
// reports that error when it loads the file itself. A schemabot.yaml that
// names a profile this machine does not have is an error.
func (g *Globals) SelectProjectProfile(schemaDir string) error {
	cfg, err := LoadCLIConfig(schemaDir)
	if err != nil {
		slog.Debug("could not read schemabot.yaml to select its profile; the command reports the error when it loads the file", "schema_dir", schemaDir, "error", err)
		return nil
	}
	_, err = g.applyProjectProfile(cfg)
	return err
}

// applyProjectProfile records on g the profile cfg's directory selects and
// reports whether schemabot.yaml picked it. A profile schemabot.yaml names
// that the CLI configuration does not have is an error, never a fall back to
// another profile: the default profile may reach a different database than
// the one the directory was set up for. An explicit --endpoint or
// SCHEMABOT_ENDPOINT already names the server, so the missing profile is not
// needed and the command runs against that endpoint; a profile's token is
// never sent to an endpoint override.
func (g *Globals) applyProjectProfile(cfg *CLIConfig) (bool, error) {
	if g.ProfileFromProject {
		return true, nil
	}
	name, fromConfig := projectProfile(g.Profile, cfg)
	if fromConfig {
		found, err := hasProjectProfile(name, cfg)
		if err != nil {
			return false, err
		}
		if !found {
			if explicitEndpoint(g.Endpoint) {
				return false, nil
			}
			return false, missingProjectProfileError(name, cfg)
		}
	}
	g.Profile, g.ProfileFromProject = name, fromConfig
	return fromConfig, nil
}

// explicitEndpoint reports whether the operator named the server with
// --endpoint or SCHEMABOT_ENDPOINT, either of which wins over every profile.
func explicitEndpoint(flag string) bool {
	return flag != "" || os.Getenv("SCHEMABOT_ENDPOINT") != ""
}

// hasProjectProfile reports whether the CLI configuration has a profile with
// the name schemabot.yaml gives.
func hasProjectProfile(name string, project *CLIConfig) (bool, error) {
	cfg, err := client.LoadConfig()
	if err != nil {
		return false, fmt.Errorf("load the CLI configuration to find profile %q named by %s: %w", name, projectConfigPath(project.SchemaDir), err)
	}
	_, ok := cfg.Profiles[name]
	return ok, nil
}

// missingProjectProfileError is the error for a profile schemabot.yaml names
// that the CLI configuration does not have. The key is written for a sample
// project, which belongs to the machine that ran its sample, so a copy of the
// directory on another machine names a profile that machine does not have.
// The fix names the project's engine, since init --sample sets up MySQL
// unless told otherwise and refuses a directory set up for another engine.
func missingProjectProfileError(name string, project *CLIConfig) error {
	return fmt.Errorf("%s names profile %q, which is not in your CLI configuration. Pass --profile to use one you have, or rerun `%s` to set up the sample here", projectConfigPath(project.SchemaDir), name, sampleInitCommand(project))
}

// sampleInitCommand is the init that sets up project's sample again on this
// machine.
func sampleInitCommand(project *CLIConfig) string {
	command := cliname.Name() + " init --sample"
	if project.Type != "" {
		command += " --type " + project.Type
	}
	return command + " -s " + schemaDirArg(project.SchemaDir)
}

// projectConfigPath is the schemabot.yaml of a schema directory, as an
// absolute path when the working directory can be resolved.
func projectConfigPath(schemaDir string) string {
	path := filepath.Join(schemaDir, "schemabot.yaml")
	abs, err := filepath.Abs(path)
	if err != nil {
		slog.Debug("could not resolve the absolute path of schemabot.yaml; naming it as given", "path", path, "error", err)
		return path
	}
	return abs
}

// schemaDirArg is the schema directory as a shell argument.
func schemaDirArg(schemaDir string) string {
	if schemaDir == "" {
		return "."
	}
	return initShellArg(schemaDir)
}

// resolveEndpoint resolves the API endpoint from explicit flag or profile config.
func resolveEndpoint(endpoint, profile string) (string, error) {
	ep, err := client.ResolveEndpointWithProfile(endpoint, profile)
	if err != nil {
		return "", fmt.Errorf("resolve endpoint: %w", err)
	}
	if ep == "" {
		return "", fmt.Errorf("no endpoint configured (run '%s configure' to set up a profile)", cliname.Name())
	}
	return ep, nil
}

// confirmAction prompts the user for "yes" confirmation. Returns true if confirmed.
func confirmAction(prompt, cancelMsg string) (bool, error) {
	return confirmActionOn(os.Stdout, prompt, cancelMsg)
}

// writeToTerminal runs fn with the human-facing renderers writing to stderr
// instead of stdout, when the command was asked for machine-readable output.
// With divert false it just runs fn, so a caller can wrap unconditionally.
//
// A command under --json owes stdout to the program reading it, and still owes
// a person at the terminal everything they are being asked to approve. Those
// are two audiences, not a choice between them: the plan goes to one and the
// response to the other. The renderers print through fmt.Print, which resolves
// os.Stdout per call, so pointing it at stderr for the duration is what moves
// them. The response is written through jsonStdout, which keeps the real
// stdout for the duration, so a command can run whole inside the divert and
// still answer the program reading it.
//
// Whether the renderers color is a fact about the stream they write to, so
// while stderr stands in for stdout the color decision is stderr's, and both
// are restored together.
func writeToTerminal(divert bool, fn func() error) error {
	if !divert {
		return fn()
	}
	restoreStdout, restoreColors, restoreAnswer := os.Stdout, ui.Colors, answerStdout
	if answerStdout == nil {
		answerStdout = os.Stdout
	}
	os.Stdout = os.Stderr
	ui.Colors = ui.SupportsColors(os.Stderr)
	defer func() {
		os.Stdout = restoreStdout
		ui.Colors = restoreColors
		answerStdout = restoreAnswer
	}()
	return fn()
}

// answerStdout is the real stdout while writeToTerminal points os.Stdout at
// stderr, and nil otherwise. Like os.Stdout, it is process-wide state that
// writeToTerminal sets and restores, so tests that run apply or rollback
// under -o json must not call t.Parallel: two at once would race on both.
var answerStdout io.Writer

// jsonStdout is where a command writes its machine-readable answer: stdout,
// even while writeToTerminal sends the human-facing renderers to stderr.
func jsonStdout() io.Writer {
	if answerStdout != nil {
		return answerStdout
	}
	return os.Stdout
}

// notifyPromptInterrupt delivers the interrupt signal while a confirmation
// prompt waits for its answer, and returns the function that stops delivery.
// Tests replace it to interrupt a prompt without signalling the test process.
var notifyPromptInterrupt = func() (<-chan os.Signal, func()) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	return sigCh, func() { signal.Stop(sigCh) }
}

// confirmActionOn is confirmAction with the prompt written somewhere other than
// stdout. A command asked for machine-readable output owes stdout to the
// program reading it, and still has to ask a person before it converges, so the
// conversation goes to stderr and the answer stays parseable.
func confirmActionOn(out io.Writer, prompt, cancelMsg string) (bool, error) {
	// A prompt nobody can be shown is not a prompt, so a write that fails is
	// an error rather than an unanswered question read from stdin anyway.
	if _, err := fmt.Fprint(out, prompt); err != nil {
		return false, fmt.Errorf("write confirmation prompt: %w", err)
	}
	cancelled := func() error {
		if _, err := fmt.Fprintln(out, cancelMsg); err != nil {
			return fmt.Errorf("write cancellation notice: %w", err)
		}
		return nil
	}

	sigCh, stopInterrupts := notifyPromptInterrupt()
	defer stopInterrupts()

	type readResult struct {
		response string
		err      error
	}
	resultCh := make(chan readResult, 1)
	// After an interrupt the read stays blocked past the prompt's return, so
	// the goroutine takes stdin from here rather than reading os.Stdin later,
	// when a caller may have set it to something else.
	stdin := os.Stdin
	go func() {
		reader := bufio.NewReader(stdin)
		response, err := reader.ReadString('\n')
		resultCh <- readResult{response, err}
	}()

	select {
	case <-sigCh:
		// A Ctrl-C at the prompt ends the command before it sent anything.
		// It exits as an interrupt rather than as a declined prompt, so a
		// script or agent waiting on the command never reads it as success.
		if err := cancelled(); err != nil {
			return false, err
		}
		return false, promptInterrupted()
	case r := <-resultCh:
		// EOF with data is valid (e.g., echo -n yes | schemabot apply)
		if r.err != nil && !errors.Is(r.err, io.EOF) {
			return false, fmt.Errorf("failed to read response: %w", r.err)
		}
		response := strings.TrimSpace(strings.ToLower(r.response))
		if errors.Is(r.err, io.EOF) && response == "" {
			return false, cancelled()
		}
		if response != "yes" {
			return false, cancelled()
		}
		return true, nil
	}
}

// writeJSON writes v as pretty-printed JSON to stdout.
func writeJSON(v any) error {
	enc := json.NewEncoder(jsonStdout())
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

var (
	loadingSpinnerDelay              = 500 * time.Millisecond
	loadingSpinnerInterval           = 100 * time.Millisecond
	loadingSpinnerFrames             = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}
	loadingSpinnerWriter   io.Writer = os.Stderr
	loadingSpinnerTerminal           = func() bool { return ui.IsTerminal(os.Stderr) }
)

// spinnerStyle returns the escapes that dim the spinner line, both empty when
// the spinner's stream takes no color.
func spinnerStyle() (dim, reset string) {
	if ui.WriterSupportsColors(loadingSpinnerWriter) {
		return templates.SGRDim, templates.SGRReset
	}
	return "", ""
}

func withLoading(message string, show bool, fn func() error) error {
	if !show || !loadingSpinnerTerminal() {
		return fn()
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		timer := time.NewTimer(loadingSpinnerDelay)
		defer timer.Stop()

		select {
		case <-timer.C:
		case <-done:
			return
		}

		dim, reset := spinnerStyle()
		frame := 0
		ticker := time.NewTicker(loadingSpinnerInterval)
		defer ticker.Stop()

		for {
			if _, err := fmt.Fprintf(loadingSpinnerWriter, "\r%s%s %s%s", dim, loadingSpinnerFrames[frame%len(loadingSpinnerFrames)], message, reset); err != nil {
				return
			}
			frame++

			select {
			case <-done:
				if _, err := fmt.Fprint(loadingSpinnerWriter, "\r\033[2K"); err != nil {
					return
				}
				return
			case <-ticker.C:
			}
		}
	})

	err := fn()
	close(done)
	wg.Wait()
	return err
}

// startLiveProgress renders a spinner with a caller-updated status line on
// stderr, for chunked operations that report progress between requests.
// update replaces the status text; stop clears the line. Both are no-ops when
// show is false, so JSON output stays clean. When stderr is not a terminal
// (a scripted run, a log pipe), each new status prints as its own plain line
// instead — a long sweep must stay observable in a log file, not go silent.
func startLiveProgress(show bool) (update func(string), stop func()) {
	if !show {
		return func(string) {}, func() {}
	}
	if !loadingSpinnerTerminal() {
		var mu sync.Mutex
		last := ""
		broken := false
		update = func(text string) {
			mu.Lock()
			defer mu.Unlock()
			// The spinner variant repaints the same text every frame; the plain
			// variant prints only on change so logs record each step once.
			if broken || text == last {
				return
			}
			last = text
			if _, err := fmt.Fprintln(loadingSpinnerWriter, text); err != nil {
				// Progress is advisory; a stderr that stopped accepting writes
				// stops further updates, matching the spinner goroutine's exit.
				broken = true
			}
		}
		return update, func() {}
	}

	var mu sync.Mutex
	message := ""
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		dim, reset := spinnerStyle()
		frame := 0
		ticker := time.NewTicker(loadingSpinnerInterval)
		defer ticker.Stop()
		for {
			mu.Lock()
			current := message
			mu.Unlock()
			if current != "" {
				if _, err := fmt.Fprintf(loadingSpinnerWriter, "\r\033[2K%s%s %s%s", dim, loadingSpinnerFrames[frame%len(loadingSpinnerFrames)], current, reset); err != nil {
					return
				}
			}
			frame++
			select {
			case <-done:
				if _, err := fmt.Fprint(loadingSpinnerWriter, "\r\033[2K"); err != nil {
					return
				}
				return
			case <-ticker.C:
			}
		}
	})

	update = func(text string) {
		mu.Lock()
		message = text
		mu.Unlock()
	}
	// stop is idempotent: callers commonly invoke it explicitly on the success
	// path and again via defer, and a plain close(done) would panic the second
	// time.
	var stopOnce sync.Once
	stop = func() {
		stopOnce.Do(func() {
			close(done)
			wg.Wait()
		})
	}
	return update, stop
}

// errControlEnvironmentMissing is requireControlScope's refusal of a control
// operation that names no environment. It is one value, so a caller can match
// it with errors.Is and still print SchemaBot's own sentence.
var errControlEnvironmentMissing error = &usageError{message: "an environment is required. Rerun with -e <environment>."}

// requireControlScope validates the explicit fields that scope a control operation.
func requireControlScope(applyID, environment string) error {
	if applyID == "" {
		return applyIDRequired()
	}
	if environment == "" {
		return errControlEnvironmentMissing
	}
	return nil
}

// environmentRequiredError is a control command's refusal to act without -e,
// written as plain sentences so the CLI's "Error:" is the only prefix.
type environmentRequiredError struct {
	message string
}

func (e *environmentRequiredError) Error() string { return e.message }

func (e *environmentRequiredError) UserMessage() string { return usermsg.EndSentence(e.message) }

// controlEnvironmentRequired is the refusal of a control operation that named
// an apply but no environment. A control operation changes the apply, so the
// environment stays explicit, but the operator should not have to look it up:
// one read of the apply, which the server answers by its ID alone, says which
// environment it ran in. When that read fails, the refusal says how to find it.
func controlEnvironmentRequired(endpoint, applyID string) error {
	safeID := ui.TerminalSafeLine(applyID)
	progress, err := client.GetProgress(endpoint, applyID)
	switch {
	case err == nil && ui.TerminalSafeLine(progress.Environment) != "":
		environment := ui.TerminalSafeLine(progress.Environment)
		return &environmentRequiredError{message: fmt.Sprintf("apply %s ran in %s. Rerun with -e %s.", safeID, environment, environment)}
	case serverHasNoSuchApply(err):
		return applyNotFound(applyID)
	case err != nil:
		slog.Debug("could not read the apply to name its environment", "apply_id", applyID, "error", err)
	}
	return &environmentRequiredError{message: fmt.Sprintf("pass -e <environment>. Run `%s` to see which environment apply %s ran in.",
		cliname.Command("status", safeID), safeID)}
}

// applyNotFoundOr is the not-found answer when err says the server has no
// record of the apply, and err itself otherwise, including nil.
func applyNotFoundOr(applyID string, err error) error {
	if serverHasNoSuchApply(err) {
		return applyNotFound(applyID)
	}
	return err
}

// loadApplyProgress reads an apply's progress before a command acts on it. An
// apply the server has no record of is the not-found answer. Any other failure
// is wrapped with the read it interrupted, so an operator whose command ends on
// a bare gateway status can tell the command was never sent.
func loadApplyProgress(endpoint, applyID string, showLoader bool) (*apitypes.ProgressResponse, error) {
	var result *apitypes.ProgressResponse
	err := withLoading("Loading schema change progress...", showLoader, func() error {
		var getErr error
		result, getErr = client.GetProgress(endpoint, applyID)
		return getErr
	})
	if serverHasNoSuchApply(err) {
		return nil, applyNotFound(applyID)
	}
	if err != nil {
		return nil, fmt.Errorf("get progress for apply %s: %w", ui.TerminalSafeLine(applyID), err)
	}
	return result, nil
}

// noteApplyEnvironmentMismatch writes one line to stderr when an operator named
// an environment and the apply they asked for, which the server finds by its ID
// alone, ran in another one. The apply is still shown, so the line is what tells
// the operator the environment they typed did not select it. Nothing is written
// when no environment was named, when the server reports none, or when they
// agree; environments are compared as the server stores them.
func noteApplyEnvironmentMismatch(applyID, named, ranIn string) {
	if named == "" || ranIn == "" || storage.CanonicalKey(named) == storage.CanonicalKey(ranIn) {
		return
	}
	fmt.Fprintf(os.Stderr, "%s ran in %s, not %s. Showing it anyway.\n",
		ui.TerminalSafeLine(applyID), ui.TerminalSafeLine(ranIn), ui.TerminalSafeLine(named))
}

// acceptedResponse is an interface for API responses that have Accepted and ErrorMessage fields.
type acceptedResponse interface {
	IsAccepted() bool
	GetErrorMessage() string
}

// Generic accepted response wrappers for the typed structs.
type controlResponseWrapper struct{ r *apitypes.ControlResponse }

func (w controlResponseWrapper) IsAccepted() bool        { return w.r.Accepted }
func (w controlResponseWrapper) GetErrorMessage() string { return w.r.ErrorMessage }

type applyResponseWrapper struct{ r *apitypes.ApplyResponse }

func (w applyResponseWrapper) IsAccepted() bool        { return w.r.Accepted }
func (w applyResponseWrapper) GetErrorMessage() string { return w.r.ErrorMessage }

type stopResponseWrapper struct{ r *apitypes.StopResponse }

func (w stopResponseWrapper) IsAccepted() bool        { return w.r.Accepted }
func (w stopResponseWrapper) GetErrorMessage() string { return w.r.ErrorMessage }

type cancelResponseWrapper struct{ r *apitypes.CancelResponse }

func (w cancelResponseWrapper) IsAccepted() bool        { return w.r.Accepted }
func (w cancelResponseWrapper) GetErrorMessage() string { return w.r.ErrorMessage }

type startResponseWrapper struct{ r *apitypes.StartResponse }

func (w startResponseWrapper) IsAccepted() bool        { return w.r.Accepted }
func (w startResponseWrapper) GetErrorMessage() string { return w.r.ErrorMessage }

// checkAccepted checks that an API response has accepted=true.
// Returns a formatted error using the operation name if not accepted.
func checkAccepted(result acceptedResponse, operation string) error {
	if !result.IsAccepted() {
		return fmt.Errorf("%s not accepted: %v", operation, result.GetErrorMessage())
	}
	return nil
}

// populateControlDisplayFields fills fields used for CLI output from progress.
// The control API still derives database from apply_id; this is only display data.
func populateControlDisplayFields(database *string, progressResult *apitypes.ProgressResponse) {
	if progressResult == nil {
		return
	}
	if *database == "" {
		// Kept as the server sent it, because the --json acknowledgement
		// reports it to scripts; every human-readable print removes its
		// control runes.
		*database = progressResult.Database
	}
}

func formatControlTarget(applyID, database, environment string) string {
	database = ui.TerminalSafeLine(database)
	if database != "" {
		return fmt.Sprintf("%s/%s (apply %s)", database, environment, applyID)
	}
	if environment != "" {
		return fmt.Sprintf("apply %s in %s", applyID, environment)
	}
	return fmt.Sprintf("apply %s", applyID)
}

// resolveControlFlags resolves the endpoint and validates apply_id + environment.
func resolveControlFlags(endpoint, profile, applyID, environment string) (string, error) {
	ep, err := resolveEndpoint(endpoint, profile)
	if err != nil {
		return "", err
	}
	if err := requireControlScope(applyID, environment); err != nil {
		if errors.Is(err, errControlEnvironmentMissing) {
			return "", controlEnvironmentRequired(ep, applyID)
		}
		return "", err
	}
	return ep, nil
}

// normalizeShardNames trims the spaces around each --shard name, so
// --shard="-80, 80-c0" names 80-c0, and refuses a list with an empty name in
// it, such as --shard=-80,,80-c0 or a trailing comma, which names no shard.
func normalizeShardNames(shards []string) ([]string, error) {
	if len(shards) == 0 {
		return shards, nil
	}
	out := make([]string, len(shards))
	for i, shard := range shards {
		out[i] = strings.TrimSpace(shard)
		if out[i] == "" {
			return nil, fmt.Errorf("--shard lists an empty shard name. Separate shard names with single commas, as in --shard=-80,80-c0")
		}
	}
	return out, nil
}

// refuseShardsOfPullRequest refuses --shard on a plan or apply tracked to a
// pull request. The server refuses an HTTP apply of a pull request's plan
// narrowed to shards, since only an apply from a pull request comment keeps the
// pull request's check blocked until every shard has the change. Refusing here
// stops the operator at the first step, before a plan that could never be
// applied, a confirmation prompt, or an apply, and names the comment that runs
// the same command on the pull request. command names the CLI command refused.
func refuseShardsOfPullRequest(command, environment string, shards []string, repository string, pullRequest int) error {
	if len(shards) == 0 || repository == "" || pullRequest <= 0 {
		return nil
	}
	comment := fmt.Sprintf("schemabot %s -e %s --shard=%s", command, environment, strings.Join(shards, ","))
	return fmt.Errorf("--shard cannot be used with --repository and --pull-request: only an apply from a comment on the pull request keeps its check blocked until every shard has the change. Comment %s on the pull request instead", comment)
}

// writeNarrowedTo tells the operator a plan covers one rollout member, so a
// plan with no changes is not read as the whole environment being up to date.
func writeNarrowedTo(planResult *apitypes.PlanResponse) {
	if planResult == nil {
		return
	}
	if planResult.NarrowedTo != "" {
		fmt.Printf("Target: %s (this plan covers only this rollout member)\n", planResult.NarrowedTo)
	}
	if len(planResult.NarrowedToShards) > 0 {
		shards := make([]string, len(planResult.NarrowedToShards))
		for i, shard := range planResult.NarrowedToShards {
			shards[i] = ui.TerminalSafeLine(shard)
		}
		fmt.Printf("Shards: %s. An apply of this plan runs on these shards alone. Apply again without --shard to finish.\n", strings.Join(shards, ", "))
	}
}

// showsRollbackRestores reports whether the apply says the CLI showed the
// tables the plan restores from quarantine (apitypes.ApplyRequest.ShowsRestores):
// a rollback lists them above its prompt. It is set only when the plan lists
// restores, so a server that predates them never receives it.
func showsRollbackRestores(planResult *apitypes.PlanResponse, operation string) bool {
	return operation == "rollback" && len(planResult.RollbackRestores) > 0
}

// applyAndWatch extracts a plan ID, calls the apply API, prints status, and
// optionally watches progress. It returns the apply ID the server assigned,
// which is empty when the server accepted the apply without naming one. Used by
// both RunApply and RunRollback.
//
// rendersRollout says whether this caller shows the operator the plan every
// rollout member runs, the client capability the server checks before a
// rollout-wide apply (apitypes.ApplyRequest.RendersRollout). Each caller
// decides it for its own output, so a new caller has to decide it rather than
// inherit it.
//
// lockID is the lock row the caller's acquire reported, sent with the apply
// so the server refuses it when that lock is no longer held rather than
// running it with no lock. It is zero under --no-lock and from a server that
// does not report the row, and then names no lock.
func applyAndWatch(ctx context.Context, ep string, planResult *apitypes.PlanResponse, rendersRollout bool, database, environment, caller, override, operation string,
	lockID int64, deferCutover, deferDeploy, skipRevert, allowUnsafe bool, branch string, watch bool, format OutputFormat, logHeartbeat time.Duration) (string, error) {

	if planResult.PlanID == "" {
		return "", &notSubmittedError{err: fmt.Errorf("no plan_id in response")}
	}
	if ctx.Err() != nil {
		return "", &notSubmittedError{err: stoppedBeforeSubmit(ctx, operation)}
	}

	options := buildApplyOptions(planResult, deferCutover, deferDeploy, skipRevert, allowUnsafe, branch)

	var applyResult *apitypes.ApplyResponse
	err := withLoading("Submitting schema change...", format != OutputFormatJSON, func() error {
		var applyErr error
		// A narrowed plan is applied to the member it was made for and nowhere
		// else; the server refuses to run it rollout-wide.
		req := apitypes.ApplyRequest{
			PlanID:         planResult.PlanID,
			Environment:    environment,
			Caller:         caller,
			Options:        options,
			Target:         planResult.NarrowedTo,
			RendersRollout: rendersRollout,
			ShowsRestores:  showsRollbackRestores(planResult, operation),
			Override:       strings.TrimSpace(override),
		}
		if lockID != 0 {
			req.LockID = &lockID
		}
		applyResult, applyErr = client.CallApply(ep, req)
		return applyErr
	})
	err = reportChangeGate(err, environment, operation, strings.TrimSpace(override) != "", format == OutputFormatJSON)
	if submitRefusedByServer(err) {
		return "", &notSubmittedError{err: err}
	}
	if err != nil {
		return "", err
	}

	if err := checkAccepted(applyResponseWrapper{applyResult}, operation); err != nil {
		return "", err
	}

	applyID := applyResult.ApplyID
	if applyResult.RestoredOnly {
		return "", writeRestoredOnly(applyResult, database, environment, format)
	}

	if !watch && format == OutputFormatJSON {
		result := map[string]string{
			"apply_id":    applyID,
			"database":    database,
			"environment": environment,
		}
		if applyResult.FreezeOverride != "" {
			result["freeze_override"] = applyResult.FreezeOverride
		}
		if err := json.NewEncoder(jsonStdout()).Encode(result); err != nil {
			return applyID, fmt.Errorf("write the %s result for apply %s: %w", operation, applyID, err)
		}
		return applyID, nil
	}

	templates.WriteRollbackRestored(applyResult.Restored)
	label := strings.ToUpper(operation[:1]) + operation[1:]
	if applyID != "" {
		fmt.Printf("\n%s started: %s\n", label, ui.TerminalSafeLine(applyID))
	} else {
		fmt.Printf("\n%s started successfully.\n", label)
	}
	templates.WriteFreezeOverrideUsed(applyResult.FreezeOverride, environment)

	if !watch {
		printWatchInstructions(applyID, database, environment)
		return applyID, nil
	}

	fmt.Println("Watching progress...")
	if err := WatchApplyProgressWithFormat(ctx, ep, applyID, environment, true, format, logHeartbeat); err != nil {
		return applyID, err
	}

	return applyID, nil
}

// stoppedBeforeSubmit ends a command whose operator pressed Ctrl-C before its
// schema change was submitted. The signal arrived while the command was still
// planning or taking the lock, so nothing that starts a schema change has
// reached the server; the notice says so, because the command would otherwise
// answer the signal by starting the schema change and stopping its watch at
// once, which reads as a deliberate stop of something that ran.
func stoppedBeforeSubmit(ctx context.Context, operation string) error {
	fmt.Fprintf(os.Stderr, "Stopped before the %s was submitted. Nothing was started.\n", operation)
	return interrupted(ctx)
}

// notSubmittedError is an applyAndWatch failure after which the server has
// certainly not started the schema change: the command stopped before it sent
// the apply, or the server refused it. Any other failure, such as a server
// error, a lost connection, or an apply the server answered as not accepted,
// leaves it unknown whether work started, so it is not one.
type notSubmittedError struct{ err error }

// noChangeAnswer is the -o json answer of an apply or rollback whose plan has
// nothing to change, so no apply was created: the same object a submitted
// apply answers with, with an outcome in place of the apply ID. A rollback
// that has nothing to run because it keeps some of the apply's changes, or
// leaves tables as they are, lists those under the names the plan API uses,
// so a script can tell that apart from a schema already at its original state.
type noChangeAnswer struct {
	Database            string                         `json:"database"`
	Environment         string                         `json:"environment"`
	Outcome             string                         `json:"outcome"`
	RollbackKeeps       []*apitypes.RollbackKeptChange `json:"rollback_keeps,omitempty"`
	RollbackKeepsPlanID string                         `json:"rollback_keeps_plan_id,omitempty"`
	RollbackLeavesAlone []*apitypes.RollbackLeftTable  `json:"rollback_leaves_alone,omitempty"`
}

// writeNoChangeJSON writes answer with its outcome set to no_change.
func writeNoChangeJSON(answer noChangeAnswer) error {
	answer.Outcome = controlOutcomeNoChange
	return json.NewEncoder(jsonStdout()).Encode(answer)
}

// writeRestoredOnly reports a rollback that restored its tables from
// quarantine and had nothing else to run, so the server stored its apply
// already completed, with nothing to watch.
func writeRestoredOnly(applyResult *apitypes.ApplyResponse, database, environment string, format OutputFormat) error {
	if format == OutputFormatJSON {
		return json.NewEncoder(jsonStdout()).Encode(map[string]any{
			"apply_id":    applyResult.ApplyID,
			"database":    database,
			"environment": environment,
			"restored":    applyResult.Restored,
		})
	}
	templates.WriteRollbackRestoredOnly(applyResult.Restored)
	return nil
}

func (e *notSubmittedError) Error() string { return e.err.Error() }
func (e *notSubmittedError) Unwrap() error { return e.err }

// neverSubmitted reports whether err ended applyAndWatch before the server
// started anything.
func neverSubmitted(err error) bool {
	_, ok := errors.AsType[*notSubmittedError](err)
	return ok
}

// submitRefusedByServer reports whether err is the apply API refusing the
// request with a client error. The server answers every refusal of an apply
// before it creates one, so a 4xx means nothing was queued; a 5xx can come
// after the apply was stored, so it is not a refusal, except two the server
// sends before it stores anything: it could not check the change gates, or it
// could not reach the engine of the deployment that would run the apply.
func submitRefusedByServer(err error) bool {
	apiErr, ok := errors.AsType[*client.APIError](err)
	if !ok {
		return false
	}
	if apiErr.Status >= 400 && apiErr.Status < 500 {
		return true
	}
	return apiErr.ErrorCode == apitypes.ErrCodeChangeGateUnavailable || apiErr.ErrorCode == apitypes.ErrCodeEngineUnavailable
}

// releaseUnsubmittedLock releases the database lock this command took for a
// schema change it never submitted, and returns cause, joined with the release
// failure if there was one. Kept, the lock would outlive the command and refuse
// every later apply on the database until someone unlocked it by hand. Only a
// lock this command created is released: one the owner already held may guard
// an apply an earlier command started.
//
// "Created" means this command's acquire inserted the lock row, not that this
// command is the row's only user. The owner names the user and the host, so a
// second command run at the same time under the same account acquires the same
// row without creating it, and the same owner can take a new row after this
// one is force-released. The release therefore names the row the acquire
// reported (lockID), and the server releases it only while no apply that can
// still change runs under it: a lock another command's apply runs under, or a
// newer row, stays held. A server that reported no row ID leaves this command
// no safe release, so the lock is kept and the operator is shown how to
// release it.
//
// A lock that is already gone, that another owner now holds, that was taken
// again since, or that an apply runs under is not a failed release: this
// command holds nothing it could release, so cause is returned alone and no
// unlock command is offered.
//
// A release whose result is unknown (see lockReleaseOutcomeUnknown) may have
// removed the lock, so the operator is told it may still be held instead of
// being told the lock was kept.
func releaseUnsubmittedLock(ep, database, dbType, owner string, lockID int64, cause error) error {
	if lockID == 0 {
		templates.WriteLockKeptWithoutID(database, dbType)
		return cause
	}
	err := client.ReleaseLockIfUnused(ep, database, dbType, owner, lockID)
	if inUse, ok := errors.AsType[*client.LockInUseError](err); ok {
		templates.WriteLockInUse(database, dbType, inUse.Holder.ApplyID, inUse.Holder.State, inUse.Holder.Environment)
		return cause
	}
	switch {
	case err == nil:
		templates.WriteLockReleased(database, dbType)
		return cause
	case errors.Is(err, client.ErrLockNotFound):
		templates.WriteUnsubmittedLockAlreadyReleased(database, dbType)
		return cause
	case errors.Is(err, client.ErrLockReplaced):
		templates.WriteLockReplaced(database, dbType)
		return cause
	case errors.Is(err, client.ErrLockNotOwned):
		templates.WriteUnsubmittedLockHeldByAnotherOwner(database, dbType)
		return cause
	case lockReleaseOutcomeUnknown(err):
		templates.WriteUnsubmittedLockReleaseUnknown(database, dbType)
		return errors.Join(cause, fmt.Errorf("release lock for %s: %w", database, err))
	default:
		templates.WriteUnsubmittedLockKept(database, dbType, err)
		return errors.Join(cause, fmt.Errorf("release lock for %s: %w", database, err))
	}
}

// lockReleaseOutcomeUnknown reports whether a failed lock release leaves it
// unknown whether the lock is still held. The server may have received the
// release without answering, or it may have answered with a server error. Any
// 5xx counts: a gateway in front of the server can answer 502, 503 or 504
// after the server released the lock, and the server answers 500 for a
// storage error that can follow a delete that committed. A 4xx is the server
// refusing the release before it deleted anything, so the lock was kept.
func lockReleaseOutcomeUnknown(err error) bool {
	if client.ServerMayHaveActed(err) {
		return true
	}
	apiErr, ok := errors.AsType[*client.APIError](err)
	return ok && apiErr.Status >= 500
}

// reportUnansweredLockAcquire is called when the request to take the database
// lock failed after the server may have received it, so the lock may or may
// not have been taken: no answer arrived, the answer could not be read, or the
// server answered with a server error, which does not say how far it got. It
// looks the lock up, tells the operator the one case that applies, and returns
// the acquire failure, joined with the lookup failure if there was one. The
// command submits nothing either way.
//
// before is the lock the command saw held before it sent the acquire, or nil.
// A lock under this owner that is that same row was not taken by this
// command: it may guard an apply an earlier command started, so it is left
// alone. Any other row under this owner may be this acquire's, or one another
// command of the same user on the same host took or reused, since they share
// the owner. So it is released through the row-pinned release, which keeps a
// lock an apply runs under, as for a lock a command took and never submitted
// under. A lookup that reports no row ID gives neither the comparison nor a
// row to release, so that lock is left in place and no unlock is offered.
func reportUnansweredLockAcquire(ep, database, dbType, owner string, before *client.LockInfo, showLoading bool, acquireErr error) error {
	cause := fmt.Errorf("acquire lock: %w", acquireErr)
	var lock *client.LockInfo
	err := withLoading("Checking database lock...", showLoading, func() error {
		var lockErr error
		lock, lockErr = client.GetLock(ep, database, dbType)
		return lockErr
	})
	if err != nil {
		templates.WriteAcquireUnknownLockUnchecked(database, dbType)
		return errors.Join(cause, fmt.Errorf("look up lock for %s after the acquire failed: %w", database, err))
	}
	// The lookup answered and the message below says what it found, so the
	// error does not repeat the request's advice to go and check.
	cause = client.WithoutCheckAdvice(cause)
	switch {
	case lock == nil:
		templates.WriteAcquireUnknownLockFree(database, dbType)
	case lock.Owner != owner:
		templates.WriteAcquireUnknownLockHeldByAnotherOwner(database, dbType, lock.Owner)
	case lock.ID == 0:
		templates.WriteAcquireUnknownLockWithoutID(database, dbType)
	case sameLockHeldBefore(before, lock):
		templates.WriteAcquireUnknownLockHeldBefore(database, dbType)
	default:
		templates.WriteAcquireUnknownLockHeldByOwner(database, dbType)
		return releaseUnsubmittedLock(ep, database, dbType, owner, lock.ID, cause)
	}
	return cause
}

// sameLockHeldBefore reports whether lock, held under the command's owner and
// carrying a row ID, is the row the command saw held under that owner before
// it sent the acquire.
func sameLockHeldBefore(before, lock *client.LockInfo) bool {
	return before != nil && before.Owner == lock.Owner && before.ID == lock.ID
}

// planErrorsRefusal refuses a plan the server reported errors for. Under JSON
// output the error itself names each plan error, as the other refusals do
// there; otherwise the errors are listed on stdout and the error says only
// that the plan has errors. what names the plan, such as "rollback plan". A
// plan error can quote the schema files, so the listed errors have their
// control runes removed and keep their line breaks.
func planErrorsRefusal(what string, planErrors []string, format OutputFormat) error {
	if format == OutputFormatJSON {
		return fmt.Errorf("%s has errors: %s", what, strings.Join(planErrors, "; "))
	}
	fmt.Println("Errors:")
	for _, e := range planErrors {
		fmt.Printf("  - %s\n", ui.TerminalSafe(e))
	}
	return fmt.Errorf("%s has errors", what)
}

// buildApplyOptions is the options map sent with an apply. deferDeploy is
// whether the deploy is held for review (see reviewsDeploy); only a
// PlanetScale apply has a deploy request to hold.
func buildApplyOptions(planResult *apitypes.PlanResponse, deferCutover, deferDeploy, skipRevert, allowUnsafe bool, branch string) map[string]string {
	options := make(map[string]string)
	isPlanetScale := planResult != nil && state.IsPlanetScaleEngine(planResult.Engine)
	if deferCutover {
		options["defer_cutover"] = "true"
	}
	if isPlanetScale && deferDeploy {
		options["defer_deploy"] = "true"
	}
	if skipRevert {
		options["skip_revert"] = "true"
	}
	if allowUnsafe {
		options["allow_unsafe"] = "true"
	}
	if branch != "" {
		options["branch"] = branch
	}
	return options
}

// printWatchInstructions prints the "To watch and manage" hint. The apply ID
// is the one the server answered with, so control runes are removed from it.
func printWatchInstructions(applyID, database, environment string) {
	if applyID != "" {
		fmt.Printf("To watch and manage: %s\n", templates.ProgressCommand(ui.TerminalSafeLine(applyID), environment))
	} else {
		fmt.Printf("To watch and manage: %s\n", cliname.Command("status", "-d", ui.TerminalSafeLine(database), "-e", environment))
	}
}

// applyChangeCounts tallies the apply's tasks by change type for the
// completion summary. Index builds and drops, and type creates and alters,
// are counted in their own buckets, matching the plan summary, so an apply
// made only of index tasks does not complete with an empty summary and an
// index task is never reported as a table alteration. Every task lands in
// some bucket: a change type outside the named ones — including an empty
// one — counts as other DDL, so the summary never omits work the apply ran.
type applyChangeCounts struct {
	created        int
	altered        int
	dropped        int
	indexesCreated int
	indexesDropped int
	other          int
	vschemaUpdates int
	// types counts type creates and alters through the plan summary's own
	// counter, so a type that gains two labels, one task each, counts once.
	types ui.PlanCounts
}

func countTableProgressChanges(tables []templates.TableProgress) applyChangeCounts {
	var counts applyChangeCounts
	for _, table := range tables {
		counts.add(table.Namespace, table.TableName, table.ChangeType)
	}
	return counts
}

// countRolloutTableChanges counts a rollout's changes once each, however
// many targets ran them: one table altered on four targets is one alter. Two
// different statements on one table, such as two new indexes, count as two.
func countRolloutTableChanges(tables []templates.TableProgress) applyChangeCounts {
	var counts applyChangeCounts
	seen := make(map[[4]string]bool)
	for _, table := range tables {
		key := [4]string{table.Namespace, table.TableName, table.ChangeType, table.DDL}
		if seen[key] {
			continue
		}
		seen[key] = true
		counts.add(table.Namespace, table.TableName, table.ChangeType)
	}
	return counts
}

func countProgressResponseChanges(tables []*apitypes.TableProgressResponse) applyChangeCounts {
	var counts applyChangeCounts
	for _, table := range tables {
		counts.add(table.Keyspace, table.TableName, table.ChangeType)
	}
	return counts
}

// add counts one task. A type create or alter is counted once per namespace,
// operation, and type, since each label a type gains is a task of its own;
// every other task counts as it comes.
func (c *applyChangeCounts) add(namespace, name, changeType string) {
	op := strings.ToUpper(changeType)
	switch op {
	case "CREATE", "CHANGE_TYPE_CREATE":
		c.created++
	case "ALTER", "CHANGE_TYPE_ALTER":
		c.altered++
	case "DROP", "CHANGE_TYPE_DROP":
		c.dropped++
	case "CREATE_INDEX", "CHANGE_TYPE_CREATE_INDEX":
		c.indexesCreated++
	case "DROP_INDEX", "CHANGE_TYPE_DROP_INDEX":
		c.indexesDropped++
	case "CREATE_TYPE", "CHANGE_TYPE_CREATE_TYPE":
		c.types.AddTable(namespace, "create_type", name)
	case "ALTER_TYPE", "CHANGE_TYPE_ALTER_TYPE":
		c.types.AddTable(namespace, "alter_type", name)
	case "VSCHEMA", "VSCHEMA_UPDATE", "CHANGE_TYPE_VSCHEMA":
		c.vschemaUpdates++
	default:
		c.other++
	}
}

func (c applyChangeCounts) summary() string {
	var parts []string
	if c.created > 0 {
		parts = append(parts, fmt.Sprintf("%d created", c.created))
	}
	if c.altered > 0 {
		parts = append(parts, fmt.Sprintf("%d altered", c.altered))
	}
	if c.dropped > 0 {
		parts = append(parts, fmt.Sprintf("%d dropped", c.dropped))
	}
	if c.indexesCreated > 0 {
		parts = append(parts, fmt.Sprintf("%d %s created", c.indexesCreated, ui.PluralizeNoun("index", c.indexesCreated)))
	}
	if c.indexesDropped > 0 {
		parts = append(parts, fmt.Sprintf("%d %s dropped", c.indexesDropped, ui.PluralizeNoun("index", c.indexesDropped)))
	}
	if c.types.TypesCreated > 0 {
		parts = append(parts, fmt.Sprintf("%d %s created", c.types.TypesCreated, ui.PluralizeNoun("type", c.types.TypesCreated)))
	}
	if c.types.TypesAltered > 0 {
		parts = append(parts, fmt.Sprintf("%d %s altered", c.types.TypesAltered, ui.PluralizeNoun("type", c.types.TypesAltered)))
	}
	if c.other > 0 {
		parts = append(parts, fmt.Sprintf("%d other DDL %s", c.other, ui.PluralizeNoun("statement", c.other)))
	}
	if c.vschemaUpdates > 0 {
		word := "updates"
		if c.vschemaUpdates == 1 {
			word = "update"
		}
		parts = append(parts, fmt.Sprintf("%d VSchema %s", c.vschemaUpdates, word))
	}
	if len(parts) == 0 {
		return ""
	}
	return fmt.Sprintf("Changes: %s.", strings.Join(parts, ", "))
}

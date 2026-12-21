// Package cli is the schemabot command line: every command, its help and its
// startup. The schemabot binary's main calls Main; another binary can call it
// too, to ship the same CLI with more built in.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/alecthomas/kong"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/commands"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
	"github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/ui"
)

// Build says which build of the CLI is running. The binary sets it from
// values the release stamps in at link time.
type Build struct {
	Version string
	Commit  string
	Date    string
}

type CLI struct {
	commands.Globals

	VersionFlag kong.VersionFlag `name:"version" help:"Show version information"`

	Init        commands.InitCmd      `cmd:"" help:"Initialize a local connection and verify imported schema" group:"setup"`
	Configure   commands.ConfigureCmd `cmd:"" help:"Configure CLI settings (endpoint, profiles)" group:"setup"`
	Login       commands.LoginCmd     `cmd:"" help:"Log in via OIDC and cache a token for the active profile" group:"setup"`
	Local       commands.LocalCmd     `cmd:"" help:"Inspect or stop the local runtime for the active profile" group:"setup"`
	ShowVersion VersionCmd            `cmd:"" name:"version" help:"Show version information" group:"setup"`

	Databases    commands.DatabasesCmd    `cmd:"" help:"List configured databases" group:"explore"`
	Pull         commands.PullCmd         `cmd:"" help:"Return live schema from a source environment" group:"explore"`
	Onboard      commands.OnboardCmd      `cmd:"" help:"Pull live schema into a new declarative schema directory" group:"explore"`
	Status       commands.StatusCmd       `cmd:"" help:"Show schema change status" group:"explore"`
	Plans        commands.PlansCmd        `cmd:"" name:"list-plans" help:"List recently generated schema change plans" group:"explore"`
	Logs         commands.LogsCmd         `cmd:"" help:"View apply logs" group:"explore"`
	PendingDrops commands.PendingDropsCmd `cmd:"" name:"pending-drops" help:"List tables held in the pending drops quarantine" group:"explore"`

	Plan  commands.PlanCmd  `cmd:"" help:"Create a schema change plan" group:"change"`
	Apply commands.ApplyCmd `cmd:"" help:"Apply schema changes" group:"change"`

	Progress   commands.ProgressCmd   `cmd:"" help:"Get schema change progress" group:"control"`
	Stop       commands.StopCmd       `cmd:"" help:"Stop an in-progress schema change" group:"control"`
	Start      commands.StartCmd      `cmd:"" help:"Resume a stopped schema change" group:"control"`
	Cutover    commands.CutoverCmd    `cmd:"" help:"Trigger cutover for a deferred schema change" group:"control"`
	Cancel     commands.CancelCmd     `cmd:"" help:"Cancel a schema change permanently" group:"control"`
	Release    commands.ReleaseCmd    `cmd:"" help:"Release a rollout paused after an on_failure=pause failure" group:"control"`
	Revert     commands.RevertCmd     `cmd:"" help:"Revert a completed schema change during the revert window" group:"control"`
	SkipRevert commands.SkipRevertCmd `cmd:"" name:"skip-revert" help:"Skip the revert window, finalizing the schema change" group:"control"`
	Rollback   commands.RollbackCmd   `cmd:"" help:"Rollback to the previous schema state" group:"control"`

	Freeze   commands.FreezeCmd   `cmd:"" help:"Freeze an environment, or list, show and approve overrides of freezes" group:"environment"`
	Unfreeze commands.UnfreezeCmd `cmd:"" help:"Lift an environment freeze" group:"environment"`
	Locks    commands.LocksCmd    `cmd:"" help:"List all active database locks" group:"environment"`
	Unlock   commands.UnlockCmd   `cmd:"" help:"Release a database lock" group:"environment"`
	Settings commands.SettingsCmd `cmd:"" help:"View or update schema change settings" group:"environment"`

	AWS     commands.AWSCmd     `cmd:"" name:"aws" help:"Run SchemaBot on your AWS account" group:"server"`
	GitHub  commands.GitHubCmd  `cmd:"" name:"github" help:"Create the GitHub App SchemaBot runs as" group:"server"`
	Serve   commands.ServeCmd   `cmd:"" help:"Start the SchemaBot HTTP API server" group:"server"`
	Checks  commands.ChecksCmd  `cmd:"" help:"Manage SchemaBot Check Runs on PRs" group:"server"`
	Storage commands.StorageCmd `cmd:"" help:"Inspect and maintain SchemaBot's own storage database" group:"server"`

	// Hidden: not part of the user-facing surface. preview is a development
	// tool; fix-lint works but is not ready to be advertised.
	Preview commands.PreviewCmd `cmd:"" hidden:"" help:"Preview CLI output templates (for development)"`
	FixLint commands.FixLintCmd `cmd:"" name:"fix-lint" hidden:"" help:"Auto-fix lint issues in schema files"`
}

// helpOptions is how every help page renders: one line per command, with
// subcommands left to the parent's own --help. The top-level listing is the
// first thing a newcomer reads; it should fit on a screen and name what
// SchemaBot does, not enumerate every operation.
func helpOptions() kong.HelpOptions {
	return kong.HelpOptions{Compact: true, NoExpandSubcommands: true}
}

// commandGroups titles the sections of a help listing. Sections print in the
// order the CLI struct declares them, not the order of this map, and the order
// loosely follows docs/cli.md: that page has no section for managing an
// environment or for running the server, and it covers freezes under planning
// and applying a change.
//
// Every subcommand carries "commands". A command with no group of its own
// takes its parent's, so without it a parent's own --help would head the
// subcommands it lists with whichever top-level section the parent sits in.
func commandGroups() kong.Groups {
	return kong.Groups{
		"setup":       "Set up the CLI:",
		"explore":     "Explore your databases:",
		"change":      "Plan and apply a change:",
		"control":     "Follow and control a change:",
		"environment": "Manage an environment:",
		"server":      "Run SchemaBot:",
		"commands":    "Commands:",
	}
}

// Main runs the CLI with the process's arguments and exits when it is done.
func Main(build Build) {
	// Render command hints — and kong's own usage text — with the tool name a
	// wrapper passes via --cli-name, so wrapper-invoked runs print commands
	// that work as pasted. Scanned from the raw args because kong's usage name
	// must be fixed before kong parses; an absent flag keeps the default.
	cliname.Set(cliname.FromArgs(os.Args[1:]))

	var cli CLI
	ctx := kong.Parse(&cli,
		kong.Name(cliname.Name()),
		kong.Description("Declarative schema GitOps orchestrator"),
		kong.UsageOnError(),
		kong.ConfigureHelp(helpOptions()),
		commandGroups(),
		cliVars(build.Version, build.Commit),
	)

	cli.Version = build.Version
	cli.Commit = build.Commit
	cli.Date = build.Date

	// A plan or apply takes its profile from its directory's schemabot.yaml
	// before any of that resolves, so the runtime, the token, and the
	// endpoint all belong to the same profile.
	if err := selectProfileAndRoute(ctx.Command(), &cli); err != nil {
		reportFailure(os.Stdout, jsonErrorFormatFor(ctx), templates.SGRRed, err)
		os.Exit(1)
	}
	// Hosting a local runtime does not use a remote profile or its credentials.
	var localEndpoint string
	if reachesServer(ctx.Command()) {
		if usesLocalRuntime(ctx.Command(), &cli) {
			localCtx, cancelLocal := context.WithTimeout(context.Background(), 30*time.Second)
			connection, err := client.ResolveLocalConnection(localCtx, cli.Endpoint, cli.Profile, cli.Token, build.Version)
			cancelLocal()
			if err != nil {
				reportFailure(os.Stdout, jsonErrorFormatFor(ctx), "", err)
				os.Exit(1)
			}
			if connection != nil && connection.OtherBuild {
				fmt.Fprint(os.Stderr, errorLine(templates.SGRYellow, "Warning",
					errors.New(localruntime.OtherBuildWarning(cliname.Name(), *connection, build.Version))))
			}
			if connection != nil {
				localEndpoint = connection.Endpoint
				cli.Endpoint = connection.Endpoint
				cli.Token = connection.Token
			}
		}
		// Authenticate every API request with the resolved Bearer token, renewing an
		// expired cached token first. Empty when no token is configured, which is
		// correct against a server with auth off.
		// Bound the resolution so a slow or unreachable issuer during a token refresh
		// can't hang the CLI at startup. Cancel as soon as it returns rather than via
		// defer, since the os.Exit below would skip a deferred cancel.
		authCtx, cancelAuth := context.WithTimeout(context.Background(), 30*time.Second)
		token, err := client.ResolveBearerToken(authCtx, cli.Token, cli.Endpoint, cli.Profile)
		cancelAuth()
		if err != nil {
			// Per ResolveBearerToken's contract: an empty token with an error is a hard
			// failure; a non-empty token with an error is a non-fatal warning (the
			// returned token is still usable and re-login can fix it).
			if token == "" {
				reportFailure(os.Stdout, jsonErrorFormatFor(ctx), templates.SGRRed, err)
				os.Exit(1)
			}
			fmt.Fprint(os.Stderr, errorLine(templates.SGRYellow, "Warning", err))
		}
		client.SetAuthToken(token)
		if localEndpoint != "" {
			client.SetLocalAuth(token, localEndpoint)
		}
	}

	// Cancel long-running commands on Ctrl+C / SIGTERM. The first signal
	// cancels the context so in-flight requests stop and the command can print
	// a clean summary; a second signal exits immediately, so a command that
	// does not unwind promptly can always be force-stopped. Bind the context
	// as the context.Context interface so command Run methods can declare a
	// ctx parameter (kong binds concrete values by dynamic type, so an
	// interface parameter needs BindTo).
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	runCtx, cancelRun := context.WithCancel(context.Background())
	// runDone signals the watcher that the command finished — kept separate
	// from runCtx so the second select waits for a genuine second signal
	// rather than the just-cancelled runCtx.
	runDone := make(chan struct{})
	go func() {
		select {
		case <-sigCh:
			cancelRun()
		case <-runDone:
			return
		}
		select {
		case <-sigCh:
			os.Exit(commands.ExitInterrupted)
		case <-runDone:
		}
	}()
	ctx.BindTo(runCtx, (*context.Context)(nil))

	err := ctx.Run(&cli.Globals)
	// Release the watcher and stop intercepting signals now that the command
	// is done; explicit rather than deferred, since the os.Exit below would
	// skip a deferred call.
	close(runDone)
	signal.Stop(sigCh)
	cancelRun()
	if err != nil {
		// A command may ask for its own status when a caller scripting it
		// needs to tell two successful-but-different outcomes apart (see
		// commands.ExitCodeFor); anything else exits 1.
		os.Exit(ReportFailure(ctx, err))
	}
}

// ReportFailure reports err, the failure of the command ctx ran, the way Main
// does, and returns the status to exit with. A command asked for JSON output,
// with --json or -o json, fails as one JSON error on stdout, and any other as
// an error line on stderr. A binary that runs these commands under its own
// parser calls it in place of printing the error itself, so its JSON commands
// fail in JSON too. The
// status is the command's to choose (see commands.ExitCodeFor), and 0 when
// err is nil.
func ReportFailure(ctx *kong.Context, err error) int {
	return reportCommandFailure(os.Stdout, ctx, err)
}

func reportCommandFailure(stdout io.Writer, ctx *kong.Context, err error) int {
	if err == nil {
		return 0
	}
	reportFailure(stdout, jsonErrorFormatFor(ctx), templates.SGRRed, err)
	return commands.ExitCodeFor(err)
}

// reportFailure reports err where whoever ran the command reads it: as a
// jsonError on stdout, in the given format, for a command asked for JSON
// output, so a script parses the failure, and as an errorLine on stderr
// otherwise. ErrSilent means the command already wrote the error in full, so
// nothing goes to stdout. When it wrote the error inside its own JSON
// response, the sentence still goes to stderr, where the person at the
// terminal reads it and a program parsing stdout does not.
func reportFailure(stdout io.Writer, format jsonErrorFormat, color string, err error) {
	if errors.Is(err, commands.ErrSilent) {
		var inResponse interface{ InJSONResponse() bool }
		if errors.As(err, &inResponse) && inResponse.InJSONResponse() {
			fmt.Fprint(os.Stderr, errorLine(color, "Error", err))
		}
		return
	}
	if format != jsonErrorNone {
		writeJSONError(stdout, format, err)
		return
	}
	fmt.Fprint(os.Stderr, errorLine(color, "Error", err))
}

// displayText is the text main shows for err. An error in the chain that
// carries a message SchemaBot wrote supplies the whole of it, so the prefixes
// callers wrapped around that error never reach the operator, and the text
// is one "Error:" followed by SchemaBot's own sentences. Any other error is
// shown as it is.
func displayText(err error) string {
	if message, ok := usermsg.Of(err); ok {
		return message
	}
	return err.Error()
}

// errorLine is the line main writes to the operator's terminal to report err:
// the label ("Error" or "Warning"), then the text of err, wrapped in color
// when one is given. An error a command returns can quote the server, or a
// proxy that answered in its place, so control runes are removed here, where
// every such error is printed, rather than by each command that builds one.
// The color is main's own and is added around the cleaned text, only when
// stderr takes color: it is the stream this line is written to, whatever
// stdout is. main writes to stderr only through this function.
func errorLine(color, label string, err error) string {
	line := label + ": " + ui.TerminalSafe(displayText(err))
	if color != "" && stderrColors() {
		line = color + line + templates.SGRReset
	}
	return line + "\n"
}

// jsonErrorFormat is how a command's failure is written to stdout as JSON.
type jsonErrorFormat int

const (
	// jsonErrorNone writes no JSON: the failure is an error line on stderr.
	jsonErrorNone jsonErrorFormat = iota
	// jsonErrorDocument writes one indented document, as --json commands
	// write their own output.
	jsonErrorDocument
	// jsonErrorLine writes one compact line, so a command whose -o json
	// output is one JSON object per line still ends in one.
	jsonErrorLine
)

// jsonErrorFormatFor returns how the command that ran reports its failure:
// as a document with its --json flag, as a line with -o json, and not as
// JSON otherwise.
func jsonErrorFormatFor(ctx *kong.Context) jsonErrorFormat {
	for _, flag := range ctx.Flags() {
		switch flag.Name {
		case "json":
			if on, ok := ctx.FlagValue(flag).(bool); ok && on {
				return jsonErrorDocument
			}
		case "output":
			if fmt.Sprint(ctx.FlagValue(flag)) == "json" {
				return jsonErrorLine
			}
		}
	}
	return jsonErrorNone
}

// jsonError is what a command asked for JSON output writes to stdout when it
// fails, so a script parses the failure instead of meeting text where it
// expects JSON. Code is the API's error code when the server gave one, or the
// command's own when it decided the failure itself, such as an absence or an
// unsafe change run without --allow-unsafe; it is empty for any other error.
//
// A change gate refusal also carries what refused the change and the override
// request SchemaBot recorded, under the names the API's own error response
// gives them, so a script acts on them without parsing the message. They are
// the server's data as it sent them, as every --json answer is; only the
// message is cleaned, since it is the text the person at the terminal reads.
// A lock refusal carries the lock another owner holds, under the name the
// API's lock conflict gives it, so a script learns who holds the database.
type jsonError struct {
	Error jsonErrorBody `json:"error"`
}

type jsonErrorBody struct {
	Code            string                          `json:"code,omitempty"`
	Message         string                          `json:"message"`
	Blockers        []apitypes.ChangeGateBlocker    `json:"blockers,omitempty"`
	OverrideRequest *apitypes.FreezeOverrideRequest `json:"override_request,omitempty"`
	CurrentLock     *client.LockInfo                `json:"current_lock,omitempty"`
}

// writeJSONError writes err to w as a jsonError in the given format. Like
// errorLine, it writes the text displayText chooses and removes control runes
// from it, which can quote the server.
func writeJSONError(w io.Writer, format jsonErrorFormat, err error) {
	body := jsonErrorBody{Message: ui.TerminalSafe(displayText(err))}
	var coded interface{ ErrorCode() string }
	apiErr, fromAPI := errors.AsType[*client.APIError](err)
	switch {
	case errors.As(err, &coded):
		body.Code = coded.ErrorCode()
	case fromAPI:
		body.Code = apiErr.ErrorCode
	}
	if fromAPI {
		body.Blockers = apiErr.Blockers
		body.OverrideRequest = apiErr.OverrideRequest
	}
	if locked, ok := errors.AsType[*commands.DatabaseLockedError](err); ok {
		body.CurrentLock = locked.Lock
	}
	enc := json.NewEncoder(w)
	// The message quotes commands such as --override "<reason>", which a
	// reader copies from the terminal, and the output is never embedded in
	// HTML, so it keeps its angle brackets rather than \u003c escapes.
	enc.SetEscapeHTML(false)
	if format == jsonErrorDocument {
		enc.SetIndent("", "  ")
	}
	if encodeErr := enc.Encode(jsonError{Error: body}); encodeErr != nil {
		fmt.Fprint(os.Stderr, errorLine(templates.SGRRed, "Error", err))
	}
}

// selectProfileAndRoute selects the profile a plan or apply takes from its
// directory's schemabot.yaml, then records the routing flags. Recording them
// after the selection gives hints such as progress or unlock the project's
// profile, since those commands do not read schemabot.yaml. It runs before a
// local runtime replaces the endpoint, so a pasted hint reaches this server.
func selectProfileAndRoute(command string, cli *CLI) error {
	if dir, ok := projectSchemaDir(command, cli); ok {
		// The error is the operator's whole message: it names the file,
		// the profile, and the fix.
		if err := cli.SelectProjectProfile(dir); err != nil {
			return err
		}
	}
	cliname.SetRoute(cli.RouteFlags()...)
	return nil
}

// projectSchemaDir returns the schema directory of a command that takes its
// profile from that directory's schemabot.yaml.
func projectSchemaDir(command string, cli *CLI) (string, bool) {
	switch command {
	case "plan":
		return cli.Plan.SchemaDir, true
	case "apply":
		return cli.Apply.SchemaDir, true
	default:
		return "", false
	}
}

// reachesServer reports whether a command talks to a SchemaBot server, and so
// needs its endpoint and credentials resolved before it runs. init and the
// local subcommands set up the connection themselves; version reports the
// build and must work before anything is configured.
func reachesServer(command string) bool {
	switch {
	case strings.HasPrefix(command, "local "):
		return false
	case command == "init", command == "version":
		return false
	case command == "aws" || strings.HasPrefix(command, "aws "):
		// The aws commands sign in to AWS, and create makes the profile.
		return false
	default:
		return true
	}
}

// VersionCmd prints the build the CLI was made from, the same line as
// --version, for the many callers that try the command form first.
type VersionCmd struct{}

// Run prints the version line.
func (VersionCmd) Run(g *commands.Globals) error {
	if _, err := fmt.Println(versionLine(g.Version, g.Commit)); err != nil {
		return fmt.Errorf("print version: %w", err)
	}
	return nil
}

// cliVars are the variables kong interpolates into the CLI's tags: the line
// --version prints, and the tool name a wrapper passes with --cli-name.
func cliVars(version, commit string) kong.Vars {
	return kong.Vars{
		"version":  versionLine(version, commit),
		"cli_name": cliname.Name(),
	}
}

// versionLine is how both version and --version name the build.
func versionLine(version, commit string) string {
	return fmt.Sprintf("%s (commit: %s)", version, commit)
}

// Only commands that use the schema API may implicitly start a selected runtime.
func usesLocalRuntime(command string, cli *CLI) bool {
	parts := strings.Fields(command)
	if len(parts) == 0 {
		return false
	}
	switch parts[0] {
	case "plan", "onboard", "pull", "apply", "progress", "cutover", "stop", "cancel", "start", "release", "revert", "skip-revert", "rollback", "databases", "unlock", "locks", "freeze", "unfreeze", "logs", "status", "list-plans", "pending-drops":
		return true
	case "storage":
		// A storage subcommand reaches its database either through the API or
		// by opening it directly, and only the first needs an endpoint. The
		// direct path exists for when no server is up, so starting a runtime
		// for it would be work the operator asked this command to avoid.
		return len(parts) > 1 && cli.Storage.UsesAPI(parts[1])
	default:
		return false
	}
}

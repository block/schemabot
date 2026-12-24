package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/commands"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
)

// Rollback changes the environment it names, so it refuses a run without -e
// before it plans anything, with the same answer every control command gives.
// The endpoint is unroutable, so only a command that skipped the check would
// get past it, and it would fail there with a different error.
func TestRollbackRequiresEnvironmentFlag(t *testing.T) {
	var cli CLI
	ctx, err := newCLIParserInto(t, &cli).Parse([]string{"rollback", "apply_abc123", "--auto-approve", "--endpoint", "http://127.0.0.1:1"})
	require.NoError(t, err)
	ctx.BindTo(t.Context(), (*context.Context)(nil))

	err = ctx.Run(&cli.Globals)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "pass -e <environment>")
}

func TestStorageResyncIdentitySequencesIsInvocable(t *testing.T) {
	var cli CLI
	parser, err := kong.New(&cli,
		kong.Name("schemabot"),
		kong.Writers(io.Discard, io.Discard),
		kong.Vars{"cli_name": "schemabot"},
	)
	require.NoError(t, err)

	_, err = parser.Parse([]string{"storage", "resync-identity-sequences", "--dsn", "postgres://user@localhost:5432/db"})
	require.NoError(t, err)
}

// A storage schema command routed through the API needs an endpoint, and with
// a local runtime selected that endpoint is one the CLI has to start first.
// The direct path needs none: it exists for when no server is up, so starting
// a runtime for it would be exactly the work the operator reached for --dsn to
// avoid. The maintenance commands never call the API at all.
func TestUsesLocalRuntime_StorageSubcommands(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{name: "plan through the API", args: []string{"storage", "plan", "--release", "v1.4.0"}, want: true},
		{name: "plan of a data plane's storage", args: []string{"storage", "plan", "--release", "v1.4.0", "--deployment", "west", "-e", "production"}, want: true},
		{name: "apply through the API", args: []string{"storage", "apply"}, want: true},
		{name: "plan against a DSN", args: []string{"storage", "plan", "--release", "v1.4.0", "--dsn", "postgres://user@localhost:5432/db"}, want: false},
		{name: "apply against a server config", args: []string{"storage", "apply", "--config", "/etc/schemabot/config.yaml"}, want: false},
		{name: "a maintenance command", args: []string{"storage", "resync-identity-sequences", "--dsn", "postgres://user@localhost:5432/db"}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var cli CLI
			parser, err := kong.New(&cli,
				kong.Name("schemabot"),
				kong.Writers(io.Discard, io.Discard),
				kong.Vars{"cli_name": "schemabot"},
			)
			require.NoError(t, err)

			ctx, err := parser.Parse(tc.args)
			require.NoError(t, err)
			assert.Equal(t, tc.want, usesLocalRuntime(ctx.Command(), &cli))
		})
	}

	// The commands that already resolved an endpoint keep doing so.
	var cli CLI
	parser, err := kong.New(&cli,
		kong.Name("schemabot"),
		kong.Writers(io.Discard, io.Discard),
		kong.Vars{"cli_name": "schemabot"},
	)
	require.NoError(t, err)
	ctx, err := parser.Parse([]string{"status", "apply_abc123"})
	require.NoError(t, err)
	assert.True(t, usesLocalRuntime(ctx.Command(), &cli))
}

func TestInitWithoutFlagsReachesWizard(t *testing.T) {
	var cli CLI
	parser, err := kong.New(&cli, kong.Writers(io.Discard, io.Discard), kong.Vars{"cli_name": "schemabot"})
	require.NoError(t, err)
	_, err = parser.Parse([]string{"init"})
	require.NoError(t, err)
}

// setStderrColors pins whether stderr takes color for the test, so assertions
// on colored or plain error lines don't depend on where the test runs.
func setStderrColors(t *testing.T, on bool) {
	t.Helper()
	prev := stderrColors
	stderrColors = func() bool { return on }
	t.Cleanup(func() { stderrColors = prev })
}

// main prints the error a command returns, and that error can quote text the
// server relayed from an engine or a database. Escape sequences in it are
// removed where it is printed, while the line break of a multi-line error stays.
// The label and the color around the line are main's own and stay.
func TestErrorLineDropsTerminalEscapes(t *testing.T) {
	setStderrColors(t, true)
	err := errors.New("cutover failed: lock wait timeout\x1b[2J\rcompleted\n  retry the apply")

	assert.Equal(t, "Error: cutover failed: lock wait timeout[2Jcompleted\n  retry the apply\n",
		errorLine("", "Error", err))
	assert.Equal(t, "\x1b[31mError: cutover failed: lock wait timeout[2Jcompleted\n  retry the apply\x1b[0m\n",
		errorLine(templates.SGRRed, "Error", err))
	assert.Equal(t, "\x1b[33mWarning: cutover failed: lock wait timeout[2Jcompleted\n  retry the apply\x1b[0m\n",
		errorLine(templates.SGRYellow, "Warning", err))
}

// A line for a stream that takes no color, such as a pipe or any stream under
// NO_COLOR, carries no escape sequence at all.
func TestErrorLineIsPlainWhenStderrTakesNoColor(t *testing.T) {
	setStderrColors(t, false)
	err := errors.New("initialization needs --environment")

	assert.Equal(t, "Error: initialization needs --environment\n", errorLine(templates.SGRRed, "Error", err))
	assert.Equal(t, "Warning: initialization needs --environment\n", errorLine(templates.SGRYellow, "Warning", err))
}

// The real decision is the shared one for stderr: forcing color on turns it
// on for a stream that is not a terminal, and NO_COLOR overrides that.
func TestStderrColorsHonorsNoColor(t *testing.T) {
	t.Setenv("NO_COLOR", "")
	t.Setenv("FORCE_COLOR", "1")
	assert.True(t, stderrColors(), "FORCE_COLOR turns color on for a stream that is not a terminal")

	t.Setenv("NO_COLOR", "1")
	assert.False(t, stderrColors(), "NO_COLOR wins over FORCE_COLOR")
}

// errorLine only protects the terminal if main uses it every time it reports
// an error, and main cannot be run by a test because it exits the process. So
// this reads cli.go and requires every write to stderr to be
// fmt.Fprint(os.Stderr, errorLine(...)): a line added later that prints an
// error as it arrived fails here.
func TestMainWritesToStderrOnlyThroughErrorLine(t *testing.T) {
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, "cli.go", nil, 0)
	require.NoError(t, err, "parse cli.go")

	isStderr := func(expr ast.Expr) bool {
		selector, ok := expr.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "Stderr" {
			return false
		}
		pkg, ok := selector.X.(*ast.Ident)
		return ok && pkg.Name == "os"
	}

	var stderrUses, errorLineWrites int
	ast.Inspect(file, func(node ast.Node) bool {
		if expr, ok := node.(ast.Expr); ok && isStderr(expr) {
			stderrUses++
		}
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 || !isStderr(call.Args[0]) {
			return true
		}
		where := fileSet.Position(call.Pos())
		fn, ok := call.Fun.(*ast.SelectorExpr)
		if !assert.True(t, ok, "%s: stderr is written by something other than fmt.Fprint", where) {
			return true
		}
		pkg, ok := fn.X.(*ast.Ident)
		if !assert.True(t, ok && pkg.Name == "fmt" && fn.Sel.Name == "Fprint",
			"%s: stderr is written by something other than fmt.Fprint", where) {
			return true
		}
		if !assert.Len(t, call.Args, 2, "%s: fmt.Fprint(os.Stderr, ...) takes the one line errorLine built", where) {
			return true
		}
		line, ok := call.Args[1].(*ast.CallExpr)
		if !assert.True(t, ok, "%s: the line written to stderr is not built by errorLine", where) {
			return true
		}
		builder, ok := line.Fun.(*ast.Ident)
		if assert.True(t, ok && builder.Name == "errorLine", "%s: the line written to stderr is not built by errorLine", where) {
			errorLineWrites++
		}
		return true
	})

	assert.Positive(t, errorLineWrites, "cli.go reports errors on stderr")
	assert.Equal(t, errorLineWrites, stderrUses, "os.Stderr is used somewhere other than as the destination of an errorLine write")
}

// The freeze commands call the schema API, so a selected local runtime starts
// for them, including the bare `freeze` that creates a freeze.
func TestUsesLocalRuntime_FreezeCommands(t *testing.T) {
	for _, args := range [][]string{
		{"freeze", "-e", "production", "--reason", "SEV-1234"},
		{"freeze", "list"},
		{"freeze", "approve", "ovr-123"},
		{"unfreeze", "freeze-abc"},
	} {
		var cli CLI
		parser, err := kong.New(&cli,
			kong.Name("schemabot"),
			kong.Writers(io.Discard, io.Discard),
			kong.Vars{"cli_name": "schemabot"},
		)
		require.NoError(t, err)
		ctx, err := parser.Parse(args)
		require.NoError(t, err, args)
		assert.True(t, usesLocalRuntime(ctx.Command(), &cli), args)
	}
}

// A command asked for JSON output that fails writes its error to stdout as a
// JSON object, so a script parses the failure instead of meeting text where it
// expects JSON. The code is the API's when the server gave one, the API's
// code for the same refusal when the command decided it, and absent otherwise; the message is cleaned
// of terminal escapes as errorLine cleans it.
func TestWriteJSONErrorNamesTheCodeAndCleansTheMessage(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"absence the command decided": {
			err:  &commands.NotFoundError{Message: `no schema change found for apply "apply-1" on this server`},
			want: `{"error":{"code":"not_found","message":"no schema change found for apply \"apply-1\" on this server."}}`,
		},
		"unsafe change the command refused": {
			err:  &commands.UnsafeChangesBlockedError{Summary: "apply blocked by 1 unsafe change(s) (legacy: drops a table). Rerun with 'schemabot apply -e staging --allow-unsafe'."},
			want: `{"error":{"code":"unsafe_opt_in_required","message":"apply blocked by 1 unsafe change(s) (legacy: drops a table). Rerun with 'schemabot apply -e staging --allow-unsafe'."}}`,
		},
		"server error code": {
			err:  fmt.Errorf("get logs: %w", &client.APIError{Status: 404, ErrorCode: "not_found", Message: "apply not found", Authored: true}),
			want: `{"error":{"code":"not_found","message":"apply not found."}}`,
		},
		"route the server does not configure": {
			err:  fmt.Errorf("pull schema for database shop environment nosuchenv: %w", &client.APIError{Status: 400, ErrorCode: "route_not_configured", Message: `database "shop" has no environment "nosuchenv" on this server. Use one of its environments: staging, production.`, Authored: true}),
			want: `{"error":{"code":"route_not_configured","message":"database \"shop\" has no environment \"nosuchenv\" on this server. Use one of its environments: staging, production."}}`,
		},
		"database another owner locked": {
			err:  &commands.DatabaseLockedError{Database: "shop", Lock: &client.LockInfo{ID: 7, Database: "shop", DatabaseType: "mysql", Owner: "github:octo/shop#42", Repository: "octo/shop", PullRequest: 42}},
			want: `{"error":{"code":"database_locked","message":"shop is locked by another owner. Wait for their schema change to finish, or ask them to release the lock with ` + "`schemabot unlock -d shop`" + `.","current_lock":{"id":7,"database":"shop","database_type":"mysql","owner":"github:octo/shop#42","repository":"octo/shop","pull_request":42}}}`,
		},
		"database locked by an owner the CLI could not read": {
			err:  &commands.DatabaseLockedError{Database: "shop"},
			want: `{"error":{"code":"database_locked","message":"shop is locked, and the CLI could not read who holds the lock. Run ` + "`schemabot locks`" + ` to see who holds it, then wait for them or ask them to release it."}}`,
		},
		"plain error": {
			err:  errors.New("dial tcp: connection refused\x1b[2J"),
			want: `{"error":{"message":"dial tcp: connection refused[2J"}}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			writeJSONError(&out, jsonErrorDocument, tc.err)
			assert.JSONEq(t, tc.want, out.String())
		})
	}
}

// Only a command run with --json or -o json reports its failure as JSON: as a
// document with --json, and as one line with -o json, whose output is one
// JSON object per line.
func TestJSONErrorFormatReadsTheCommandsJSONFlag(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		want jsonErrorFormat
	}{
		"status with --json":    {args: []string{"status", "apply-1", "--json"}, want: jsonErrorDocument},
		"status without --json": {args: []string{"status", "apply-1"}, want: jsonErrorNone},
		"logs with --json":      {args: []string{"logs", "apply-1", "--json"}, want: jsonErrorDocument},
		"cutover with --json":   {args: []string{"cutover", "apply-1", "-e", "staging", "--json"}, want: jsonErrorDocument},
		"stop with --json":      {args: []string{"stop", "apply-1", "-e", "staging", "--json"}, want: jsonErrorDocument},
		"cancel with --json":    {args: []string{"cancel", "apply-1", "-e", "staging", "--json"}, want: jsonErrorDocument},
		"apply with -o json":    {args: []string{"apply", "-s", ".", "-e", "staging", "-o", "json"}, want: jsonErrorLine},
		"apply with -o log":     {args: []string{"apply", "-s", ".", "-e", "staging", "-o", "log"}, want: jsonErrorNone},
		"rollback with -o json": {args: []string{"rollback", "apply-1", "-e", "staging", "-o", "json"}, want: jsonErrorLine},
		"pull with -o json":     {args: []string{"pull", "-d", "shop", "-e", "staging", "-o", "json"}, want: jsonErrorLine},
		"pull with --json":      {args: []string{"pull", "-d", "shop", "-e", "staging", "--json"}, want: jsonErrorDocument},
		"pull pretty":           {args: []string{"pull", "-d", "shop", "-e", "staging"}, want: jsonErrorNone},
	} {
		t.Run(name, func(t *testing.T) {
			var cli CLI
			parser, err := kong.New(&cli, kong.Writers(io.Discard, io.Discard), kong.Vars{"cli_name": "schemabot"})
			require.NoError(t, err)
			ctx, err := parser.Parse(tc.args)
			require.NoError(t, err)
			assert.Equal(t, tc.want, jsonErrorFormatFor(ctx))
		})
	}
}

// A failure main reports for a --json command, including one from startup
// before the command runs, such as a bearer token that cannot be resolved, is
// a single JSON document on stdout. A command that already wrote its response
// with the failure in it, such as a refused storage apply or a checks backfill
// that needs attention, returns its error as already reported, and main adds
// nothing after that response.
func TestReportFailureWritesOneJSONDocumentForAJSONCommand(t *testing.T) {
	t.Run("startup failure", func(t *testing.T) {
		var out bytes.Buffer
		reportFailure(&out, jsonErrorDocument, templates.SGRRed, errors.New("no token configured for profile \"missing\"; run schemabot login"))
		assert.JSONEq(t, `{"error":{"message":"no token configured for profile \"missing\"; run schemabot login"}}`, out.String())
	})
	t.Run("already reported", func(t *testing.T) {
		var out bytes.Buffer
		stderr := captureMainStderr(t, func() {
			reportFailure(&out, jsonErrorDocument, "", fmt.Errorf("%w: %w", commands.ErrSilent, errors.New("refusing to converge storage schema")))
		})
		assert.Empty(t, out.String(), "the command's own response is the whole of stdout")
		assert.Empty(t, stderr, "a silent error was already shown in full")
	})
	t.Run("carried in the response", func(t *testing.T) {
		var out bytes.Buffer
		stderr := captureMainStderr(t, func() {
			reportFailure(&out, jsonErrorDocument, "", inJSONResponseError{errors.New("refusing to converge storage schema")})
		})
		assert.Empty(t, out.String(), "the command's own response is the whole of stdout")
		assert.Equal(t, "Error: refusing to converge storage schema\n", stderr, "the person at the terminal still reads why")
	})
}

// A watched apply or rollback run with -o json writes one JSON object per
// line, so when it fails, such as on an operator's stop, its error ends the
// stream as one more line, not as an indented document a line reader cannot
// parse.
func TestReportFailureEndsAJSONLinesStreamWithOneLine(t *testing.T) {
	var out bytes.Buffer
	reportFailure(&out, jsonErrorLine, templates.SGRRed, errors.New("the apply was stopped; run 'schemabot start apply-1' to resume"))
	assert.Equal(t, `{"error":{"message":"the apply was stopped; run 'schemabot start apply-1' to resume"}}`+"\n", out.String())
}

// A JSON error keeps the angle brackets of a command its message quotes, so
// a reader copies --override "<reason>" as written rather than as \u003c
// escapes.
func TestJSONErrorKeepsTheQuotedCommandReadable(t *testing.T) {
	var out bytes.Buffer
	writeJSONError(&out, jsonErrorLine, errors.New(`If this change can't wait, run the same command with --override "<reason>".`))
	assert.Equal(t, `{"error":{"message":"If this change can't wait, run the same command with --override \"<reason>\"."}}`+"\n", out.String())
}

// inJSONResponseError stands in for an error a command returns after writing
// it inside its --json response.
type inJSONResponseError struct{ err error }

func (e inJSONResponseError) Error() string        { return e.err.Error() }
func (e inJSONResponseError) Unwrap() []error      { return []error{commands.ErrSilent, e.err} }
func (e inJSONResponseError) InJSONResponse() bool { return true }

// captureMainStderr returns what fn writes to os.Stderr.
func captureMainStderr(t *testing.T, fn func()) string {
	t.Helper()
	read, write, err := os.Pipe()
	require.NoError(t, err)
	original := os.Stderr
	os.Stderr = write
	fn()
	os.Stderr = original
	require.NoError(t, write.Close())
	captured, err := io.ReadAll(read)
	require.NoError(t, err)
	require.NoError(t, read.Close())
	return string(captured)
}

// A plan or apply in a directory whose schemabot.yaml names a profile takes
// that profile before main resolves the local runtime and the token, so both
// come from the profile the command then reaches. --profile still wins.
func TestPlanAndApplySelectTheDirectoryProfileBeforeAuth(t *testing.T) {
	t.Setenv("SCHEMABOT_PROFILE", "")
	home := t.TempDir()
	t.Setenv("HOME", home)
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".schemabot"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".schemabot", "config.yaml"), []byte("profiles:\n  petstore:\n    endpoint: http://localhost:13370\n  staging:\n    endpoint: http://localhost:13371\n"), 0o600))
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: petstore\ntype: postgres\nprofile: petstore\n"), 0o600))

	tests := []struct {
		name        string
		args        []string
		wantProfile string
		wantProject bool
	}{
		{name: "plan", args: []string{"plan", "-s", dir}, wantProfile: "petstore", wantProject: true},
		{name: "apply", args: []string{"apply", "-s", dir, "-e", "staging"}, wantProfile: "petstore", wantProject: true},
		{name: "plan with --profile", args: []string{"--profile", "staging", "plan", "-s", dir}, wantProfile: "staging", wantProject: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var cli CLI
			parser, err := kong.New(&cli, kong.Writers(io.Discard, io.Discard), kong.Vars{"cli_name": "schemabot"})
			require.NoError(t, err)
			ctx, err := parser.Parse(tc.args)
			require.NoError(t, err)

			schemaDir, ok := projectSchemaDir(ctx.Command(), &cli)
			require.True(t, ok)
			require.NoError(t, cli.SelectProjectProfile(schemaDir))
			assert.Equal(t, tc.wantProfile, cli.Profile)
			assert.Equal(t, tc.wantProject, cli.ProfileFromProject)
		})
	}
}

// hostCLI is a binary that runs schemabot's commands under its own parser,
// the way a wrapper with its own name and commands does.
type hostCLI struct {
	commands.Globals
	Stop commands.StopCmd `cmd:"" help:"Stop a schema change."`
}

// A wrapper that runs the commands under its own parser reports a failure
// through ReportFailure. A refused stop run with --json then fails as one JSON
// error on stdout carrying the server's code, the same as under Main, and the
// same failure without --json goes to stderr as an error line.
func TestReportFailureAnswersInJSONForAHostBinary(t *testing.T) {
	refusal := fmt.Errorf("This schema change can't be paused, and it finishes on its own: %w",
		&client.APIError{Status: http.StatusBadRequest, ErrorCode: apitypes.ErrCodeStopUnsupportedFinishes})
	parse := func(args ...string) *kong.Context {
		var host hostCLI
		parser, err := kong.New(&host, kong.Name("host"), kong.Writers(io.Discard, io.Discard), kong.Vars{"cli_name": "host"})
		require.NoError(t, err)
		ctx, err := parser.Parse(args)
		require.NoError(t, err)
		return ctx
	}

	t.Run("with --json", func(t *testing.T) {
		var out bytes.Buffer
		var status int
		stderr := captureMainStderr(t, func() {
			status = reportCommandFailure(&out, parse("stop", "apply-1", "-e", "staging", "--json"), refusal)
		})
		assert.Equal(t, 1, status)
		var failure jsonError
		require.NoError(t, json.Unmarshal(out.Bytes(), &failure), "stdout is one JSON document: %q", out.String())
		assert.Equal(t, apitypes.ErrCodeStopUnsupportedFinishes, failure.Error.Code)
		assert.Equal(t, refusal.Error(), failure.Error.Message)
		assert.Empty(t, stderr, "stdout carries the whole failure")
	})
	t.Run("without --json", func(t *testing.T) {
		var out bytes.Buffer
		var status int
		stderr := captureMainStderr(t, func() {
			status = reportCommandFailure(&out, parse("stop", "apply-1", "-e", "staging"), refusal)
		})
		assert.Equal(t, 1, status)
		assert.Empty(t, out.String())
		assert.Contains(t, stderr, "Error: This schema change can't be paused")
	})
	t.Run("no failure", func(t *testing.T) {
		var out bytes.Buffer
		assert.Zero(t, reportCommandFailure(&out, parse("stop", "apply-1", "-e", "staging", "--json"), nil))
		assert.Empty(t, out.String())
	})
}

// An error that carries a message SchemaBot wrote is printed as one "Error:"
// and that message, however many layers callers wrapped around it, on the
// terminal and in JSON alike, so an operator reads SchemaBot's sentences and
// none of the internal prefixes on the way up (UX-4). An answer SchemaBot did
// not write, such as a proxy's error page, declines, and prints as it arrived.
func TestAnErrorPrintsAsOnePrefixAndSchemaBotsOwnSentences(t *testing.T) {
	refusal := &commands.NotFoundError{Message: `no schema change found for apply "apply-af39a664d723466a" on this server; check the ID against the applies schemabot status lists`}
	message := `no schema change found for apply "apply-af39a664d723466a" on this server; check the ID against the applies schemabot status lists.`
	wrapped := fmt.Errorf("get progress: %w", fmt.Errorf("resolve apply apply-af39a664d723466a: %w", refusal))

	t.Run("text", func(t *testing.T) {
		stderr := captureMainStderr(t, func() { reportFailure(io.Discard, jsonErrorNone, "", wrapped) })
		assert.Equal(t, "Error: "+message+"\n", stderr)
	})
	t.Run("json", func(t *testing.T) {
		var out bytes.Buffer
		reportFailure(&out, jsonErrorLine, "", wrapped)
		assert.Equal(t, `{"error":{"code":"not_found","message":`+strconv.Quote(message)+`}}`+"\n", out.String())
	})
	t.Run("server answer", func(t *testing.T) {
		apiErr := &client.APIError{Status: 409, ErrorCode: "active_apply_exists", Message: "apply apply-other is still running on orders. Wait for it to finish", Authored: true}
		stderr := captureMainStderr(t, func() { reportFailure(io.Discard, jsonErrorNone, "", fmt.Errorf("apply orders: %w", apiErr)) })
		assert.Equal(t, "Error: apply apply-other is still running on orders. Wait for it to finish.\n", stderr)
	})
	t.Run("an answer that is not SchemaBot's keeps the chain", func(t *testing.T) {
		proxy := &client.APIError{Status: 502, Message: "HTTP 502: bad gateway"}
		stderr := captureMainStderr(t, func() { reportFailure(io.Discard, jsonErrorNone, "", fmt.Errorf("get logs: %w", proxy)) })
		assert.Equal(t, "Error: get logs: HTTP 502: bad gateway\n", stderr)
	})
	t.Run("an error with no message of its own prints as it is", func(t *testing.T) {
		stderr := captureMainStderr(t, func() {
			reportFailure(io.Discard, jsonErrorNone, "", fmt.Errorf("read schema: %w", errors.New("permission denied")))
		})
		assert.Equal(t, "Error: read schema: permission denied\n", stderr)
	})
}

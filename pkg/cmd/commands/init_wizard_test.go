package commands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
)

func wizardKey(m *initWizard, k tea.KeyPressMsg) { m.Update(k) }

func TestInitWizardNavigationAndValidation(t *testing.T) {
	t.Setenv("DATABASE_URL", "test-only")
	t.Setenv("SCHEMABOT_STORAGE_DSN", "test-only")
	m := newInitWizard(&InitCmd{Namespaces: []string{"public"}, StorageDSN: "env:SCHEMABOT_STORAGE_DSN"}, "default", io.Discard)
	m.editing = true
	wizardKey(m, keyDown)
	require.Equal(t, "postgres", m.fields[0].value)
	wizardKey(m, keyEnter)
	m.input.SetValue("Bad Name")
	wizardKey(m, keyEnter)
	require.Equal(t, 1, m.step)
	require.NotEmpty(t, m.err)
	m.input.SetValue("shop")
	wizardKey(m, keyEnter)
	wizardKey(m, keyShiftTab)
	require.Equal(t, "shop", m.input.Value())
	wizardKey(m, keyEnter)
	wizardKey(m, keyEnter)
	m.connectionEditor.mode = "reference"
	m.input.SetValue("postgres://secret")
	wizardKey(m, keyEnter)
	require.Equal(t, 3, m.step)
	require.Contains(t, m.err, "env:VARIABLE")
	m.input.SetValue("env:DATABASE_URL")
	wizardKey(m, keyEnter)
	m.Update(initConnectionMsg{generation: m.generation})
	wizardKey(m, keyEnter)
	wizardKey(m, keyEnter)
	wizardKey(m, keyEnter)
	m.Update(initConnectionMsg{generation: m.generation})
	wizardKey(m, keyEnter)
	require.Equal(t, "public", m.input.Value())
	for m.step < len(m.fields) {
		wizardKey(m, keyEnter)
	}
	require.False(t, m.confirmed)
	require.Contains(t, strings.Join(strings.Fields(m.View().Content), " "), "We’ll set up SchemaBot and verify your schema files.")
	wizardKey(m, keyEnter)
	require.True(t, m.confirmed)
}
func TestInitWizardReviewExistingFilesAndCancel(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "users.sql")
	require.NoError(t, os.WriteFile(path, []byte("existing"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "schemabot.yaml"), []byte("database: app\ntype: postgres\n"), 0600))
	m := newInitWizard(&InitCmd{SchemaDir: root}, "default", io.Discard)
	m.step = len(m.fields)
	m.loadField()
	require.Contains(t, m.View().Content, "Review your setup")
	wizardKey(m, keyEsc)
	require.False(t, m.confirmed)
	require.True(t, m.cancelled)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "existing", string(data))
}
func TestInitWizardNonInteractive(t *testing.T) {
	cmd := InitCmd{NonInteractive: true}
	err := cmd.collectInputs(t.Context(), &Globals{})
	require.ErrorContains(t, err, "--database")
	require.ErrorContains(t, err, "--namespace")
}

// An agent runs init without a terminal. With nothing named, the error offers
// both ways forward: the flags (with --integrated beside --storage-dsn) and a
// sample that needs no database of its own. Once a target is named, the
// sample is no longer offered.
func TestInitMissingInputsNamesTheWaysForward(t *testing.T) {
	bare := InitCmd{NonInteractive: true}
	err := bare.collectInputsWithTerminalState(t.Context(), &Globals{}, false, false)
	require.EqualError(t, err, "initialization needs --database, --environment, --type, --dsn, --storage-dsn (or --integrated), --namespace; "+
		"provide them, or run init with terminal input and output to be asked; "+
		"to try SchemaBot on a disposable local database instead, run init --sample")

	for _, named := range []InitCmd{
		{NonInteractive: true, DSN: "env:DATABASE_URL"},
		{NonInteractive: true, Database: "shop"},
		{NonInteractive: true, Namespaces: []string{"public"}},
		{NonInteractive: true, Environment: "staging"},
	} {
		err := named.collectInputsWithTerminalState(t.Context(), &Globals{}, false, false)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "--sample")
		assert.Contains(t, err.Error(), "--storage-dsn (or --integrated)")
	}

	for _, storage := range []InitCmd{
		{NonInteractive: true, Integrated: true},
		{NonInteractive: true, StorageDSN: "env:STORAGE_URL"},
	} {
		err := storage.collectInputsWithTerminalState(t.Context(), &Globals{}, false, false)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "storage-dsn")
		assert.NotContains(t, err.Error(), "--sample")
	}

	development := InitCmd{NonInteractive: true, Type: "postgres", Environment: "development"}
	err = development.collectInputsWithTerminalState(t.Context(), &Globals{}, false, false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "run init --sample")
}
func TestInitWizardMissingVariableAndNarrowTerminal(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = 3
	m.loadField()
	m.connectionEditor.mode = "reference"
	wizardKey(m, keyEnter)
	require.Equal(t, 3, m.step)
	require.Contains(t, m.err, "this connection is empty")
	m.Update(tea.WindowSizeMsg{Width: 40, Height: 24})
	require.NotEmpty(t, m.View().Content)
}
func TestInitProgressCancellationWaitsForCleanup(t *testing.T) {
	cancelled := false
	m := &initProgress{cancel: func() { cancelled = true }}
	_, cmd := m.Update(keyCtrlC)
	require.True(t, cancelled)
	require.True(t, m.stopping)
	require.Nil(t, cmd)
	require.Nil(t, m.finished)
	_, cmd = m.Update(initFinishedMsg{})
	require.NotNil(t, cmd)
}
func TestInitCompletionQuotesNextCommand(t *testing.T) {
	output := initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "my schema", Profile: "dev's profile"}, "development", "default", "schemabot")
	require.Contains(t, output, "-s 'my schema'")
	require.Contains(t, output, "--profile 'dev'\"'\"'s profile'")
}

func TestInitCompletionOmitsDefaultProfile(t *testing.T) {
	output := initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default"}, "development", "default", "schemabot")
	require.Contains(t, output, "schemabot plan -s schema -e development\n")
	require.NotContains(t, output, "--profile")
}

func TestInitWizardContextCancellationLeavesInputsUntouched(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	input, writer := io.Pipe()
	t.Cleanup(func() { require.NoError(t, input.Close()); require.NoError(t, writer.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	output := initSignalWriter{started: make(chan struct{}, 1)}
	original := InitCmd{Database: "shop"}
	cmd := original
	done := make(chan error, 1)
	go func() { done <- cmd.promptInputs(ctx, input, output, &Globals{}) }()
	<-output.started
	cancel()
	err := <-done
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, original.Database, cmd.Database)
	require.Empty(t, cmd.Type)

	// The operator's signal ended the wizard, so the command says nothing was
	// changed and exits with the interrupt status.
	var status error
	stderr := captureStderr(t, func() { status = initStopped(err) })
	require.ErrorIs(t, status, ErrSilent)
	require.Equal(t, ExitInterrupted, ExitCodeFor(status))
	require.Equal(t, "Setup cancelled; nothing was changed.\n", stderr)
}

// An operator presses Ctrl-C or Esc in the wizard. A terminal hands either to
// the wizard as a key rather than as a signal, so the command's context is
// never cancelled. The command still says nothing was changed and exits with
// the interrupt status, and it leaves the inputs untouched.
func TestInitWizardCancelKeyExitsInterrupted(t *testing.T) {
	for name, key := range map[string]string{"ctrl-c": "\x03", "esc": "\x1b"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			input, writer := io.Pipe()
			t.Cleanup(func() { require.NoError(t, input.Close()); require.NoError(t, writer.Close()) })
			output := initSignalWriter{started: make(chan struct{}, 1)}
			original := InitCmd{Database: "shop"}
			cmd := original
			done := make(chan error, 1)
			go func() { done <- cmd.promptInputs(t.Context(), input, output, &Globals{}) }()
			awaitSignal(t, output.started, "the wizard to draw its first screen")
			_, err := io.WriteString(writer, key)
			require.NoError(t, err)

			err = awaitSignal(t, done, "the wizard to close")

			require.NotErrorIs(t, err, context.Canceled, "no signal arrived")
			var status error
			stderr := captureStderr(t, func() { status = initStopped(err) })
			require.ErrorIs(t, status, ErrSilent)
			require.Equal(t, ExitInterrupted, ExitCodeFor(status))
			require.Equal(t, "Setup cancelled; nothing was changed.\n", stderr)
			require.Equal(t, original.Database, cmd.Database)
			require.Empty(t, cmd.Type)
		})
	}
}

// A wizard whose context ran out of time was not stopped by the operator, so
// it is a failure that exits 1 with its error and no interrupt notice.
func TestInitWizardDeadlineExitsOne(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	input, writer := io.Pipe()
	t.Cleanup(func() { require.NoError(t, input.Close()); require.NoError(t, writer.Close()) })
	ctx, cancel := context.WithDeadline(t.Context(), time.Now())
	defer cancel()
	cmd := InitCmd{Database: "shop"}

	err := cmd.promptInputs(ctx, input, io.Discard, &Globals{})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "setup cancelled")
	require.NotErrorIs(t, err, ErrSilent)
	require.Equal(t, 1, ExitCodeFor(err))
	require.Nil(t, initStopped(err))
}

type initSignalWriter struct{ started chan struct{} }

func (w initSignalWriter) Write(p []byte) (int, error) {
	select {
	case w.started <- struct{}{}:
	default:
	}
	return len(p), nil
}

func TestInitWizardNarrowReviewCanScroll(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = len(m.fields)
	m.Update(tea.WindowSizeMsg{Width: 40, Height: 14})
	before := m.View().Content
	require.Contains(t, before, "scroll")
	for line := range strings.SplitSeq(before, "\n") {
		require.LessOrEqual(t, lipgloss.Width(line), 40)
	}
	wizardKey(m, keyDown)
	require.NotEqual(t, before, m.View().Content)
	require.False(t, m.confirmed)
}

func TestInitWizardDiscoverySelectsOneAndReviewsDefaults(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = 5
	m.generation = 1
	m.discovering = true
	m.Update(initNamespacesMsg{generation: 1, names: []string{"public"}})
	require.Equal(t, len(m.fields), m.step)
	require.Equal(t, "public", m.fields[5].value)
	require.Contains(t, m.View().Content, "Namespaces")
	require.Contains(t, m.View().Content, "public")
	require.False(t, m.confirmed)
	wizardKey(m, keyShiftTab)
	require.Equal(t, 7, m.step)
	m.input.SetValue("my-profile")
	wizardKey(m, keyEnter)
	require.Equal(t, "my-profile", m.fields[7].value)
}
func TestInitWizardDiscoveryPickerKeepsSelectionAcrossSearch(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = 5
	m.generation = 1
	m.loadField()
	m.Update(initNamespacesMsg{generation: 1, names: []string{"analytics", "public", "reports"}})
	wizardKey(m, keyEnter)
	require.Contains(t, m.err, "at least one")
	m.Update(typed(" "))
	m.input.SetValue("reports")
	m.cursor = 0
	m.Update(typed(" "))
	wizardKey(m, keyEnter)
	require.Equal(t, "analytics, reports", m.fields[5].value)
	require.Equal(t, len(m.fields), m.step)
}

// A search pasted into the namespace picker filters it the way typing does,
// and moves the cursor to the first match so it can be selected.
func TestInitWizardDiscoveryPickerPastedSearchResetsTheCursor(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = 5
	m.generation = 1
	m.loadField()
	m.Update(initNamespacesMsg{generation: 1, names: []string{"analytics", "public", "reports"}})
	wizardKey(m, keyDown)
	wizardKey(m, keyDown)
	require.Equal(t, 2, m.cursor)
	m.Update(tea.PasteMsg{Content: "analytics"})
	require.Equal(t, "analytics", m.input.Value())
	require.Equal(t, 0, m.cursor)
	m.Update(typed(" "))
	wizardKey(m, keyEnter)
	require.Equal(t, "analytics", m.fields[5].value)
}
func TestInitWizardDiscoveryFailureAndStaleResponse(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = 5
	m.generation = 2
	m.Update(initNamespacesMsg{generation: 1, names: []string{"wrong_database"}})
	require.Empty(t, m.names)
	m.Update(initNamespacesMsg{generation: 2})
	require.Equal(t, 5, m.step)
	require.Contains(t, m.err, "didn’t find")
	m.Update(initNamespacesMsg{generation: 2, err: fmt.Errorf("connection unavailable")})
	require.Equal(t, 5, m.step)
	require.Contains(t, m.err, "connection unavailable")
}

func TestInitWizardDiscoveryNeverFallsBackToAmbientConnection(t *testing.T) {
	t.Setenv("UNSET_INIT_TARGET", "")
	m := newInitWizard(&InitCmd{DSN: "env:UNSET_INIT_TARGET"}, "default", io.Discard)
	m.ctx = t.Context()
	m.step = 5
	m.discover = func(context.Context, string, string) ([]string, error) {
		t.Fatal("must not connect with an empty DSN")
		return nil, nil
	}
	msg := m.discoverNamespaces()().(initNamespacesMsg)
	require.Error(t, msg.err)
}

func TestInitWizardPreservesExplicitNamespaceWithComma(t *testing.T) {
	original := []string{"sales,west", "public"}
	m := newInitWizard(&InitCmd{Namespaces: original}, "default", io.Discard)
	require.Equal(t, original, m.namespaceChoices(original))
}

func TestInitWizardConfirmsConfiguredConnections(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://demo:secret@localhost:5432/shop?sslmode=disable")
	t.Setenv("SCHEMABOT_STORAGE_DSN", "postgres://demo:secret@localhost:5432/state?sslmode=disable")
	m := newInitWizard(&InitCmd{Type: "postgres", Database: "shop", DSN: "env:DATABASE_URL", StorageDSN: "env:SCHEMABOT_STORAGE_DSN"}, "default", io.Discard)
	require.Equal(t, 3, m.step)
	require.Contains(t, m.View().Content, "localhost:5432")
	require.Contains(t, m.View().Content, `Database: "shop"`)
	require.NotContains(t, m.View().Content, "secret")
	wizardKey(m, keyEnter)
	require.True(t, m.checkingConnection)
	require.Equal(t, 3, m.step)
	m.Update(initConnectionMsg{generation: m.generation})
	require.Contains(t, m.View().Content, "✓ Connected")
	wizardKey(m, keyEnter)
	require.Equal(t, 4, m.step)
	wizardKey(m, keyEnter) // Confirm standalone, then check its connection.
	require.Contains(t, m.View().Content, `Database: "state"`)
	require.False(t, m.confirmed)
}

func TestInitConnectionSummaryRedactsCredentials(t *testing.T) {
	for _, tt := range []struct{ engine, dsn string }{
		{"mysql", "demo:secret@tcp(localhost:3306)/shop"},
		{"postgres", "postgres://demo:secret@localhost:5432/shop?sslmode=disable"},
		{"postgres", "host=localhost port=5432 dbname=shop user=demo password=secret sslmode=disable"},
		{"postgres", "postgres://demo:secret@%invalid"},
	} {
		t.Run(tt.dsn, func(t *testing.T) {
			t.Setenv("WIZARD_TEST_DSN", tt.dsn)
			got := initConnectionSummary(tt.engine, "env:WIZARD_TEST_DSN")
			require.NotContains(t, got, "secret")
			require.NotContains(t, got, "demo")
			require.NotContains(t, got, "sslmode")
			if !strings.Contains(tt.dsn, "%invalid") {
				require.Contains(t, got, "localhost")
				require.Contains(t, got, `Database: "shop"`)
			}
		})
	}
	t.Setenv("WIZARD_TEST_DSN", "postgres://user:secret@localhost/shop%1B%5B2J?sslmode=disable")
	require.NotContains(t, initConnectionSummary("postgres", "env:WIZARD_TEST_DSN"), "\x1b")
	t.Setenv("WIZARD_TEST_DSN", "")
	require.Contains(t, initConnectionSummary("postgres", "env:WIZARD_TEST_DSN"), "Choose a connection source")
}

func TestInitConnectionFailureRetryAndEdit(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://demo:secret@localhost/shop?sslmode=disable")
	m := newInitWizard(&InitCmd{Type: "postgres", Database: "shop"}, "default", io.Discard)
	wizardKey(m, keyEnter)
	m.Update(initConnectionMsg{generation: m.generation, err: fmt.Errorf("couldn’t connect")})
	require.Equal(t, 3, m.step)
	require.False(t, m.connectionChecked)
	wizardKey(m, keyEnter)
	require.True(t, m.checkingConnection)
	m.Update(initConnectionMsg{generation: m.generation - 1})
	require.True(t, m.checkingConnection)
	m.Update(initConnectionMsg{generation: m.generation})
	require.True(t, m.connectionChecked)
	wizardKey(m, keyShiftTab)
	m.connectionEditor.mode = "reference"
	m.Update(typed("X"))
	require.False(t, m.connectionChecked)
}

func TestInitTerminalModes(t *testing.T) {
	for _, tt := range []struct {
		name                                      string
		noninteractive, json, stdin, stdout, want bool
	}{
		{"terminal", false, false, true, true, true},
		{"explicit noninteractive", true, false, true, true, false},
		{"json", false, true, true, true, false},
		{"redirected input", false, false, false, true, false},
		{"redirected output", false, false, true, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cmd := InitCmd{Database: "shop", Environment: "dev", Type: "postgres", DSN: "env:APP", StorageDSN: "env:STATE", Namespaces: []string{"public"}, NonInteractive: tt.noninteractive, JSON: tt.json}
			require.NoError(t, cmd.collectInputsWithTerminalState(t.Context(), &Globals{}, tt.stdin, tt.stdout))
			require.Equal(t, tt.want, cmd.interactive)
		})
	}
	cmd := InitCmd{Type: "unknown"}
	require.ErrorContains(t, cmd.collectInputsWithTerminalState(t.Context(), &Globals{}, true, true), "must be mysql or postgres")
}

func TestInitPublishEmptyDirectoryPreservesConcurrentFiles(t *testing.T) {
	root := t.TempDir()
	stage := filepath.Join(root, "stage")
	dest := filepath.Join(root, "schema")
	require.NoError(t, os.Mkdir(stage, 0700))
	require.NoError(t, os.Mkdir(dest, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "schema.sql"), []byte("verified"), 0600))
	require.NoError(t, publishInitSchema(stage, dest))
	data, err := os.ReadFile(filepath.Join(dest, "schema.sql"))
	require.NoError(t, err)
	require.Equal(t, "verified", string(data))
	require.Error(t, removeEmptyInitDir(dest))
	link := filepath.Join(root, "link")
	require.NoError(t, os.Symlink(dest, link))
	require.Error(t, removeEmptyInitDir(link))
	require.FileExists(t, filepath.Join(dest, "schema.sql"))
}

func TestInitWizardRejectsTrailingNamespaceBeforeReview(t *testing.T) {
	m := newInitWizard(&InitCmd{Namespaces: []string{"public"}}, "default", io.Discard)
	m.step = 5
	m.loadField()
	m.input.SetValue("public,")
	wizardKey(m, keyEnter)
	require.Equal(t, 5, m.step)
	require.NotEmpty(t, m.err)
	require.False(t, m.confirmed)
}

func TestInitExplicitNamespacesRoundTrip(t *testing.T) {
	for _, names := range [][]string{{"sales", "west"}, {"sales,west"}} {
		m := newInitWizard(&InitCmd{Namespaces: names}, "default", io.Discard)
		m.step = 5
		m.loadField()
		require.Empty(t, m.validate())
		require.Equal(t, names, m.namespaceChoices(names))
	}
}

func TestInitCatalogNamesCannotControlTerminal(t *testing.T) {
	name := "a\x1b[2Jb"
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = 5
	m.loadField()
	m.generation = 1
	m.Update(initNamespacesMsg{generation: 1, names: []string{name, "public"}})
	require.NotContains(t, m.namespaceView(), name)
	require.Contains(t, m.namespaceView(), `\x1b`)
	m.Update(initNamespacesMsg{generation: 1, names: []string{name}})
	require.NotContains(t, m.notice, name)
	require.NotContains(t, m.View().Content, name)
}

func TestInitManualNamespaceFallback(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = 5
	m.err = "discovery failed"
	m.Update(typed("m"))
	require.True(t, m.explicitNamespaces)
	m.input.SetValue("sales, west")
	require.Empty(t, m.validate())
	wizardKey(m, keyEnter)
	require.Equal(t, []string{"sales", "west"}, m.namespaceChoices(nil))
}

func TestInitCopyBackPreservesConnectionsAndDoesNotInitialize(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "schemabot.yaml"), []byte("database: shop\ntype: postgres\n"), 0600))
	original := InitCmd{Namespaces: []string{"sales", "west"}, StorageDSN: "env:STATE"}
	m := newInitWizard(&original, "default", io.Discard)
	values := []string{"postgres", "shop", "development", "env:APP", "env:STATE", "sales, west", root, "chosen"}
	for i, v := range values {
		m.fields[i].value = v
	}
	g := Globals{}
	require.ErrorIs(t, m.copyToCommand(&original, &g), ErrSilent)
	require.Empty(t, original.DSN)
	m.confirmed = true
	require.NoError(t, m.copyToCommand(&original, &g))
	require.Equal(t, "postgres", original.Type)
	require.Equal(t, "shop", original.Database)
	require.Equal(t, "development", original.Environment)
	require.Equal(t, "env:APP", original.DSN)
	require.Equal(t, "env:STATE", original.StorageDSN)
	require.Equal(t, []string{"sales", "west"}, original.Namespaces)
	require.Equal(t, root, original.SchemaDir)
	require.Equal(t, "chosen", g.Profile)
	require.True(t, original.ReuseSchema)
	require.NoDirExists(t, filepath.Join(home, ".schemabot"))
}

func TestInitRejectsUnrelatedFilesBeforeReview(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "README.md"), []byte("keep"), 0600))
	m := newInitWizard(&InitCmd{SchemaDir: root}, "default", io.Discard)
	m.step = len(m.fields)
	wizardKey(m, keyEnter)
	require.False(t, m.confirmed)
	require.Equal(t, 6, m.step)
	require.Contains(t, m.err, "schemabot.yaml")
	require.Contains(t, m.err, root)
	require.NotContains(t, m.err, ".schemabot-init-")
}

func TestInitMissingInputsJSONUsesErrorObject(t *testing.T) {
	cmd := InitCmd{JSON: true}
	output := captureStdout(func() {
		require.ErrorIs(t, cmd.collectInputsWithTerminalState(t.Context(), &Globals{}, false, false), ErrSilent)
	})
	var response struct {
		Error   struct{ Code, Message string }
		Missing []string
	}
	require.NoError(t, json.Unmarshal([]byte(output), &response))
	require.Equal(t, "missing_inputs", response.Error.Code)
	require.NotEmpty(t, response.Error.Message)
	require.Contains(t, response.Missing, "database")
}

func TestInitWizardChecksFolderBeforeReviewAndKeepsStateStepReachable(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, ".gitkeep"), nil, 0644))
	m := newInitWizard(&InitCmd{SchemaDir: root}, "default", io.Discard)
	m.step = len(m.fields)
	m.loadField()
	require.Equal(t, 6, m.step)
	require.Contains(t, m.err, "placeholder")
	require.NotContains(t, m.View().Content, "check them against your database without changing them")
	require.FileExists(t, filepath.Join(root, ".gitkeep"))
	m.step = 5
	m.explicitNamespaces = false
	m.loadField()
	wizardKey(m, keyShiftTab)
	require.Equal(t, 4, m.step)
}

type initBrokenTerminal struct{ started <-chan struct{} }

func (r initBrokenTerminal) Read([]byte) (int, error) {
	<-r.started
	return 0, errors.New("terminal failed")
}

func TestInitTerminalFailureJoinsCleanup(t *testing.T) {
	started, cleaned := make(chan struct{}), make(chan struct{})
	_, err := runInitProgress(t.Context(), "connect and verify", func(ctx context.Context, report func(string), _ func(string, float64)) (*initResult, error) {
		defer close(cleaned)
		close(started)
		<-ctx.Done()
		return nil, errors.New("initialization incomplete; runtime registration is retained for retry")
	}, tea.WithInput(initBrokenTerminal{started: started}), tea.WithOutput(io.Discard), tea.WithoutRenderer())
	require.ErrorContains(t, err, "terminal failed")
	require.ErrorContains(t, err, "runtime registration is retained for retry")
	select {
	case <-cleaned:
	default:
		t.Fatal("terminal returned before cleanup")
	}
}

// The setup display fails while init is importing the schema, after it has
// registered its runtime, and the operator has stopped nothing. The display
// stops the import so the command can end, and that stop is not the
// operator's: the command exits 1 with the display's failure and the retained
// registration, and prints no interrupt notice.
func TestInitTerminalFailureAfterRegistrationExitsOne(t *testing.T) {
	started := make(chan struct{})
	_, err := runInitProgress(t.Context(), "connect and verify", func(ctx context.Context, report func(string), _ func(string, float64)) (*initResult, error) {
		close(started)
		<-ctx.Done()
		return nil, retainedInitError(ctx, fmt.Errorf("import live schema: %w", ctx.Err()))
	}, tea.WithInput(initBrokenTerminal{started: started}), tea.WithOutput(io.Discard), tea.WithoutRenderer())

	require.ErrorContains(t, err, "terminal failed")
	require.ErrorContains(t, err, "initialization incomplete; runtime registration is retained for retry")
	require.NotErrorIs(t, err, ErrSilent)
	require.Equal(t, 1, ExitCodeFor(err))
	var status error
	stderr := captureStderr(t, func() { status = initStopped(err) })
	require.NoError(t, status)
	require.Empty(t, stderr)
}

// initCancelKeyProgram is a setup display whose operator presses the cancel
// key once the setup is running, and which then shows the setup to its end.
type initCancelKeyProgram struct {
	model   *initProgress
	running <-chan struct{}
}

func (p initCancelKeyProgram) Run() (tea.Model, error) {
	finished := make(chan tea.Msg, 1)
	go func() { finished <- p.model.run() }()
	<-p.running
	p.model.Update(keyEsc)
	p.model.Update(<-finished)
	return p.model, nil
}
func (initCancelKeyProgram) Kill()        {}
func (initCancelKeyProgram) Send(tea.Msg) {}

// An operator presses the setup display's cancel key while init is importing
// the schema, after it has registered its runtime. The key is the operator's
// stop, so the command says the registration is kept for a retry and exits
// with the interrupt status.
func TestInitProgressCancelKeyAfterRegistrationExitsInterrupted(t *testing.T) {
	running := make(chan struct{})
	_, err := runInitProgressProgram(t.Context(), func(ctx context.Context, report func(string), _ func(string, float64)) (*initResult, error) {
		close(running)
		<-ctx.Done()
		return nil, retainedInitError(ctx, fmt.Errorf("import live schema: %w", ctx.Err()))
	}, func(model tea.Model) initProgressProgram {
		return initCancelKeyProgram{model: model.(*initProgress), running: running}
	})

	var status error
	stderr := captureStderr(t, func() { status = initStopped(err) })
	require.ErrorIs(t, status, ErrSilent)
	require.Equal(t, ExitInterrupted, ExitCodeFor(status))
	require.Equal(t, fmt.Sprintf("Setup cancelled; runtime registration is retained for retry. Run `%s init` again with the same flags to finish it.\n", cliname.Name()), stderr)
}

type initStartupFailure struct{}

func (initStartupFailure) Run() (tea.Model, error) { return nil, errors.New("terminal startup failed") }
func (initStartupFailure) Kill()                   {}
func (initStartupFailure) Send(tea.Msg)            {}

func TestInitTerminalStartupFailureDoesNotInitialize(t *testing.T) {
	called := false
	_, err := runInitProgressProgram(t.Context(), func(ctx context.Context, report func(string), _ func(string, float64)) (*initResult, error) {
		called = true
		return nil, nil
	}, func(tea.Model) initProgressProgram { return initStartupFailure{} })
	require.ErrorContains(t, err, "terminal startup failed")
	require.NotErrorIs(t, err, context.Canceled)
	require.False(t, called, "setup must not run when the terminal fails before Init")
}

func TestInitCancelledBeforeWorkReturnsError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	called := false
	result, err := runInitProgress(ctx, "connect and verify", func(context.Context, func(string), func(string, float64)) (*initResult, error) {
		called = true
		return &initResult{}, nil
	}, tea.WithInput(nil), tea.WithOutput(io.Discard), tea.WithoutRenderer())
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result)
	require.False(t, called)
}

func TestInitReviewEscapesFlagValues(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.step = len(m.fields)
	for _, i := range []int{0, 1, 2, 3, 4, 5, 6, 7} {
		m.fields[i].value = "value\x1b[2J"
	}
	view := m.View().Content
	require.NotContains(t, view, "\x1b[2J")
	require.Contains(t, view, `\x1b[2J`)
}

func TestInitCompletionShowsSchemaFiles(t *testing.T) {
	root := filepath.Join(t.TempDir(), "schema")
	require.NoError(t, os.MkdirAll(filepath.Join(root, "shop"), 0700))
	for _, name := range []string{"customers.sql", "orders.sql", "schemabot.yaml"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, "shop", name), nil, 0600))
	}
	output := initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: root, Tables: 2}, "development", "", "schemabot")
	require.Contains(t, output, root+"/")
	require.Contains(t, output, "└── shop/\n      ├── customers.sql\n      └── orders.sql")
	require.NotContains(t, output, "schemabot.yaml")
	for i := range 10 {
		require.NoError(t, os.WriteFile(filepath.Join(root, fmt.Sprintf("table%02d.sql", i)), nil, 0600))
	}
	require.Contains(t, initSchemaTree(root), "more schema files")
	require.NotContains(t, initSchemaTree(root), "table09.sql")
}

func TestInitCommandNamePreservesLocalBinary(t *testing.T) {
	require.Equal(t, "./schemabot", initCommandName("schemabot", "./schemabot"))
	require.Equal(t, "schemabot", initCommandName("schemabot", "schemabot"))
	require.Equal(t, "sq schemabot", initCommandName("sq schemabot", "/tmp/sq-schemabot"))
	require.Equal(t, "'/tmp/my cli/schemabot'", initCommandName("schemabot", "/tmp/my cli/schemabot"))
}

func TestInitCommandNameUsesMatchingPATHBinary(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.Mkdir(bin, 0700))
	executable := filepath.Join(dir, "schemabot-current")
	require.NoError(t, os.WriteFile(executable, []byte("#!/bin/sh\n"), 0700))
	installed := filepath.Join(bin, "schemabot")
	require.NoError(t, os.Symlink(executable, installed))
	t.Setenv("PATH", bin)
	require.Equal(t, "schemabot", initCommandName("schemabot", executable))
	require.NoError(t, os.Remove(installed))
	require.NoError(t, os.WriteFile(installed, []byte("#!/bin/sh\n"), 0700))
	require.Equal(t, executable, initCommandName("schemabot", executable))
}

func TestInitShellArg(t *testing.T) {
	for _, value := range []string{"", "my schema", "dev's profile", "$(whoami)", "schema;echo", "*.sql", "~/schema", "line\nbreak"} {
		require.True(t, strings.HasPrefix(initShellArg(value), "'"), value)
	}
	for _, value := range []string{"./schemabot", "schema", "development", "wizard-playground"} {
		require.Equal(t, value, initShellArg(value))
	}
}

func TestInitWizardDetectsExistingProjectBeforeReview(t *testing.T) {
	root := t.TempDir()
	original := []byte("database: shop\ntype: mysql\n")
	require.NoError(t, os.WriteFile(filepath.Join(root, "schemabot.yaml"), original, 0600))
	m := newInitWizard(&InitCmd{SchemaDir: root}, "default", io.Discard)
	require.Equal(t, "shop", m.fields[1].value)
	require.Equal(t, "mysql", m.fields[0].value)
	require.Contains(t, m.View().Content, "Found")
	for _, changed := range []int{0, 1} {
		m := newInitWizard(&InitCmd{SchemaDir: root}, "default", io.Discard)
		m.fields[changed].value = "other"
		m.step = len(m.fields)
		m.loadField()
		require.Equal(t, 6, m.step)
		require.Contains(t, m.err, `configured for "shop" (mysql)`)
		require.False(t, m.confirmed)
		next := filepath.Join(t.TempDir(), "schema")
		m.input.SetValue(next)
		wizardKey(m, keyEnter)
		require.Empty(t, m.err)
		require.Equal(t, len(m.fields), m.step)
	}
	data, err := os.ReadFile(filepath.Join(root, "schemabot.yaml"))
	require.NoError(t, err)
	require.Equal(t, original, data)
	explicit := newInitWizard(&InitCmd{SchemaDir: root, Type: "postgres", Database: "other"}, "default", io.Discard)
	require.Equal(t, "postgres", explicit.fields[0].value)
	require.Equal(t, "other", explicit.fields[1].value)
}

func TestInitProgressHeading(t *testing.T) {
	for _, heading := range []string{"sample database", "connect and verify"} {
		t.Run(heading, func(t *testing.T) {
			m := newInitProgress(heading, termui.New(io.Discard, false), func() {})
			m.Update(initStageMsg("A stage whose wording can change"))
			require.Contains(t, m.View().Content, "SchemaBot  /  "+heading)
		})
	}
}

// The import leads with the tables it left to the database and says why,
// before the next step, so the operator learns at setup that SchemaBot will
// not manage them rather than reading that the schema is ready.
func TestInitCompletionNamesSkippedTables(t *testing.T) {
	output := stripAnsi(initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default", Tables: 1, SkippedTables: []initSkippedTable{
		{Namespace: "public", Table: "audit_log", Reason: "unlogged tables cannot be rendered as a desired schema"},
	}}, "development", "default", "schemabot"))
	require.Contains(t, output, "Not managed: 1 table has no schema file, so schemabot.yaml lists it in ignore_tables:\n    public.audit_log: unlogged tables cannot be rendered as a desired schema\n\n  Make your first edit")
	require.Contains(t, output, "  Schema ready for 1 of 2 tables\n")
	require.NotContains(t, output, "Your schema is ready")

	output = initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default", Tables: 1}, "development", "default", "schemabot")
	require.NotContains(t, output, "Not managed")
}

// An import that left out every table it found does not report the schema
// as ready: it says SchemaBot manages none of them, names each with its
// reason, and points at the step that works, a new table's schema file in
// the namespace directory the schema tree shows.
func TestInitCompletionWhenEveryTableIsSkipped(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "public"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "public", "schema.sql"), []byte("-- empty"), 0o600))
	t.Chdir(root)
	output := stripAnsi(initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: ".", Profile: "default", SkippedTables: []initSkippedTable{
		{Namespace: "public", Table: "audit_log", Reason: "unlogged tables cannot be rendered as a desired schema"},
		{Namespace: "public", Table: "events_raw", Reason: "unlogged tables cannot be rendered as a desired schema"},
	}}, "development", "default", "schemabot"))
	require.NotContains(t, output, "Your schema is ready")
	require.NotContains(t, output, "Make your first edit")
	require.Equal(t, "\n  No tables imported\n\n  0 of 2 tables · SchemaBot manages none of them yet.\n\n"+
		"  "+root+string(filepath.Separator)+"\n"+
		"  └── public/\n"+
		"      └── schema.sql\n\n"+
		"  ⚠️  Not managed: 2 tables have no schema file, so schemabot.yaml lists them in ignore_tables:\n"+
		"    public.audit_log: unlogged tables cannot be rendered as a desired schema\n"+
		"    public.events_raw: unlogged tables cannot be rendered as a desired schema\n\n"+
		"  SchemaBot leaves them alone. To manage a new table, add its schema file to its namespace directory above, then review the plan:\n\n"+
		"    schemabot plan -s . -e development\n\n", output)

	empty := stripAnsi(initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default"}, "development", "default", "schemabot"))
	require.Contains(t, empty, "Your schema is ready", "an empty namespace is ready for its first table")
}

func TestInitSkippedTablesFlattensEveryNamespace(t *testing.T) {
	require.Equal(t, []initSkippedTable{
		{Namespace: "billing", Table: "ledger", Reason: "schema files cannot describe its table inheritance"},
		{Namespace: "public", Table: "audit_log", Reason: "unlogged tables cannot be rendered as a desired schema"},
	}, initSkippedTables([]skippedTableGroup{
		{Namespace: "billing", Tables: []apitypes.SkippedTable{{Table: "ledger", Reason: "schema files cannot describe its table inheritance"}}},
		{Namespace: "public", Tables: []apitypes.SkippedTable{{Table: "audit_log", Reason: "unlogged tables cannot be rendered as a desired schema"}}},
	}))
	require.Nil(t, initSkippedTables(nil))
}

// The sample is how a Vitess target is set up: the organization and service
// token the engine needs come from sample setup, not from flags. So the engine
// check passes a Vitess sample through and sends anyone naming a Vitess
// database by hand to the sample instead of failing with the SQL engines.
func TestInitAcceptsVitessOnlyAsASample(t *testing.T) {
	sample := InitCmd{
		Database: "shop", Environment: "development", Type: "vitess", DSN: "env:APP",
		StorageDSN: "env:STATE", Namespaces: []string{"shop"}, Sample: true, NonInteractive: true,
	}
	require.NoError(t, sample.collectInputsWithTerminalState(t.Context(), &Globals{}, false, false))

	byHand := InitCmd{
		Database: "shop", Environment: "development", Type: "vitess", DSN: "env:APP",
		StorageDSN: "env:STATE", Namespaces: []string{"shop"}, NonInteractive: true,
	}
	err := byHand.collectInputsWithTerminalState(t.Context(), &Globals{}, false, false)
	require.ErrorContains(t, err, "init --sample --type vitess")
}

// init names the objects it left out of the schema files, by namespace and
// kind, so the developer knows a database built from the files won't have
// them. An import with none says nothing about them.
func TestInitCompletionNamesUnmanagedObjects(t *testing.T) {
	output := stripAnsi(initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default", Tables: 1, UnmanagedObjects: []initUnmanagedObject{
		{Namespace: "app", Kind: "view", Name: "open_orders"},
		{Namespace: "app", Kind: "function", Name: "touch_updated_at"},
		{Namespace: "billing", Kind: "partition", Name: "invoices_2026"},
	}}, "development", "default", "schemabot"))
	require.Contains(t, output, "Not in the schema files: 3 objects SchemaBot doesn't manage. It leaves them as they are, but a database built from these files won't have them:\n    app: 1 view: open_orders\n    app: 1 function: touch_updated_at\n    billing: 1 partition: invoices_2026\n")

	output = initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default", Tables: 1}, "development", "default", "schemabot")
	require.NotContains(t, output, "Not in the schema files")
}

// An import whose schema files left out an invalid index names it under the
// completion with the statements that clear it, so the operator learns of an
// index the table does not deliver even though no file declares it.
func TestInitCompletionNamesLeftOutIndexes(t *testing.T) {
	output := stripAnsi(initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default", Tables: 1, LeftOutIndexes: []initLeftOutIndex{
		{Namespace: "app", Table: "events", Index: "events_name_idx", Reason: "invalid, a concurrent build that did not finish. To keep it, declare it in the table's schema file and the apply builds it again. Otherwise drop it with DROP INDEX CONCURRENTLY app.events_name_idx."},
	}}, "development", "default", "schemabot"))
	require.Contains(t, output, "Left out: 1 invalid index, not in the schema files:\n    app.events.events_name_idx: invalid, a concurrent build that did not finish. To keep it, declare it in the table's schema file and the apply builds it again. Otherwise drop it with DROP INDEX CONCURRENTLY app.events_name_idx.\n\n  Make your first edit")
	require.Contains(t, output, "✓ Your schema is ready", "every table is managed, so the schema is ready")

	output = initCompletion(termui.New(io.Discard, false), &initResult{SchemaDir: "schema", Profile: "default", Tables: 1}, "development", "default", "schemabot")
	require.NotContains(t, output, "Left out")
}

// Namespaces, tables and object names come from the database catalog, so the
// setup summaries print them without terminal escapes or bidi overrides.
func TestInitSummariesStripControlText(t *testing.T) {
	unmanaged := initUnmanagedSummary([]initUnmanagedObject{{Namespace: "app\x1b[2J", Kind: "view", Name: "report\u202e"}})
	assert.Contains(t, unmanaged, "    app: 1 view: report\n")
	assert.NotContains(t, unmanaged, "\x1b")
	assert.NotContains(t, unmanaged, "\u202e")

	skipped := initSkippedSummary([]initSkippedTable{{Namespace: "app\u202e", Table: "events\x1b[0m", Reason: "no primary key"}})
	assert.Contains(t, skipped, "    app.events: no primary key\n")
	assert.NotContains(t, skipped, "\x1b")
	assert.NotContains(t, skipped, "\u202e")
}

// The wizard opens with the logo when the screen fits under it. On a short
// terminal it uses the one-line heading instead, so both engines stay in view
// and the operator never picks one they cannot see.
func TestInitWizardDropsTheLogoOnAShortTerminal(t *testing.T) {
	m := newInitWizard(&InitCmd{}, "default", io.Discard)
	m.styles = termui.New(io.Discard, true)

	m.Update(tea.WindowSizeMsg{Width: 80, Height: 40})
	tall := stripANSI(m.View().Content)
	assert.Contains(t, tall, "╭─", "a tall terminal shows the logo")
	assert.Contains(t, tall, "PostgreSQL")

	m.Update(tea.WindowSizeMsg{Width: 80, Height: 20})
	short := stripANSI(m.View().Content)
	assert.NotContains(t, short, "╭─")
	assert.Contains(t, short, "SchemaBot  /  connect")
	assert.Contains(t, short, "MySQL")
	assert.Contains(t, short, "PostgreSQL", "both engines stay in view")
}

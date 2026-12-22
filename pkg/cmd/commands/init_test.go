package commands

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/localsetup"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPublishInitSchemaPreservesExistingFiles(t *testing.T) {
	parent := t.TempDir()
	stage, root := filepath.Join(parent, "stage"), filepath.Join(parent, "schema")
	require.NoError(t, os.MkdirAll(stage, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "schemabot.yaml"), []byte("verified"), 0600))
	require.NoError(t, publishInitSchema(stage, root))
	require.NoError(t, os.MkdirAll(stage, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "schemabot.yaml"), []byte("verified"), 0600))
	require.NoError(t, publishInitSchema(stage, root))
	require.NoError(t, os.WriteFile(filepath.Join(root, "schemabot.yaml"), []byte("user edits"), 0600))
	require.ErrorContains(t, publishInitSchema(stage, root), "Existing files were preserved")
	data, err := os.ReadFile(filepath.Join(root, "schemabot.yaml"))
	require.NoError(t, err)
	require.Equal(t, "user edits", string(data))
}

func TestPublishInitSchemaRefusesSymlinkDestination(t *testing.T) {
	parent := t.TempDir()
	stage, root := filepath.Join(parent, "stage"), filepath.Join(parent, "schema")
	require.NoError(t, os.Mkdir(stage, 0700))
	require.NoError(t, os.Symlink(stage, root))
	require.ErrorContains(t, publishInitSchema(stage, root), "symlinks")
	info, err := os.Lstat(root)
	require.NoError(t, err)
	require.NotZero(t, info.Mode()&os.ModeSymlink)
}

func TestPublishInitSchemaReportsUnsupportedFilesystem(t *testing.T) {
	unsupported := errors.New("filesystem does not support exclusive rename")
	root := filepath.Join(t.TempDir(), "new-schema")
	err := publishInitSchemaWithRename(t.TempDir(), root, func(string, string) error { return unsupported })
	require.ErrorIs(t, err, unsupported)
	require.NotContains(t, err.Error(), "no such file")
	require.NoDirExists(t, root)
	// Even an identical existing directory must not hide other rename failures.
	existing := t.TempDir()
	err = publishInitSchemaWithRename(existing, existing, func(string, string) error { return unsupported })
	require.ErrorIs(t, err, unsupported)
}

func TestPublishInitRequiresVerifiedStoredBaseline(t *testing.T) {
	for _, baseline := range []*apitypes.PlanResponse{nil, {}, {PlanID: "plan", Errors: []string{"cannot verify"}}, {PlanID: "plan", Changes: []*apitypes.SchemaChangeResponse{{TableChanges: []*apitypes.TableChangeResponse{{TableName: "orders", ChangeType: "create", DDL: "CREATE TABLE orders (id bigint);"}}}}}} {
		root := filepath.Join(t.TempDir(), "schema")
		stage := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(stage, "table.sql"), []byte("CREATE TABLE t (id bigint);"), 0644))
		require.Error(t, publishVerifiedInitSchema(stage, root, baseline, "app", "dev"))
		require.NoDirExists(t, root)
		require.FileExists(t, filepath.Join(stage, "table.sql"))
	}
	stage := t.TempDir()
	require.NoError(t, os.Chmod(stage, 0700))
	root := filepath.Join(t.TempDir(), "schema")
	require.NoError(t, publishVerifiedInitSchema(stage, root, &apitypes.PlanResponse{PlanID: "plan"}, "app", "dev"))
	info, err := os.Stat(root)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0700), info.Mode().Perm())
}

func TestInitSnapshotRejectsOversizedDirectory(t *testing.T) {
	root := t.TempDir()
	f, err := os.Create(filepath.Join(root, "dump.sql"))
	require.NoError(t, err)
	require.NoError(t, f.Truncate(initSnapshotMaxBytes+1))
	require.NoError(t, f.Close())
	_, err = initSchemaSnapshot(root)
	require.ErrorContains(t, err, "Choose a dedicated schema directory")
}

func TestInitPublicationPreflight(t *testing.T) {
	require.NoError(t, checkInitPublication(t.TempDir(), renameInitSchema))
	unsupported := errors.New("operation not supported")
	require.ErrorContains(t, checkInitPublication(t.TempDir(), func(string, string) error { return unsupported }), "Choose --schema-dir")
}

func TestInitEmptyDestinationAndUnrelatedFiles(t *testing.T) {
	parent := t.TempDir()
	stage, root := filepath.Join(parent, "stage"), filepath.Join(parent, "schema")
	require.NoError(t, os.Mkdir(stage, 0700))
	require.NoError(t, os.Mkdir(root, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "table.sql"), []byte("schema"), 0600))
	require.NoError(t, publishInitSchema(stage, root))
	require.NoError(t, os.Mkdir(stage, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(stage, "table.sql"), []byte("schema"), 0600))
	for _, name := range []string{"README.md", ".DS_Store"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte("keep"), 0600))
	}
	require.NoError(t, publishInitSchema(stage, root))
	for _, name := range []string{"README.md", ".DS_Store"} {
		data, err := os.ReadFile(filepath.Join(root, name))
		require.NoError(t, err)
		require.Equal(t, "keep", string(data))
	}
}

func TestInitRejectsOverridesBeforeSideEffects(t *testing.T) {
	for _, which := range []string{"endpoint", "token", "endpoint-env", "token-env", "target-literal", "storage-literal", "empty-reference", "profile"} {
		t.Run(which, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("SCHEMABOT_ENDPOINT", "")
			t.Setenv("SCHEMABOT_TOKEN", "")
			cmd := InitCmd{Database: "app", Environment: "dev", Type: "mysql", DSN: "env:TARGET", StorageDSN: "env:STATE", Runtime: "local", Namespaces: []string{"app"}, SchemaDir: filepath.Join(home, "schema")}
			g := &Globals{Profile: "default"}
			want := "overrides"
			switch which {
			case "endpoint":
				g.Endpoint = "https://example.com"
			case "token":
				g.Token = "token"
			case "endpoint-env":
				t.Setenv("SCHEMABOT_ENDPOINT", "https://example.com")
			case "token-env":
				t.Setenv("SCHEMABOT_TOKEN", "token")
			case "target-literal":
				cmd.DSN = "literal"
				want = "env:VARIABLE"
			case "storage-literal":
				cmd.StorageDSN = "literal"
				want = "env:VARIABLE"
			case "empty-reference":
				cmd.DSN = "env:"
				want = "env:VARIABLE"
			case "profile":
				require.NoError(t, client.SaveConfig(&client.Config{Profiles: map[string]client.Profile{"default": {Endpoint: "https://example.com"}}}))
				want = "different connection"
			}
			_, err := cmd.initialize(t.Context(), g)
			require.ErrorContains(t, err, want)
			require.NoDirExists(t, cmd.SchemaDir)
			require.NoDirExists(t, filepath.Join(home, ".schemabot", "runtimes", "local"))
		})
	}
}

func TestInitRetryPreservesUnrelatedSubdirectory(t *testing.T) {
	root, stage := t.TempDir(), t.TempDir()
	for _, dir := range []string{root, stage} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "table.sql"), []byte("schema"), 0600))
	}
	require.NoError(t, os.Mkdir(filepath.Join(root, "docs"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "docs", "design.md"), []byte("keep"), 0600))
	require.NoError(t, publishInitSchema(stage, root))
	require.FileExists(t, filepath.Join(root, "docs", "design.md"))
}

func TestInitFailedConnectionDoesNotRegister(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SCHEMABOT_ENDPOINT", "")
	t.Setenv("SCHEMABOT_TOKEN", "")
	t.Setenv("INIT_BAD_TARGET", "invalid-dsn")
	t.Setenv("INIT_STATE", "user@tcp(localhost:3306)/state")
	cmd := InitCmd{Database: "app", Environment: "dev", Type: "mysql", DSN: "env:INIT_BAD_TARGET", StorageDSN: "env:INIT_STATE", Runtime: "local", Namespaces: []string{"app"}, SchemaDir: filepath.Join(home, "schema")}
	_, err := cmd.initialize(t.Context(), &Globals{})
	require.ErrorContains(t, err, "check env:INIT_BAD_TARGET: ")
	require.NoDirExists(t, filepath.Join(home, ".schemabot", "runtimes", "local"))
	require.NoDirExists(t, cmd.SchemaDir)
}

func TestInitReuseRejectsInvalidRootBeforeRegistration(t *testing.T) {
	for _, which := range []string{"missing", "empty", "wrong-scope", "wrong-database"} {
		t.Run(which, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("SCHEMABOT_ENDPOINT", "")
			t.Setenv("SCHEMABOT_TOKEN", "")
			// Connections are deliberately unset: reuse validation must happen first.
			t.Setenv("INIT_REUSE_TARGET", "")
			t.Setenv("INIT_REUSE_STATE", "")
			root := filepath.Join(home, "schema")
			if which != "missing" {
				require.NoError(t, os.Mkdir(root, 0700))
			}
			if which == "wrong-scope" || which == "wrong-database" {
				require.NoError(t, os.WriteFile(filepath.Join(root, "schemabot.yaml"), []byte("database: app\ntype: mysql\n"), 0600))
				require.NoError(t, os.Mkdir(filepath.Join(root, "app"), 0700))
				require.NoError(t, os.WriteFile(filepath.Join(root, "app", "tables.sql"), []byte("CREATE TABLE t (id bigint);"), 0600))
			}
			cmd := InitCmd{ReuseSchema: true, Database: "app", Environment: "dev", Type: "mysql", DSN: "env:INIT_REUSE_TARGET", StorageDSN: "env:INIT_REUSE_STATE", Runtime: "local", Namespaces: []string{"app"}, SchemaDir: root}
			if which == "wrong-scope" {
				cmd.Namespaces = []string{"other"}
			}
			if which == "wrong-database" {
				cmd.Database = "other"
			}
			_, err := cmd.initialize(t.Context(), &Globals{})
			require.ErrorContains(t, err, "cannot be reused (")
			require.NotContains(t, err.Error(), "connection environment")
			require.NoDirExists(t, filepath.Join(home, ".schemabot", "runtimes", "local"))
		})
	}
}

// An operator presses Ctrl-C while init checks its connections, before it has
// registered a runtime. The command says the runtime was not registered and
// exits with the interrupt status rather than reporting a failed connection
// check, and it leaves no runtime or schema directory behind.
func TestInitInterruptBeforeRegistrationExitsInterrupted(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SCHEMABOT_ENDPOINT", "")
	t.Setenv("SCHEMABOT_TOKEN", "")
	t.Setenv("INIT_TARGET", "user@tcp(127.0.0.1:1)/app")
	t.Setenv("INIT_STATE", "user@tcp(127.0.0.1:1)/state")
	cmd := InitCmd{Database: "app", Environment: "dev", Type: "mysql", DSN: "env:INIT_TARGET", StorageDSN: "env:INIT_STATE", Runtime: "local", Namespaces: []string{"app"}, SchemaDir: filepath.Join(home, "schema")}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := cmd.initialize(ctx, &Globals{})

	var status error
	stderr := captureStderr(t, func() { status = initStopped(err) })
	require.ErrorIs(t, status, ErrSilent)
	require.ErrorIs(t, status, context.Canceled)
	require.Equal(t, ExitInterrupted, ExitCodeFor(status))
	require.Equal(t, fmt.Sprintf("Setup cancelled before the runtime was registered. Run `%s init` again to retry.\n", cliname.Name()), stderr)
	require.NoDirExists(t, filepath.Join(home, ".schemabot", "runtimes", "local"))
	require.NoDirExists(t, cmd.SchemaDir)
}

// A setup step that runs before the runtime is registered reports the
// operator's stop as an interrupt with the notice for that step, such as the
// one for a schemabot database that was being created. A cancellation while
// the command is still running, or a deadline, stays the step's own failure.
func TestInitStepBeforeRegistrationTellsAnInterruptFromAFailure(t *testing.T) {
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Now())
	defer cancelExpired()
	cancelledStep := fmt.Errorf("could not connect to your application server: %w", context.Canceled)

	err := unregisteredInitError(stopped, cancelledStep, initCancelledPreparingStorage)
	var status error
	stderr := captureStderr(t, func() { status = initStopped(err) })
	require.Equal(t, ExitInterrupted, ExitCodeFor(status))
	require.ErrorIs(t, status, ErrSilent)
	require.Equal(t, fmt.Sprintf("Setup cancelled while preparing the schemabot database on your server. The runtime was not registered. Run `%s init` again: it finishes the setup, or says how to continue if the database was already created.\n", cliname.Name()), stderr)

	timedOut := fmt.Errorf("could not connect to your application server: %w", context.DeadlineExceeded)
	for name, tc := range map[string]struct {
		ctx     context.Context
		failure error
	}{
		"cancellation while still running": {ctx: t.Context(), failure: cancelledStep},
		"deadline":                         {ctx: expired, failure: timedOut},
	} {
		t.Run(name, func(t *testing.T) {
			err := unregisteredInitError(tc.ctx, tc.failure, initCancelledPreparingStorage)
			require.Same(t, tc.failure, err)
			require.Equal(t, 1, ExitCodeFor(err))
			require.Nil(t, initStopped(err))
		})
	}
}

// An operator presses Ctrl-C after init registered its runtime. The command
// says setup was cancelled and that the registration is kept for a retry, and
// exits with the interrupt status rather than reporting a failed setup.
func TestInitInterruptAfterRegistrationExitsInterrupted(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := retainedInitError(ctx, fmt.Errorf("import live schema: %w", context.Canceled))

	var status error
	stderr := captureStderr(t, func() { status = initStopped(err) })

	require.ErrorIs(t, status, ErrSilent)
	require.ErrorIs(t, status, context.Canceled)
	require.Equal(t, ExitInterrupted, ExitCodeFor(status))
	require.Equal(t, fmt.Sprintf("Setup cancelled. Runtime registration is retained for retry. Run `%s init` again with the same flags or answers to finish it.\n", cliname.Name()), stderr)
}

// A setup that fails after registering its runtime exits 1 with its error and
// the retry hint. That holds for a deadline, and for a cancellation that came
// from somewhere other than the operator while the command was still running.
func TestInitFailureAfterRegistrationExitsOne(t *testing.T) {
	expired, cancel := context.WithDeadline(t.Context(), time.Now())
	defer cancel()
	tests := []struct {
		name  string
		ctx   context.Context
		cause error
	}{
		{name: "failure", ctx: t.Context(), cause: errors.New("schema files changed")},
		{name: "cancellation while still running", ctx: t.Context(), cause: fmt.Errorf("import live schema: %w", context.Canceled)},
		{name: "deadline", ctx: expired, cause: fmt.Errorf("start SchemaBot: %w", context.DeadlineExceeded)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := retainedInitError(tc.ctx, tc.cause)
			require.ErrorIs(t, err, tc.cause)
			require.ErrorContains(t, err, "initialization did not finish (")
			require.ErrorContains(t, err, "). Runtime registration is retained for retry.")
			require.NotErrorIs(t, err, ErrSilent)
			require.Equal(t, 1, ExitCodeFor(err))
			require.Nil(t, initStopped(err))
		})
	}
}

func TestSchemaDriftDoesNotSuggestRetry(t *testing.T) {
	drift := &initSchemaDriftError{message: "review your edits with plan"}
	require.Same(t, drift, retainedInitError(t.Context(), drift))
	require.ErrorContains(t, retainedInitError(t.Context(), errors.New("connection failed")), "retained for retry")
}

// A runtime on another build refuses init both when init registers
// its configuration and when it starts on the runtime. Either refusal names
// the runtime and the command that stops it, however deep it is wrapped, and
// any other error passes through as it is.
func TestWithOtherBuildRemedyNamesTheStopCommand(t *testing.T) {
	refusal := fmt.Errorf("update runtime config: %w", &localruntime.OtherBuildError{ID: "orders-dev"})
	err := withOtherBuildRemedy(refusal)
	assert.EqualError(t, err, "update runtime config: local runtime orders-dev is running another SchemaBot build. Once no apply is running on it, run `"+
		localruntime.StopCommand(cliname.Name(), "orders-dev")+"`, then run init again")
	_, ok := errors.AsType[*localruntime.OtherBuildError](err)
	assert.True(t, ok, "the remedy keeps the typed refusal")

	other := errors.New("runtime is stopping. Existing work was left running")
	assert.Same(t, other, withOtherBuildRemedy(other))
}

// A runtime keeps one state database, so registering a database whose state
// would live elsewhere is refused. The refusal says where the runtime keeps
// its state and names the flags for each way forward: add the database to the
// runtime, or give it a runtime and profile of its own.
func TestWithStorageRemedyNamesTheWayForward(t *testing.T) {
	cmd := &InitCmd{Database: "drizzle_app", Runtime: "local"}
	for _, tt := range []struct {
		name    string
		differs *localsetup.StorageDiffersError
		want    string
	}{
		{"integrated storage on another server", &localsetup.StorageDiffersError{Integrated: true, RuntimeIntegrated: true, Reference: "env:PRISMA_DSN"},
			`runtime "local" keeps its state in a schemabot database on another server, and a runtime keeps one state database. ` +
				`If drizzle_app is on that server, connect with the host and port env:PRISMA_DSN uses, and it joins the runtime. ` +
				`Otherwise give it a runtime of its own: add --runtime drizzle_app --profile drizzle_app`},
		{"a separate state database for an integrated runtime", &localsetup.StorageDiffersError{RuntimeIntegrated: true, Reference: "env:PRISMA_DSN"},
			`runtime "local" keeps its state in the schemabot database on the server env:PRISMA_DSN reaches, and a runtime keeps one state database. ` +
				`To add drizzle_app to it, pass --integrated with a --dsn on that server. To keep its state elsewhere, add --runtime drizzle_app --profile drizzle_app`},
		{"another separate state database", &localsetup.StorageDiffersError{Reference: "env:STATE_DSN"},
			`runtime "local" keeps its state in the database env:STATE_DSN reaches, and a runtime keeps one state database. ` +
				`To add drizzle_app to it, pass --storage-dsn env:STATE_DSN. To keep its state elsewhere, add --runtime drizzle_app --profile drizzle_app`},
		{"a storage connection held in the configuration", &localsetup.StorageDiffersError{},
			`runtime "local" keeps its state in another database, and a runtime keeps one state database. ` +
				`To keep drizzle_app's state elsewhere, add --runtime drizzle_app --profile drizzle_app`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.EqualError(t, cmd.withStorageRemedy(fmt.Errorf("register: %w", tt.differs)), tt.want)
		})
	}

	other := errors.New("runtime is stopping. Existing work was left running")
	assert.Same(t, other, cmd.withStorageRemedy(other))
}

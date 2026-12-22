package commands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
	"github.com/block/schemabot/pkg/localdemo"
	"github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/localsetup"
)

// InitCmd accepts explicit inputs or collects missing decisions in a terminal.
// Both routes use the same initialization workflow.
type InitCmd struct {
	Sample         bool         `help:"Start a disposable local MySQL, PostgreSQL, or Vitess database with sample tables (requires Docker)"`
	NonInteractive bool         `name:"non-interactive" help:"Never prompt. Report missing inputs instead"`
	interactive    bool         `kong:"-"`
	progress       func(string) `kong:"-"`
	ReuseSchema    bool         `name:"reuse-schema" help:"Verify existing desired files without replacing them"`
	Database       string       `short:"d" help:"Name to register for this database"`
	Environment    string       `short:"e" help:"Environment to initialize"`
	Type           string       `help:"Database engine: mysql, postgres, or vitess"`
	DSN            string       `help:"Target connection as env:VARIABLE or file:/absolute/path (credentials stay out of schema files)"`
	Integrated     bool         `help:"Create a separate schemabot database on the application server for SchemaBot state"`
	StorageDSN     string       `name:"storage-dsn" help:"Existing separate state database as env:VARIABLE or file:/absolute/path. Startup initializes SchemaBot metadata tables"`
	SchemaDir      string       `name:"schema-dir" short:"s" default:"schema" help:"New schema directory, or unchanged files from a prior initialization"`
	Namespaces     []string     `name:"namespace" help:"Explicit namespace to import. Repeat for multiple namespaces"`
	Runtime        string       `default:"local" help:"Local runtime identity"`
	JSON           bool         `name:"json" help:"Return the verified setup result as JSON"`

	// Set by sample setup for a Vitess sample. The engine reaches such a target
	// through a PlanetScale-compatible API, named by DSN, and reads shards and
	// schema over the keyspace's own vtgate endpoint.
	organization string `kong:"-"`
	tokenRef     string `kong:"-"`
	vtgateDSN    string `kong:"-"`
}

type initResult struct {
	Database    string `json:"database"`
	Environment string `json:"environment"`
	Profile     string `json:"profile"`
	SchemaDir   string `json:"schema_dir"`
	PlanID      string `json:"plan_id"`
	Tables      int32  `json:"tables"`
	Verified    bool   `json:"verified"`
	// PreviousProfile is the profile a reused schemabot.yaml named before
	// init recorded Profile in it, when the two differ.
	PreviousProfile string `json:"previous_profile,omitempty"`
	// SkippedTables are live tables schema files cannot describe. The
	// written schemabot.yaml lists each in ignore_tables, so SchemaBot leaves
	// them alone.
	SkippedTables []initSkippedTable `json:"skipped_tables,omitempty"`
	// LeftOutIndexes are live indexes the schema files leave out because the
	// table does not deliver them, each with its fix.
	LeftOutIndexes []initLeftOutIndex `json:"left_out_indexes,omitempty"`
	// UnmanagedObjects are live schema objects the schema files do not
	// declare, such as views, functions, triggers and partitions. SchemaBot
	// leaves them as they are, and a database built from the files lacks them.
	UnmanagedObjects []initUnmanagedObject `json:"unmanaged_objects,omitempty"`
}

// initUnmanagedObject is one live object the schema files do not declare.
type initUnmanagedObject struct {
	Namespace string `json:"namespace"`
	Kind      string `json:"kind"`
	Name      string `json:"name"`
}

// initUnmanagedObjects collects the objects the schema files do not declare,
// by namespace in name order.
func initUnmanagedObjects(pulled *apitypes.PullSchemaResponse) []initUnmanagedObject {
	var out []initUnmanagedObject
	for _, namespace := range sortedPulledNamespaces(pulled) {
		ns := pulled.Namespaces[namespace]
		if ns == nil {
			continue
		}
		for _, object := range ns.UnmanagedObjects {
			out = append(out, initUnmanagedObject{Namespace: namespace, Kind: object.Kind, Name: object.Name})
		}
	}
	return out
}

// initLeftOutIndex is one index the import left out, and how to clear it.
type initLeftOutIndex struct {
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
	Index     string `json:"index"`
	Reason    string `json:"reason"`
}

// initLeftOutIndexes collects the indexes the pull left out, by namespace in
// name order.
func initLeftOutIndexes(pulled *apitypes.PullSchemaResponse) []initLeftOutIndex {
	var out []initLeftOutIndex
	for _, namespace := range sortedPulledNamespaces(pulled) {
		ns := pulled.Namespaces[namespace]
		if ns == nil {
			continue
		}
		for _, ix := range ns.LeftOutIndexes {
			out = append(out, initLeftOutIndex{Namespace: namespace, Table: ix.Table, Index: ix.Index, Reason: ix.Reason})
		}
	}
	return out
}

// initSkippedTable is one table the import skipped, and why.
type initSkippedTable struct {
	Namespace string `json:"namespace"`
	Table     string `json:"table"`
	Reason    string `json:"reason"`
}

func initSkippedTables(groups []skippedTableGroup) []initSkippedTable {
	var out []initSkippedTable
	for _, group := range groups {
		for _, table := range group.Tables {
			out = append(out, initSkippedTable{Namespace: group.Namespace, Table: table.Table, Reason: table.Reason})
		}
	}
	return out
}

func (cmd *InitCmd) Run(ctx context.Context, g *Globals) error {
	if err := cmd.prepareSample(ctx, g); err != nil {
		if stopped := initStopped(err); stopped != nil {
			return stopped
		}
		if cmd.JSON && !errors.Is(err, ErrSilent) {
			return client.ExitWithJSON("initialization_error", err.Error())
		}
		return err
	}
	if err := cmd.collectInputs(ctx, g); err != nil {
		if stopped := initStopped(err); stopped != nil {
			return stopped
		}
		if cmd.JSON && !errors.Is(err, ErrSilent) {
			return client.ExitWithJSON("initialization_error", err.Error())
		}
		return err
	}
	result, err := cmd.initializeWithUI(ctx, g)
	if err != nil {
		if stopped := initStopped(err); stopped != nil {
			return stopped
		}
		if cmd.JSON {
			return client.ExitWithJSON("initialization_error", err.Error())
		}
		return err
	}
	if cmd.JSON {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	display := *result
	display.SchemaDir = cmd.SchemaDir
	selected, err := cmd.nextPlanProfile(result.SchemaDir, result.Profile)
	if err != nil {
		return err
	}
	invocation := cliname.Name()
	if cliname.FromArgs(os.Args[1:]) == "" {
		invocation = initCommandName(invocation, os.Args[0])
	}
	styles := termui.ForOutput(os.Stdout)
	if _, err := fmt.Fprint(styles.Writer(os.Stdout), initCompletion(styles, &display, cmd.Environment, selected, invocation)); err != nil {
		return fmt.Errorf("print init completion: %w", err)
	}
	if !cmd.interactive {
		slog.Debug("init is not interactive; printing the GitHub step instead of offering it")
		fmt.Printf("  To have SchemaBot plan pull requests, connect GitHub:\n\n    %s\n\n", createAppCommand(invocation, cmd.SchemaDir))
		return nil
	}
	return defaultInitGitHub(os.Stdin, os.Stdout).offerGitHub(ctx, cmd.SchemaDir, invocation)
}

func (cmd *InitCmd) initialize(ctx context.Context, g *Globals) (*initResult, error) {
	if g.Endpoint != "" || g.Token != "" || os.Getenv("SCHEMABOT_ENDPOINT") != "" || os.Getenv("SCHEMABOT_TOKEN") != "" {
		return nil, fmt.Errorf("local initialization cannot be combined with endpoint or authentication overrides")
	}
	if cmd.Integrated && cmd.StorageDSN != "" {
		return nil, fmt.Errorf("choose --integrated or --storage-dsn, not both")
	}
	storage := api.StorageConfig{Dialect: storageDialect(cmd.Type), DSN: cmd.StorageDSN}
	if cmd.Integrated {
		storage.DSN = cmd.DSN
		storage.Database = "schemabot"
	}
	for _, ref := range []string{cmd.DSN, storage.DSN} {
		if !validInitConnectionReference(ref) {
			return nil, fmt.Errorf("provide target and storage connections as env:VARIABLE or file:/absolute/path references")
		}
	}
	namespaces, err := onboardPullNamespaces(cmd.Namespaces)
	if err != nil {
		return nil, err
	}
	cfg, err := client.LoadConfig()
	if err != nil {
		return nil, err
	}
	profile := initProfileName(cfg, g.Profile, cmd.Runtime)
	if existing, ok := cfg.Profiles[profile]; ok && !reflect.DeepEqual(existing, client.Profile{LocalRuntime: cmd.Runtime}) {
		return nil, fmt.Errorf("profile %q already has a different connection. Choose another --profile", profile)
	}
	reuse, err := initSchemaReuse(cmd.SchemaDir)
	if err != nil {
		return nil, err
	}
	cmd.ReuseSchema = cmd.ReuseSchema || reuse
	root, err := filepath.Abs(cmd.SchemaDir)
	if err != nil {
		return nil, err
	}
	// Stage beside the destination so publication remains an atomic rename.
	if err := os.MkdirAll(filepath.Dir(root), 0755); err != nil {
		return nil, fmt.Errorf("create schema parent directory: %w", err)
	}
	stageContainer, err := os.MkdirTemp(filepath.Dir(root), ".schemabot-init-*")
	if err != nil {
		return nil, fmt.Errorf("create schema staging directory: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(stageContainer); err != nil {
			slog.Warn("remove schema staging directory", "path", stageContainer, "error", err)
		}
	}()
	// Flat layouts derive their namespace from the schema root's basename.
	// Preserve it inside the private staging container for verification too.
	stage := filepath.Join(stageContainer, filepath.Base(root))
	if err := os.Mkdir(stage, 0700); err != nil {
		return nil, fmt.Errorf("create schema snapshot: %w", err)
	}
	if err := checkInitPublication(stage, renameInitSchema); err != nil {
		return nil, err
	}
	var exclusions client.PlanExclusions
	if cmd.ReuseSchema {
		exclusions, err = stageExistingInitSchema(root, stage, cmd.Database, cmd.Type, cmd.Environment, namespaces)
		if err != nil {
			return nil, fmt.Errorf("the schema directory %q cannot be reused (%w). Choose an existing configured directory for --reuse-schema", root, err)
		}
	}
	dir, err := localruntime.Directory(cmd.Runtime)
	if err != nil {
		return nil, err
	}
	binary, err := os.Executable()
	if err != nil {
		return nil, err
	}
	manager := localruntime.Manager{Dir: dir, Binary: binary, Version: g.Version}
	cmd.reportProgress("Setting up your database connection...")
	targetDSN, err := resolveInitConnection(cmd.DSN)
	if err != nil {
		return nil, err
	}
	if err := localsetup.CheckConnection(ctx, cmd.Type, targetDSN); err != nil {
		return nil, unregisteredInitError(ctx, fmt.Errorf("check %s: %w", cmd.DSN, err), initCancelledBeforeRegistration)
	}
	connection := api.EnvironmentConfig{DSN: cmd.DSN}
	// A Vitess target is reached through a PlanetScale-compatible API, so the
	// engine needs the endpoint, the organization holding the database, and the
	// service token, where a SQL engine needs only a connection string.
	if cmd.Type == "vitess" {
		connection.APIURL = targetDSN
		connection.Organization = cmd.organization
		connection.TokenSecretRef = cmd.tokenRef
		// DSN on a Vitess environment is the vtgate MySQL endpoint, not the
		// API: the engine queries shards and schema over it, and storage
		// isolation reads it as the database connection it is.
		connection.DSN = cmd.vtgateDSN
	}
	registration := localsetup.Registration{
		Database: cmd.Database, Environment: cmd.Environment, Engine: cmd.Type,
		Connection: connection, Storage: storage,
	}
	if cmd.Integrated {
		cmd.reportProgress("Preparing a separate schemabot database on your server...")
		if err := localsetup.PrepareIntegratedStorage(ctx, manager, registration); err != nil {
			return nil, unregisteredInitError(ctx, cmd.withStorageRemedy(err), initCancelledPreparingStorage)
		}
	} else {
		stateDSN, err := resolveInitConnection(cmd.StorageDSN)
		if err != nil {
			return nil, err
		}
		if err := localsetup.CheckConnection(ctx, storageDialect(cmd.Type), stateDSN); err != nil {
			return nil, unregisteredInitError(ctx, fmt.Errorf("check %s: %w", cmd.StorageDSN, err), initCancelledBeforeRegistration)
		}
	}
	_, err = localsetup.Register(manager, registration)
	if err != nil {
		return nil, cmd.withStorageRemedy(withOtherBuildRemedy(err))
	}
	result, err := cmd.importBaseline(ctx, manager, stage, root, profile, namespaces, exclusions)
	if err != nil {
		return nil, retainedInitError(ctx, err)
	}
	return result, nil
}

// withStorageRemedy words a refusal to register a database whose state
// database is not the runtime's. It says where the runtime keeps its state and
// the flags that either add the database to that runtime or give it a runtime
// of its own, in place of the registration's own wording, which names no next
// step. Any other error is returned as it is.
func (cmd *InitCmd) withStorageRemedy(err error) error {
	differs, ok := errors.AsType[*localsetup.StorageDiffersError](err)
	if !ok {
		return err
	}
	name := cmd.Database
	if _, invalid := localruntime.Directory(name); invalid != nil {
		name = "NAME"
	}
	own := fmt.Sprintf("--runtime %s --profile %s", name, name)
	switch {
	case differs.RuntimeIntegrated && differs.Integrated:
		return fmt.Errorf("runtime %q keeps its state in a schemabot database on another server, and a runtime keeps one state database. "+
			"If %s is on that server, connect with the host and port %s uses, and it joins the runtime. "+
			"Otherwise give it a runtime of its own: add %s", cmd.Runtime, cmd.Database, storageReferenceOrFirst(differs.Reference), own)
	case differs.RuntimeIntegrated:
		return fmt.Errorf("runtime %q keeps its state in the schemabot database on the server %s reaches, and a runtime keeps one state database. "+
			"To add %s to it, pass --integrated with a --dsn on that server. To keep its state elsewhere, add %s",
			cmd.Runtime, storageReferenceOrFirst(differs.Reference), cmd.Database, own)
	case differs.Reference != "":
		return fmt.Errorf("runtime %q keeps its state in the database %s reaches, and a runtime keeps one state database. "+
			"To add %s to it, pass --storage-dsn %s. To keep its state elsewhere, add %s",
			cmd.Runtime, differs.Reference, cmd.Database, differs.Reference, own)
	default:
		return fmt.Errorf("runtime %q keeps its state in another database, and a runtime keeps one state database. "+
			"To keep %s's state elsewhere, add %s", cmd.Runtime, cmd.Database, own)
	}
}

// storageReferenceOrFirst names the runtime's storage connection by its
// reference, or as the first database's connection when the configuration
// holds the connection string itself.
func storageReferenceOrFirst(reference string) string {
	if reference == "" {
		return "the first database's connection"
	}
	return reference
}

// withOtherBuildRemedy adds to a refusal from a runtime on another build the
// command that stops it. init registers this build's configuration
// with the runtime and then starts on it, so both steps need the runtime on
// this build. Any other error is returned as it is.
func withOtherBuildRemedy(err error) error {
	other, ok := errors.AsType[*localruntime.OtherBuildError](err)
	if !ok {
		return err
	}
	return fmt.Errorf("%w. Once no apply is running on it, run `%s`, then run init again", err, localruntime.StopCommand(cliname.Name(), other.ID))
}

func (cmd *InitCmd) importBaseline(ctx context.Context, manager localruntime.Manager, stage, root, profile string, namespaces []string, exclusions client.PlanExclusions) (*initResult, error) {
	cmd.reportProgress("Starting SchemaBot...")
	startupCtx, cancelStartup := context.WithTimeout(ctx, 30*time.Second)
	connection, err := manager.Ensure(startupCtx)
	cancelStartup()
	if err != nil {
		return nil, withOtherBuildRemedy(err)
	}
	client.SetLocalAuth(connection.Token, connection.Endpoint)
	var skipped []skippedTableGroup
	cmd.reportProgress("Reading your live schema...")
	pulled, err := client.CallPullSchemaAPIWithContext(ctx, connection.Endpoint, cmd.Database, cmd.Type, cmd.Environment, client.PullSchemaOptions{Namespaces: namespaces, SkipUnrepresentableTables: true})
	if err != nil {
		return nil, fmt.Errorf("import live schema: %w", err)
	}
	if !cmd.ReuseSchema {
		plan, err := buildOnboardWritePlan(stage, pulled, client.PlanExclusions{}, preservedSettings{})
		if err != nil {
			return nil, err
		}
		if err := plan.write(); err != nil {
			return nil, err
		}
		if _, err := cmd.recordProfile(stage, profile); err != nil {
			return nil, err
		}
		// The written config lists the tables the pull skipped in
		// ignore_tables, so the baseline is verified with them withheld.
		exclusions = plan.exclusions
		skipped = plan.skipped
	} else {
		// The reused config keeps its own ignore_tables, so each table the
		// pull skipped must already be withheld by it. A skipped table the
		// config still manages would be read as dropped by the next plan.
		// The tables are disclosed either way, so a rerun reports them as
		// the first run did.
		skipped, err = pulledSkippedTables(sortedPulledNamespaces(pulled), pulled.Namespaces)
		if err != nil {
			return nil, err
		}
		if err := requireReusedConfigWithholdsSkipped(exclusions, skipped); err != nil {
			return nil, err
		}
	}
	cmd.reportProgress("Checking that your schema files match...")
	// The baseline is verified on every rollout member's plan, the way
	// onboarding verifies it (validateOnboardPlanResult), and like onboarding
	// without the config's drop_tables, since it checks that the files mirror
	// the target.
	baseline, _, err := client.CallPlanAPIWithContext(ctx, connection.Endpoint, cmd.Database, cmd.Type, cmd.Environment, stage, "", 0, exclusions.WithoutDropTables(), false, true)
	if err != nil {
		return nil, fmt.Errorf("verify baseline: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cmd.ReuseSchema && baseline != nil && len(baseline.Errors) == 0 && hasResultChanges(baseline) {
		// The connection is usable even though the desired schema is not a clean baseline.
		// Preserve the files and save the connection so the suggested plan can run.
		if _, err := client.RegisterLocalProfile(profile, cmd.Runtime); err != nil {
			return nil, fmt.Errorf("save connection for reviewing existing schema differences: %w", err)
		}
		return nil, &initSchemaDriftError{message: fmt.Sprintf("your existing schema files differ from the live database. Your edits were preserved. Review them with %s plan -s %s -e %s --profile %s instead of rerunning setup:\n  %s", cliname.Name(), initShellArg(cmd.SchemaDir), initShellArg(cmd.Environment), initShellArg(profile), strings.Join(describeOnboardPlanChanges(baseline), "\n  "))}
	}
	cmd.reportProgress("Saving your schema files and connection...")
	if err := publishVerifiedInitSchema(stage, root, baseline, cmd.Database, cmd.Environment); err != nil {
		return nil, err
	}
	// A reused directory is published only when it matches the verified
	// import exactly, so its config gains the profile after publication.
	previousProfile, err := cmd.saveProfile(root, profile)
	if err != nil {
		return nil, err
	}
	return &initResult{Database: cmd.Database, Environment: cmd.Environment, Profile: profile, SchemaDir: root, PlanID: baseline.PlanID, Tables: pulled.TableCount, Verified: true, SkippedTables: initSkippedTables(skipped), LeftOutIndexes: initLeftOutIndexes(pulled), UnmanagedObjects: initUnmanagedObjects(pulled), PreviousProfile: previousProfile}, nil
}

// saveProfile registers profile in the CLI configuration, then, for a reused
// directory, names it in root's schemabot.yaml. The profile is saved first,
// so the --profile a failed write names already exists. previous is the
// profile a reused file named before.
func (cmd *InitCmd) saveProfile(root, profile string) (previous string, err error) {
	if _, err := client.RegisterLocalProfile(profile, cmd.Runtime); err != nil {
		return "", fmt.Errorf("the verified schema is at %s, but the profile could not be saved (%w). Run init again with the same inputs", root, err)
	}
	if !cmd.ReuseSchema {
		return "", nil
	}
	previous, err = cmd.recordProfile(root, profile)
	if err != nil {
		return "", fmt.Errorf("the verified schema is at %s, but schemabot.yaml could not name profile %s (%w). Pass --profile %s to plan and apply", root, profile, err, profile)
	}
	return previous, nil
}

// recordProfile names profile in dir's schemabot.yaml for a sample project and
// leaves any other project's file alone. A sample belongs to the machine that
// runs it, so its directory names the profile that reaches it. A real
// project's schemabot.yaml is committed and shared, and another machine has no
// profile by that name. previous is the profile a reused file named before.
func (cmd *InitCmd) recordProfile(dir, profile string) (previous string, err error) {
	if !cmd.Sample {
		return "", nil
	}
	return recordInitProfile(dir, profile)
}

// nextPlanProfile is the profile the plan init prints would select without
// --profile, in plan's order: SCHEMABOT_PROFILE, then the profile dir's
// schemabot.yaml names, then the default profile. A sample's schemabot.yaml
// names saved, the profile init just registered. Any other project's file is
// read as init left it, since a reused file can still name a profile.
func (cmd *InitCmd) nextPlanProfile(dir, saved string) (string, error) {
	project := &CLIConfig{Profile: saved}
	if !cmd.Sample {
		loaded, err := LoadCLIConfig(dir)
		if err != nil {
			return "", fmt.Errorf("load schemabot.yaml after initialization: %w", err)
		}
		project = loaded
	}
	if selected, _ := projectProfile("", project); selected != "" {
		return selected, nil
	}
	cfg, err := client.LoadConfig()
	if err != nil {
		return "", fmt.Errorf("load CLI configuration after initialization: %w", err)
	}
	if cfg.DefaultProfile == "" {
		return "default", nil
	}
	return cfg.DefaultProfile, nil
}

// Only a stored, unchanged baseline authorizes publication of imported files.
func publishVerifiedInitSchema(stage, root string, baseline *apitypes.PlanResponse, database, environment string) error {
	if err := validateOnboardPlanResult(baseline, database, environment); err != nil {
		return err
	}
	if baseline.PlanID == "" {
		return fmt.Errorf("baseline verification returned no stored plan")
	}
	return publishInitSchema(stage, root)
}

// Reuse only an exact prior result. Never merge imported files into a user's
// edited desired state or silently remove files outside the imported scope.
func publishInitSchema(stage, root string) error {
	return publishInitSchemaWithRename(stage, root, renameInitSchema)
}

func publishInitSchemaWithRename(stage, root string, rename func(string, string) error) error {
	publishErr := rename(stage, root)
	if publishErr == nil {
		return nil
	}
	if !errors.Is(publishErr, fs.ErrExist) {
		return fmt.Errorf("publish schema directory without replacing existing files: %w", publishErr)
	}
	if info, err := os.Lstat(root); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("schema import cannot reuse symlinks: %s", root)
	}
	// Removing a directory with rmdir can only succeed while it is empty.
	// A concurrent file creation or symlink replacement fails closed; the
	// subsequent no-replace rename also preserves a concurrently created target.
	if entries, err := os.ReadDir(root); err == nil && len(entries) == 0 {
		if err := removeEmptyInitDir(root); err != nil {
			return fmt.Errorf("schema directory changed before publication: %w", err)
		}
		if err := rename(stage, root); err != nil {
			return fmt.Errorf("publish schema directory %q after removing empty destination: %w", root, err)
		}
		return nil
	}
	existing, err := initSchemaSnapshot(root)
	if err != nil {
		return fmt.Errorf("publish schema directory (%w): %w", publishErr, err)
	}
	proposed, err := initSchemaSnapshot(stage)
	if err != nil {
		return fmt.Errorf("the verified import could not be compared with the existing files (%w). Existing files were preserved", err)
	}
	if !reflect.DeepEqual(existing, proposed) {
		return fmt.Errorf("schema directory %s differs from the verified import. Existing files were preserved", root)
	}
	return nil
}

const initSnapshotMaxBytes = 64 << 20
const initSnapshotMaxEntries = 10000

func initSchemaSnapshot(root string) (map[string]string, error) {
	result := make(map[string]string)
	remaining := int64(initSnapshotMaxBytes)
	entries := 0
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		entries++
		if entries > initSnapshotMaxEntries {
			return fmt.Errorf("schema directory exceeds %d entries. Choose a dedicated schema directory", initSnapshotMaxEntries)
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("schema import cannot reuse symlinks: %s", path)
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("schema import requires regular files: %s", path)
		}
		if filepath.Ext(relative) != ".sql" && filepath.Base(relative) != "schemabot.yaml" && filepath.Base(relative) != "vschema.json" {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("inspect schema file: %w", err)
		}
		if info.Size() > remaining {
			return fmt.Errorf("schema directory exceeds %d bytes. Choose a dedicated schema directory", initSnapshotMaxBytes)
		}
		f, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("open schema file: %w", err)
		}
		data, readErr := io.ReadAll(io.LimitReader(f, remaining+1))
		closeErr := f.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			return fmt.Errorf("read schema file: %w", err)
		}
		if int64(len(data)) > remaining {
			return fmt.Errorf("schema directory exceeds %d bytes. Choose a dedicated schema directory", initSnapshotMaxBytes)
		}
		remaining -= int64(len(data))
		result[relative] = string(data)
		return nil
	})
	return result, err
}

func (cmd *InitCmd) reportProgress(message string) {
	if cmd.progress != nil {
		cmd.progress(message)
	}
}

type initSchemaDriftError struct{ message string }

func (err *initSchemaDriftError) Error() string { return err.message }

func retainedInitError(ctx context.Context, err error) error {
	var drift *initSchemaDriftError
	if errors.As(err, &drift) {
		return err
	}
	if initStoppedByOperator(ctx, err) {
		return initInterrupted(ctx, fmt.Sprintf(initCancelledAfterRegistration, cliname.Name()))
	}
	return fmt.Errorf("initialization did not finish (%w). Runtime registration is retained for retry. Run `%s init` again with the same flags or answers to finish it", err, cliname.Name())
}

// The notices an init the operator stopped prints before it exits with the
// interrupt status. Each says what the stop left behind at the step it landed
// on. A %s is the CLI's own name, filled in when the notice is built.
const (
	// Stopped on a screen that asks for the setup's inputs, before any of them
	// was acted on.
	initCancelledNothingChanged = "Setup cancelled. Nothing was changed."
	// Stopped during a connection check, which only reads.
	initCancelledBeforeRegistration = "Setup cancelled before the runtime was registered. Run `%s init` again to retry."
	// Stopped while the integrated state database was being created. Whether
	// the creation finished is not known here, and a retry answers it: it
	// creates the database, or refuses one that exists and says how to connect
	// to it instead.
	initCancelledPreparingStorage = "Setup cancelled while preparing the schemabot database on your server. The runtime was not registered. Run `%s init` again: it finishes the setup, or says how to continue if the database was already created."
	// Stopped once the runtime was registered.
	initCancelledAfterRegistration = "Setup cancelled. Runtime registration is retained for retry. Run `%s init` again with the same flags or answers to finish it."
)

// initStoppedByOperator reports whether err is the operator stopping the
// setup: their signal, or the cancel key of the setup display. The display
// also cancels a setup it can no longer show, and that is the display failing,
// not the operator stopping it.
func initStoppedByOperator(ctx context.Context, err error) bool {
	return endedByInterrupt(ctx, err) && !errors.Is(context.Cause(ctx), errInitDisplayClosed)
}

// unregisteredInitError is the error of a setup step that ran before the
// runtime was registered: the interrupt with notice when the operator stopped
// the setup during it, and otherwise the failure the step reported.
func unregisteredInitError(ctx context.Context, failure error, notice string) error {
	if initStoppedByOperator(ctx, failure) {
		return initInterrupted(ctx, fmt.Sprintf(notice, cliname.Name()))
	}
	return failure
}

// initInterruptedError is an init the operator stopped: the interrupt status,
// and a notice saying what the stop left behind. The notice waits for
// initStopped to print it, because the setup display may still be drawing when
// the stop is detected, and a line written under it would be drawn over.
type initInterruptedError struct {
	notice string
	status error
}

func (e *initInterruptedError) Error() string { return e.status.Error() }
func (e *initInterruptedError) Unwrap() error { return e.status }

func initInterrupted(ctx context.Context, notice string) error {
	return &initInterruptedError{notice: notice, status: interrupted(ctx)}
}

// initCancelled is an init the operator ended with the cancel key of one of
// its own screens. No signal arrived, so there is no cancellation to carry,
// and the interrupt status is all it reports.
func initCancelled(notice string) error {
	return &initInterruptedError{notice: notice, status: &ExitCodeError{Code: ExitInterrupted, Err: ErrSilent}}
}

// initStopped prints the notice of an init the operator stopped and returns
// the interrupt status for it, or nil for any other error. Run calls it once
// the setup display has closed, and ahead of --json error reporting: a stopped
// init is not a failure to report as one.
func initStopped(err error) error {
	var stopped *initInterruptedError
	if !errors.As(err, &stopped) {
		return nil
	}
	fmt.Fprintln(os.Stderr, stopped.notice)
	return stopped.status
}

// A configured sample default is useful for plan/apply, but must not capture
// onboarding for a different runtime. Explicit profile selections still win.
func initProfileName(cfg *client.Config, flag, runtime string) string {
	selection := client.ResolveProfile(cfg, flag)
	existing := cfg.Profiles[selection.Name]
	if !selection.Explicit() && strings.HasPrefix(existing.LocalRuntime, localdemo.NamePrefix) && existing.LocalRuntime != runtime {
		return runtime
	}
	return selection.Name
}

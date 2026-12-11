//go:build !integration && !e2e

package commands

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/e2eutil"
	"github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/ui"
)

func TestLoadCLIConfig_RejectsEnvironments(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\nenvironments:\n  - staging\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "users.sql"), []byte("CREATE TABLE users (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY);"), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), "field environments not found")
}

func TestLoadCLIConfig_WithoutEnvironments(t *testing.T) {
	dir := e2eutil.WriteSchemaDir(t, "testapp", "mysql", map[string]string{
		"users.sql": "CREATE TABLE users (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY);",
	})

	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)

	assert.Equal(t, "testapp", cfg.Database)
	assert.Equal(t, "mysql", cfg.Type)
}

// TestLoadCLIConfig_CanonicalizesIdentityKeys covers a schemabot.yaml that
// spells the database and dialect in mixed case: the CLI must name the same
// canonical identity the server stores so plan, lock, and apply requests
// address the configured database rather than an unknown one.
func TestLoadCLIConfig_CanonicalizesIdentityKeys(t *testing.T) {
	dir := t.TempDir()
	content := "database: Payments\ntype: Postgres\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)

	assert.Equal(t, "payments", cfg.Database)
	assert.Equal(t, "postgres", cfg.Type)
}

func TestLoadCLIConfig_RejectsDeployment(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\ndeployment: us-west\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "users.sql"), []byte("CREATE TABLE users (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY);"), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), "field deployment not found")
}

func TestApplyChangeCountsSummary(t *testing.T) {
	tables := []templates.TableProgress{
		{ChangeType: "CREATE"},
		{ChangeType: "CHANGE_TYPE_CREATE"},
		{ChangeType: "ALTER"},
		{ChangeType: "DROP"},
		{ChangeType: "DROP"},
		{ChangeType: "VSCHEMA_UPDATE"},
		{ChangeType: "CHANGE_TYPE_VSCHEMA"},
	}

	assert.Equal(t, "Changes: 2 created, 1 altered, 2 dropped, 2 VSchema updates.", countTableProgressChanges(tables).summary())
}

// Index builds and drops are counted in their own clauses whether the change
// type arrives in the REST form or the proto form, so an apply that only ran
// index work does not complete with an empty summary and a table that also
// gained an index is not counted as altered twice.
func TestApplyChangeCountsSummaryNamesIndexWork(t *testing.T) {
	tables := []templates.TableProgress{
		{TableName: "orders", ChangeType: "alter"},
		{TableName: "orders", ChangeType: "create_index"},
		{TableName: "events", ChangeType: "CHANGE_TYPE_CREATE_INDEX"},
		{TableName: "orders", ChangeType: "CHANGE_TYPE_DROP_INDEX"},
	}

	assert.Equal(t, "Changes: 1 altered, 2 indexes created, 1 index dropped.", countTableProgressChanges(tables).summary())
	assert.Equal(t, "Changes: 1 index created.", countTableProgressChanges(tables[2:3]).summary())
}

// A change type outside the named buckets — a DDL kind the counter does not
// name, or an empty one the producer could not map — is reported as other DDL
// rather than dropped, and the clause sits between the typed counts and the
// VSchema clause so the typed counts never read as the whole apply.
func TestApplyChangeCountsSummaryNamesOtherDDL(t *testing.T) {
	tables := []templates.TableProgress{
		{TableName: "orders", ChangeType: "alter"},
		{TableName: "orders", ChangeType: "rename"},
		{TableName: "events", ChangeType: ""},
		{ChangeType: "vschema_update"},
	}

	assert.Equal(t, "Changes: 1 altered, 2 other DDL statements, 1 VSchema update.", countTableProgressChanges(tables).summary())
	assert.Equal(t, "Changes: 1 other DDL statement.", countTableProgressChanges(tables[1:2]).summary())
}

// TestApplyChangeCountsSummaryNamesEveryDDLKind walks the DDL statement
// vocabulary and pins that a task of every kind appears in the completion
// summary, so a kind without a named bucket is still reported instead of
// leaving an apply that ran it with an empty or short Changes clause.
func TestApplyChangeCountsSummaryNamesEveryDDLKind(t *testing.T) {
	for st := range ddl.StatementType(64) {
		if !st.IsDDL() {
			continue
		}
		op := ddl.StatementTypeToOp(st)
		t.Run(fmt.Sprintf("%d_%s", int(st), op), func(t *testing.T) {
			tables := []templates.TableProgress{{TableName: "orders", ChangeType: op}}
			assert.NotEmpty(t, countTableProgressChanges(tables).summary(), "a %q task is missing from the completion summary", op)
		})
	}
}

// Every DDL kind the plan summary counts in a named bucket has a named bucket
// in the completion summary too, so a change the plan announced as, say, "1
// type to alter" is never reported back as other DDL once it has run.
func TestApplyChangeCountsSummaryNamesWhatThePlanSummaryNames(t *testing.T) {
	for st := range ddl.StatementType(64) {
		if !st.IsDDL() {
			continue
		}
		op := ddl.StatementTypeToOp(st)
		var planned ui.PlanCounts
		planned.AddTable("app", op, "orders")
		if planned.Other > 0 {
			continue
		}
		t.Run(fmt.Sprintf("%d_%s", int(st), op), func(t *testing.T) {
			counts := countTableProgressChanges([]templates.TableProgress{{TableName: "orders", ChangeType: op}})
			assert.Zero(t, counts.other, "the plan summary names a %q change, but the completion summary calls it other DDL: %s", op, counts.summary())
		})
	}
}

// An enum type's label addition and a type create read as types, alongside
// the tables, as the plan announced them.
func TestApplyChangeCountsSummaryNamesTypes(t *testing.T) {
	tables := []templates.TableProgress{
		{TableName: "bb_tier", ChangeType: "alter_type"},
		{TableName: "bb_ord", ChangeType: "alter"},
		{TableName: "bb_ord10", ChangeType: "create"},
		{TableName: "bb_state", ChangeType: "CHANGE_TYPE_CREATE_TYPE"},
	}

	assert.Equal(t, "Changes: 1 created, 1 altered, 1 type created, 1 type altered.", countTableProgressChanges(tables).summary())
}

// A type that gains two labels runs one task per label, and counts as one
// type altered on every completion path, as the plan counts it. The same
// type name in another namespace is another type.
func TestApplyChangeCountsSummaryCountsATypeOnce(t *testing.T) {
	tables := []templates.TableProgress{
		{Namespace: "app", TableName: "bb_tier", ChangeType: "alter_type", DDL: "ALTER TYPE app.bb_tier ADD VALUE 'team'"},
		{Namespace: "app", TableName: "bb_tier", ChangeType: "alter_type", DDL: "ALTER TYPE app.bb_tier ADD VALUE 'org'"},
		{Namespace: "billing", TableName: "bb_tier", ChangeType: "CHANGE_TYPE_ALTER_TYPE", DDL: "ALTER TYPE billing.bb_tier ADD VALUE 'team'"},
	}
	responses := []*apitypes.TableProgressResponse{
		{Keyspace: "app", TableName: "bb_tier", ChangeType: "alter_type"},
		{Keyspace: "app", TableName: "bb_tier", ChangeType: "alter_type"},
	}

	assert.Equal(t, "Changes: 2 types altered.", countTableProgressChanges(tables).summary())
	assert.Equal(t, "Changes: 2 types altered.", countRolloutTableChanges(tables).summary())
	assert.Equal(t, "Changes: 1 type altered.", countProgressResponseChanges(responses).summary())
}

func TestApplyChangeCountsSummaryVSchemaOnly(t *testing.T) {
	tables := []templates.TableProgress{{ChangeType: "vschema_update"}}

	assert.Equal(t, "Changes: 1 VSchema update.", countTableProgressChanges(tables).summary())
}

func TestApplyChangeCountsSummaryEmpty(t *testing.T) {
	assert.Empty(t, countTableProgressChanges(nil).summary())
}

func TestLoadCLIConfig_ParsesIgnoreNamespaces(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: vitess\nignore_namespaces:\n  - local_fixtures\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)
	assert.Equal(t, []string{"local_fixtures"}, cfg.IgnoreNamespaces)
}

func TestLoadCLIConfig_RejectsIgnoreNamespacePaths(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: vitess\nignore_namespaces:\n  - schema/local_fixtures\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), "not a path")
}

func TestLoadCLIConfig_ParsesIgnoreTables(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\nignore_tables:\n  - flyway_schema_history\n  - legacy_audit_log\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)
	assert.Equal(t, []string{"flyway_schema_history", "legacy_audit_log"}, cfg.IgnoreTables)
	assert.Equal(t, []string{"flyway_schema_history", "legacy_audit_log"}, cfg.PlanExclusions().Tables)
	assert.Nil(t, cfg.PlanExclusions().Namespaces)
}

// drop_tables travels to the plan request with the exclusions read from the
// same file, entry by entry as written.
func TestLoadCLIConfig_ParsesDropTables(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\ndrop_tables:\n  - _jobs_old\n  - jobs_archive_2023\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)
	assert.Equal(t, []string{"_jobs_old", "jobs_archive_2023"}, cfg.PlanExclusions().DropTables)
	assert.Nil(t, cfg.PlanExclusions().Tables, "a drop is not an exclusion")
}

// A drop_tables entry is one exact table name, so a pattern is refused where
// the config is read rather than dropping a table nobody named.
func TestLoadCLIConfig_RejectsDropTablesPattern(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\ndrop_tables:\n  - '/^_.*_old$/'\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), `schemabot.yaml: drop_tables entry "/^_.*_old$/" must be an exact table name`)
}

// plan and apply read a schemabot.yaml that carries an agent policy, and
// refuse one an agent could misread, as the server does.
func TestLoadCLIConfig_ReadsAndValidatesTheAgentPolicy(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\nagents:\n  apply:\n    environments:\n      - staging\n    when:\n      - approved\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)
	require.NotNil(t, cfg.Agents)
	require.NotNil(t, cfg.Agents.Apply)
	assert.Equal(t, []string{"staging"}, cfg.Agents.Apply.Environments)
	assert.Equal(t, []string{"approved"}, cfg.Agents.Apply.When)

	content = "database: mydb\ntype: mysql\nagents:\n  apply:\n    environments:\n      - staging\n    when:\n      - reviewed\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err = LoadCLIConfig(dir)
	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), `schemabot.yaml: agents.apply.when has unknown condition "reviewed". Use approved or checks_passed`)
}

func TestLoadCLIConfig_RejectsIgnoreTablePaths(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\nignore_tables:\n  - app/flyway_schema_history\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), "not a path")
}

// A pattern entry is read as written and travels to the plan request
// unresolved: only the target's catalog says which tables it matches.
func TestLoadCLIConfig_ParsesIgnoreTablePatterns(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\nignore_tables:\n  - legacy_audit_log\n  - '/^relay_\\d+_feed$/'\n  - /^relay_[0-9]+_cursor$/\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)
	assert.Equal(t, []string{"legacy_audit_log", `/^relay_\d+_feed$/`, `/^relay_[0-9]+_cursor$/`}, cfg.PlanExclusions().Tables,
		"quoted or not, as the docs show it")
}

func TestLoadCLIConfig_RejectsInvalidIgnoreTablePattern(t *testing.T) {
	dir := t.TempDir()
	content := "database: mydb\ntype: mysql\nignore_tables:\n  - '/^relay_(\\d+_feed$/'\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte(content), 0644))

	cfg, err := LoadCLIConfig(dir)
	require.Error(t, err)
	assert.Nil(t, cfg)
	assert.Contains(t, err.Error(), `schemabot.yaml: ignore_tables entry "/^relay_(\d+_feed$/" is not a valid regular expression`)
}

// apply and rollback list the errors of a plan they refuse. A plan error can
// quote the schema files, which whoever opened the PR wrote, so the listed
// errors reach the operator's terminal with their control runes removed and
// keep their line breaks.
func TestPlanErrorsRefusalDropsTerminalEscapes(t *testing.T) {
	var err error
	out := captureStdout(func() {
		err = planErrorsRefusal("rollback plan", []string{"orders: near 'x\x1b]8;;evil\x07" + terminalAttack + "'\n  line 2"}, OutputFormatLog)
	})
	require.EqualError(t, err, "rollback plan has errors")
	assert.Equal(t, "Errors:\n  - orders: near 'x]8;;evil"+terminalAttackCleaned+"'\n  line 2\n", out)
}

// An error a --json command already wrote inside its response reads as
// silent, so main adds no second JSON document, yet it tells main to write
// its sentence on stderr and keeps the exit status of the error it wraps.
func TestReportedInJSONResponse(t *testing.T) {
	require.NoError(t, reportedInJSONResponse(nil))

	err := reportedInJSONResponse(&ExitCodeError{Code: 3, Err: errors.New("refusing to converge storage schema")})
	require.ErrorIs(t, err, ErrSilent)
	assert.Equal(t, "refusing to converge storage schema", err.Error())
	var inResponse interface{ InJSONResponse() bool }
	require.ErrorAs(t, err, &inResponse)
	assert.True(t, inResponse.InJSONResponse())
	assert.Equal(t, 3, ExitCodeFor(err))
}

// A directory's schemabot.yaml picks the profile only when neither --profile
// nor SCHEMABOT_PROFILE does, and the command says when it came from there.
func TestProjectProfilePrecedence(t *testing.T) {
	cfg := &CLIConfig{Profile: "petstore"}
	t.Setenv("SCHEMABOT_PROFILE", "")
	name, fromConfig := projectProfile("", cfg)
	assert.Equal(t, "petstore", name)
	assert.True(t, fromConfig)
	name, fromConfig = projectProfile("staging", cfg)
	assert.Equal(t, "staging", name)
	assert.False(t, fromConfig)
	t.Setenv("SCHEMABOT_PROFILE", "shared")
	name, fromConfig = projectProfile("", cfg)
	assert.Equal(t, "shared", name)
	assert.False(t, fromConfig)
	t.Setenv("SCHEMABOT_PROFILE", "")
	name, fromConfig = projectProfile("", &CLIConfig{})
	assert.Empty(t, name)
	assert.False(t, fromConfig)
}

func TestLoadCLIConfigReadsProfile(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: app\ntype: postgres\nprofile: petstore\n"), 0600))
	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)
	assert.Equal(t, "petstore", cfg.Profile)
}

// The plan names a schemabot.yaml profile only when it is not the one a bare
// invocation would select anyway, and never a local runtime's, whose name is
// generated.
func TestWriteProjectProfileNamesOnlyANonDefaultProfile(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SCHEMABOT_PROFILE", "")
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".schemabot"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".schemabot", "config.yaml"), []byte("default_profile: petstore\nprofiles:\n  petstore:\n    endpoint: http://localhost:13370\n  local:\n    endpoint: http://localhost:13371\n  shop-1a2b3c:\n    local_runtime: shop-1a2b3c\n"), 0600))

	var out strings.Builder
	writeProjectProfile(&out, "petstore")
	assert.Empty(t, out.String())
	writeProjectProfile(&out, "shop-1a2b3c")
	assert.Empty(t, out.String())
	writeProjectProfile(&out, "local")
	assert.Equal(t, "Profile: local (from schemabot.yaml)\n\n", out.String())
}

// The CLI and the server read the same schemabot.yaml, and the server rejects
// a key it does not declare. A key the CLI declares without a server field
// would fail every pull request plan of a repository whose file carries it.
func TestEveryCLIConfigKeyIsAcceptedByTheServerConfig(t *testing.T) {
	serverKeys := yamlKeys(reflect.TypeFor[github.SchemabotConfig]())
	cliKeys := yamlKeys(reflect.TypeFor[CLIConfig]())
	require.NotEmpty(t, cliKeys)
	for key := range cliKeys {
		assert.Contains(t, serverKeys, key, "schemabot.yaml key %q is declared by the CLI but not by the server's github.SchemabotConfig, so the server rejects a file that carries it", key)
	}
}

// yamlKeys returns the yaml keys a struct type declares, leaving out the
// fields yaml does not read.
func yamlKeys(typ reflect.Type) map[string]bool {
	keys := make(map[string]bool)
	for field := range typ.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name == "-" || !field.IsExported() {
			continue
		}
		if name == "" {
			name = strings.ToLower(field.Name)
		}
		keys[name] = true
	}
	return keys
}

// A schemabot.yaml that names a profile this machine's CLI configuration does
// not have stops the command. Falling back to the default profile would send
// the plan to whatever database that profile reaches, which is not the one the
// directory was set up for. The error names the profile and the file, and says
// how to continue. A profile chosen by --profile or SCHEMABOT_PROFILE is
// looked up later, by the code that resolves it, so it is not this check's.
func TestApplyProjectProfileFailsClosedForAProfileThisMachineLacks(t *testing.T) {
	useCLIProfiles(t, "default_profile: petstore\nprofiles:\n  petstore:\n    endpoint: http://localhost:13370\n")
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: shop\ntype: postgres\nprofile: schemabot-sample-other\n"), 0600))
	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)

	g := &Globals{}
	fromProject, err := g.applyProjectProfile(cfg)
	require.Error(t, err)
	assert.False(t, fromProject)
	assert.Empty(t, g.Profile, "the default profile must not stand in for the one the directory names")
	assert.False(t, g.ProfileFromProject)
	configPath := filepath.Join(dir, "schemabot.yaml")
	assert.Contains(t, err.Error(), `profile "schemabot-sample-other"`)
	assert.Contains(t, err.Error(), configPath)
	assert.Contains(t, err.Error(), "Pass --profile to use one you have, or rerun `schemabot init --sample --type postgres -s "+dir+"` to set up the sample here")

	err = (&Globals{}).SelectProjectProfile(dir)
	require.ErrorContains(t, err, `profile "schemabot-sample-other"`)

	flagged := &Globals{Profile: "petstore"}
	fromProject, err = flagged.applyProjectProfile(cfg)
	require.NoError(t, err)
	assert.False(t, fromProject)
	assert.Equal(t, "petstore", flagged.Profile)

	t.Setenv("SCHEMABOT_PROFILE", "petstore")
	fromEnv := &Globals{}
	fromProject, err = fromEnv.applyProjectProfile(cfg)
	require.NoError(t, err)
	assert.False(t, fromProject)
	assert.Equal(t, "petstore", fromEnv.Profile)
}

// An explicit --endpoint or SCHEMABOT_ENDPOINT names the server, so a
// schemabot.yaml profile this machine lacks does not stop the command, and the
// missing profile is not selected. A profile the machine has is still
// selected.
func TestApplyProjectProfileLetsAnExplicitEndpointPastAMissingProfile(t *testing.T) {
	useCLIProfiles(t, "default_profile: petstore\nprofiles:\n  petstore:\n    endpoint: http://localhost:13370\n")
	t.Setenv("SCHEMABOT_ENDPOINT", "")
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: shop\ntype: postgres\nprofile: schemabot-sample-other\n"), 0600))
	cfg, err := LoadCLIConfig(dir)
	require.NoError(t, err)

	flagged := &Globals{Endpoint: "http://localhost:14000"}
	fromProject, err := flagged.applyProjectProfile(cfg)
	require.NoError(t, err)
	assert.False(t, fromProject)
	assert.Empty(t, flagged.Profile, "the missing profile is not selected")
	assert.False(t, flagged.ProfileFromProject)

	t.Setenv("SCHEMABOT_ENDPOINT", "http://localhost:14000")
	fromEnv := &Globals{}
	fromProject, err = fromEnv.applyProjectProfile(cfg)
	require.NoError(t, err)
	assert.False(t, fromProject)
	assert.Empty(t, fromEnv.Profile)
}

// A profile the directory names and the CLI configuration has is selected,
// ahead of the configured default.
func TestApplyProjectProfileSelectsANamedProfileThisMachineHas(t *testing.T) {
	useCLIProfiles(t, "default_profile: petstore\nprofiles:\n  petstore:\n    endpoint: http://localhost:13370\n  schemabot-sample-other:\n    endpoint: http://localhost:13371\n")
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: shop\ntype: mysql\nprofile: schemabot-sample-other\n"), 0600))
	g := &Globals{}
	require.NoError(t, g.SelectProjectProfile(dir))
	assert.Equal(t, "schemabot-sample-other", g.Profile)
	assert.True(t, g.ProfileFromProject)
}

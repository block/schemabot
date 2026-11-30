//go:build integration

package localruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	runtimehost "github.com/block/schemabot/pkg/localruntime"
	"github.com/block/schemabot/pkg/localsetup"
)

// Initialization runs the installed CLI, creates its own private runtime and
// profile, and verifies imported files on each supported native engine.
func TestInitEngines(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "schemabot")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), runtimeDeadline)
	defer cancelBuild()
	output, err := exec.CommandContext(buildCtx, "go", "build", "-o", binary, "../../pkg/cmd").CombinedOutput()
	require.NoError(t, err, string(output))
	for _, setup := range []struct {
		engine     string
		integrated bool
	}{{"mysql", false}, {"postgres", false}, {"mysql", true}, {"postgres", true}} {
		engine := setup.engine
		t.Run(fmt.Sprintf("%s/integrated=%t", engine, setup.integrated), func(t *testing.T) {
			storageDSN, targetDSN, db := supervisorDatabase(t, engine)
			execSQL(t, db, "CREATE TABLE widgets (id bigint NOT NULL PRIMARY KEY, name text NOT NULL)")
			execSQL(t, db, "INSERT INTO widgets VALUES (1, 'keep me')")
			home := t.TempDir()
			root := filepath.Join(t.TempDir(), "nested", "schema")
			namespace := "app"
			if engine == "postgres" {
				namespace = "public"
			}
			require.NoError(t, localsetup.CheckConnection(t.Context(), engine, targetDSN))
			discovered, err := localsetup.DiscoverNamespaces(t.Context(), engine, targetDSN)
			require.NoError(t, err)
			require.Equal(t, []string{namespace}, discovered)
			if engine == "postgres" {
				execSQL(t, db, "CREATE SCHEMA analytics")
				discovered, err = localsetup.DiscoverNamespaces(t.Context(), engine, targetDSN)
				require.NoError(t, err)
				require.Contains(t, discovered, "analytics")
			}
			manager := runtimehost.Manager{Dir: filepath.Join(home, ".schemabot", "runtimes", "local"), Binary: binary, Version: "dev"}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), runtimeDeadline)
				defer cancel()
				assert.NoError(t, manager.Stop(ctx))
			})
			run := func(args ...string) ([]byte, error) {
				ctx, cancel := context.WithTimeout(t.Context(), runtimeDeadline)
				defer cancel()
				cmd := exec.CommandContext(ctx, binary, args...)
				cmd.Env = append(os.Environ(), "HOME="+home, "SCHEMABOT_ENDPOINT=", "SCHEMABOT_TOKEN=", "SCHEMABOT_PROFILE=", "INIT_TARGET="+targetDSN, "INIT_STORAGE="+storageDSN)
				return cmd.CombinedOutput()
			}
			missingOutput, missingErr := run("init", "--non-interactive", "--json")
			require.Error(t, missingErr)
			var missing struct {
				Error struct {
					Code    string `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
				Missing []string `json:"missing"`
			}
			require.NoError(t, json.Unmarshal(missingOutput, &missing))
			require.Equal(t, "missing_inputs", missing.Error.Code)
			require.Contains(t, missing.Missing, "database")
			args := []string{"init", "--database", "app", "--environment", "development", "--type", engine, "--dsn", "env:INIT_TARGET", "--storage-dsn", "env:INIT_STORAGE", "--schema-dir", root, "--namespace", namespace, "--profile", "project", "--json"}
			if setup.integrated {
				// A wizard-entered connection persists as a file reference and
				// must work for later commands and repeated initialization too.
				connectionFile := filepath.Join(t.TempDir(), "connection.dsn")
				require.NoError(t, os.WriteFile(connectionFile, []byte(targetDSN), 0600))
				args[slices.Index(args, "--dsn")+1] = "file:" + connectionFile
				i := slices.Index(args, "--storage-dsn")
				args = append(args[:i], append([]string{"--integrated"}, args[i+2:]...)...)
			}
			// A fresh installation works with the normal default profile too.
			defaultArgs := slices.Clone(args)
			profileIndex := slices.Index(defaultArgs, "--profile")
			defaultArgs = append(defaultArgs[:profileIndex], defaultArgs[profileIndex+2:]...)
			if setup.integrated {
				execSQL(t, db, "CREATE DATABASE schemabot")
				out, err := run(defaultArgs...)
				require.Error(t, err, string(out))
				require.Contains(t, string(out), "already exists")
				require.NoFileExists(t, filepath.Join(manager.Dir, "runtime.yaml"))
				execSQL(t, db, "DROP DATABASE schemabot")
			}
			output, err := run(defaultArgs...)
			require.NoError(t, err, string(output))
			output, err = run("databases")
			require.NoError(t, err, string(output))
			require.Contains(t, string(output), "app")
			// The schema directory names the profile init saved. Reusing it
			// under another profile replaces that name and says which one it
			// replaced, once.
			cliConfig, err := os.ReadFile(filepath.Join(root, "schemabot.yaml"))
			require.NoError(t, err)
			require.Contains(t, string(cliConfig), "profile: default\n")
			for _, replaced := range []string{"default", ""} {
				output, err := run(args...)
				require.NoError(t, err, string(output))
				var result struct {
					Verified        bool   `json:"verified"`
					PlanID          string `json:"plan_id"`
					Tables          int    `json:"tables"`
					PreviousProfile string `json:"previous_profile"`
				}
				require.NoError(t, json.Unmarshal(output, &result), string(output))
				require.True(t, result.Verified)
				require.NotEmpty(t, result.PlanID)
				require.Equal(t, 1, result.Tables)
				require.Equal(t, replaced, result.PreviousProfile)
			}
			cliConfig, err = os.ReadFile(filepath.Join(root, "schemabot.yaml"))
			require.NoError(t, err)
			require.Contains(t, string(cliConfig), "profile: project\n")
			// A plan in that directory uses the profile it names, and says so.
			output, err = run("plan", "-e", "development", "-s", root)
			require.NoError(t, err, string(output))
			require.Contains(t, string(output), "Profile: project (from schemabot.yaml)")
			output, err = run("plan", "-e", "development", "-s", root, "--json")
			require.NoError(t, err, string(output))
			var plans map[string]apitypes.PlanResponse
			require.NoError(t, json.Unmarshal(output, &plans), string(output))
			require.Empty(t, plans["development"].Changes)
			require.NoError(t, os.WriteFile(filepath.Join(root, namespace, "notes.sql"), []byte("CREATE TABLE notes (id bigint NOT NULL PRIMARY KEY);"), 0600))
			output, err = run("plan", "-e", "development", "-s", root, "--json")
			require.NoError(t, err, string(output))
			require.NoError(t, json.Unmarshal(output, &plans), string(output))
			require.NotEmpty(t, plans["development"].Changes)
			// A rejected import never publishes a schema directory.
			rejectedRoot := filepath.Join(t.TempDir(), "schema")
			rejectedArgs := slices.Clone(args)
			rejectedArgs[slices.Index(rejectedArgs, "--schema-dir")+1] = rejectedRoot
			rejectedArgs[slices.Index(rejectedArgs, "--namespace")+1] = "missing_namespace"
			output, err = run(rejectedArgs...)
			require.Error(t, err, string(output))
			_, err = os.Stat(rejectedRoot)
			require.True(t, os.IsNotExist(err))
			config, err := os.ReadFile(filepath.Join(manager.Dir, "runtime.yaml"))
			require.NoError(t, err)
			require.Contains(t, string(config), args[slices.Index(args, "--dsn")+1])
			require.NotContains(t, string(config), targetDSN)
			schemaPath := filepath.Join(root, namespace, "widgets.sql")
			schema, err := os.ReadFile(schemaPath)
			require.NoError(t, err)
			edited := []byte(string(schema) + "\n-- keep my edit\n")
			require.NoError(t, os.WriteFile(schemaPath, edited, 0600))
			// Simulate a checkout with existing desired files but no saved CLI profile.
			require.NoError(t, os.Remove(filepath.Join(home, ".schemabot", "config.yaml")))
			output, err = run(args...)
			require.Error(t, err, string(output))
			require.Contains(t, string(output), "your existing schema files differ from the live database")
			require.NotContains(t, string(output), "retained for retry")
			require.Contains(t, string(output), "--profile project")
			output, err = run("plan", "--profile", "project", "-e", "development", "-s", root, "--json")
			require.NoError(t, err, string(output))
			var driftPlans map[string]apitypes.PlanResponse
			require.NoError(t, json.Unmarshal(output, &driftPlans))
			driftPlan := driftPlans["development"]
			require.True(t, driftPlan.HasChanges())
			after, err := os.ReadFile(schemaPath)
			require.NoError(t, err)
			require.Equal(t, edited, after)
			// Existing schema files are verified automatically, preserving harmless comments.
			// Reuse must reject a real difference without changing the user's files.
			output, err = run(append(slices.Clone(args), "--reuse-schema")...)
			require.Error(t, err, string(output))
			require.Contains(t, string(output), "your existing schema files differ from the live database")
			require.FileExists(t, filepath.Join(root, namespace, "notes.sql"))
			// Explicit reuse accepts harmless formatting/comments without replacing files.
			require.NoError(t, os.Remove(filepath.Join(root, namespace, "notes.sql")))
			output, err = run(args...)
			require.NoError(t, err, string(output))
			// The explicit flag remains supported for scripted callers.
			output, err = run(append(slices.Clone(args), "--reuse-schema")...)
			require.NoError(t, err, string(output))
			after, err = os.ReadFile(schemaPath)
			require.NoError(t, err)
			require.Equal(t, edited, after)

			// Flat schema roots retain their original namespace through staging.
			flatRoot := filepath.Join(t.TempDir(), namespace)
			require.NoError(t, os.Mkdir(flatRoot, 0755))
			cliConfig, err = os.ReadFile(filepath.Join(root, "schemabot.yaml"))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(flatRoot, "schemabot.yaml"), cliConfig, 0644))
			require.NoError(t, os.WriteFile(filepath.Join(flatRoot, "widgets.sql"), edited, 0644))
			flatArgs := slices.Clone(args)
			flatArgs[slices.Index(flatArgs, "--schema-dir")+1] = flatRoot
			output, err = run(append(flatArgs, "--reuse-schema")...)
			require.NoError(t, err, string(output))
			ctx, cancel := context.WithTimeout(t.Context(), runtimeDeadline)
			defer cancel()
			var name string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT name FROM widgets WHERE id = 1").Scan(&name))
			require.Equal(t, "keep me", name)
			// An explicitly empty live namespace is a valid starting point.
			execSQL(t, db, "DROP TABLE widgets")
			blankRoot := filepath.Join(t.TempDir(), "schema")
			blankArgs := slices.Clone(args)
			blankArgs[slices.Index(blankArgs, "--schema-dir")+1] = blankRoot
			output, err = run(blankArgs...)
			require.NoError(t, err, string(output))
			var blank struct {
				Tables   int  `json:"tables"`
				Verified bool `json:"verified"`
			}
			require.NoError(t, json.Unmarshal(output, &blank))
			require.Zero(t, blank.Tables)
			require.True(t, blank.Verified)
			marker, err := os.ReadFile(filepath.Join(blankRoot, namespace, "schema.sql"))
			require.NoError(t, err)
			require.Contains(t, string(marker), "-- This namespace is empty")

		})
	}
}

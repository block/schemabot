package commands

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/ddl/ddltest"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// schemaFileTernClient plans each table as its schema file writes it, the
// form the engine reports a new table in.
type schemaFileTernClient struct {
	tern.Client
	changes []*ternv1.TableChange
}

func (c *schemaFileTernClient) Plan(context.Context, *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	return &ternv1.PlanResponse{
		PlanId:  "plan-schema-file",
		Engine:  ternv1.Engine_ENGINE_SPIRIT,
		Changes: []*ternv1.SchemaChange{{Namespace: "testdb", TableChanges: c.changes}},
	}, nil
}

func (c *schemaFileTernClient) IsRemote() bool   { return true }
func (c *schemaFileTernClient) Endpoint() string { return "remote:9090" }

// `schemabot plan` prints each statement of a plan the server returns as the
// shared formatter renders it, as the PR comment does for the same plan, not
// as the schema file writes it (UX-14). The CLI talks to the server's own plan
// endpoint, so the output shows what the server actually returns.
func TestPlanCmdStatementsReadAsTheSharedFormatterRendersThem(t *testing.T) {
	for _, tc := range []struct {
		name         string
		databaseType string
		changes      []*ternv1.TableChange
	}{
		{name: "mysql", databaseType: storage.DatabaseTypeMySQL, changes: []*ternv1.TableChange{{
			TableName:  "orders",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_CREATE,
			Ddl: "CREATE TABLE `orders` (\n" +
				"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
				"  `account_id` bigint NOT NULL,\n" +
				"  `status` varchar(32) NOT NULL,\n" +
				"  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,\n" +
				"  PRIMARY KEY (`id`),\n" +
				"  KEY `idx_account_status` (`account_id`,`status`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;\n",
		}, {
			TableName:  "accounts",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_ALTER,
			Ddl:        "ALTER TABLE `accounts` ADD COLUMN `region` varchar(16) NOT NULL DEFAULT 'us', ADD KEY `idx_region` (`region`)",
		}}},
		{name: "postgres", databaseType: storage.DatabaseTypePostgres, changes: []*ternv1.TableChange{{
			TableName:  "orders",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_CREATE,
			Ddl: "CREATE TABLE orders (\n" +
				"  id bigint NOT NULL,\n" +
				"  status text NOT NULL DEFAULT 'new',\n" +
				"  created_at timestamptz NOT NULL DEFAULT now(),\n" +
				"  PRIMARY KEY (id)\n" +
				");\n",
		}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &api.ServerConfig{
				Databases: map[string]api.DatabaseConfig{
					"testdb": {Type: tc.databaseType, Environments: map[string]api.EnvironmentConfig{
						"staging": {Deployment: "remote", Target: "testdb"},
					}},
				},
				TernDeployments: api.TernConfig{"remote": {"staging": "remote:9090"}},
			}
			client := &schemaFileTernClient{changes: tc.changes}
			svc := api.New(planOnlyStorage{}, cfg, map[string]tern.Client{"remote/staging": client}, slog.New(slog.DiscardHandler))
			mux := http.NewServeMux()
			svc.ConfigureRoutes(mux)
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)

			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot.yaml"), []byte("database: testdb\ntype: "+tc.databaseType+"\n"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "orders.sql"), []byte(tc.changes[0].Ddl), 0o644))

			cmd := PlanCmd{SchemaDir: dir, Environment: "staging"}
			var runErr error
			out := stripAnsi(captureStdout(func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) }))
			require.NoError(t, runErr, out)

			statements := ddltest.TerminalStatements(out)
			require.Len(t, statements, len(tc.changes), "every planned statement is printed:\n%s", out)
			for _, stmt := range statements {
				assert.True(t, ddltest.RendersAsFormatted(t, stmt), "statement is not in the shared formatter's form:\n%s", stmt)
			}
		})
	}
}

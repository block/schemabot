package tern

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	spirittable "github.com/block/spirit/pkg/table"

	ps "github.com/planetscale/planetscale-go/planetscale"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	postgresengine "github.com/block/schemabot/pkg/engine/postgres"
	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A namespace read uses the connection limit its caller sends, and with none
// sent gets one connection per table read it overlaps.
func TestPullConnectionLimit(t *testing.T) {
	assert.Equal(t, spirittable.SchemaLoadConcurrency, pullConnectionLimit(&ternv1.PullSchemaRequest{}))
	assert.Equal(t, spirittable.SchemaLoadConcurrency, pullConnectionLimit(nil))
	assert.Equal(t, 2, pullConnectionLimit(&ternv1.PullSchemaRequest{MaxConnections: 2}))
	assert.Equal(t, 1, pullConnectionLimit(&ternv1.PullSchemaRequest{MaxConnections: 1}))
}

func TestPulledSchemaFileContentValidatesDDL(t *testing.T) {
	content, err := pulledSchemaFileContent("orders", "users", "CREATE TABLE `users` (`id` bigint NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")

	require.NoError(t, err)
	assert.Equal(t, "CREATE TABLE `users` (`id` bigint NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n", content)

	_, err = pulledSchemaFileContent("orders", "broken_users", "CREATE TABLE")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse pulled schema for database orders table broken_users")
}

func TestMaterializedTableChangeOperation(t *testing.T) {
	t.Run("Postgres fallback", func(t *testing.T) {
		parser, err := ddl.ParserForDialect(schema.DialectPostgres)
		require.NoError(t, err)

		op, err := materializedTableChangeOperation(parser, &ternv1.TableChange{
			TableName: "t",
			Ddl:       "CREATE TABLE t (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), created_at timestamptz)",
		})

		require.NoError(t, err)
		assert.Equal(t, "create", op)
	})

	t.Run("Postgres create set fallback", func(t *testing.T) {
		parser, err := ddl.ParserForDialect(schema.DialectPostgres)
		require.NoError(t, err)

		op, err := materializedTableChangeOperation(parser, &ternv1.TableChange{
			TableName: "t",
			Ddl:       "CREATE TABLE t (id bigint, v text); CREATE INDEX t_v_idx ON t (v)",
		})

		require.NoError(t, err)
		assert.Equal(t, ddl.StatementTypeToOp(ddl.StatementCreateTable), op)
	})

	t.Run("Postgres set of new objects fallback", func(t *testing.T) {
		parser, err := ddl.ParserForDialect(schema.DialectPostgres)
		require.NoError(t, err)

		op, err := materializedTableChangeOperation(parser, &ternv1.TableChange{
			TableName: "orders",
			Ddl:       "CREATE TYPE order_status AS ENUM ('new', 'paid'); CREATE TABLE orders (id bigint, status order_status); CREATE INDEX orders_status_idx ON orders (status); CREATE TABLE refunds (id bigint, status order_status)",
		})

		require.NoError(t, err)
		assert.Equal(t, ddl.StatementTypeToOp(ddl.StatementCreateTable), op)
	})

	t.Run("MySQL fallback", func(t *testing.T) {
		parser, err := ddl.ParserForDialect(schema.DialectMySQL)
		require.NoError(t, err)

		op, err := materializedTableChangeOperation(parser, &ternv1.TableChange{
			TableName: "t",
			Ddl:       "CREATE TABLE `t` (`id` bigint NOT NULL) ENGINE=InnoDB",
		})

		require.NoError(t, err)
		assert.Equal(t, "create", op)
	})

	t.Run("MySQL single-statement fallbacks retain their operations", func(t *testing.T) {
		parser, err := ddl.ParserForDialect(schema.DialectMySQL)
		require.NoError(t, err)

		tests := []struct {
			ddl    string
			wantOp string
		}{
			{ddl: "TRUNCATE TABLE `t`", wantOp: "truncate"},
			{ddl: "CREATE INDEX `i` ON `t` (`v`)", wantOp: "create_index"},
		}
		for _, tc := range tests {
			op, err := materializedTableChangeOperation(parser, &ternv1.TableChange{TableName: "t", Ddl: tc.ddl})
			require.NoError(t, err)
			assert.Equal(t, tc.wantOp, op)
		}
	})

	t.Run("proto change type is authoritative", func(t *testing.T) {
		op, err := materializedTableChangeOperation(nil, &ternv1.TableChange{
			TableName:  "t",
			Ddl:        "not valid SQL",
			ChangeType: ternv1.ChangeType_CHANGE_TYPE_TRUNCATE,
		})

		require.NoError(t, err)
		assert.Equal(t, "truncate", op)
	})

	t.Run("empty DDL with unrecognized type", func(t *testing.T) {
		op, err := materializedTableChangeOperation(nil, &ternv1.TableChange{TableName: "t"})

		require.Error(t, err)
		assert.Empty(t, op)
		assert.ErrorContains(t, err, "unrecognized change type and no DDL to classify")
	})

	t.Run("DDL outside the shared vocabulary is rejected", func(t *testing.T) {
		parser, err := ddl.ParserForDialect(schema.DialectPostgres)
		require.NoError(t, err)

		op, err := materializedTableChangeOperation(parser, &ternv1.TableChange{
			TableName: "t",
			Ddl:       "CREATE MATERIALIZED VIEW mv AS SELECT 1",
		})

		require.Error(t, err)
		assert.Empty(t, op)
		assert.ErrorContains(t, err, "outside the shared DDL vocabulary")
	})

	t.Run("DML is rejected", func(t *testing.T) {
		parser, err := ddl.ParserForDialect(schema.DialectPostgres)
		require.NoError(t, err)

		op, err := materializedTableChangeOperation(parser, &ternv1.TableChange{
			TableName: "t",
			Ddl:       "INSERT INTO t (id) VALUES (1)",
		})

		require.Error(t, err)
		assert.Empty(t, op)
		assert.ErrorContains(t, err, "not a DDL statement")
	})
}

func TestLocalClientLogsValidationAndConversion(t *testing.T) {
	logs := &mockApplyLogStore{}
	client := &LocalClient{storage: &mockStorage{applies: &mockApplyStore{}, logs: logs}}

	_, err := client.Logs(t.Context(), nil)
	require.EqualError(t, err, "logs request is required")
	_, err = client.Logs(t.Context(), &ternv1.LogsRequest{})
	require.EqualError(t, err, "apply_id is required")
	_, err = client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "missing"})
	require.ErrorIs(t, err, storage.ErrApplyNotFound)

	taskID := int64(42)
	createdAt := time.Date(2026, 7, 17, 1, 2, 3, 4, time.FixedZone("offset", 3600))
	logs.logs = []*storage.ApplyLog{{ID: 7, TaskID: &taskID, Level: "info", EventType: "state", Source: "driver", Message: "ready", OldState: "pending", NewState: "running", Metadata: json.RawMessage(`{"shard":"-80"}`), CreatedAt: createdAt}}
	client.storage = &mockStorage{applies: &mockApplyStore{apply: &storage.Apply{ID: 9}}, logs: logs}

	resp, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a"})
	require.NoError(t, err)
	assert.Equal(t, 50, logs.recentLimit)
	require.Len(t, resp.Logs, 1)
	assert.Equal(t, int64(7), resp.Logs[0].Id)
	assert.Equal(t, &taskID, resp.Logs[0].TaskId)
	assert.Equal(t, []byte(`{"shard":"-80"}`), resp.Logs[0].MetadataJson)
	assert.Equal(t, createdAt.UTC().Format(time.RFC3339Nano), resp.Logs[0].CreatedAt)
	assert.Equal(t, "driver", resp.Logs[0].Source)
	assert.Equal(t, "pending", resp.Logs[0].OldState)
	assert.Equal(t, "running", resp.Logs[0].NewState)

	_, err = client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Limit: MaxLogsLimit + 1})
	require.NoError(t, err)
	assert.Equal(t, MaxLogsLimit, logs.recentLimit)
}

// A data-plane apply that drives two targets of a rollout serves each target's
// log read from that target's operations only, so the control plane's
// per-target sections do not each repeat the whole apply. A read for the only
// target still names its operations, so a sibling that joins mid-read stays
// out. A single-target apply that records its target under another name
// serves the operations it has, named the same way; a read for no target, or
// on an apply with no recorded operation, is the whole log; and a target a
// multi-target apply never ran on is refused rather than answered with an
// empty log.
func TestLocalClientLogsScopesToTarget(t *testing.T) {
	op := func(id int64, target string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 9, Target: target}
	}

	t.Run("one of several targets", func(t *testing.T) {
		client, logs := newLogsClient(op(1, "shop-001"), op(2, "shop-002"), op(3, "shop-002"))
		resp, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-002"})
		require.NoError(t, err)
		assert.Equal(t, int64(9), logs.lastFilter.ApplyID)
		assert.ElementsMatch(t, []int64{2, 3}, logs.lastFilter.OperationIDs)
		assert.Equal(t, "shop-002", resp.Target, "the response names the target it was narrowed to")
	})

	t.Run("the only target", func(t *testing.T) {
		client, logs := newLogsClient(op(1, "shop-001"))
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-001"})
		require.NoError(t, err)
		assert.Equal(t, []int64{1}, logs.lastFilter.OperationIDs)
	})

	t.Run("a single-target apply recorded under another name", func(t *testing.T) {
		client, logs := newLogsClient(op(1, "orders"), op(2, ""))
		resp, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-001"})
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 2}, logs.lastFilter.OperationIDs, "an operation that joins after the listing stays out")
		assert.Equal(t, "shop-001", resp.Target)
	})

	t.Run("an apply with no recorded operation", func(t *testing.T) {
		client, logs := newLogsClient()
		resp, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-001"})
		require.NoError(t, err)
		assert.Nil(t, logs.lastFilter.OperationIDs)
		assert.Equal(t, "shop-001", resp.Target)
	})

	t.Run("no target", func(t *testing.T) {
		client, logs := newLogsClient(op(1, "shop-001"), op(2, "shop-002"))
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a"})
		require.NoError(t, err)
		assert.Nil(t, logs.lastFilter.OperationIDs)
	})

	t.Run("a target the apply never ran on", func(t *testing.T) {
		client, _ := newLogsClient(op(1, "shop-001"), op(2, "shop-002"))
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-003"})
		require.ErrorIs(t, err, ErrLogsTargetNotInApply)
		assert.Equal(t, codes.NotFound, applyLookupErrorCode(err))
	})
}

// newLogsClient builds a LocalClient whose apply-a (ID 9) runs ops, and
// returns the log store so a test can read the filter its Logs read used.
func newLogsClient(ops ...*storage.ApplyOperation) (*LocalClient, *mockApplyLogStore) {
	logs := &mockApplyLogStore{}
	byID := make(map[int64]*storage.ApplyOperation, len(ops))
	for _, op := range ops {
		byID[op.ID] = op
	}
	return &LocalClient{logger: slog.New(slog.DiscardHandler), storage: &mockStorage{
		applies:    &mockApplyStore{apply: &storage.Apply{ID: 9, ApplyIdentifier: "apply-a"}},
		logs:       logs,
		operations: &mockApplyOperationStore{ops: byID},
	}}, logs
}

// A data-plane apply that drives every shard of a sharded target serves a
// shard's log read from the operations keyed to that shard only. Naming the
// target too narrows to its own shard, since shard names repeat across
// targets; a shard the apply never ran on, or an apply whose operations are
// not divided by shard, is refused rather than answered with an empty log.
func TestLocalClientLogsScopesToShard(t *testing.T) {
	op := func(id int64, target, key string) *storage.ApplyOperation {
		return &storage.ApplyOperation{ID: id, ApplyID: 9, Target: target, OperationKey: key}
	}
	sharded := []*storage.ApplyOperation{
		op(1, "shop-001", storage.ShardOperationKey("main", "-80", "orders")),
		op(2, "shop-001", storage.ShardOperationKey("main", "80-", "orders")),
		op(3, "shop-001", "main/group_finalizer"),
		op(4, "shop-002", storage.TargetOperationKey("shop-002", storage.ShardOperationKey("main", "-80", "orders"))),
	}

	t.Run("one shard across targets", func(t *testing.T) {
		client, logs := newLogsClient(sharded...)
		resp, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Shard: "-80"})
		require.NoError(t, err)
		assert.ElementsMatch(t, []int64{1, 4}, logs.lastFilter.OperationIDs)
		assert.Equal(t, "-80", resp.Shard, "the response names the shard it was narrowed to")
	})

	t.Run("one shard of one target", func(t *testing.T) {
		client, logs := newLogsClient(sharded...)
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-001", Shard: "-80"})
		require.NoError(t, err)
		assert.Equal(t, []int64{1}, logs.lastFilter.OperationIDs)
	})

	t.Run("one shard of a single-target apply", func(t *testing.T) {
		client, logs := newLogsClient(op(1, "orders", storage.ShardOperationKey("main", "-80", "orders")), op(2, "orders", storage.ShardOperationKey("main", "80-", "orders")), op(3, "orders", "main/group_finalizer"))
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Shard: "80-"})
		require.NoError(t, err)
		assert.Equal(t, []int64{2}, logs.lastFilter.OperationIDs)
	})

	t.Run("a shard of a single-target apply recorded under another name", func(t *testing.T) {
		client, logs := newLogsClient(op(1, "orders", storage.ShardOperationKey("main", "-80", "orders")), op(2, "orders", storage.ShardOperationKey("main", "80-", "orders")))
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-001", Shard: "80-"})
		require.NoError(t, err)
		assert.Equal(t, []int64{2}, logs.lastFilter.OperationIDs)
	})

	t.Run("a shard the apply never ran on", func(t *testing.T) {
		client, _ := newLogsClient(sharded...)
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Target: "shop-002", Shard: "80-"})
		require.ErrorIs(t, err, ErrLogsShardNotInApply)
		assert.ErrorContains(t, err, "target shop-002 of apply apply-a has no operation on shard 80-, only on -80")
		assert.Equal(t, codes.NotFound, applyLookupErrorCode(err))
	})

	t.Run("an apply not divided by shard", func(t *testing.T) {
		client, _ := newLogsClient(op(1, "shop-001", storage.TargetOperationKey("shop-001", "")))
		_, err := client.Logs(t.Context(), &ternv1.LogsRequest{ApplyId: "apply-a", Shard: "-80"})
		require.ErrorIs(t, err, ErrLogsShardNotInApply)
		assert.ErrorContains(t, err, "apply apply-a runs no per-shard operations, so it has no log for shard -80", "a shard read that names no target names none")
	})
}

type pullSchemaPSClient struct {
	psclient.PSClient
	keyspaces   []*ps.Keyspace
	schemas     map[string][]*ps.Diff
	vschemas    map[string]*ps.VSchema
	listReq     *ps.ListKeyspacesRequest
	schemaReqs  []*ps.BranchSchemaRequest
	vschemaReqs []*ps.GetKeyspaceVSchemaRequest
}

func (c *pullSchemaPSClient) ListKeyspaces(_ context.Context, req *ps.ListKeyspacesRequest) ([]*ps.Keyspace, error) {
	c.listReq = req
	return c.keyspaces, nil
}

func (c *pullSchemaPSClient) GetBranchSchema(_ context.Context, req *ps.BranchSchemaRequest) ([]*ps.Diff, error) {
	c.schemaReqs = append(c.schemaReqs, req)
	return c.schemas[req.Keyspace], nil
}

func (c *pullSchemaPSClient) GetKeyspaceVSchema(_ context.Context, req *ps.GetKeyspaceVSchemaRequest) (*ps.VSchema, error) {
	c.vschemaReqs = append(c.vschemaReqs, req)
	return c.vschemas[req.Keyspace], nil
}

func TestLocalClient_PullSchemaLoadsVitessKeyspaceWithVSchemaArtifact(t *testing.T) {
	psClient := &pullSchemaPSClient{
		schemas: map[string][]*ps.Diff{
			"commerce_sharded": {
				{Name: "users", Raw: "CREATE TABLE `users` (`id` bigint NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"},
			},
		},
		vschemas: map[string]*ps.VSchema{
			"commerce_sharded": {Raw: "{\"sharded\":true,\"tables\":{\"users\":{}}}"},
		},
	}
	client := &LocalClient{
		config: LocalConfig{
			Database: "commerce",
			Type:     storage.DatabaseTypeVitess,
			Metadata: map[string]string{
				"organization": "test-org",
				"main_branch":  "production",
			},
		},
		psClientFunc: func(_, _ string) (psclient.PSClient, error) { return psClient, nil },
		logger:       slog.Default(),
	}

	resp, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{
		Database:      "commerce",
		Type:          storage.DatabaseTypeVitess,
		Environment:   "production",
		Namespace:     "commerce_sharded",
		CatalogDetail: ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_DETAILED,
	})

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, storage.DatabaseTypeVitess, resp.Type)
	assert.Equal(t, int32(1), resp.TableCount)
	ns := resp.Namespaces["commerce_sharded"]
	require.NotNil(t, ns)
	assert.Equal(t, "CREATE TABLE `users` (`id` bigint NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci\n", ns.Tables["users"])
	assert.JSONEq(t, "{\"sharded\":true,\"tables\":{\"users\":{}}}", ns.Artifacts[storage.VSchemaArtifactName])
	assert.Equal(t, "commerce_sharded", ns.NamespaceCatalog.Name)
	assert.Equal(t, storage.DatabaseTypeVitess, ns.NamespaceCatalog.Engine)
	assert.Equal(t, int32(1), ns.NamespaceCatalog.TableCount)
	require.Len(t, psClient.schemaReqs, 1)
	assert.Equal(t, "test-org", psClient.schemaReqs[0].Organization)
	assert.Equal(t, "commerce", psClient.schemaReqs[0].Database)
	assert.Equal(t, "production", psClient.schemaReqs[0].Branch)
	assert.Equal(t, "commerce_sharded", psClient.schemaReqs[0].Keyspace)
	require.Len(t, psClient.vschemaReqs, 1)
	assert.Equal(t, "commerce_sharded", psClient.vschemaReqs[0].Keyspace)
}

func TestLocalClient_PullSchemaDiscoversVitessKeyspaces(t *testing.T) {
	psClient := &pullSchemaPSClient{
		keyspaces: []*ps.Keyspace{{Name: "commerce_sharded"}, {Name: "_vt"}, {Name: "commerce"}},
		schemas: map[string][]*ps.Diff{
			"commerce":         {{Name: "settings", Raw: "CREATE TABLE `settings` (`id` bigint NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"}},
			"commerce_sharded": {{Name: "users", Raw: "CREATE TABLE `users` (`id` bigint NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"}},
		},
		vschemas: map[string]*ps.VSchema{
			"commerce":         {Raw: "{\"sharded\":false}"},
			"commerce_sharded": {Raw: "{\"sharded\":true}"},
		},
	}
	client := &LocalClient{
		config: LocalConfig{
			Database: "commerce",
			Type:     storage.DatabaseTypeVitess,
			Metadata: map[string]string{"organization": "test-org"},
		},
		psClientFunc: func(_, _ string) (psclient.PSClient, error) { return psClient, nil },
		logger:       slog.Default(),
	}

	resp, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{
		Database:    "commerce",
		Type:        storage.DatabaseTypeVitess,
		Environment: "production",
	})

	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, int32(2), resp.TableCount)
	assert.Contains(t, resp.Namespaces, "commerce")
	assert.Contains(t, resp.Namespaces, "commerce_sharded")
	assert.NotContains(t, resp.Namespaces, "_vt")
	require.NotNil(t, psClient.listReq)
	assert.Equal(t, "test-org", psClient.listReq.Organization)
	assert.Equal(t, "commerce", psClient.listReq.Database)
	assert.Equal(t, "main", psClient.listReq.Branch)
	require.Len(t, psClient.schemaReqs, 2)
	assert.Equal(t, "commerce", psClient.schemaReqs[0].Keyspace)
	assert.Equal(t, "commerce_sharded", psClient.schemaReqs[1].Keyspace)
}

// The database a target is registered under is an arbitrary routing key; when
// the target metadata carries the PlanetScale database name, every PlanetScale
// API call in the pull addresses that name, while the response stays keyed to
// the registered identifier.
func TestLocalClient_PullSchemaAddressesPlanetScaleDatabaseFromMetadata(t *testing.T) {
	psClient := &pullSchemaPSClient{
		keyspaces: []*ps.Keyspace{{Name: "commerce_sharded"}},
		schemas: map[string][]*ps.Diff{
			"commerce_sharded": {{Name: "users", Raw: "CREATE TABLE `users` (`id` bigint NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"}},
		},
		vschemas: map[string]*ps.VSchema{
			"commerce_sharded": {Raw: "{\"sharded\":true}"},
		},
	}
	client := &LocalClient{
		config: LocalConfig{
			Database: "commerce",
			Type:     storage.DatabaseTypeVitess,
			Metadata: map[string]string{
				"organization": "test-org",
				"database":     "commerce_main",
			},
		},
		psClientFunc: func(_, _ string) (psclient.PSClient, error) { return psClient, nil },
		logger:       slog.Default(),
	}

	resp, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{
		Database:    "commerce",
		Type:        storage.DatabaseTypeVitess,
		Environment: "production",
	})

	require.NoError(t, err)
	require.NotNil(t, resp)
	require.NotNil(t, psClient.listReq)
	assert.Equal(t, "commerce_main", psClient.listReq.Database)
	require.Len(t, psClient.schemaReqs, 1)
	assert.Equal(t, "commerce_main", psClient.schemaReqs[0].Database)
	require.Len(t, psClient.vschemaReqs, 1)
	assert.Equal(t, "commerce_main", psClient.vschemaReqs[0].Database)
	assert.Contains(t, resp.Namespaces, "commerce_sharded")
}

func TestLocalClient_PullSchemaRejectsInvalidVitessDDL(t *testing.T) {
	psClient := &pullSchemaPSClient{
		schemas: map[string][]*ps.Diff{
			"commerce": {{Name: "broken_users", Raw: "CREATE TABLE"}},
		},
		vschemas: map[string]*ps.VSchema{"commerce": {Raw: "{}"}},
	}
	client := &LocalClient{
		config: LocalConfig{
			Database: "commerce",
			Type:     storage.DatabaseTypeVitess,
			Metadata: map[string]string{"organization": "test-org"},
		},
		psClientFunc: func(_, _ string) (psclient.PSClient, error) { return psClient, nil },
		logger:       slog.Default(),
	}

	_, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{
		Database:    "commerce",
		Type:        storage.DatabaseTypeVitess,
		Environment: "production",
		Namespace:   "commerce",
	})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "fetch Vitess schema for database commerce branch main keyspace commerce")
	assert.Contains(t, err.Error(), "parse pulled schema for database commerce table broken_users")
}

func TestPlanHasOriginalFilesCaptureAcceptsOriginalFiles(t *testing.T) {
	assert.True(t, (&storage.Plan{
		Namespaces: map[string]*storage.NamespacePlanData{
			"commerce": {
				OriginalFiles: map[string]string{
					"vschema.json": `{"tables":{"users":{}}}`,
				},
				OriginalFilesCaptured: true,
			},
		},
	}).HasOriginalFilesCapture())
	assert.True(t, (&storage.Plan{
		Namespaces: map[string]*storage.NamespacePlanData{
			"commerce": {
				OriginalFilesCaptured: true,
			},
		},
	}).HasOriginalFilesCapture())
	assert.False(t, (&storage.Plan{
		Namespaces: map[string]*storage.NamespacePlanData{
			"commerce": {},
		},
	}).HasOriginalFilesCapture())
}

type exactProgressApplyStore struct {
	storage.ApplyStore
	apply *storage.Apply
	err   error
}

func (s *exactProgressApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	return s.apply, s.err
}

func (s *exactProgressApplyStore) GetByApplyIdentifier(context.Context, string) (*storage.Apply, error) {
	return s.apply, s.err
}

func (s *exactProgressApplyStore) Update(_ context.Context, apply *storage.Apply) error {
	if s.err != nil {
		return s.err
	}
	s.apply = apply
	return nil
}

// WithExclusiveTarget runs the work with the target uncontended, the case these
// fixtures exercise. Contention is a storage decision, covered where the real
// store enforces it.
func (s *exactProgressApplyStore) WithExclusiveTarget(ctx context.Context, _ *storage.Apply, fn func(context.Context) error) error {
	if s.err != nil {
		return s.err
	}
	return fn(ctx)
}

func (s *exactProgressApplyStore) UpdateDerivedState(_ context.Context, _ int64, expectedState, newState, errorMessage string, startedAt, completedAt *time.Time) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	if s.apply == nil || !state.IsState(s.apply.State, expectedState) {
		return false, nil
	}
	s.apply.State = newState
	s.apply.ErrorMessage = errorMessage
	if s.apply.StartedAt == nil {
		s.apply.StartedAt = startedAt
	}
	s.apply.CompletedAt = completedAt
	return true, nil
}

// snapshotApplyStore returns a copy of the stored apply on reads and replaces
// the stored copy on Update, so in-memory mutations to the apply passed into a
// drive do not leak into the next storage read. This mirrors a real store, where
// a reload reflects the last persisted write rather than uncommitted state.
type snapshotApplyStore struct {
	storage.ApplyStore
	stored storage.Apply
	err    error
	// failRevertSkippedWrites is how many of the next SetRevertSkipped calls
	// fail before the write lands, and revertSkippedWrites counts every call.
	failRevertSkippedWrites int
	revertSkippedWrites     int
}

func (s *snapshotApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	if s.err != nil {
		return nil, s.err
	}
	cp := s.stored
	return &cp, nil
}

// GetByDatabase reports no apply history, so a replan has no schema files
// last applied to compare against.
func (s *snapshotApplyStore) GetByDatabase(context.Context, string, string, string) ([]*storage.Apply, error) {
	return nil, nil
}

func (s *snapshotApplyStore) GetByApplyIdentifier(context.Context, string) (*storage.Apply, error) {
	if s.err != nil {
		return nil, s.err
	}
	cp := s.stored
	return &cp, nil
}

func (s *snapshotApplyStore) Update(_ context.Context, apply *storage.Apply) error {
	if s.err != nil {
		return s.err
	}
	s.stored = *apply
	return nil
}

func (s *snapshotApplyStore) SetRevertSkipped(_ context.Context, _ int64, at time.Time) error {
	s.revertSkippedWrites++
	if s.failRevertSkippedWrites > 0 {
		s.failRevertSkippedWrites--
		return errors.New("storage unavailable")
	}
	if s.err != nil {
		return s.err
	}
	s.stored.RevertSkippedAt = &at
	return nil
}

func (s *snapshotApplyStore) UpdateDerivedState(_ context.Context, _ int64, expectedState, newState, errorMessage string, startedAt, completedAt *time.Time) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	if !state.IsState(s.stored.State, expectedState) {
		return false, nil
	}
	s.stored.State = newState
	s.stored.ErrorMessage = errorMessage
	if s.stored.StartedAt == nil {
		s.stored.StartedAt = startedAt
	}
	s.stored.CompletedAt = completedAt
	return true, nil
}

type exactProgressTaskStore struct {
	storage.TaskStore
	tasks     []*storage.Task
	shardRows []*storage.Task
	err       error
	updateErr func(context.Context, *storage.Task) error
}

func (s *exactProgressTaskStore) GetByApplyID(context.Context, int64) ([]*storage.Task, error) {
	return s.tasks, s.err
}

func (s *exactProgressTaskStore) Get(_ context.Context, taskIdentifier string) (*storage.Task, error) {
	if s.err != nil {
		return nil, s.err
	}
	for _, task := range s.tasks {
		if task.TaskIdentifier == taskIdentifier {
			return task, nil
		}
	}
	return nil, nil
}

func (s *exactProgressTaskStore) GetByDatabase(context.Context, string) ([]*storage.Task, error) {
	return s.tasks, s.err
}

func (s *exactProgressTaskStore) GetNonTerminalByDatabase(context.Context, string) ([]*storage.Task, error) {
	return nonTerminalTasks(s.tasks), s.err
}

func (s *exactProgressTaskStore) Update(ctx context.Context, task *storage.Task) error {
	if s.updateErr != nil {
		return s.updateErr(ctx, task)
	}
	return s.err
}

// GetShardProgressByApplyOperationID returns the seeded per-shard rows for the
// operation. With none seeded the read path falls back to the live engine
// result, which most progress tests assert on.
func (s *exactProgressTaskStore) GetShardProgressByApplyOperationID(_ context.Context, operationID int64) ([]*storage.Task, error) {
	if s.err != nil {
		return nil, s.err
	}
	var rows []*storage.Task
	for _, r := range s.shardRows {
		if r.ApplyOperationID != nil && *r.ApplyOperationID == operationID {
			rows = append(rows, r)
		}
	}
	return rows, nil
}

type fakeControlEngine struct {
	engine.Engine
	stopCount               int
	stopErr                 error
	stopResult              *engine.ControlResult
	stopNoResult            bool
	cancelCount             int
	cancelErr               error
	startCount              int
	startErr                error
	cutoverCount            int
	cutoverResult           *engine.ControlResult
	cutoverErr              error
	cutoverNoResult         bool
	progressReq             *engine.ProgressRequest
	progressCalls           int
	progressResult          *engine.ProgressResult
	progressErr             error
	planResult              *engine.PlanResult
	applyResult             *engine.ApplyResult
	applyErr                error
	revertCount             int
	revertErr               error
	revertResult            *engine.ControlResult
	revertNoResult          bool
	skipRevertCount         int
	skipRevertErr           error
	skipRevertResult        *engine.ControlResult
	skipRevertNoResult      bool
	externallyAuthoritative bool
	// duringRevertWindowControl runs while the engine is answering a revert or
	// skip-revert, standing in for whatever else happens to the apply's
	// storage before the answer comes back.
	duringRevertWindowControl func()
}

func (e *fakeControlEngine) Name() string { return "fake" }

// ProgressIsExternallyAuthoritative models an engine whose progress is read from
// authoritative external state (like PlanetScale) when set, so the progress read
// path queries it directly instead of serving from stored progress.
func (e *fakeControlEngine) ProgressIsExternallyAuthoritative() bool {
	return e.externallyAuthoritative
}

func (e *fakeControlEngine) Plan(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
	if e.planResult != nil {
		return e.planResult, nil
	}
	return &engine.PlanResult{}, nil
}

func (e *fakeControlEngine) Apply(context.Context, *engine.ApplyRequest) (*engine.ApplyResult, error) {
	if e.applyResult != nil || e.applyErr != nil {
		return e.applyResult, e.applyErr
	}
	return &engine.ApplyResult{Accepted: true}, nil
}

func (e *fakeControlEngine) Progress(_ context.Context, req *engine.ProgressRequest) (*engine.ProgressResult, error) {
	e.progressCalls++
	e.progressReq = req
	if e.progressResult != nil || e.progressErr != nil {
		return e.progressResult, e.progressErr
	}
	return &engine.ProgressResult{State: engine.StateRunning}, nil
}

func (e *fakeControlEngine) Stop(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.stopCount++
	if e.stopErr != nil {
		return nil, e.stopErr
	}
	if e.stopNoResult {
		return nil, nil
	}
	if e.stopResult != nil {
		return e.stopResult, nil
	}
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *fakeControlEngine) Cancel(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.cancelCount++
	if e.cancelErr != nil {
		return nil, e.cancelErr
	}
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *fakeControlEngine) Start(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.startCount++
	if e.startErr != nil {
		return nil, e.startErr
	}
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *fakeControlEngine) Cutover(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.cutoverCount++
	if e.cutoverNoResult {
		return nil, nil
	}
	if e.cutoverResult != nil || e.cutoverErr != nil {
		return e.cutoverResult, e.cutoverErr
	}
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *fakeControlEngine) Revert(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.revertCount++
	if e.duringRevertWindowControl != nil {
		e.duringRevertWindowControl()
	}
	if e.revertErr != nil {
		return nil, e.revertErr
	}
	if e.revertNoResult {
		return nil, nil
	}
	if e.revertResult != nil {
		return e.revertResult, nil
	}
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *fakeControlEngine) SkipRevert(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.skipRevertCount++
	if e.duringRevertWindowControl != nil {
		e.duringRevertWindowControl()
	}
	if e.skipRevertErr != nil {
		return nil, e.skipRevertErr
	}
	if e.skipRevertNoResult {
		return nil, nil
	}
	if e.skipRevertResult != nil {
		return e.skipRevertResult, nil
	}
	return &engine.ControlResult{Accepted: true}, nil
}

type exactProgressStorage struct {
	storage.Storage
	applies         storage.ApplyStore
	tasks           storage.TaskStore
	logs            storage.ApplyLogStore
	controlRequests storage.ControlRequestStore
	applyOperations storage.ApplyOperationStore
	plans           storage.PlanStore
	driverPools     storage.DriverPoolStore
}

// Applies serves the fixture's apply store; a fixture with none has no apply
// history, so a replan has no schema files last applied to compare against.
func (s *exactProgressStorage) Applies() storage.ApplyStore {
	if s.applies == nil {
		return noCompletedApplies{}
	}
	return s.applies
}
func (s *exactProgressStorage) Tasks() storage.TaskStore { return s.tasks }
func (s *exactProgressStorage) Plans() storage.PlanStore { return s.plans }
func (s *exactProgressStorage) ApplyLogs() storage.ApplyLogStore {
	if s.logs != nil {
		return s.logs
	}
	return &mockApplyLogStore{}
}
func (s *exactProgressStorage) ControlRequests() storage.ControlRequestStore {
	if s.controlRequests != nil {
		return s.controlRequests
	}
	return &testControlRequestStore{}
}
func (s *exactProgressStorage) ApplyOperations() storage.ApplyOperationStore {
	return s.applyOperations
}

// DriverPools serves the fixture's live operators; a fixture with none has no
// live operator.
func (s *exactProgressStorage) DriverPools() storage.DriverPoolStore {
	if s.driverPools != nil {
		return s.driverPools
	}
	return &liveOperators{}
}

// liveOperators is a driver pool store whose live operators are fixed.
type liveOperators struct {
	storage.DriverPoolStore
	live []*storage.DriverPool
	err  error
}

func (l *liveOperators) ListLive(context.Context) ([]*storage.DriverPool, error) {
	return l.live, l.err
}

// A data plane reports that its moves honor the pending drops fence only on
// positive evidence: the apply drops a table on an engine with a quarantine,
// every driver holding the apply or a drop task's operation runs in an
// operator process whose live row says it honors the fence, and no live
// operator says otherwise. A lease holder from a release that writes no
// operator row, an apply no driver holds, an apply with no drop, an engine
// with no quarantine, and a failed read all answer false, which makes a
// settle wait for the task to end instead of fencing it.
func TestProgressReportsTheFenceOnlyOnPositiveEvidence(t *testing.T) {
	current := &storage.DriverPool{ServerID: "host-a/1/operator-new", Drivers: 4, MovesHonorPendingDropFence: true}
	other := &storage.DriverPool{ServerID: "host-c/1/operator-new", Drivers: 4, MovesHonorPendingDropFence: true}
	older := &storage.DriverPool{ServerID: "host-b/1/operator-old", Drivers: 4}
	honoring := &liveOperators{live: []*storage.DriverPool{current, other}}
	const opID = int64(7)
	for _, tc := range []struct {
		name       string
		applyOwner string
		opOwner    string
		action     string
		noEngine   bool
		pools      *liveOperators
		want       bool
	}{
		{name: "the apply's driver runs in an operator that honors the fence", applyOwner: "host-a/1/driver-2", action: "drop", pools: honoring, want: true},
		{name: "the drop's operation is held by an operator that honors the fence", opOwner: "host-c/1/driver-1", action: "drop", pools: honoring, want: true},
		{name: "an older operator is still live", applyOwner: "host-a/1/driver-2", action: "drop", pools: &liveOperators{live: []*storage.DriverPool{current, older}}},
		{name: "the apply's driver runs in a process with no operator row", applyOwner: "host-z/9/driver-1", action: "drop", pools: honoring},
		{name: "the drop's operation is held by a process with no operator row", applyOwner: "host-a/1/driver-2", opOwner: "host-z/9/driver-1", action: "drop", pools: honoring},
		{name: "no driver holds the apply or its drop", action: "drop", pools: honoring},
		{name: "the apply drops nothing", applyOwner: "host-a/1/driver-2", action: "alter", pools: honoring},
		{name: "the engine has no quarantine", applyOwner: "host-a/1/driver-2", action: "drop", noEngine: true, pools: honoring},
		{name: "no live operator", applyOwner: "host-a/1/driver-2", action: "drop", pools: &liveOperators{}},
		{name: "the live operators cannot be read", applyOwner: "host-a/1/driver-2", action: "drop", pools: &liveOperators{err: errors.New("storage unavailable")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			apply := &storage.Apply{ID: 46, ApplyIdentifier: "apply-fence", DatabaseType: storage.DatabaseTypeMySQL, Engine: storage.EngineSpirit,
				State: state.Apply.Running, LeaseOwner: tc.applyOwner}
			task := &storage.Task{
				ID: 14, ApplyID: apply.ID, TaskIdentifier: "task-fence", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, Engine: storage.EngineSpirit,
				Namespace: "testdb", TableName: "orders", DDLAction: tc.action, State: state.Task.Running,
			}
			ops := &exactProgressApplyOperationStore{}
			if tc.opOwner != "" {
				id := opID
				task.ApplyOperationID = &id
				ops.ops = []*storage.ApplyOperation{{ID: opID, ApplyID: apply.ID, State: state.ApplyOperation.Running, LeaseOwner: tc.opOwner}}
			}
			dataPlane := &LocalClient{
				config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
				storage: &exactProgressStorage{
					applies:         &exactProgressApplyStore{apply: apply},
					tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
					applyOperations: ops,
					driverPools:     tc.pools,
				},
				logger: slog.Default(),
			}
			if !tc.noEngine {
				dataPlane.spiritEngine = namedQuarantineEngine{&quarantineEngine{}}
			}
			served, err := dataPlane.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: apply.ApplyIdentifier, Environment: "staging"})
			require.NoError(t, err)
			assert.Equal(t, tc.want, served.MovesHonorPendingDropFence)
		})
	}
}

// namedQuarantineEngine is a quarantine engine that names itself, as the
// progress answer reads its engine's name.
type namedQuarantineEngine struct{ *quarantineEngine }

func (namedQuarantineEngine) Name() string { return storage.EngineSpirit }

type exactProgressApplyOperationStore struct {
	storage.ApplyOperationStore
	data *storage.EngineResumeState
	ops  []*storage.ApplyOperation
	// claimedUnderLock is what GetLocked reads for an operation a claim was
	// holding when the locked read began.
	claimedUnderLock map[int64]*storage.ApplyOperation
	err              error
	saveErr          error
	progressSaveErr  error
	saved            *storage.EngineResumeState
	progressWrites   int
}

// GetLocked answers from claimedUnderLock when it holds the row, standing in
// for a claim that selected the row before the plain read and committed
// before the locked read returned. Otherwise it answers like Get.
func (s *exactProgressApplyOperationStore) GetLocked(ctx context.Context, operationID int64) (*storage.ApplyOperation, error) {
	if op, ok := s.claimedUnderLock[operationID]; ok {
		return op, nil
	}
	return s.Get(ctx, operationID)
}

func (s *exactProgressApplyOperationStore) Get(_ context.Context, operationID int64) (*storage.ApplyOperation, error) {
	if s.err != nil {
		return nil, s.err
	}
	for _, op := range s.ops {
		if op.ID == operationID {
			return op, nil
		}
	}
	if s.data != nil && s.data.ApplyOperationID == operationID {
		return &storage.ApplyOperation{ID: operationID, EngineResumeContext: s.data.MigrationContext, EngineResumeMetadata: s.data.Metadata}, nil
	}
	return nil, nil
}

func (s *exactProgressApplyOperationStore) SaveProgressMetadata(_ context.Context, operationID int64, metadata map[string]string) error {
	s.progressWrites++
	if s.progressSaveErr != nil {
		return s.progressSaveErr
	}
	for _, op := range s.ops {
		if op.ID == operationID {
			encoded, err := json.Marshal(metadata)
			if err != nil {
				return fmt.Errorf("encode progress metadata: %w", err)
			}
			op.ProgressMetadata = string(encoded)
		}
	}
	return nil
}

func (s *exactProgressApplyOperationStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.ops, nil
}

// CutoverBlocker reports that no earlier member holds the operation's cutover.
func (s *exactProgressApplyOperationStore) CutoverBlocker(context.Context, int64) (*storage.ApplyOperation, error) {
	if s.err != nil {
		return nil, s.err
	}
	return nil, nil
}

func (s *exactProgressApplyOperationStore) FailedSiblingHaltingOperation(_ context.Context, applyID, operationID int64) (*storage.ApplyOperation, error) {
	if s.err != nil {
		return nil, s.err
	}
	return failedSiblingHaltingIn(s.ops, applyID, operationID), nil
}

func (s *exactProgressApplyOperationStore) SaveEngineResumeState(_ context.Context, operationID int64, resumeState *storage.EngineResumeState) error {
	if s.saveErr != nil {
		return s.saveErr
	}
	if s.err != nil {
		return s.err
	}
	clone := *resumeState
	clone.ApplyOperationID = operationID
	s.saved = &clone
	s.data = &clone
	return nil
}

func (s *exactProgressApplyOperationStore) GetEngineResumeState(context.Context, int64) (*storage.EngineResumeState, error) {
	if s.err != nil {
		return nil, s.err
	}
	if s.data == nil {
		return nil, storage.ErrEngineResumeStateNotFound
	}
	return s.data, nil
}

func TestPersistProgressMetadataOnlyWhenChanged(t *testing.T) {
	operationID := int64(17)
	store := &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{{ID: operationID}}}
	client := &LocalClient{
		storage: &exactProgressStorage{applyOperations: store},
		logger:  slog.Default(),
	}
	task := &storage.Task{TaskIdentifier: "task-progress", ApplyOperationID: &operationID}
	metadata := map[string]string{"phase": "copying", "step": "2"}
	leaseLost := false

	save := func(metadata map[string]string) error {
		return client.saveProgressMetadata(t.Context(), task, metadata)
	}
	previous, err := client.persistProgressMetadataIfChanged(nil, metadata, &leaseLost, save)
	require.NoError(t, err)
	assert.Equal(t, 1, store.progressWrites)
	previous, err = client.persistProgressMetadataIfChanged(previous, maps.Clone(metadata), &leaseLost, save)
	require.NoError(t, err)
	assert.Equal(t, 1, store.progressWrites)
	metadata["step"] = "3"
	_, err = client.persistProgressMetadataIfChanged(previous, metadata, &leaseLost, save)
	require.NoError(t, err)
	assert.Equal(t, 2, store.progressWrites)
}

func TestPersistProgressMetadataKeepsPreviousAndRetriesAfterError(t *testing.T) {
	previous := map[string]string{"step": "1"}
	current := map[string]string{"step": "2"}
	store := &exactProgressApplyOperationStore{progressSaveErr: errors.New("storage unavailable")}
	save := func(metadata map[string]string) error { return store.SaveProgressMetadata(t.Context(), 17, metadata) }
	leaseLost := false

	got, err := (&LocalClient{}).persistProgressMetadataIfChanged(previous, current, &leaseLost, save)
	require.Error(t, err)
	assert.Equal(t, previous, got)
	store.progressSaveErr = nil
	got, err = (&LocalClient{}).persistProgressMetadataIfChanged(got, current, &leaseLost, save)
	require.NoError(t, err)
	assert.Equal(t, current, got)
	assert.Equal(t, 2, store.progressWrites)
}

func TestPersistProgressMetadataStopsAfterLeaseLoss(t *testing.T) {
	store := &exactProgressApplyOperationStore{progressSaveErr: storage.ErrApplyLeaseLost}
	save := func(metadata map[string]string) error { return store.SaveProgressMetadata(t.Context(), 17, metadata) }
	leaseLost := false

	previous, err := (&LocalClient{}).persistProgressMetadataIfChanged(nil, map[string]string{"step": "1"}, &leaseLost, save)
	require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
	assert.True(t, leaseLost)
	_, err = (&LocalClient{}).persistProgressMetadataIfChanged(previous, map[string]string{"step": "2"}, &leaseLost, save)
	require.NoError(t, err)
	assert.Equal(t, 1, store.progressWrites)
}

func TestLoadStoredProgressMetadataMergesVitessResumeFieldsLast(t *testing.T) {
	operationID := int64(18)
	store := &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{{
		ID:                   operationID,
		ProgressMetadata:     `{"phase":"copying","branch_name":"progress-branch"}`,
		EngineResumeMetadata: `{"branch_name":"resume-branch","deploy_request_url":"https://example.com/request"}`,
	}}}
	client := &LocalClient{
		config:  LocalConfig{Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{applyOperations: store},
		logger:  slog.Default(),
	}
	task := &storage.Task{TaskIdentifier: "task-read-progress", ApplyOperationID: &operationID}

	metadata, err := client.loadStoredProgressMetadata(t.Context(), &progressReads{}, task)
	require.NoError(t, err)
	assert.Equal(t, "copying", metadata["phase"])
	assert.Equal(t, "resume-branch", metadata["branch_name"])
	assert.Equal(t, "https://example.com/request", metadata["deploy_request_url"])
}

func TestLoadStoredProgressMetadataReturnsEmptyMapForNull(t *testing.T) {
	operationID := int64(19)
	store := &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{{
		ID:               operationID,
		ProgressMetadata: "null",
	}}}
	client := &LocalClient{
		storage: &exactProgressStorage{applyOperations: store},
		logger:  slog.Default(),
	}
	task := &storage.Task{TaskIdentifier: "task-read-null-progress", ApplyOperationID: &operationID}

	metadata, err := client.loadStoredProgressMetadata(t.Context(), &progressReads{}, task)
	require.NoError(t, err)
	assert.NotNil(t, metadata)
	assert.Empty(t, metadata)
}

func TestApplyCancelHandleDoesNotCancelNewerOwner(t *testing.T) {
	client := &LocalClient{}
	oldCtx, oldCancel := context.WithCancelCause(t.Context())
	oldGeneration := client.setApplyCancel(oldCancel)
	oldHandle := client.currentApplyCancel()

	newCtx, newCancel := context.WithCancelCause(t.Context())
	defer newCancel(nil)
	newGeneration := client.setApplyCancel(newCancel)

	client.cancelApplyHandle(oldHandle, nil)
	assert.Equal(t, oldGeneration, oldHandle.generation)
	require.Eventually(t, func() bool {
		return oldCtx.Err() != nil
	}, time.Second, 10*time.Millisecond)
	assert.NoError(t, newCtx.Err())

	client.clearApplyCancel(oldGeneration)
	currentHandle := client.currentApplyCancel()
	assert.Equal(t, newGeneration, currentHandle.generation)
	assert.NotNil(t, currentHandle.cancel)

	client.clearApplyCancel(newGeneration)
	assert.Nil(t, client.currentApplyCancel().cancel)
}

// errControlRequestStore fails GetByOperation so the projection's release-latch
// read can be driven into its fail-closed path.
type errControlRequestStore struct {
	storage.ControlRequestStore
	err error
}

func (s *errControlRequestStore) GetByOperation(context.Context, int64, storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	return nil, s.err
}

type testControlRequestStore struct {
	storage.ControlRequestStore
	requests          []*storage.ApplyControlRequest
	getByOperationErr error
}

func (s *testControlRequestStore) RequestPending(_ context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	for _, existing := range s.requests {
		if existing.ApplyID == req.ApplyID && existing.Operation == req.Operation {
			if existing.Status == storage.ControlRequestPending {
				return cloneTestControlRequest(existing), true, nil
			}
			existing.Status = storage.ControlRequestPending
			existing.RequestedBy = req.RequestedBy
			existing.ErrorMessage = ""
			existing.Metadata = append(existing.Metadata[:0], req.Metadata...)
			existing.CompletedAt = nil
			existing.UpdatedAt = time.Now()
			existing.Revision++
			return cloneTestControlRequest(existing), false, nil
		}
	}
	stored := cloneTestControlRequest(req)
	stored.ID = int64(len(s.requests) + 1)
	s.requests = append(s.requests, stored)
	return cloneTestControlRequest(stored), false, nil
}

func (s *testControlRequestStore) UpdateMetadata(_ context.Context, applyID int64, operation storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	for _, req := range slices.Backward(s.requests) {
		if req.ApplyID != applyID || req.Operation != operation {
			continue
		}
		metadata, err := update(cloneTestControlRequest(req))
		if err != nil {
			return true, err
		}
		if metadata != nil {
			req.Metadata = metadata
		}
		return true, nil
	}
	return false, nil
}

func (s *testControlRequestStore) RequestPendingCommand(ctx context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	commandID, err := req.ControlCommandID()
	if err != nil {
		return nil, false, err
	}
	existing, err := s.GetByOperation(ctx, req.ApplyID, req.Operation)
	if err != nil {
		return nil, false, err
	}
	if settled, err := existing.SettledByControlCommand(commandID); err != nil {
		return nil, false, err
	} else if settled {
		return existing, false, nil
	}
	return s.RequestPending(ctx, req)
}

func (s *testControlRequestStore) GetPending(_ context.Context, applyID int64, operation storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	for _, v := range slices.Backward(s.requests) {
		req := v
		if req.ApplyID == applyID && req.Operation == operation && req.Status == storage.ControlRequestPending {
			return cloneTestControlRequest(req), nil
		}
	}
	return nil, nil
}

func (s *testControlRequestStore) ListPending(_ context.Context, applyID int64) ([]*storage.ApplyControlRequest, error) {
	var pending []*storage.ApplyControlRequest
	for _, req := range s.requests {
		if req.ApplyID == applyID && req.Status == storage.ControlRequestPending {
			pending = append(pending, cloneTestControlRequest(req))
		}
	}
	slices.SortStableFunc(pending, func(a, b *storage.ApplyControlRequest) int {
		return strings.Compare(string(a.Operation), string(b.Operation))
	})
	return pending, nil
}

func (s *testControlRequestStore) GetByOperation(_ context.Context, applyID int64, operation storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if s.getByOperationErr != nil {
		return nil, s.getByOperationErr
	}
	for _, v := range slices.Backward(s.requests) {
		req := v
		if req.ApplyID == applyID && req.Operation == operation {
			return cloneTestControlRequest(req), nil
		}
	}
	return nil, nil
}

func (s *testControlRequestStore) ListSettled(_ context.Context, applyID int64) ([]*storage.ApplyControlRequest, error) {
	var settled []*storage.ApplyControlRequest
	for _, req := range s.requests {
		if req.ApplyID != applyID || req.Status == storage.ControlRequestPending {
			continue
		}
		settled = append(settled, cloneTestControlRequest(req))
	}
	return settled, nil
}

func (s *testControlRequestStore) CompletePending(_ context.Context, applyID int64, operation storage.ControlOperation) error {
	for _, req := range s.requests {
		if req.ApplyID == applyID && req.Operation == operation && req.Status == storage.ControlRequestPending {
			req.Status = storage.ControlRequestCompleted
		}
	}
	return nil
}

func (s *testControlRequestStore) FailPending(_ context.Context, applyID int64, operation storage.ControlOperation, errorMessage string) error {
	for _, req := range s.requests {
		if req.ApplyID == applyID && req.Operation == operation && req.Status == storage.ControlRequestPending {
			req.Status = storage.ControlRequestFailed
			req.ErrorMessage = errorMessage
		}
	}
	return nil
}

func (s *testControlRequestStore) SettlePendingRevision(_ context.Context, target *storage.ApplyControlRequest, status storage.ControlRequestStatus, errorMessage string) (bool, error) {
	for _, req := range s.requests {
		if req.ID != target.ID || req.Revision != target.Revision || req.Status != storage.ControlRequestPending {
			continue
		}
		req.Status = status
		if status == storage.ControlRequestFailed {
			req.ErrorMessage = errorMessage
		}
		return true, nil
	}
	return false, nil
}

// RecordRemoteFailure mirrors the store's contract: a pending row is a live
// request this plane has not forwarded yet, so a settled report describes a
// superseded attempt and is ignored; anything else takes the remote reason.
func (s *testControlRequestStore) RecordRemoteFailure(_ context.Context, req *storage.ApplyControlRequest) (bool, error) {
	for _, existing := range s.requests {
		if existing.ApplyID != req.ApplyID || existing.Operation != req.Operation {
			continue
		}
		if existing.Status == storage.ControlRequestPending {
			return false, nil
		}
		if existing.Status == storage.ControlRequestFailed &&
			existing.ErrorMessage == req.ErrorMessage &&
			existing.RequestedBy == req.RequestedBy {
			return false, nil
		}
		existing.Status = storage.ControlRequestFailed
		existing.ErrorMessage = req.ErrorMessage
		if req.RequestedBy != "" {
			existing.RequestedBy = req.RequestedBy
		}
		return true, nil
	}
	stored := cloneTestControlRequest(req)
	stored.ID = int64(len(s.requests) + 1)
	stored.Status = storage.ControlRequestFailed
	s.requests = append(s.requests, stored)
	return true, nil
}

func cloneTestControlRequest(req *storage.ApplyControlRequest) *storage.ApplyControlRequest {
	if req == nil {
		return nil
	}
	clone := *req
	if req.Metadata != nil {
		clone.Metadata = append([]byte(nil), req.Metadata...)
	}
	return &clone
}

func TestLocalClient_Apply_RequiresEnvironmentField(t *testing.T) {
	client, err := NewLocalClient(LocalConfig{
		Database: "testdb",
		Type:     storage.DatabaseTypeMySQL,
	}, nil, slog.Default())
	require.NoError(t, err)

	_, err = client.Apply(t.Context(), &ternv1.ApplyRequest{
		PlanId:  "plan-123",
		Options: map[string]string{"environment": "development"},
	})
	require.ErrorContains(t, err, "environment is required")
}

// A database-scoped MySQL target DSN diffs the whole database as one unit, so
// a namespace withheld via ignore_namespaces would leave its live tables with
// no declaring file and the diff would plan them as DROP TABLE — the inverse
// of "ignore". The plan must refuse this combination up front rather than
// emit a destructive plan.
func TestPlanWithEngine_RefusesIgnoredNamespacesOnDatabaseScopedMySQLDSN(t *testing.T) {
	client, err := NewLocalClient(LocalConfig{
		Database:  "testdb",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: "user:pass@tcp(localhost:3306)/testdb",
	}, nil, slog.Default())
	require.NoError(t, err)

	_, err = client.planWithEngine(t.Context(), &ternv1.PlanRequest{
		Database:          "testdb",
		IgnoredNamespaces: []string{"local_fixtures"},
	}, "testdb", schema.SchemaFiles{"testdb": {Files: map[string]string{"users.sql": "CREATE TABLE users (id INT)"}}})
	require.Error(t, err)
	assert.True(t, engine.IsPlanRefused(err))
	assert.Contains(t, err.Error(), "ignore_namespaces is not supported for MySQL targets whose DSN names a database")
	assert.Contains(t, err.Error(), "local_fixtures")
}

// A targets entry that selects namespaces withholds the rest the same way
// ignore_namespaces does: they live on another target, or are still on this one
// until moved. On a database-scoped DSN their live tables would have no
// declaring file, so the plan refuses rather than proposing to drop them.
func TestPlanWithEngine_RefusesUnselectedNamespacesOnDatabaseScopedMySQLDSN(t *testing.T) {
	client, err := NewLocalClient(LocalConfig{
		Database:  "orders",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: "user:pass@tcp(localhost:3306)/orders",
	}, nil, slog.Default())
	require.NoError(t, err)

	_, err = client.planWithEngine(t.Context(), &ternv1.PlanRequest{
		Database:             "orders",
		UnselectedNamespaces: []string{"ns_1"},
	}, "orders", schema.SchemaFiles{"ns_0": {Files: map[string]string{"orders.sql": "CREATE TABLE orders (id INT)"}}})
	require.Error(t, err)
	assert.True(t, engine.IsPlanRefused(err))
	assert.Contains(t, err.Error(), "a targets entry that selects namespaces is not supported for MySQL targets whose DSN names a database")
	assert.Contains(t, err.Error(), "unselected namespaces [ns_1] would have their live tables planned as DROP TABLE")
}

func TestRejectUnsafeDDLChangesWithoutOptIn(t *testing.T) {
	changes := []storage.TableChange{{
		Namespace:    "testdb",
		Table:        "users",
		DDL:          "ALTER TABLE `users` DROP COLUMN `legacy_id`",
		Operation:    "alter",
		IsUnsafe:     true,
		UnsafeReason: "DROP COLUMN removes data",
	}}

	err := rejectUnsafeDDLChangesWithoutOptIn("plan-unsafe", changes, storage.ApplyOptions{})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "DROP COLUMN removes data")
	assert.NoError(t, rejectUnsafeDDLChangesWithoutOptIn("plan-unsafe", changes, storage.ApplyOptions{AllowUnsafe: true}))
}

// TestRejectUnsafeVSchemaChangesWithoutOptIn verifies dispatch admission
// re-checks the stored plan's VSchema disclosures: a recorded deletion is
// refused without opt-in even though a VSchema-only scope carries no table
// DDL, opt-in admits it, and an additive VSchema change queues freely.
func TestRejectUnsafeVSchemaChangesWithoutOptIn(t *testing.T) {
	unsafePlan := &storage.Plan{
		PlanIdentifier: "plan-vschema-unsafe",
		Namespaces: map[string]*storage.NamespacePlanData{
			"payments": {
				Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded":true}`},
				Metadata: map[string]string{
					storage.PlanMetadataVSchemaChanged:   "true",
					storage.PlanMetadataVSchemaDeletions: `[{"kind":"vindex","name":"email_idx","reason":"removing vindex email_idx changes query routing"}]`,
				},
			},
		},
	}

	err := rejectUnsafeVSchemaChangesWithoutOptIn(unsafePlan, storage.ApplyOptions{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `unsafe VSchema change in namespace "payments"`)
	assert.Contains(t, err.Error(), "removing vindex email_idx changes query routing")
	assert.Contains(t, err.Error(), "allow_unsafe=true")

	assert.NoError(t, rejectUnsafeVSchemaChangesWithoutOptIn(unsafePlan, storage.ApplyOptions{AllowUnsafe: true}))

	additivePlan := &storage.Plan{
		PlanIdentifier: "plan-vschema-additive",
		Namespaces: map[string]*storage.NamespacePlanData{
			"payments": {
				Artifacts: map[string]string{storage.VSchemaArtifactName: `{"sharded":true}`},
				Metadata:  map[string]string{storage.PlanMetadataVSchemaChanged: "true"},
			},
		},
	}
	assert.NoError(t, rejectUnsafeVSchemaChangesWithoutOptIn(additivePlan, storage.ApplyOptions{}))
}

func TestLocalClient_ProgressRequiresApplyID(t *testing.T) {
	client := &LocalClient{logger: slog.Default()}

	_, err := client.Progress(t.Context(), &ternv1.ProgressRequest{
		Environment: "staging",
	})
	require.ErrorContains(t, err, "apply_id is required")
}

func TestLocalClient_ProgressByApplyIDReturnsNotFoundForMissingApplyData(t *testing.T) {
	testCases := []struct {
		name      string
		apply     *storage.Apply
		tasks     []*storage.Task
		wantError error
	}{
		{
			name:      "missing apply",
			wantError: storage.ErrApplyNotFound,
		},
		{
			name:      "missing tasks",
			apply:     &storage.Apply{ID: 42, ApplyIdentifier: "apply-missing-tasks"},
			wantError: storage.ErrTaskNotFound,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client := &LocalClient{
				storage: &exactProgressStorage{
					applies:         &exactProgressApplyStore{apply: tc.apply},
					tasks:           &exactProgressTaskStore{tasks: tc.tasks},
					applyOperations: &exactProgressApplyOperationStore{},
				},
				logger: slog.Default(),
			}

			_, err := client.Progress(t.Context(), &ternv1.ProgressRequest{
				ApplyId:     "apply-missing",
				Environment: "staging",
			})
			require.ErrorIs(t, err, tc.wantError)
		})
	}
}

// A VSchema-only apply carries no task rows — it is driven by a task-less
// group_finalizer. Progress must serve such an apply from its operation rows
// (the operator maintains apply.State by deriving it from them) rather than
// failing it as "no tasks".
func TestLocalClient_ProgressServesTaskLessApplyFromOperations(t *testing.T) {
	client := &LocalClient{
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: &storage.Apply{
				ID: 7, ApplyIdentifier: "apply-vschema-only", State: state.Apply.Completed,
			}},
			tasks: &exactProgressTaskStore{},
			applyOperations: &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{
				{ID: 1, OperationKind: storage.ApplyOperationKindGroupFinalizer, State: state.ApplyOperation.Completed},
			}},
		},
		logger: slog.Default(),
	}

	resp, err := client.Progress(t.Context(), &ternv1.ProgressRequest{
		ApplyId:     "apply-vschema-only",
		Environment: "staging",
	})
	require.NoError(t, err)
	assert.True(t, isTerminalProtoState(resp.State), "task-less completed apply should report a terminal state, got %v", resp.State)
}

func TestLocalClient_ProgressCarriesStoredProgressMetadata(t *testing.T) {
	operationID := int64(20)
	apply := &storage.Apply{ID: 8, ApplyIdentifier: "apply-postgres-progress", Engine: storage.EnginePostgres, State: state.Apply.Running}
	client := &LocalClient{
		config: LocalConfig{Type: storage.DatabaseTypePostgres},
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: apply},
			tasks: &exactProgressTaskStore{tasks: []*storage.Task{{
				ApplyID: apply.ID, ApplyOperationID: &operationID, TaskIdentifier: "task-postgres-progress", Engine: storage.EnginePostgres, State: state.Task.Running,
			}}},
			applyOperations: &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{{
				ID: operationID, ProgressMetadata: `{"phase":"preflight","step":"2","steps_total":"2"}`,
			}}},
		},
		logger: slog.Default(),
	}

	resp, err := client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: apply.ApplyIdentifier})
	require.NoError(t, err)
	assert.Equal(t, "preflight", resp.Metadata["phase"])
	assert.Equal(t, "2", resp.Metadata["step"])
}

// A stopped change's window to resume rides in its operation's stored
// metadata, and the control plane stores that window before it completes a
// stop. A read that cannot load the operation must fail rather than answer
// "stopped" with no window, which the control plane would take as "no window"
// and clear the window it stored (CO-12). An operation row that does not exist
// still serves the read without metadata, as an older data plane does.
func TestLocalClient_ProgressOfAStoppedApplyFailsWhenItsOperationCannotBeRead(t *testing.T) {
	operationID := int64(21)
	apply := &storage.Apply{ID: 9, ApplyIdentifier: "apply-stopped-window", Engine: storage.EngineSpirit, State: state.Apply.Stopped}
	progress := func(operations *exactProgressApplyOperationStore) (*ternv1.ProgressResponse, error) {
		client := &LocalClient{
			config: LocalConfig{Type: storage.DatabaseTypeMySQL},
			storage: &exactProgressStorage{
				applies: &exactProgressApplyStore{apply: apply},
				tasks: &exactProgressTaskStore{tasks: []*storage.Task{{
					ApplyID: apply.ID, ApplyOperationID: &operationID, TaskIdentifier: "task-stopped-window", Engine: storage.EngineSpirit, State: state.Task.Stopped,
				}}},
				applyOperations: operations,
			},
			logger: slog.Default(),
		}
		return client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: apply.ApplyIdentifier})
	}

	storageDown := errors.New("dial tcp 10.0.0.1:3306: connect: connection refused")
	_, err := progress(&exactProgressApplyOperationStore{err: storageDown})
	require.ErrorIs(t, err, storageDown, "a stopped apply is not served without the window its operation stores")

	resp, err := progress(&exactProgressApplyOperationStore{})
	require.NoError(t, err)
	assert.Equal(t, ternv1.State_STATE_STOPPED, resp.State)
	assert.Empty(t, resp.Metadata[apitypes.ResumeWindowMetadataKey])
}

func groupedResumeStateClient(databaseType string, applyOperations storage.ApplyOperationStore) *LocalClient {
	return &LocalClient{
		config:  LocalConfig{Database: "testdb", Type: databaseType},
		storage: &exactProgressStorage{applyOperations: applyOperations},
		logger:  slog.Default(),
	}
}

// A grouped resume must hand the engine its persisted state so the engine
// reattaches to in-flight work instead of starting a duplicate schema change.
func TestGroupedResumeStateUsesPersistedEngineState(t *testing.T) {
	operationID := int64(11)
	apply := &storage.Apply{ID: 4, ApplyIdentifier: "apply-resume-state", Database: "testdb", DatabaseType: storage.DatabaseTypeVitess}
	tasks := []*storage.Task{{TaskIdentifier: "task-a", ApplyOperationID: &operationID}}
	persistedMetadata := `{"branch_name":"branch-9","deploy_request_id":9}`
	store := &exactProgressApplyOperationStore{data: &storage.EngineResumeState{
		ApplyOperationID: operationID,
		MigrationContext: "ctx-resume",
		Metadata:         persistedMetadata,
	}}
	client := groupedResumeStateClient(storage.DatabaseTypeVitess, store)

	resumeState, err := client.groupedResumeState(t.Context(), apply, tasks)
	require.NoError(t, err)
	assert.Equal(t, "ctx-resume", resumeState.MigrationContext)
	assert.JSONEq(t, persistedMetadata, resumeState.Metadata)
}

// Absent persisted state is expected for engines that reattach through durable
// database-side checkpoints: the resume proceeds from the schema change
// context alone instead of failing the recovery attempt.
func TestGroupedResumeStateFallsBackToContextWhenAbsent(t *testing.T) {
	operationID := int64(11)
	apply := &storage.Apply{ID: 4, ApplyIdentifier: "apply-resume-absent", Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	tasks := []*storage.Task{{TaskIdentifier: "task-a", ApplyOperationID: &operationID}}
	client := groupedResumeStateClient(storage.DatabaseTypeMySQL, &exactProgressApplyOperationStore{})

	resumeState, err := client.groupedResumeState(t.Context(), apply, tasks)
	require.NoError(t, err)
	assert.Equal(t, "apply-resume-absent", resumeState.MigrationContext)
	assert.Empty(t, resumeState.Metadata)
}

// A storage read failure is distinct from absent state: the resume attempt
// must fail so a later attempt can retry with intact persisted state, instead
// of launching engine work that may duplicate an in-flight schema change.
func TestGroupedResumeStateFailsOnStorageError(t *testing.T) {
	operationID := int64(11)
	apply := &storage.Apply{ID: 4, ApplyIdentifier: "apply-resume-storage-error", Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	tasks := []*storage.Task{{TaskIdentifier: "task-a", ApplyOperationID: &operationID}}
	storageErr := errors.New("storage unavailable")
	client := groupedResumeStateClient(storage.DatabaseTypeMySQL, &exactProgressApplyOperationStore{err: storageErr})

	_, err := client.groupedResumeState(t.Context(), apply, tasks)
	require.ErrorIs(t, err, storageErr)
	assert.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	assert.ErrorContains(t, err, "apply-resume-storage-error")
}

// A Vitess apply whose tasks cannot be resolved to an apply operation cannot
// prove there is no in-flight deploy request to reattach to, so the resume
// fails closed. Engines that reattach from the schema change context alone
// proceed without an apply operation.
func TestGroupedResumeStateRequiresApplyOperationForVitess(t *testing.T) {
	tasks := []*storage.Task{{TaskIdentifier: "task-unlinked"}}

	vitessApply := &storage.Apply{ApplyIdentifier: "apply-unlinked-vitess", Database: "testdb", DatabaseType: storage.DatabaseTypeVitess}
	vitessClient := groupedResumeStateClient(storage.DatabaseTypeVitess, &exactProgressApplyOperationStore{})
	_, err := vitessClient.groupedResumeState(t.Context(), vitessApply, tasks)
	require.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	assert.ErrorContains(t, err, "apply-unlinked-vitess")

	mysqlApply := &storage.Apply{ApplyIdentifier: "apply-unlinked-mysql", Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	mysqlClient := groupedResumeStateClient(storage.DatabaseTypeMySQL, &exactProgressApplyOperationStore{})
	resumeState, err := mysqlClient.groupedResumeState(t.Context(), mysqlApply, tasks)
	require.NoError(t, err)
	assert.Equal(t, "apply-unlinked-mysql", resumeState.MigrationContext)
	assert.Empty(t, resumeState.Metadata)
}

// A Vitess apply dwelling in a revert phase has engine work in flight by
// definition, so absent persisted resume state cannot mean "start fresh" —
// a fresh engine apply would re-deploy the reviewed schema change on top of
// the revert. The resume must fail closed so recovery retries against intact
// storage instead of re-applying reverted DDL.
func TestGroupedResumeStateFailsClosedForRevertPhaseVitessApply(t *testing.T) {
	operationID := int64(11)
	for _, applyState := range []string{state.Apply.RevertWindow, state.Apply.Reverting, state.Apply.SkippingRevert} {
		t.Run(applyState, func(t *testing.T) {
			apply := &storage.Apply{
				ID:              4,
				ApplyIdentifier: "apply-revert-phase",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeVitess,
				State:           applyState,
			}
			tasks := []*storage.Task{{TaskIdentifier: "task-a", ApplyOperationID: &operationID}}
			client := groupedResumeStateClient(storage.DatabaseTypeVitess, &exactProgressApplyOperationStore{})

			_, err := client.groupedResumeState(t.Context(), apply, tasks)
			require.ErrorIs(t, err, errGroupedResumeStateUnavailable)
			assert.ErrorContains(t, err, "apply-revert-phase")
			assert.ErrorContains(t, err, applyState)
		})
	}
}

// reattachResumeFixture builds a Vitess apply that has already reattached to an
// in-flight deploy request: the engine accepts the grouped resume, so the apply
// owner must not write terminal failure when post-accept resume-state handling
// goes wrong. The fake engine's plan keeps the task active through the final
// schema check so the resume reaches the post-accept persistence path.
func reattachResumeFixture(applyOperations storage.ApplyOperationStore, applyResult *engine.ApplyResult) (*LocalClient, *storage.Apply, []*storage.Task, *storage.Plan, *exactProgressApplyStore) {
	operationID := int64(7)
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-reattach-vitess",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Engine:          storage.EnginePlanetScale,
		State:           state.Apply.Recovering,
	}
	tasks := []*storage.Task{{
		ID:               7,
		ApplyID:          apply.ID,
		ApplyOperationID: &operationID,
		TaskIdentifier:   "task-reattach",
		Database:         "testdb",
		DatabaseType:     storage.DatabaseTypeVitess,
		Engine:           storage.EnginePlanetScale,
		Namespace:        "commerce",
		TableName:        "users",
		DDL:              "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		DDLAction:        "alter",
		State:            state.Task.Recovering,
	}}
	plan := &storage.Plan{PlanIdentifier: "plan-reattach"}
	eng := &fakeControlEngine{
		planResult: &engine.PlanResult{Changes: []engine.SchemaChange{{
			Namespace: "commerce",
			TableChanges: []engine.TableChange{{
				Table: "users",
				DDL:   "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			}},
		}}},
		applyResult: applyResult,
	}
	applyStore := &exactProgressApplyStore{apply: apply}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies:         applyStore,
			tasks:           &exactProgressTaskStore{tasks: tasks},
			applyOperations: applyOperations,
		},
		planetscaleEngine: eng,
		logger:            slog.Default(),
	}
	return client, apply, tasks, plan, applyStore
}

// After the engine accepts the grouped resume a deploy request is running on the
// provider. A failure to persist the returned resume state is storage
// uncertainty, not a failed schema change: the apply owner exits non-terminally
// so an operator can retry against the in-flight work instead of abandoning it.
func TestLaunchAtomicResumeSaveFailureStaysRecoverable(t *testing.T) {
	store := &exactProgressApplyOperationStore{
		data: &storage.EngineResumeState{
			ApplyOperationID: 7,
			MigrationContext: "ctx-reattach",
			Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
		},
		saveErr: errors.New("storage unavailable"),
	}
	applyResult := &engine.ApplyResult{
		Accepted: true,
		ResumeState: &engine.ResumeState{
			MigrationContext: "ctx-reattach",
			Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
		},
	}
	client, apply, tasks, plan, applyStore := reattachResumeFixture(store, applyResult)

	err := client.launchAtomicResume(t.Context(), apply, tasks, plan, apply.GetOptions().Map(), "Recovering from checkpoint", false, false, false)

	require.Error(t, err)
	assert.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	assert.ErrorContains(t, err, "apply-reattach-vitess")
	assert.False(t, state.IsTerminalApplyState(applyStore.apply.State),
		"in-flight apply must stay recoverable, not terminal: got %s", applyStore.apply.State)
	assert.NotEqual(t, state.Apply.Failed, applyStore.apply.State)
}

// The Vitess poll loop is driven by resume-state metadata, so an accepted resume
// that returns no metadata leaves the owner unable to track the in-flight deploy
// request. That ambiguity is non-terminal: the owner exits for operator retry
// rather than failing an apply whose deploy request is still running.
func TestLaunchAtomicResumeMissingMetadataStaysRecoverable(t *testing.T) {
	store := &exactProgressApplyOperationStore{
		data: &storage.EngineResumeState{
			ApplyOperationID: 7,
			MigrationContext: "ctx-reattach",
			Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
		},
	}
	applyResult := &engine.ApplyResult{
		Accepted: true,
		ResumeState: &engine.ResumeState{
			MigrationContext: "ctx-reattach",
			Metadata:         "",
		},
	}
	client, apply, tasks, plan, applyStore := reattachResumeFixture(store, applyResult)

	err := client.launchAtomicResume(t.Context(), apply, tasks, plan, apply.GetOptions().Map(), "Recovering from checkpoint", false, false, false)

	require.Error(t, err)
	assert.ErrorIs(t, err, errGroupedResumeStateUnavailable)
	assert.ErrorContains(t, err, "apply-reattach-vitess")
	assert.False(t, state.IsTerminalApplyState(applyStore.apply.State),
		"in-flight apply must stay recoverable, not terminal: got %s", applyStore.apply.State)
	assert.NotEqual(t, state.Apply.Failed, applyStore.apply.State)
}

// A resumed apply whose tasks all reached reverted has no remaining engine
// work, so the resume terminalizes it directly. The terminal state must be
// derived from the task states — an apply whose schema changes were rolled
// back finishes as reverted, never as a false completed success.
func TestLaunchAtomicResumeAllRevertedTasksTerminalizeAsReverted(t *testing.T) {
	client, apply, tasks, plan, applyStore := reattachResumeFixture(&exactProgressApplyOperationStore{}, nil)
	apply.State = state.Apply.Reverting
	tasks[0].State = state.Task.Reverted

	err := client.launchAtomicResume(t.Context(), apply, tasks, plan, apply.GetOptions().Map(), "Recovering from checkpoint", false, false, false)

	require.NoError(t, err)
	assert.Equal(t, state.Apply.Reverted, applyStore.apply.State)
	require.NotNil(t, applyStore.apply.CompletedAt)
	assert.Equal(t, state.Task.Reverted, tasks[0].State, "terminal task state must not be rewritten by the resume")
}

// A Vitess apply paused for retry is recovered by handing the engine the
// persisted state of its deploy request, which keeps running on the provider.
// A transient error the engine reports while reattaching to it (the provider
// rate limiting the deploy request lookup) says nothing about the change, so
// the recovery pauses the apply again for a later claim to reattach, instead
// of failing an apply whose deploy request is still live. The same transient
// error fails the apply when the engine did not report a reattach: a resume
// with no persisted engine work, or one whose engine gave up on the stored
// deploy request and started afresh, keeps the start-of-work policy. A
// revert-phase apply is never paused, so it fails on a reattach error too.
func TestGroupedResumeTransientReattachFailurePausesVitessApply(t *testing.T) {
	persisted := &storage.EngineResumeState{
		ApplyOperationID: 7,
		MigrationContext: "ctx-reattach",
		Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
	}
	reattachErr := fmt.Errorf("%w: get deploy request #5 on resume: rate limited", engine.ErrReattachFailed)
	freshErr := errors.New("create branch: rate limited")
	cases := []struct {
		name       string
		stored     *storage.EngineResumeState
		engineErr  error
		applyState string
		taskState  string
		wantApply  string
		wantTask   string
	}{
		{"paused apply reattaching to its deploy request pauses again", persisted, reattachErr, state.Apply.FailedRetryable, state.Task.Pending, state.Apply.FailedRetryable, state.Task.FailedRetryable},
		{"resume with no persisted engine work fails", nil, freshErr, state.Apply.FailedRetryable, state.Task.Pending, state.Apply.Failed, state.Task.Failed},
		{"resume whose engine started afresh fails", persisted, freshErr, state.Apply.FailedRetryable, state.Task.Pending, state.Apply.Failed, state.Task.Failed},
		{"revert-phase apply reattaching to its deploy request fails", persisted, reattachErr, state.Apply.RevertWindow, state.Task.RevertWindow, state.Apply.Failed, state.Task.Failed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, apply, tasks, plan, applyStore := reattachResumeFixture(&exactProgressApplyOperationStore{data: tc.stored}, nil)
			client.planetscaleEngine.(*fakeControlEngine).applyErr = tc.engineErr
			apply.State = tc.applyState
			tasks[0].State = tc.taskState

			err := client.launchAtomicResume(t.Context(), apply, tasks, plan, apply.GetOptions().Map(), "Apply resumed from checkpoint", false, false, false)
			require.Error(t, err)
			handled := client.handleGroupedResumeFailure(t.Context(), apply, tasks, err)

			assert.Equal(t, tc.wantApply, applyStore.apply.State)
			assert.Equal(t, tc.wantTask, tasks[0].State)
			assert.Contains(t, applyStore.apply.ErrorMessage, "rate limited")
			if tc.wantApply == state.Apply.FailedRetryable {
				assert.NoError(t, handled, "the pause is stored, so the drive exits cleanly")
			}
		})
	}
}

// After the engine accepts a grouped Vitess apply, a deploy request is live on
// the provider. A failure to persist the engine resume state is storage
// uncertainty, not a failed schema change: the apply pauses for operator retry
// so the resume path reattaches to the in-flight deploy request instead of
// permanently failing an apply whose remote work is still running.
func TestExecuteGroupedApplySaveFailureAfterAcceptPausesForRetry(t *testing.T) {
	operationID := int64(7)
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-grouped-save-failure",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Engine:          storage.EnginePlanetScale,
		State:           state.Apply.Pending,
	}
	tasks := []*storage.Task{{
		ID:               7,
		ApplyID:          apply.ID,
		ApplyOperationID: &operationID,
		TaskIdentifier:   "task-grouped-save-failure",
		Database:         "testdb",
		DatabaseType:     storage.DatabaseTypeVitess,
		Namespace:        "commerce",
		TableName:        "users",
		DDL:              "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		DDLAction:        "alter",
		State:            state.Task.Pending,
	}}
	plan := &storage.Plan{
		PlanIdentifier: "plan-grouped-save-failure",
		Namespaces:     map[string]*storage.NamespacePlanData{"commerce": {}},
	}
	applyStore := &exactProgressApplyStore{apply: apply}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies:         applyStore,
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{},
			applyOperations: &exactProgressApplyOperationStore{saveErr: errors.New("storage unavailable")},
		},
		planetscaleEngine: &fakeControlEngine{applyResult: &engine.ApplyResult{
			Accepted: true,
			ResumeState: &engine.ResumeState{
				MigrationContext: "ctx-grouped",
				Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
			},
		}},
		heartbeatInterval: time.Hour,
		logger:            slog.Default(),
	}

	require.NoError(t, client.executeGroupedApply(t.Context(), apply, tasks, plan, nil, false))

	assert.True(t, state.IsState(applyStore.apply.State, state.Apply.FailedRetryable),
		"apply must pause for operator retry, got %s", applyStore.apply.State)
	assert.Nil(t, applyStore.apply.CompletedAt)
	assert.Contains(t, applyStore.apply.ErrorMessage, "failed to save engine resume state")
	for _, task := range tasks {
		assert.True(t, state.IsState(task.State, state.Task.FailedRetryable),
			"task must pause for operator retry, got %s", task.State)
	}
}

// groupedStartFixture builds a fresh grouped Spirit drive over two tables whose
// engine reports completed on its first poll, so a drive that goes on to poll
// settles the apply as completed.
func groupedStartFixture(taskUpdateErr func(*storage.Task) error) (*LocalClient, *storage.Apply, []*storage.Task, *storage.Plan, *snapshotApplyStore, *fakeControlEngine) {
	apply := &storage.Apply{
		ID: 42, ApplyIdentifier: "apply-grouped-start", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Pending,
	}
	tasks := []*storage.Task{
		{ID: 1, ApplyID: apply.ID, TaskIdentifier: "task-orders", Database: "testdb", Namespace: "testdb", TableName: "orders",
			DDL: "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)", DDLAction: "alter", State: state.Task.Pending},
		{ID: 2, ApplyID: apply.ID, TaskIdentifier: "task-users", Database: "testdb", Namespace: "testdb", TableName: "users",
			DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "alter", State: state.Task.Pending},
	}
	plan := &storage.Plan{PlanIdentifier: "plan-grouped-start", Namespaces: map[string]*storage.NamespacePlanData{"testdb": {}}}
	applyStore := &snapshotApplyStore{stored: *apply}
	eng := &fakeControlEngine{progressResult: &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"}}
	client := &LocalClient{
		config:       LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		spiritEngine: eng,
		storage: &exactProgressStorage{
			applies: applyStore,
			tasks: &exactProgressTaskStore{tasks: tasks, updateErr: func(_ context.Context, task *storage.Task) error {
				if state.IsState(task.State, state.Task.Running) {
					return taskUpdateErr(task)
				}
				return nil
			}},
			controlRequests: &testControlRequestStore{},
			applyOperations: &exactProgressApplyOperationStore{},
		},
		heartbeatInterval:        time.Hour,
		taskPollIntervalOverride: time.Millisecond,
		logger:                   slog.Default(),
	}
	return client, apply, tasks, plan, applyStore, eng
}

// The engine has accepted the work, so a storage failure writing the tasks as
// running is storage uncertainty, not a failed schema change. The drive stops
// before polling, pauses the apply for operator retry rather than driving on
// over tasks storage does not hold as running, and halts the accepted engine
// work under its own claim as it returns.
func TestExecuteGroupedApplyTaskStartWriteFailurePausesForRetry(t *testing.T) {
	client, apply, tasks, plan, applyStore, eng := groupedStartFixture(func(*storage.Task) error {
		return errors.New("storage unavailable")
	})
	halts := &haltRecordingControlEngine{fakeControlEngine: eng}
	client.spiritEngine = halts
	drive := driveContext(t.Context(), "token-a")

	require.NoError(t, client.executeGroupedApply(drive, apply, tasks, plan, nil, false))

	assert.True(t, state.IsState(applyStore.stored.State, state.Apply.FailedRetryable),
		"apply must pause for operator retry, got %s", applyStore.stored.State)
	assert.Contains(t, applyStore.stored.ErrorMessage, "mark task task-orders running for apply apply-grouped-start")
	for _, task := range tasks {
		assert.True(t, state.IsState(task.State, state.Task.FailedRetryable),
			"task %s must pause for operator retry, got %s", task.TableName, task.State)
	}
	assert.Nil(t, eng.progressReq, "a drive that could not record the start never polls the engine")
	assert.Equal(t, []string{driveWorkOwner(drive)}, halts.haltOwners, "the accepted work is halted under the drive's own owner")
}

// A task start write refused because another driver holds the lease is not the
// schema change's failure and not this driver's to settle: the drive stands
// down, leaves the apply and its tasks as stored for the lease holder, and
// halts the engine work it started under its own claim.
func TestExecuteGroupedApplyTaskStartWriteLeaseLostStandsDown(t *testing.T) {
	client, apply, tasks, plan, applyStore, eng := groupedStartFixture(func(*storage.Task) error {
		return fmt.Errorf("apply apply-grouped-start lease taken by another driver: %w", storage.ErrApplyLeaseLost)
	})
	halts := &haltRecordingControlEngine{fakeControlEngine: eng}
	client.spiritEngine = halts
	drive := driveContext(t.Context(), "token-a")

	require.NoError(t, client.executeGroupedApply(drive, apply, tasks, plan, nil, false))

	assert.True(t, state.IsState(applyStore.stored.State, state.Apply.Running),
		"the apply stays as stored for the lease holder, got %s", applyStore.stored.State)
	for _, task := range tasks {
		assert.True(t, state.IsState(task.State, state.Task.Pending),
			"task %s is not recorded running or settled, got %s", task.TableName, task.State)
		assert.Nil(t, task.StartedAt)
	}
	assert.Nil(t, eng.progressReq, "a displaced drive never polls the engine")
	assert.Equal(t, []string{driveWorkOwner(drive)}, halts.haltOwners, "the accepted work is halted under the drive's own owner")
}

// stateRecordingApplyStore records the state of every apply write it stores.
type stateRecordingApplyStore struct {
	*snapshotApplyStore
	written []string
}

func (s *stateRecordingApplyStore) Update(ctx context.Context, apply *storage.Apply) error {
	s.written = append(s.written, apply.State)
	return s.snapshotApplyStore.Update(ctx, apply)
}

// A drive that holds only its operation's claim records its tasks as running
// but leaves the parent apply's running state to the operator's projection: it
// sends no parent write for the start, and goes on to poll the accepted work
// rather than reading the skipped write as a failure.
func TestExecuteGroupedApplyOperationScopedStartSkipsTheParentWrite(t *testing.T) {
	client, apply, tasks, plan, applyStore, eng := groupedStartFixture(func(*storage.Task) error { return nil })
	recorder := &stateRecordingApplyStore{snapshotApplyStore: applyStore}
	client.storage.(*exactProgressStorage).applies = recorder
	drive := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: 7, Owner: "driver", Token: "op-token"})

	require.NoError(t, client.executeGroupedApply(drive, apply, tasks, plan, nil, false))

	assert.NotContains(t, recorder.written, state.Apply.Running, "the parent apply's running state is not this drive's to write")
	for _, task := range tasks {
		assert.NotNil(t, task.StartedAt, "task %s is recorded running", task.TableName)
	}
	assert.NotNil(t, eng.progressReq, "the drive polls the accepted work")
}

// refusingStateApplyStore refuses the write that records the apply in one
// state and stores every other.
type refusingStateApplyStore struct {
	*snapshotApplyStore
	refuse string
	err    error
}

func (s *refusingStateApplyStore) Update(ctx context.Context, apply *storage.Apply) error {
	if state.IsState(apply.State, s.refuse) {
		return s.err
	}
	return s.snapshotApplyStore.Update(ctx, apply)
}

// A storage failure writing the apply's own running state, after the tasks
// were recorded running, pauses the apply for operator retry the same way, and
// leaves the in-memory apply at the state storage holds when the pause is
// recorded from it.
func TestExecuteGroupedApplyApplyStartWriteFailurePausesForRetry(t *testing.T) {
	operationID := int64(7)
	apply := &storage.Apply{
		ID: 42, ApplyIdentifier: "apply-grouped-start-vitess", Database: "testdb",
		DatabaseType: storage.DatabaseTypeVitess, Engine: storage.EnginePlanetScale, State: state.Apply.Pending,
	}
	tasks := []*storage.Task{{
		ID: 7, ApplyID: apply.ID, ApplyOperationID: &operationID, TaskIdentifier: "task-grouped-start",
		Database: "testdb", DatabaseType: storage.DatabaseTypeVitess, Namespace: "commerce", TableName: "users",
		DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "alter", State: state.Task.Pending,
	}}
	plan := &storage.Plan{PlanIdentifier: "plan-grouped-start-vitess", Namespaces: map[string]*storage.NamespacePlanData{"commerce": {}}}
	snapshot := &snapshotApplyStore{stored: *apply}
	eng := &fakeControlEngine{
		applyResult: &engine.ApplyResult{
			Accepted: true,
			ResumeState: &engine.ResumeState{
				MigrationContext: "ctx-grouped",
				Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
			},
		},
		progressResult: &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"},
	}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies: &refusingStateApplyStore{
				snapshotApplyStore: snapshot,
				refuse:             state.Apply.ValidatingDeployRequest,
				err:                errors.New("storage unavailable"),
			},
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{},
			applyOperations: &exactProgressApplyOperationStore{},
		},
		planetscaleEngine:        eng,
		heartbeatInterval:        time.Hour,
		taskPollIntervalOverride: time.Millisecond,
		logger:                   slog.Default(),
	}

	require.NoError(t, client.executeGroupedApply(t.Context(), apply, tasks, plan, nil, false))

	assert.True(t, state.IsState(snapshot.stored.State, state.Apply.FailedRetryable),
		"apply must pause for operator retry, got %s", snapshot.stored.State)
	assert.Contains(t, snapshot.stored.ErrorMessage, "record apply apply-grouped-start-vitess")
	assert.True(t, state.IsState(tasks[0].State, state.Task.FailedRetryable),
		"task must pause for operator retry, got %s", tasks[0].State)
	assert.Nil(t, eng.progressReq, "a drive that could not record the start never polls the engine")
}

// Rebuilt resume changes must preserve each task's namespace and table so
// engines key per-table progress on the same identity the stored tasks carry.
func TestGroupedResumeChangesGroupsTasksByNamespace(t *testing.T) {
	tasks := []*storage.Task{
		{Namespace: "commerce", TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "alter"},
		{Namespace: "commerce", TableName: "orders", DDL: "CREATE TABLE `orders` (`id` bigint unsigned NOT NULL)", DDLAction: "create"},
		{Namespace: "billing", TableName: "invoices", DDL: "ALTER TABLE `invoices` ADD COLUMN `due_at` datetime", DDLAction: "alter"},
	}

	changes, err := groupedResumeChanges(tasks, nil, nil)
	require.NoError(t, err)

	require.Len(t, changes, 2)
	assert.Equal(t, "commerce", changes[0].Namespace)
	require.Len(t, changes[0].TableChanges, 2)
	assert.Equal(t, "users", changes[0].TableChanges[0].Table)
	assert.Equal(t, tasks[0].DDL, changes[0].TableChanges[0].DDL)
	assert.Equal(t, ddl.StatementAlterTable, changes[0].TableChanges[0].Operation)
	assert.Equal(t, "orders", changes[0].TableChanges[1].Table)
	assert.Equal(t, tasks[1].DDL, changes[0].TableChanges[1].DDL)
	assert.Equal(t, ddl.StatementCreateTable, changes[0].TableChanges[1].Operation)
	assert.Equal(t, "billing", changes[1].Namespace)
	require.Len(t, changes[1].TableChanges, 1)
	assert.Equal(t, "invoices", changes[1].TableChanges[0].Table)
	assert.Equal(t, tasks[2].DDL, changes[1].TableChanges[0].DDL)
	assert.Equal(t, ddl.StatementAlterTable, changes[1].TableChanges[0].Operation)
}

// A resumed grouped apply rebuilds the engine changes from the stored DDL
// tasks, grouped per namespace, preserving each table's DDL and operation so the
// engine keys per-table progress on the same namespace/table pairs.
func TestGroupedResumeChangesPreservesDDL(t *testing.T) {
	tasks := []*storage.Task{
		{Namespace: "commerce", TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "alter"},
	}

	changes, err := groupedResumeChanges(tasks, nil, nil)
	require.NoError(t, err)

	require.Len(t, changes, 1)
	assert.Equal(t, "commerce", changes[0].Namespace)
	require.Len(t, changes[0].TableChanges, 1)
	assert.Equal(t, "users", changes[0].TableChanges[0].Table)
	assert.Equal(t, tasks[0].DDL, changes[0].TableChanges[0].DDL)
	assert.Equal(t, ddl.StatementAlterTable, changes[0].TableChanges[0].Operation)
	for _, tc := range changes[0].TableChanges {
		assert.NotEmpty(t, tc.DDL, "resume changes must not contain an empty-DDL table change")
	}
}

func TestGroupedResumeChangesPreservesMultiNamespaceScopedTasks(t *testing.T) {
	tasks := []*storage.Task{
		{Namespace: "commerce", TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "alter"},
		{Namespace: "routing", TableName: "lookup", DDL: "ALTER TABLE `lookup` ADD COLUMN `region` varchar(32)", DDLAction: "alter"},
	}

	changes, err := groupedResumeChanges(tasks, nil, nil)
	require.NoError(t, err)

	require.Len(t, changes, 2)
	byNamespace := make(map[string]engine.SchemaChange)
	for _, change := range changes {
		byNamespace[change.Namespace] = change
	}
	commerce := byNamespace["commerce"]
	require.Len(t, commerce.TableChanges, 1)
	assert.Equal(t, "users", commerce.TableChanges[0].Table)
	assert.Equal(t, "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", commerce.TableChanges[0].DDL)
	assert.Equal(t, ddl.StatementAlterTable, commerce.TableChanges[0].Operation)
	routing := byNamespace["routing"]
	require.Len(t, routing.TableChanges, 1)
	assert.Equal(t, "lookup", routing.TableChanges[0].Table)
	assert.Equal(t, ddl.StatementAlterTable, routing.TableChanges[0].Operation)
}

func TestTaskTargetShardsReturnsSortedUniqueShardSelector(t *testing.T) {
	tasks := []*storage.Task{
		{Shard: "80-"},
		{Shard: ""},
		{Shard: "-80"},
		{Shard: "80-"},
	}

	assert.Equal(t, []string{"-80", "80-"}, taskTargetShards(tasks))
}

func TestLocalClient_ProcessPendingStopControlRequest(t *testing.T) {
	apply := &storage.Apply{
		ID:              123,
		ApplyIdentifier: "apply-stop-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	task := &storage.Task{
		ID:             456,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-stop-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Running,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStop,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	standDown, err := client.processPendingStopControlRequest(t.Context(), apply)
	require.NoError(t, err)
	assert.True(t, standDown)
	assert.Equal(t, 1, fakeEngine.stopCount)
	assert.Equal(t, state.Task.Stopped, task.State)
	assert.Equal(t, state.Apply.Stopped, apply.State)
	controlReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	assert.Nil(t, controlReq)
	assert.True(t, hasLogMessageContaining(logs.logs, "Stop requested: 1 table stopped, 0 skipped (caller: cli:alice)"))
}

// TestLocalClient_StopSupersedesPendingCutover covers a deferred-cutover apply
// parked at waiting_for_cutover that receives cutover and then stop before the
// next drive tick. The stop takes effect first, and the queued cutover is failed
// with a reason the operator can act on rather than left pending. Once a later
// start brings the copy back to waiting_for_cutover, the drive finds no cutover
// to take, so the table is not swapped until the operator issues a fresh one.
func TestLocalClient_StopSupersedesPendingCutover(t *testing.T) {
	apply := &storage.Apply{
		ID:              129,
		ApplyIdentifier: "apply-stop-supersedes-cutover",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	task := &storage.Task{
		ID:             462,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-stop-supersedes-cutover",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForCutover,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{
		{
			ID:          1,
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationCutover,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:alice",
		},
		{
			ID:          2,
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStop,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:bob",
		},
	}}
	fakeEngine := &fakeControlEngine{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	standDown, err := client.processPendingStopControlRequest(t.Context(), apply)
	require.NoError(t, err)
	assert.True(t, standDown)
	assert.Equal(t, 1, fakeEngine.stopCount)
	require.Equal(t, state.Apply.Stopped, apply.State)

	cutoverReq, err := controlRequests.GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverReq)
	assert.Equal(t, storage.ControlRequestFailed, cutoverReq.Status)
	assert.Equal(t, cutoverSupersededByStopMessage, cutoverReq.ErrorMessage)
	stopReq, err := controlRequests.GetByOperation(t.Context(), apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, stopReq)
	assert.Equal(t, storage.ControlRequestCompleted, stopReq.Status)

	// A later start resumes the copy, which parks at waiting_for_cutover again.
	apply.State = state.Apply.WaitingForCutover
	task.State = state.Task.WaitingForCutover
	require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task}))
	assert.Equal(t, 0, fakeEngine.cutoverCount, "the table must not be swapped without a cutover issued after the stop")
	assert.Equal(t, state.Apply.WaitingForCutover, apply.State)
}

// failFirstCutoverSettleStore fails the first FailPending of a cutover request,
// the way a transient storage error would while a stop settles the cutover it
// superseded.
type failFirstCutoverSettleStore struct {
	*testControlRequestStore
	failed bool
}

func (s *failFirstCutoverSettleStore) FailPending(ctx context.Context, applyID int64, op storage.ControlOperation, msg string) error {
	if op == storage.ControlOperationCutover && !s.failed {
		s.failed = true
		return errors.New("transient storage error")
	}
	return s.testControlRequestStore.FailPending(ctx, applyID, op, msg)
}

// TestLocalClient_StopKeepsItsGateUntilTheSupersededCutoverSettles covers a
// stop whose write settling the queued cutover fails. The stop stays pending,
// so the owner's retry settles the cutover before the stop completes, and the
// copy a later start parks at waiting_for_cutover is not swapped by the old
// command.
func TestLocalClient_StopKeepsItsGateUntilTheSupersededCutoverSettles(t *testing.T) {
	apply := &storage.Apply{ID: 129, ApplyIdentifier: "apply-stop-gate", Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging", State: state.Apply.WaitingForCutover}
	task := &storage.Task{ID: 462, ApplyID: apply.ID, TaskIdentifier: "task-stop-gate", Database: "testdb", Namespace: "testdb", DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.WaitingForCutover}
	base := &testControlRequestStore{requests: []*storage.ApplyControlRequest{
		{ID: 1, ApplyID: apply.ID, Operation: storage.ControlOperationCutover, Status: storage.ControlRequestPending, RequestedBy: "cli:alice"},
		{ID: 2, ApplyID: apply.ID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending, RequestedBy: "cli:bob"},
	}}
	controlRequests := &failFirstCutoverSettleStore{testControlRequestStore: base}
	fakeEngine := &fakeControlEngine{}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	_, err := client.processPendingStopControlRequest(t.Context(), apply)
	require.ErrorContains(t, err, "transient storage error")
	stopReq, err := base.GetByOperation(t.Context(), apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, stopReq)
	assert.Equal(t, storage.ControlRequestPending, stopReq.Status, "the stop must stay pending until the cutover it superseded is settled")

	_, err = client.processPendingStopControlRequest(t.Context(), apply)
	require.NoError(t, err)

	cutoverReq, err := base.GetByOperation(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, cutoverReq)
	assert.Equal(t, storage.ControlRequestFailed, cutoverReq.Status, "the owner's retry settles the cutover queued before the stop")
	assert.Equal(t, cutoverSupersededByStopMessage, cutoverReq.ErrorMessage)
	stopReq, err = base.GetByOperation(t.Context(), apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, stopReq)
	assert.Equal(t, storage.ControlRequestCompleted, stopReq.Status)

	// A later start resumes the copy, which parks again.
	apply.State = state.Apply.WaitingForCutover
	task.State = state.Task.WaitingForCutover
	require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task}))
	assert.Equal(t, 0, fakeEngine.cutoverCount, "the table must not be swapped without a cutover issued after the stop")
}

func TestLocalClient_ProcessPendingCancelControlRequest(t *testing.T) {
	apply := &storage.Apply{
		ID:              123,
		ApplyIdentifier: "apply-cancel-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	task := &storage.Task{
		ID:             456,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cancel-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Running,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCancel,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	standDown, err := client.processPendingCancelControlRequest(t.Context(), apply)
	require.NoError(t, err)
	assert.True(t, standDown)
	assert.Equal(t, 1, fakeEngine.cancelCount)
	assert.Equal(t, 0, fakeEngine.stopCount)
	assert.Equal(t, state.Task.Cancelled, task.State)
	assert.Equal(t, state.Apply.Cancelled, apply.State)
	require.NotNil(t, apply.CompletedAt)
	controlReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCancel)
	require.NoError(t, err)
	assert.Nil(t, controlReq)
	assert.True(t, hasLogMessageContaining(logs.logs, "Cancel requested: 1 table cancelled, 0 skipped (caller: cli:alice)"))
}

// unsettledControlEngine reports a stop or cancel as not settled for its
// first unsettled calls, standing in for the Spirit engine while the runner
// it interrupted is still alive, and then lets the control through.
type unsettledControlEngine struct {
	*fakeControlEngine
	unsettled int
	err       error
}

func (e *unsettledControlEngine) Stop(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	if e.unsettled > 0 {
		e.unsettled--
		e.stopCount++
		return nil, e.err
	}
	e.progressResult = nil
	return e.fakeControlEngine.Stop(ctx, req)
}

func (e *unsettledControlEngine) Cancel(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	if e.unsettled > 0 {
		e.unsettled--
		e.cancelCount++
		return nil, e.err
	}
	e.progressResult = nil
	return e.fakeControlEngine.Cancel(ctx, req)
}

// A durable stop or cancel whose engine call ends at the engine's settle
// ceiling, because the runner it interrupted will not come down, is not
// settled. While the drive holds its claim it sends the command again, so a
// peer whose engine cannot see the runner never gets to settle it, and the
// apply's timeline says the command is waiting. A drive whose context ends
// leaves the request pending and the apply and its task in their state, so the
// command is sent again on the next claim; it is never resolved as done or
// failed. The engine reports the change as still in motion while its runner is
// alive, as the Spirit engine does.
func TestLocalClient_PendingControlStaysPendingWhileTheEngineHasNotSettled(t *testing.T) {
	cases := map[string]struct {
		operation    storage.ControlOperation
		liveState    engine.State
		calls        func(e *fakeControlEngine) int
		process      func(c *LocalClient, ctx context.Context, apply *storage.Apply) (bool, error)
		settledTask  string
		settledApply string
		waitingEvent string
	}{
		"stop": {
			operation: storage.ControlOperationStop,
			liveState: engine.StateRunning,
			calls:     func(e *fakeControlEngine) int { return e.stopCount },
			process: func(c *LocalClient, ctx context.Context, apply *storage.Apply) (bool, error) {
				return c.processPendingStopControlRequest(ctx, apply)
			},
			settledTask:  state.Task.Stopped,
			settledApply: state.Apply.Stopped,
			waitingEvent: "The stop is waiting for the interrupted schema change to come down",
		},
		"cancel": {
			operation: storage.ControlOperationCancel,
			liveState: engine.StateCancelled,
			calls:     func(e *fakeControlEngine) int { return e.cancelCount },
			process: func(c *LocalClient, ctx context.Context, apply *storage.Apply) (bool, error) {
				return c.processPendingCancelControlRequest(ctx, apply)
			},
			settledTask:  state.Task.Cancelled,
			settledApply: state.Apply.Cancelled,
			waitingEvent: "The cancel is waiting for the interrupted schema change to come down",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			apply := &storage.Apply{
				ID:              124,
				ApplyIdentifier: "apply-not-settled-" + name,
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     "staging",
				State:           state.Apply.Running,
			}
			task := &storage.Task{
				ID:             457,
				ApplyID:        apply.ID,
				TaskIdentifier: "task-not-settled-" + name,
				Database:       "testdb",
				Namespace:      "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "users",
				State:          state.Task.Running,
			}
			controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
				ApplyID:     apply.ID,
				Operation:   tc.operation,
				Status:      storage.ControlRequestPending,
				RequestedBy: "cli:alice",
			}}}
			fakeEngine := &fakeControlEngine{progressResult: &engine.ProgressResult{State: tc.liveState}}
			eng := &unsettledControlEngine{
				fakeControlEngine: fakeEngine,
				unsettled:         1,
				err:               &engine.NotSettledError{Err: fmt.Errorf("%s on database testdb tables [users]: the runner has not returned within the 2m0s settle ceiling. Send the %s again once it has", name, name)},
			}
			logs := &mockApplyLogStore{}
			client := &LocalClient{
				config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
				storage: &exactProgressStorage{
					applies:         &exactProgressApplyStore{apply: apply},
					tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
					logs:            logs,
					controlRequests: controlRequests,
				},
				spiritEngine: eng,
				logger:       slog.Default(),
			}

			// The drive is ending: the command is not sent again, and the
			// request stays pending for the next claim.
			ending, cancel := context.WithCancel(t.Context())
			cancel()
			_, err := tc.process(client, ending, apply)
			require.Error(t, err, "a control the engine has not settled must not be reported as done")
			assert.True(t, engine.IsNotSettled(err), "the engine's not-settled error reaches the drive")
			assert.Equal(t, 1, tc.calls(fakeEngine), "a drive that is ending does not send the command again")
			assert.Equal(t, state.Task.Running, task.State, "the task is not recorded settled while its runner is alive")
			assert.Equal(t, state.Apply.Running, apply.State, "the apply is not recorded settled while its runner is alive")
			assert.True(t, hasLogMessageContaining(logs.logs, tc.waitingEvent), "the timeline says the command is waiting")
			pending, err := controlRequests.GetPending(t.Context(), apply.ID, tc.operation)
			require.NoError(t, err)
			require.NotNil(t, pending, "the durable request stays pending to be sent again")
			assert.Equal(t, storage.ControlRequestPending, pending.Status)
			assert.Empty(t, pending.ErrorMessage, "the request is not failed")

			// The next drive holds its claim: the first send is not settled
			// either, and the drive sends the command again without exiting
			// until the runner has come down and the engine settles it.
			eng.unsettled = 1
			eng.progressResult = &engine.ProgressResult{State: tc.liveState}
			standDown, err := tc.process(client, t.Context(), apply)
			require.NoError(t, err)
			assert.True(t, standDown)
			assert.Equal(t, 3, tc.calls(fakeEngine), "the drive sent the command again within the same claim")
			assert.Equal(t, tc.settledTask, task.State)
			assert.Equal(t, tc.settledApply, apply.State)
			pending, err = controlRequests.GetPending(t.Context(), apply.ID, tc.operation)
			require.NoError(t, err)
			assert.Nil(t, pending, "the retried request resolves once the engine settles")
			resolved, err := controlRequests.GetByOperation(t.Context(), apply.ID, tc.operation)
			require.NoError(t, err)
			require.NotNil(t, resolved)
			assert.Equal(t, storage.ControlRequestCompleted, resolved.Status)
		})
	}
}

// A pending cancel can be consumed after the engine's schema change has
// already reached its completed terminal state — the change landed before the
// cancel arrived. The engine rejects the cancel as already-completed, and the
// drive must settle the apply and its tasks to completed (the authoritative
// engine outcome) and complete the durable cancel request. Leaving the request
// pending would have the operator re-claim the apply and re-run the doomed
// cancel on every poll forever.
func TestLocalClient_ProcessPendingCancelSettlesCompletedEngineChange(t *testing.T) {
	apply := &storage.Apply{
		ID:              321,
		ApplyIdentifier: "apply-cancel-completed",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.ValidatingDeployRequest,
	}
	task := &storage.Task{
		ID:             654,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cancel-completed",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForDeploy,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCancel,
		Status:      storage.ControlRequestPending,
		RequestedBy: "github:alice",
	}}}
	fakeEngine := &fakeControlEngine{
		cancelErr: engine.NewAlreadyCompletedError("Cancel rejected: deploy request #121 on database `mydb` had already completed."),
	}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	standDown, err := client.processPendingCancelControlRequest(t.Context(), apply)
	require.NoError(t, err)
	assert.True(t, standDown)
	assert.Equal(t, 1, fakeEngine.cancelCount)
	assert.Equal(t, state.Task.Completed, task.State, "the task must adopt the engine's completed outcome, not cancelled")
	assert.Equal(t, 100, task.ProgressPercent, "a completed task reports full progress")
	require.NotNil(t, task.CompletedAt)
	assert.Equal(t, state.Apply.Completed, apply.State, "the apply must adopt the engine's completed outcome, not cancelled")
	require.NotNil(t, apply.CompletedAt)
	controlReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCancel)
	require.NoError(t, err)
	assert.Nil(t, controlReq, "the durable cancel request must settle so the operator stops re-running the cancel")
	settled, err := controlRequests.GetByOperation(t.Context(), apply.ID, storage.ControlOperationCancel)
	require.NoError(t, err)
	require.NotNil(t, settled)
	assert.Equal(t, storage.ControlRequestFailed, settled.Status,
		"the change landed, so the cancel did not take effect and must resolve as a rejection the PR comment can surface")
	assert.Equal(t, "the schema change completed before the cancel could take effect. The change is live on the target",
		settled.ErrorMessage)
	assert.True(t, hasLogMessageContaining(logs.logs, "Cancel arrived after the schema change completed on the engine, so the apply is recorded as completed (1 tasks completed, 0 already terminal) (caller: github:alice)"))
	assert.True(t, hasLogMessageContaining(logs.logs, "Cancel did not take effect: the schema change completed before the cancel could take effect. The change is live on the target (caller: github:alice)"))
}

// The stop counterpart: a pending stop consumed after the engine's schema
// change already completed settles the apply and its tasks to completed and
// completes the durable stop request, instead of recording a landed change as
// stopped or retrying a rejection that can never succeed.
func TestLocalClient_ProcessPendingStopSettlesCompletedEngineChange(t *testing.T) {
	apply := &storage.Apply{
		ID:              322,
		ApplyIdentifier: "apply-stop-completed",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.ValidatingDeployRequest,
	}
	task := &storage.Task{
		ID:             655,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-stop-completed",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForDeploy,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStop,
		Status:      storage.ControlRequestPending,
		RequestedBy: "github:alice",
	}}}
	fakeEngine := &fakeControlEngine{
		stopErr: engine.NewAlreadyCompletedError("Cancel rejected: deploy request #121 on database `mydb` had already completed."),
	}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	standDown, err := client.processPendingStopControlRequest(t.Context(), apply)
	require.NoError(t, err)
	assert.True(t, standDown)
	assert.Equal(t, 1, fakeEngine.stopCount)
	assert.Equal(t, state.Task.Completed, task.State, "the task must adopt the engine's completed outcome, not stopped")
	assert.Equal(t, 100, task.ProgressPercent, "a completed task reports full progress")
	require.NotNil(t, task.CompletedAt)
	assert.Equal(t, state.Apply.Completed, apply.State, "the apply must adopt the engine's completed outcome, not stopped")
	require.NotNil(t, apply.CompletedAt)
	controlReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	assert.Nil(t, controlReq, "the durable stop request must complete so the operator stops re-running the stop")
	assert.True(t, hasLogMessageContaining(logs.logs, "Stop arrived after the schema change completed on the engine, so the apply is recorded as completed (1 tasks completed, 0 already terminal) (caller: github:alice)"))
}

// Settling a completed-on-engine control operation is only real once the
// task's completed state durably lands. When the task store refuses the write
// — here a lease-guarded update that lost the drive's lease to a peer driver —
// the settle must fail closed instead of resolving the durable cancel request
// and terminalizing the apply over a task row that durably stays non-terminal.
// The request stays pending so a later claim redoes the settle under a current
// lease, and the durable log records no transition the task row does not carry.
func TestLocalClient_ProcessPendingCancelFailsClosedWhenSettleWriteRefused(t *testing.T) {
	apply := &storage.Apply{
		ID:              323,
		ApplyIdentifier: "apply-cancel-settle-refused",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.ValidatingDeployRequest,
	}
	task := &storage.Task{
		ID:             656,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cancel-settle-refused",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForDeploy,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCancel,
		Status:      storage.ControlRequestPending,
		RequestedBy: "github:alice",
	}}}
	fakeEngine := &fakeControlEngine{
		cancelErr: engine.NewAlreadyCompletedError("Cancel rejected: deploy request #121 on database `mydb` had already completed."),
	}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: apply},
			tasks: &updateFailingTaskStore{
				exactProgressTaskStore: &exactProgressTaskStore{tasks: []*storage.Task{task}},
				updateErr:              storage.ErrApplyLeaseLost,
			},
			logs:            logs,
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	_, err := client.processPendingCancelControlRequest(t.Context(), apply)
	require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
	assert.ErrorContains(t, err, task.TaskIdentifier)
	assert.False(t, state.IsState(apply.State, state.Apply.Completed),
		"the apply must not settle completed over a refused task write, got %s", apply.State)
	assert.Nil(t, apply.CompletedAt)
	controlReq, reqErr := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCancel)
	require.NoError(t, reqErr)
	require.NotNil(t, controlReq, "the durable cancel request must stay pending so a later claim redoes the settle")
	assert.Equal(t, storage.ControlRequestPending, controlReq.Status)
	assert.Empty(t, logs.logs, "the durable log must not claim a transition the task row does not carry")
}

func TestLocalClient_ProcessPendingStopControlRequestContinuesToQueuedStart(t *testing.T) {
	// A stop and a start can race into the same operator claim: the apply is
	// already stopped while a stop request is still pending, and a start request
	// arrives alongside it. Completing the stop must report not-standDown so the
	// resume continues to the queued start in the same claim, instead of leaving
	// the apply stopped with a pending start the claim lease-freshness gate
	// cannot re-claim until the lease goes stale.
	apply := &storage.Apply{
		ID:              789,
		ApplyIdentifier: "apply-stop-then-start",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Stopped,
	}
	task := &storage.Task{
		ID:             987,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-stop-then-start",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Stopped,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{
		{
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStop,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:stopper",
		},
		{
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:starter",
		},
	}}
	fakeEngine := &fakeControlEngine{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	standDown, err := client.processPendingStopControlRequest(t.Context(), apply)
	require.NoError(t, err)
	assert.False(t, standDown, "a queued start must keep the claim resuming instead of exiting after the stop")

	stopReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	assert.Nil(t, stopReq, "the resolved stop request must be completed")

	startReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.NotNil(t, startReq, "the start request must remain pending for the resume drive to complete")
}

func TestLocalClient_ProcessPendingStartControlRequestWaitsForPendingStop(t *testing.T) {
	apply := &storage.Apply{
		ID:              123,
		ApplyIdentifier: "apply-start-after-stop",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForDeploy,
	}
	task := &storage.Task{
		ID:             456,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-start-after-stop",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForDeploy,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{
		{
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStop,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:stopper",
		},
		{
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:starter",
		},
	}}
	fakeEngine := &fakeControlEngine{progressResult: &engine.ProgressResult{State: engine.StateCompleted}}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	handled, err := client.processPendingStartControlRequest(t.Context(), apply, apply.GetOptions().Map(), false)
	require.NoError(t, err)
	assert.False(t, handled)
	assert.Equal(t, 0, fakeEngine.startCount, "pending stop must win before start is processed")
	startReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.NotNil(t, startReq, "start request remains pending until stop is resolved")
}

func TestLocalClient_ProcessPendingStartControlRequestStartsDeferredDeploy(t *testing.T) {
	apply := &storage.Apply{
		ID:              123,
		ApplyIdentifier: "apply-deferred-start",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForDeploy,
	}
	task := &storage.Task{
		ID:             456,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-deferred-start",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForDeploy,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:starter",
	}}}
	fakeEngine := &fakeControlEngine{progressResult: &engine.ProgressResult{State: engine.StateCompleted}}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	handled, err := client.processPendingStartControlRequest(t.Context(), apply, apply.GetOptions().Map(), false)
	require.NoError(t, err)
	assert.True(t, handled)
	assert.Equal(t, 1, fakeEngine.startCount)
	assert.Equal(t, state.Apply.Completed, apply.State)
	startReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.Nil(t, startReq)
}

// An operator starts a deferred deploy and the engine refuses it permanently,
// retiring the change so nothing can deploy it later. The apply fails with the
// refusal, as it does when the automatic start is refused, rather than staying
// waiting for the next poll to read the retired change as a cancel nobody
// asked for, and the start request fails with the same refusal.
func TestLocalClient_ProcessPendingStartControlRequestFailsApplyOnPermanentRefusal(t *testing.T) {
	apply := &storage.Apply{
		ID:              123,
		ApplyIdentifier: "apply-refused-start",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForDeploy,
	}
	task := &storage.Task{
		ID:             456,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-refused-start",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForDeploy,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:starter",
	}}}
	eng := &retiredThenRefusedEngine{&fakeControlEngine{progressResult: &engine.ProgressResult{State: engine.StateWaitingForDeploy}}}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: eng,
		logger:       slog.Default(),
	}

	handled, err := client.processPendingStartControlRequest(t.Context(), apply, apply.GetOptions().Map(), false)

	require.NoError(t, err)
	assert.True(t, handled)
	assert.Equal(t, 1, eng.startCount)
	assert.Equal(t, 1, eng.progressCalls, "the drive reads progress once to confirm nothing started")
	assert.Equal(t, state.Apply.Failed, apply.State)
	assert.Equal(t, "deploy could not start: deploy request #9 needs approval; turn off approvals, then run a new plan and apply.", apply.ErrorMessage)
	assert.Equal(t, state.Task.Failed, task.State)
	startReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.Nil(t, startReq, "the start request is no longer pending")
}

func TestLocalClient_StartQueuesOwnerRequest(t *testing.T) {
	apply := &storage.Apply{
		ID:              123,
		ApplyIdentifier: "apply-stopped-start",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Stopped,
		UpdatedAt:       time.Now(),
	}
	task := &storage.Task{
		ID:             456,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-stopped-start",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Stopped,
		UpdatedAt:      time.Now(),
	}
	controlRequests := &testControlRequestStore{}
	var wakeApplyID, wakeDatabase, wakeEnvironment string
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
			WakeOperator: func(applyIdentifier, database, environment string) {
				wakeApplyID = applyIdentifier
				wakeDatabase = database
				wakeEnvironment = environment
			},
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: &fakeControlEngine{},
		logger:       slog.Default(),
	}

	resp, err := client.Start(t.Context(), &ternv1.StartRequest{ApplyId: apply.ApplyIdentifier})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.True(t, resp.Accepted)
	assert.Equal(t, int64(1), resp.StartedCount)
	assert.Equal(t, state.Apply.Stopped, apply.State)
	assert.Equal(t, state.Task.Stopped, task.State)

	startReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, startReq)
	assert.Equal(t, "tern-grpc", startReq.RequestedBy)
	assert.Equal(t, apply.ApplyIdentifier, wakeApplyID)
	assert.Equal(t, apply.Database, wakeDatabase)
	assert.Equal(t, apply.Environment, wakeEnvironment)
}

// A revert-window apply has already cut over, so a durable stop request against
// it is a permanent rejection. Processing it must resolve the request terminally
// (failed) with the operator-facing reason instead of bubbling a retryable error
// that keeps the request pending and spins the operator-owned retry loop forever.
// The apply stays in the revert window for the operator to revert or skip-revert,
// and the drive is told the stop did not take effect: resolving the request and
// pausing the change are separate facts, and only the request was resolved.
func TestLocalClient_ProcessPendingStopControlRequestRejectsRevertWindow(t *testing.T) {
	apply := &storage.Apply{
		ID:              321,
		ApplyIdentifier: "apply-revert-window-stop",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		State:           state.Apply.RevertWindow,
	}
	task := &storage.Task{
		ID:             654,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-revert-window-stop",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeVitess,
		TableName:      "users",
		State:          state.Task.RevertWindow,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStop,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeVitess,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		planetscaleEngine: fakeEngine,
		logger:            slog.Default(),
	}

	standDown, err := client.processPendingStopControlRequest(t.Context(), apply)

	require.NoError(t, err, "a permanent rejection must not bubble a retryable error")
	assert.False(t, standDown, "nothing was paused, so the drive must keep driving rather than settle the apply stopped")
	assert.Equal(t, 0, fakeEngine.stopCount, "stop must not touch the engine for a revert-window apply")
	assert.Equal(t, state.Apply.RevertWindow, apply.State, "revert-window apply must not be recorded as cancelled or stopped")
	assert.Equal(t, state.Task.RevertWindow, task.State, "revert-window task must be preserved")

	pending, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	assert.Nil(t, pending, "the stop request must not be left pending")

	require.Len(t, controlRequests.requests, 1)
	resolved := controlRequests.requests[0]
	assert.Equal(t, storage.ControlRequestFailed, resolved.Status, "the stop request must be terminally failed, not retried")
	assert.Equal(t, "schema change apply-revert-window-stop is in the revert window and has already been applied: use revert to undo it or skip-revert to finalize it", resolved.ErrorMessage)
	assert.True(t, hasLogMessageContaining(logs.logs, "Pending stop request rejected: schema change apply-revert-window-stop is in the revert window"))
}

func TestLocalClient_ProcessPendingCutoverControlRequest(t *testing.T) {
	apply := &storage.Apply{
		ID:              125,
		ApplyIdentifier: "apply-cutover-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	task := &storage.Task{
		ID:             458,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForCutover,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	err := client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task})
	require.NoError(t, err)
	assert.Equal(t, 1, fakeEngine.cutoverCount)
	controlReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	assert.Nil(t, controlReq)
	assert.True(t, hasLogMessageContaining(logs.logs, "Cutover triggered (caller: cli:alice)"))
}

func TestLocalClient_ProcessPendingCutoverControlRequestUsesCompletedTaskForCutoverReadyApply(t *testing.T) {
	apply := &storage.Apply{
		ID:              127,
		ApplyIdentifier: "apply-cutover-completed-task-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	task := &storage.Task{
		ID:             460,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-completed-task-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Completed,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	err := client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task})
	require.NoError(t, err)
	assert.Equal(t, 1, fakeEngine.cutoverCount)
	controlReq, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	assert.Nil(t, controlReq)
}

func TestLocalClient_ProcessPendingCutoverControlRequestWaitsWhenNotReady(t *testing.T) {
	apply := &storage.Apply{
		ID:              128,
		ApplyIdentifier: "apply-cutover-wait-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	task := &storage.Task{
		ID:             461,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-wait-local",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Running,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	err := client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task})
	require.NoError(t, err)
	assert.Equal(t, 0, fakeEngine.cutoverCount)
	pending, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, pending)
	assert.Equal(t, storage.ControlRequestPending, pending.Status)
}

func TestLocalClient_ProcessPendingCutoverControlRequestWaitsWhileRecovering(t *testing.T) {
	apply := &storage.Apply{
		ID:              129,
		ApplyIdentifier: "apply-cutover-recovering-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Recovering,
	}
	task := &storage.Task{
		ID:             462,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-recovering-local",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Recovering,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	err := client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task})
	require.NoError(t, err)
	assert.Equal(t, 0, fakeEngine.cutoverCount)
	pending, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, pending)
	assert.Equal(t, storage.ControlRequestPending, pending.Status)
}

func TestLocalClient_ProcessPendingCutoverControlRequestFailsRejectedRequest(t *testing.T) {
	apply := &storage.Apply{
		ID:              126,
		ApplyIdentifier: "apply-cutover-rejected-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	task := &storage.Task{
		ID:             459,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-rejected-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForCutover,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: &fakeControlEngine{cutoverResult: &engine.ControlResult{Accepted: false, Message: "not ready for cutover"}},
		logger:       slog.Default(),
	}

	err := client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not ready for cutover")
	pending, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	assert.Nil(t, pending)
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, "not ready for cutover", controlRequests.requests[0].ErrorMessage)
}

// An apply parked at waiting_for_cutover gets an operator cutover that the
// engine does not take: the cutover errors or is refused. An engine that yields
// no result is answered by the cutover path as a refusal, so that case runs the
// refusal branch too. The request fails with the engine's reason and the stored apply
// returns to waiting_for_cutover rather than staying at cutting_over with no
// cutover behind it, so the operator's next cutover is recorded as a new
// request and the next drive sends it to the engine.
func TestLocalClient_ProcessPendingCutoverNotAcceptedRestoresApplyState(t *testing.T) {
	tests := []struct {
		name           string
		engine         *fakeControlEngine
		wantRequestErr string
	}{
		{
			name:           "engine cutover fails",
			engine:         &fakeControlEngine{cutoverErr: errors.New("drop sentinel table: connection reset")},
			wantRequestErr: "cutover failed: drop sentinel table: connection reset",
		},
		{
			name:           "engine yields no result, answered as a refusal",
			engine:         &fakeControlEngine{cutoverNoResult: true},
			wantRequestErr: "not accepted",
		},
		{
			name:           "engine refuses the cutover",
			engine:         &fakeControlEngine{cutoverResult: &engine.ControlResult{Accepted: false, Message: "not ready for cutover"}},
			wantRequestErr: "not ready for cutover",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apply := &storage.Apply{
				ID:              132,
				ApplyIdentifier: "apply-cutover-not-accepted-local",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     "staging",
				State:           state.Apply.WaitingForCutover,
			}
			task := &storage.Task{
				ID:             465,
				ApplyID:        apply.ID,
				TaskIdentifier: "task-cutover-not-accepted-local",
				Database:       "testdb",
				Namespace:      "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "users",
				State:          state.Task.WaitingForCutover,
			}
			controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
				ApplyID:     apply.ID,
				Operation:   storage.ControlOperationCutover,
				Status:      storage.ControlRequestPending,
				RequestedBy: "cli:alice",
			}}}
			applies := &exactProgressApplyStore{apply: apply}
			client := &LocalClient{
				config: LocalConfig{
					Database: "testdb",
					Type:     storage.DatabaseTypeMySQL,
				},
				storage: &exactProgressStorage{
					applies:         applies,
					tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
					logs:            &mockApplyLogStore{},
					controlRequests: controlRequests,
				},
				spiritEngine: tt.engine,
				logger:       slog.Default(),
			}

			err := client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantRequestErr)
			assert.Equal(t, 1, tt.engine.cutoverCount)
			assert.Equal(t, state.Apply.WaitingForCutover, apply.State)
			assert.Equal(t, state.Apply.WaitingForCutover, applies.apply.State)
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
			assert.Equal(t, tt.wantRequestErr, controlRequests.requests[0].ErrorMessage)

			// The operator comments cutover again. The stored apply is waiting
			// for cutover, so the API records a new durable request rather than
			// answering that a cutover is already in progress, and the next
			// drive sends it to the engine.
			_, alreadyPending, err := controlRequests.RequestPending(t.Context(), &storage.ApplyControlRequest{
				ApplyID:     apply.ID,
				Operation:   storage.ControlOperationCutover,
				Status:      storage.ControlRequestPending,
				RequestedBy: "cli:alice",
			})
			require.NoError(t, err)
			require.False(t, alreadyPending)
			*tt.engine = fakeControlEngine{cutoverCount: tt.engine.cutoverCount}
			require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task}))
			assert.Equal(t, 2, tt.engine.cutoverCount)
			assert.Equal(t, storage.ControlRequestCompleted, controlRequests.requests[0].Status)
			assert.Equal(t, state.Apply.CuttingOver, applies.apply.State)
		})
	}
}

// newLocalParkedCutoverClient wires a local client with a whole-apply drive
// parked at waiting_for_cutover, one task parked with it, and a pending
// operator cutover request. The apply store keeps a copy of each write, so the
// stored row and the in-memory apply can be asserted separately.
func newLocalParkedCutoverClient(eng *fakeControlEngine) (*LocalClient, *storage.Apply, *mockApplyStore, *exactProgressTaskStore, *testControlRequestStore) {
	apply := &storage.Apply{
		ID:              133,
		ApplyIdentifier: "apply-cutover-restore-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	storedApply := *apply
	applies := &mockApplyStore{apply: &storedApply}
	tasks := &exactProgressTaskStore{tasks: []*storage.Task{{
		ID:             466,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-restore-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForCutover,
	}}}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         applies,
			tasks:           tasks,
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		spiritEngine: eng,
		logger:       slog.Default(),
	}
	return client, apply, applies, tasks, controlRequests
}

// The engine does not take an operator cutover and the write restoring the
// pre-cutover state also fails. The request stays pending instead of failing,
// so the next drive re-sends the cutover from the stored cutting_over rather
// than leaving the apply wedged behind a failed request.
func TestLocalClient_ProcessPendingCutoverRestoreFailureKeepsRequestPending(t *testing.T) {
	eng := &fakeControlEngine{cutoverErr: errors.New("drop sentinel table: connection reset")}
	client, apply, applies, tasks, controlRequests := newLocalParkedCutoverClient(eng)
	applies.laterUpdateErr = errors.New("storage write unavailable")

	err := client.processPendingCutoverControlRequest(t.Context(), apply, tasks.tasks)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cutover failed: drop sentinel table: connection reset")
	assert.Contains(t, err.Error(), "restore apply apply-cutover-restore-local to waiting_for_cutover after unaccepted cutover: storage write unavailable")
	assert.Equal(t, 1, eng.cutoverCount)
	assert.Equal(t, state.Apply.CuttingOver, apply.State, "in-memory apply matches the stored row")
	assert.Equal(t, state.Apply.CuttingOver, applies.apply.State)
	pending, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, pending, "request stays pending so the next drive re-sends the cutover")

	// The storage write recovers and the engine takes the re-sent cutover.
	applies.laterUpdateErr = nil
	*eng = fakeControlEngine{cutoverCount: eng.cutoverCount}
	require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), apply, tasks.tasks))
	assert.Equal(t, 2, eng.cutoverCount)
	assert.Equal(t, storage.ControlRequestCompleted, controlRequests.requests[0].Status)
	assert.Equal(t, state.Apply.CuttingOver, applies.apply.State)
}

// A drive re-sends a still-pending cutover and finds the apply already stored
// as cutting_over by the drive that first sent it. When the engine refuses the
// re-send, the apply returns to the state its tasks derive, so the operator can
// command cutover again instead of being told one is in progress. A task
// already cutting over beside one still waiting is a state the progress sync
// settles, so nothing is written for it. The waiting task is what makes the
// drive send the cutover again at all.
func TestLocalClient_RefusedResentCutoverRestoresStateFromTasks(t *testing.T) {
	tests := []struct {
		name        string
		taskStates  []string
		wantState   string
		wantUpdates int
	}{
		{
			name:        "task parked at waiting_for_cutover",
			taskStates:  []string{state.Task.WaitingForCutover},
			wantState:   state.Apply.WaitingForCutover,
			wantUpdates: 1,
		},
		{
			name:        "one task already cutting over in the engine and one still waiting",
			taskStates:  []string{state.Task.CuttingOver, state.Task.WaitingForCutover},
			wantState:   state.Apply.CuttingOver,
			wantUpdates: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng := &fakeControlEngine{cutoverResult: &engine.ControlResult{Accepted: false, Message: "not ready for cutover"}}
			client, apply, applies, tasks, controlRequests := newLocalParkedCutoverClient(eng)
			apply.State = state.Apply.CuttingOver
			applies.apply.State = state.Apply.CuttingOver
			template := *tasks.tasks[0]
			tasks.tasks = nil
			for i, taskState := range tt.taskStates {
				task := template
				task.ID += int64(i)
				task.TaskIdentifier = fmt.Sprintf("%s-%d", template.TaskIdentifier, i)
				task.State = taskState
				tasks.tasks = append(tasks.tasks, &task)
			}

			err := client.processPendingCutoverControlRequest(t.Context(), apply, tasks.tasks)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "not ready for cutover")
			assert.Equal(t, 1, eng.cutoverCount)
			assert.Equal(t, tt.wantState, apply.State)
			assert.Equal(t, tt.wantState, applies.apply.State)
			assert.Len(t, applies.updates, tt.wantUpdates, "the stored cutting_over is not re-marked; only the restore writes")
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
			assert.Equal(t, "not ready for cutover", controlRequests.requests[0].ErrorMessage)
		})
	}
}

// Under an operation-only lease the parent apply row is not the drive's to
// write: the mark before the cutover stays in memory, and so does the restore
// when the engine refuses it. The request is still failed, so the operator sees
// the refusal and can command cutover again.
func TestLocalClient_RefusedCutoverUnderOperationLeaseNeverWritesParentApply(t *testing.T) {
	eng := &fakeControlEngine{cutoverResult: &engine.ControlResult{Accepted: false, Message: "not ready for cutover"}}
	client, apply, applies, tasks, controlRequests := newLocalParkedCutoverClient(eng)
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{
		ApplyID:     apply.ID,
		OperationID: 7,
		Owner:       "host/1/driver-0",
		Token:       "operation-token",
	})

	err := client.processPendingCutoverControlRequest(ctx, apply, tasks.tasks)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not ready for cutover")
	assert.Equal(t, 1, eng.cutoverCount)
	assert.Equal(t, state.Apply.WaitingForCutover, apply.State, "the in-memory mark is undone")
	assert.Equal(t, state.Apply.WaitingForCutover, applies.apply.State)
	assert.Empty(t, applies.updates, "neither the mark nor the restore writes the parent row")
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, "not ready for cutover", controlRequests.requests[0].ErrorMessage)
}

// A cutover request that the engine backend rejects because it has not yet
// staged the cutover must stay pending: the drive retries it on the next
// progress tick and the operator's command takes effect without being
// re-issued. The rejected attempt records neither a trigger nor a failure in
// the user-visible timeline — only the accepted attempt does.
func TestLocalClient_ProcessPendingCutoverControlRequestRetriesWhenCutoverNotReady(t *testing.T) {
	apply := &storage.Apply{
		ID:              131,
		ApplyIdentifier: "apply-cutover-not-ready-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	task := &storage.Task{
		ID:             464,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-not-ready-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForCutover,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	fakeEngine := &fakeControlEngine{cutoverErr: engine.NewNotReadyError("changes have not been staged")}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		spiritEngine: fakeEngine,
		logger:       slog.Default(),
	}

	require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task}))
	assert.Equal(t, 1, fakeEngine.cutoverCount)
	pending, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, pending, "a not-ready rejection must keep the cutover request pending for the next tick")
	assert.Equal(t, storage.ControlRequestPending, pending.Status)
	assert.False(t, hasLogMessageContaining(logs.logs, "Cutover failed"), "a not-ready rejection must not record a failure in the timeline")
	assert.False(t, hasLogMessageContaining(logs.logs, "Cutover triggered"), "a rejected attempt must not record a trigger in the timeline")

	// The backend finishes staging: the still-pending request is accepted on
	// the next tick and completes.
	fakeEngine.cutoverErr = nil
	require.NoError(t, client.processPendingCutoverControlRequest(t.Context(), apply, []*storage.Task{task}))
	assert.Equal(t, 2, fakeEngine.cutoverCount)
	pending, err = controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	assert.Nil(t, pending, "the accepted cutover must complete the pending request")
	assert.True(t, hasLogMessageContaining(logs.logs, "Cutover triggered (caller: cli:alice)"))
}

// unknownCutoverFixture is a drive parked at waiting_for_cutover with a pending
// cutover request whose first send loses its answer.
type unknownCutoverFixture struct {
	client          *LocalClient
	apply           *storage.Apply
	task            *storage.Task
	controlRequests *testControlRequestStore
	engine          *fakeControlEngine
	logs            *mockApplyLogStore
}

// newUnknownCutoverFixture builds the fixture; a non-zero operationID binds
// the request and the task to that operation.
func newUnknownCutoverFixture(t *testing.T, operationID int64) *unknownCutoverFixture {
	t.Helper()
	apply := &storage.Apply{
		ID:              132,
		ApplyIdentifier: "apply-cutover-outcome-unknown-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	task := &storage.Task{
		ID:             465,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cutover-outcome-unknown-local",
		Database:       "testdb",
		Namespace:      "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.WaitingForCutover,
	}
	request := &storage.ApplyControlRequest{
		ID:          1,
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}
	var ops []*storage.ApplyOperation
	if operationID != 0 {
		task.ApplyOperationID = &operationID
		request.Metadata = storage.CutoverRequestMetadata(operationID)
		ops = []*storage.ApplyOperation{{ID: operationID, ApplyID: apply.ID}}
	}
	fx := &unknownCutoverFixture{
		apply:           apply,
		task:            task,
		controlRequests: &testControlRequestStore{requests: []*storage.ApplyControlRequest{request}},
		engine:          &fakeControlEngine{cutoverErr: engine.NewOutcomeUnknownError("drop sentinel table: connection reset by peer")},
		logs:            &mockApplyLogStore{},
	}
	fx.client = &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            fx.logs,
			controlRequests: fx.controlRequests,
			applyOperations: &exactProgressApplyOperationStore{ops: ops},
		},
		spiritEngine: fx.engine,
		logger:       slog.Default(),
	}
	return fx
}

// pending returns the stored pending cutover request, or nil.
func (fx *unknownCutoverFixture) pending(t *testing.T) *storage.ApplyControlRequest {
	t.Helper()
	req, err := fx.controlRequests.GetPending(t.Context(), fx.apply.ID, storage.ControlOperationCutover)
	require.NoError(t, err)
	return req
}

// A cutover whose engine cannot tell whether the backend took it (the
// connection broke while the request was in flight) must not be failed: the
// cutover may be completing. The request stays pending and records when its
// outcome became unknown, the apply stays cutting_over, and the next tick sends
// the cutover again. A resend that fails before reaching the database (here a
// refused connection) says nothing about the first send, so the request still
// stays pending; the resend that is accepted completes it.
func TestLocalClient_ProcessPendingCutoverControlRequestKeepsRequestPendingWhenOutcomeUnknown(t *testing.T) {
	fx := newUnknownCutoverFixture(t, 0)
	tasks := []*storage.Task{fx.task}

	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, tasks))
	assert.Equal(t, 1, fx.engine.cutoverCount)
	pending := fx.pending(t)
	require.NotNil(t, pending, "an unknown outcome must keep the cutover request pending for the next tick")
	since, err := pending.CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.False(t, since.IsZero(), "the request row records when its outcome became unknown, so a later drive keeps the window")
	assert.Equal(t, state.Apply.CuttingOver, fx.apply.State, "the cutover may have taken, so the apply is not restored")
	assert.True(t, hasLogMessageContaining(fx.logs.logs, "Cutover outcome unknown"))
	assert.False(t, hasLogMessageContaining(fx.logs.logs, "Cutover failed"), "an unknown outcome must not record a failure in the timeline")

	fx.engine.cutoverErr = errors.New("ping database for cutover: dial tcp 10.0.0.1:3306: connect: connection refused")
	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, tasks))
	assert.Equal(t, 2, fx.engine.cutoverCount)
	pending = fx.pending(t)
	require.NotNil(t, pending, "a failed resend must not settle a request whose first send may have cut over")
	resent, err := pending.CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.True(t, since.Equal(resent), "a resend keeps the time the outcome first became unknown")
	assert.Equal(t, state.Apply.CuttingOver, fx.apply.State)
	assert.False(t, hasLogMessageContaining(fx.logs.logs, "Cutover failed"), "a failed resend must not record a failure in the timeline")

	fx.engine.cutoverErr = nil
	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, tasks))
	assert.Equal(t, 3, fx.engine.cutoverCount)
	assert.Nil(t, fx.pending(t), "the accepted cutover must complete the pending request")
}

// A database that stays unreachable for the whole window settles the request
// as unconfirmed instead of keeping it pending forever. The message does not
// claim the cutover failed, and the apply returns to waiting_for_cutover, which
// any cutover state progress reports outranks.
func TestLocalClient_ProcessPendingCutoverControlRequestSettlesAnUnknownOutcomeAfterTheWindow(t *testing.T) {
	fx := newUnknownCutoverFixture(t, 0)
	stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	fx.controlRequests.requests[0].Metadata = stamped
	fx.apply.State = state.Apply.CuttingOver
	fx.engine.cutoverErr = errors.New("ping database for cutover: dial tcp 10.0.0.1:3306: connect: connection refused")

	err = fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task})
	require.Error(t, err)
	assert.Nil(t, fx.pending(t), "the window bounds how long the request stays pending")
	require.Len(t, fx.controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, fx.controlRequests.requests[0].Status)
	assert.Equal(t, cutoverOutcomeUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
	assert.Equal(t, state.Apply.WaitingForCutover, fx.apply.State, "an unconfirmed cutover must not leave the apply wedged in cutting_over")
}

// The same holds for a cutover request bound to one operation of a grouped
// apply: an unknown outcome keeps the request pending, recorded on the row
// without losing the binding, a failed resend keeps it pending, and the window
// settles it as unconfirmed.
func TestLocalClient_TakeBoundCutoverRequestKeepsRequestPendingWhenOutcomeUnknown(t *testing.T) {
	const operationID int64 = 77
	fx := newUnknownCutoverFixture(t, operationID)
	take := func() error {
		return fx.client.takeBoundCutoverRequest(t.Context(), fx.apply, fx.pending(t), operationID, slog.Default())
	}

	require.NoError(t, take())
	pending := fx.pending(t)
	require.NotNil(t, pending, "an unknown outcome must keep the bound cutover request pending")
	bound, err := pending.CutoverOperationID()
	require.NoError(t, err)
	assert.Equal(t, operationID, bound, "recording the unknown outcome keeps the request bound to its operation")
	since, err := pending.CutoverOutcomeUnknownSince(operationID)
	require.NoError(t, err)
	assert.False(t, since.IsZero())

	fx.engine.cutoverErr = errors.New("ping database for cutover: dial tcp 10.0.0.1:3306: connect: connection refused")
	require.NoError(t, take())
	require.NotNil(t, fx.pending(t), "a failed resend must not settle the bound request")
	assert.False(t, hasLogMessageContaining(fx.logs.logs, "Cutover failed"), "an unknown outcome must not record a failure in the timeline")

	stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(operationID, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	fx.controlRequests.requests[0].Metadata = stamped
	require.Error(t, take())
	assert.Nil(t, fx.pending(t), "the window bounds how long the bound request stays pending")
	assert.Equal(t, cutoverOutcomeUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
	assert.Equal(t, 3, fx.engine.cutoverCount)
	assert.True(t, hasLogMessageContaining(fx.logs.logs, cutoverOutcomeUnconfirmedMessage), "settling the request closes the timeline's unknown-outcome entry")
}

// The engine took an earlier send of the cutover, but the write that completes
// the request failed, so the next tick finds the task cutting over and the
// request still pending. The drive completes the request without sending the
// cutover again. An engine that answers a second send with an error would
// otherwise fail the request and record "Cutover failed" while its cutover
// runs. This holds for an unbound request and for one bound to the drive's
// operation.
func TestLocalClient_ProcessPendingCutoverControlRequestCompletesARequestWhoseCutoverIsRunning(t *testing.T) {
	for _, tc := range []struct {
		name        string
		operationID int64
	}{
		{name: "unbound", operationID: 0},
		{name: "bound to the drive's operation", operationID: 77},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newUnknownCutoverFixture(t, tc.operationID)
			fx.apply.State = state.Apply.CuttingOver
			fx.task.State = state.Task.CuttingOver
			fx.engine.cutoverErr = errors.New("start cutover: the schema change is already cutting over")

			require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task}))
			assert.Equal(t, 0, fx.engine.cutoverCount, "a cutover the engine is already running is not sent again")
			require.Len(t, fx.controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestCompleted, fx.controlRequests.requests[0].Status)
			assert.Empty(t, fx.controlRequests.requests[0].ErrorMessage)
			assert.Equal(t, state.Apply.CuttingOver, fx.apply.State, "the apply stays cutting_over while the engine runs the cutover")
			assert.False(t, hasLogMessageContaining(fx.logs.logs, "Cutover failed"), "a running cutover must not record a failure in the timeline")
		})
		t.Run(tc.name+": re-armed after the read", func(t *testing.T) {
			fx := newUnknownCutoverFixture(t, tc.operationID)
			fx.apply.State = state.Apply.CuttingOver
			fx.task.State = state.Task.CuttingOver
			fx.client.storage.(*exactProgressStorage).controlRequests = &reArmAfterReadControlRequestStore{testControlRequestStore: fx.controlRequests}

			require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task}))
			require.Len(t, fx.controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestPending, fx.controlRequests.requests[0].Status, "a newer command re-armed on the row is left for the drive that reads it (CO-6)")
		})
		t.Run(tc.name+": after a send whose answer was lost", func(t *testing.T) {
			fx := newUnknownCutoverFixture(t, tc.operationID)
			tasks := []*storage.Task{fx.task}
			require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, tasks))
			require.NotNil(t, fx.pending(t), "the lost answer keeps the request pending")
			fx.task.State = state.Task.CuttingOver

			require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, tasks))
			assert.Nil(t, fx.pending(t))
			assert.Equal(t, 1, fx.engine.cutoverCount, "the cutover is not sent a second time")
			last := fx.logs.logs[len(fx.logs.logs)-1].Message
			assert.Equal(t, "Cutover confirmed: the schema change is cutting over", last, "the timeline does not end on a resend that never happens")
		})
	}
}

// A pending unbound cutover request beside a task the engine is cutting over
// waits while the apply is recovering, and completes even with a stop
// pending: the cutover is running, so the request is answered with what
// happened rather than failed as superseded by the stop (CO-4).
func TestLocalClient_RunningCutoverRequestWaitsForRecoveryAndIsNotSupersededByAStop(t *testing.T) {
	t.Run("recovering", func(t *testing.T) {
		fx := newUnknownCutoverFixture(t, 0)
		fx.apply.State = state.Apply.Recovering
		fx.task.State = state.Task.CuttingOver

		require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task}))
		assert.NotNil(t, fx.pending(t), "the request waits for recovery to finish")
		assert.Equal(t, 0, fx.engine.cutoverCount)
	})
	t.Run("stop pending", func(t *testing.T) {
		fx := newUnknownCutoverFixture(t, 0)
		fx.apply.State = state.Apply.CuttingOver
		fx.task.State = state.Task.CuttingOver
		fx.controlRequests.requests = append(fx.controlRequests.requests, &storage.ApplyControlRequest{
			ID: 2, ApplyID: fx.apply.ID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending, RequestedBy: "cli:bob",
		})

		require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task}))
		assert.Equal(t, storage.ControlRequestCompleted, fx.controlRequests.requests[0].Status)
		assert.Equal(t, storage.ControlRequestPending, fx.controlRequests.requests[1].Status, "the stop is left for the stop path")
		assert.Equal(t, 0, fx.engine.cutoverCount)
	})
}

// reArmAfterReadControlRequestStore re-arms the request row for a newer
// command right after the first pending read hands it out, standing in for an
// operator's command accepted between a drive's read and its write.
type reArmAfterReadControlRequestStore struct {
	*testControlRequestStore
	reArmed bool
}

func (s *reArmAfterReadControlRequestStore) GetPending(ctx context.Context, applyID int64, operation storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	req, err := s.testControlRequestStore.GetPending(ctx, applyID, operation)
	if err == nil && req != nil && !s.reArmed {
		s.reArmed = true
		s.requests[0].Revision++
	}
	return req, err
}

// secondReadFailsTaskStore answers the first task read and fails every later
// one, standing in for a storage outage that begins after the handler has
// read the apply's tasks and before the resend reaches the engine.
type secondReadFailsTaskStore struct {
	*exactProgressTaskStore
	calls int
}

func (s *secondReadFailsTaskStore) GetByApplyID(ctx context.Context, id int64) ([]*storage.Task, error) {
	s.calls++
	if s.calls >= 2 {
		return nil, errors.New("storage read timed out")
	}
	return s.exactProgressTaskStore.GetByApplyID(ctx, id)
}

// A resend that fails before it reaches the engine says as little about the
// send that lost its answer as a resend the engine fails: the request stays
// pending inside the window instead of being failed and the apply restored.
func TestResendStorageErrorBeforeEngineKeepsRequestPending(t *testing.T) {
	fx := newUnknownCutoverFixture(t, 0)
	stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-time.Second))
	require.NoError(t, err)
	fx.controlRequests.requests[0].Metadata = stamped
	fx.apply.State = state.Apply.CuttingOver
	base := fx.client.storage.(*exactProgressStorage)
	base.tasks = &secondReadFailsTaskStore{exactProgressTaskStore: base.tasks.(*exactProgressTaskStore)}

	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task}))

	assert.Equal(t, 0, fx.engine.cutoverCount)
	assert.NotNil(t, fx.pending(t), "a resend that never reached the engine must leave the request pending")
	assert.Equal(t, state.Apply.CuttingOver, fx.apply.State, "the first send may have cut over, so the apply is not restored")
	assert.False(t, hasLogMessageContaining(fx.logs.logs, "Cutover failed"))
}

// Once a send has lost its answer, a resend the backend turns away as not
// ready is held inside the same window: a fresh stamp keeps the request
// pending, an expired one settles it as unconfirmed and restores the apply.
func TestLocalClient_ProcessPendingCutoverControlRequestBoundsANotReadyResendByTheWindow(t *testing.T) {
	t.Run("fresh stamp stays pending", func(t *testing.T) {
		fx := newUnknownCutoverFixture(t, 0)
		stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-time.Second))
		require.NoError(t, err)
		fx.controlRequests.requests[0].Metadata = stamped
		fx.apply.State = state.Apply.CuttingOver
		fx.engine.cutoverErr = engine.NewNotReadyError("cutover gate not staged yet")

		require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task}))
		assert.Equal(t, 1, fx.engine.cutoverCount)
		require.NotNil(t, fx.pending(t), "a not-ready resend inside the window keeps the request pending")
		assert.Equal(t, state.Apply.CuttingOver, fx.apply.State)
	})

	t.Run("expired stamp settles as unconfirmed", func(t *testing.T) {
		fx := newUnknownCutoverFixture(t, 0)
		stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
		require.NoError(t, err)
		fx.controlRequests.requests[0].Metadata = stamped
		fx.apply.State = state.Apply.CuttingOver
		fx.engine.cutoverErr = engine.NewNotReadyError("cutover gate not staged yet")

		require.Error(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.task}))
		assert.Nil(t, fx.pending(t), "a not-ready resend must not keep a request pending past the window")
		require.Len(t, fx.controlRequests.requests, 1)
		assert.Equal(t, storage.ControlRequestFailed, fx.controlRequests.requests[0].Status)
		assert.Equal(t, cutoverOutcomeUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
		assert.Equal(t, state.Apply.WaitingForCutover, fx.apply.State)
		assert.True(t, hasLogMessageContaining(fx.logs.logs, cutoverOutcomeUnconfirmedMessage))
	})
}

// The bound path holds a stamped request's not-ready resend inside the same
// window.
func TestLocalClient_TakeBoundCutoverRequestBoundsANotReadyResendByTheWindow(t *testing.T) {
	const operationID int64 = 77
	t.Run("fresh stamp stays pending", func(t *testing.T) {
		fx := newUnknownCutoverFixture(t, operationID)
		stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(operationID, time.Now().Add(-time.Second))
		require.NoError(t, err)
		fx.controlRequests.requests[0].Metadata = stamped
		fx.engine.cutoverErr = engine.NewNotReadyError("cutover gate not staged yet")

		require.NoError(t, fx.client.takeBoundCutoverRequest(t.Context(), fx.apply, fx.pending(t), operationID, slog.Default()))
		assert.Equal(t, 1, fx.engine.cutoverCount)
		require.NotNil(t, fx.pending(t))
	})

	t.Run("expired stamp settles as unconfirmed", func(t *testing.T) {
		fx := newUnknownCutoverFixture(t, operationID)
		stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(operationID, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
		require.NoError(t, err)
		fx.controlRequests.requests[0].Metadata = stamped
		fx.engine.cutoverErr = engine.NewNotReadyError("cutover gate not staged yet")

		require.Error(t, fx.client.takeBoundCutoverRequest(t.Context(), fx.apply, fx.pending(t), operationID, slog.Default()))
		assert.Nil(t, fx.pending(t))
		assert.Equal(t, cutoverOutcomeUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
		assert.True(t, hasLogMessageContaining(fx.logs.logs, cutoverOutcomeUnconfirmedMessage))
	})
}

// A request bound to a set of operations is sent once per member, and one
// member's lost answer is stamped under that member alone: a sibling's first
// send is not a resend, so a refusal from it fails the request at once rather
// than being held until the stamped member's window closes.
func TestLocalClient_CutOverBoundOperationDoesNotInheritASiblingsUnknownOutcome(t *testing.T) {
	const stampedID, siblingID int64 = 77, 78
	fx := newUnknownCutoverFixture(t, stampedID)
	metadata, err := storage.CutoverRequestSetMetadata([]int64{stampedID, siblingID})
	require.NoError(t, err)
	fx.controlRequests.requests[0].Metadata = metadata
	stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(stampedID, time.Now().Add(-cutoverOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	fx.controlRequests.requests[0].Metadata = stamped
	siblingOp := siblingID
	siblingTask := &storage.Task{
		ID:               466,
		ApplyID:          fx.apply.ID,
		ApplyOperationID: &siblingOp,
		TaskIdentifier:   "task-cutover-outcome-unknown-local-sibling",
		Database:         "testdb",
		Namespace:        "testdb",
		DatabaseType:     storage.DatabaseTypeMySQL,
		TableName:        "orders",
		State:            state.Task.WaitingForCutover,
	}
	base := fx.client.storage.(*exactProgressStorage)
	base.tasks.(*exactProgressTaskStore).tasks = append(base.tasks.(*exactProgressTaskStore).tasks, siblingTask)
	ops := base.applyOperations.(*exactProgressApplyOperationStore)
	ops.ops = append(ops.ops, &storage.ApplyOperation{ID: siblingID, ApplyID: fx.apply.ID})
	fx.engine.cutoverErr = errors.New("access denied for user 'spirit'@'%'")
	failRequest := func(reason string) error {
		return failPendingControlRequests(t.Context(), fx.client.storage, fx.apply, storage.ControlOperationCutover, reason)
	}

	accepted, err := fx.client.cutOverBoundOperation(t.Context(), fx.apply, fx.pending(t), siblingID, slog.Default(), failRequest)
	require.Error(t, err)
	assert.False(t, accepted)
	assert.Equal(t, 1, fx.engine.cutoverCount)
	assert.Nil(t, fx.pending(t), "the sibling's own refusal settles the request")
	assert.Equal(t, storage.ControlRequestFailed, fx.controlRequests.requests[0].Status)
	assert.Contains(t, fx.controlRequests.requests[0].ErrorMessage, "access denied")
	assert.NotEqual(t, cutoverOutcomeUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
	assert.True(t, hasLogMessageContaining(fx.logs.logs, "Cutover failed"))
	siblingSince, err := fx.controlRequests.requests[0].CutoverOutcomeUnknownSince(siblingID)
	require.NoError(t, err)
	assert.True(t, siblingSince.IsZero(), "the sibling's send was answered, so it is not stamped")
	stampedSince, err := fx.controlRequests.requests[0].CutoverOutcomeUnknownSince(stampedID)
	require.NoError(t, err)
	assert.False(t, stampedSince.IsZero(), "the stamped member keeps its own stamp")
}

// stampOutcomeUnknown writes only to the row it was sent from: a row
// that has since been re-armed for a new command, settled, or replaced is
// left alone, and an existing stamp for the operation is kept.
func TestStampOutcomeUnknownLeavesAChangedRowAlone(t *testing.T) {
	sent := &storage.ApplyControlRequest{
		ID:        1,
		ApplyID:   132,
		Operation: storage.ControlOperationCutover,
		Status:    storage.ControlRequestPending,
		Revision:  3,
	}
	apply := &storage.Apply{ID: sent.ApplyID, ApplyIdentifier: "apply-stamp-guard"}
	tests := []struct {
		name   string
		stored func(*storage.ApplyControlRequest)
	}{
		{name: "replaced row", stored: func(r *storage.ApplyControlRequest) { r.ID = 2 }},
		{name: "re-armed row", stored: func(r *storage.ApplyControlRequest) { r.Revision = sent.Revision + 1 }},
		{name: "settled row", stored: func(r *storage.ApplyControlRequest) { r.Status = storage.ControlRequestFailed }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stored := *sent
			stored.Metadata = storage.CutoverRequestMetadata(77)
			tt.stored(&stored)
			store := &exactProgressStorage{controlRequests: &testControlRequestStore{requests: []*storage.ApplyControlRequest{&stored}}}

			require.NoError(t, stampOutcomeUnknown(t.Context(), store, apply, sent, 0, time.Now(), discardLogger()))
			assert.JSONEq(t, string(storage.CutoverRequestMetadata(77)), string(stored.Metadata), "a row the send did not come from is never stamped")
		})
	}

	t.Run("matching row keeps its first stamp", func(t *testing.T) {
		stored := *sent
		first := time.Now().Add(-time.Minute).Truncate(time.Second)
		metadata, err := stored.WithCutoverOutcomeUnknownSince(0, first)
		require.NoError(t, err)
		stored.Metadata = metadata
		store := &exactProgressStorage{controlRequests: &testControlRequestStore{requests: []*storage.ApplyControlRequest{&stored}}}

		require.NoError(t, stampOutcomeUnknown(t.Context(), store, apply, sent, 0, time.Now(), discardLogger()))
		since, err := stored.CutoverOutcomeUnknownSince(0)
		require.NoError(t, err)
		assert.True(t, first.Equal(since), "the window is measured from the first lost answer")
	})
}

// A drive claim that reattaches to the engine's durable checkpoint records one
// timeline event, so an operator can tell a resumed copy from a fresh start.
// The engine reports the resume flag on every subsequent poll; the per-drive
// latch keeps the timeline to one event per claim.
func TestLocalClient_LogEngineResumeOnce(t *testing.T) {
	apply := &storage.Apply{
		ID:              7,
		ApplyIdentifier: "apply-resume",
		Database:        "testdb",
		Environment:     "staging",
	}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		storage: &exactProgressStorage{logs: logs},
		logger:  slog.Default(),
	}

	var latch bool
	client.logEngineResumeOnce(t.Context(), slog.Default(), apply, false, &latch)
	assert.Empty(t, logs.logs, "a fresh start records no resume event")
	assert.False(t, latch)

	client.logEngineResumeOnce(t.Context(), slog.Default(), apply, true, &latch)
	require.Len(t, logs.logs, 1)
	assert.Equal(t, storage.LogEventInfo, logs.logs[0].EventType)
	assert.Equal(t, storage.LogLevelInfo, logs.logs[0].Level)
	assert.Contains(t, logs.logs[0].Message, "resumed from checkpoint")

	client.logEngineResumeOnce(t.Context(), slog.Default(), apply, true, &latch)
	assert.Len(t, logs.logs, 1, "the flag on every later poll produces one event per drive claim")
}

// The drive's auto-cutover records one trigger in the timeline per drive and
// retries quietly while the engine backend stages the cutover. A rejection
// that outlives the staging window records a one-time timeline error and
// escalates to Error logging on every further tick, so a backend that never
// stages the cutover is visible to operators instead of idling; the retry
// loop itself never stops, and an accepted cutover resets the escalation.
func TestLocalClient_AutoTriggerCutoverEscalatesWhenNotReadyPersists(t *testing.T) {
	apply := &storage.Apply{
		ID:              132,
		ApplyIdentifier: "apply-auto-cutover-escalate",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	fakeEngine := &fakeControlEngine{cutoverErr: engine.NewNotReadyError("changes have not been staged")}
	logs := &mockApplyLogStore{}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: apply},
			logs:    logs,
		},
		planetscaleEngine: fakeEngine,
		logger:            slog.Default(),
	}
	controlReq := &engine.ControlRequest{Database: apply.Database}
	pollState := &atomicPollState{}
	start := time.Now()

	// Within the staging window: retries stay quiet and the trigger event is
	// recorded exactly once.
	client.autoTriggerCutover(t.Context(), fakeEngine, apply, nil, controlReq, pollState, start)
	client.autoTriggerCutover(t.Context(), fakeEngine, apply, nil, controlReq, pollState, start.Add(time.Second))
	assert.Equal(t, 2, fakeEngine.cutoverCount)
	assert.Equal(t, 1, countLogMessagesContaining(logs.logs, "Auto-triggering cutover"), "retries must not duplicate the trigger event")
	assert.False(t, hasLogMessageContaining(logs.logs, "has not been accepted by the engine backend"), "no escalation within the staging window")

	// Beyond the staging window: the timeline records the stall exactly once
	// while the drive keeps retrying every tick.
	client.autoTriggerCutover(t.Context(), fakeEngine, apply, nil, controlReq, pollState, start.Add(cutoverNotReadyEscalationAfter))
	client.autoTriggerCutover(t.Context(), fakeEngine, apply, nil, controlReq, pollState, start.Add(cutoverNotReadyEscalationAfter+time.Second))
	assert.Equal(t, 4, fakeEngine.cutoverCount, "escalation must not stop the retry loop")
	assert.Equal(t, 1, countLogMessagesContaining(logs.logs, "has not been accepted by the engine backend"), "the escalation event is recorded once")
	for _, log := range logs.logs {
		if strings.Contains(log.Message, "has not been accepted by the engine backend") {
			assert.Equal(t, storage.LogLevelError, log.Level, "the escalation event must be operator-visible at Error level")
		}
	}

	// The backend accepts: the not-ready tracking resets so a later staging
	// window escalates on its own clock.
	fakeEngine.cutoverErr = nil
	client.autoTriggerCutover(t.Context(), fakeEngine, apply, nil, controlReq, pollState, start.Add(cutoverNotReadyEscalationAfter+2*time.Second))
	assert.True(t, pollState.cutoverNotReadySince.IsZero(), "an accepted cutover must clear the not-ready clock")
	assert.False(t, pollState.cutoverNotReadyEscalated, "an accepted cutover must re-arm the escalation event")
	assert.Zero(t, pollState.consecutiveCutoverFailures, "not-ready rejections must not count as hard cutover failures")
}

// The drive is the sole cutover actor, so a cutover the backend keeps
// rejecting with a hard error (revoked cutover permission, persistent API
// rejection) cannot retry forever — that would pin the apply at
// waiting_for_cutover holding the database's deploy queue and lock until a
// human cancels. After the consecutive-failure bound the drive pauses the
// apply as failed_retryable and this owner exits, so the check gate stays
// closed. The deploy request is still live at its cutover, so a later claim
// reattaches to it and tries again within the recovery retry budget, rather
// than the apply being failed over work that keeps running on the provider.
// Such a rejection is not permanent, so it now runs through that budget, ten
// cutover attempts per recovery, before the apply fails. A task already in
// its revert phase is never paused, because the pause would erase the state a
// recovery reattaches by, so there the bound fails the apply as before.
func TestLocalClient_AutoTriggerCutoverPausesApplyAfterRepeatedHardRejections(t *testing.T) {
	cases := []struct {
		name      string
		taskState string
		wantApply string
		wantTask  string
	}{
		{"waiting for cutover pauses", state.Task.WaitingForCutover, state.Apply.FailedRetryable, state.Task.FailedRetryable},
		{"task in its revert window fails", state.Task.RevertWindow, state.Apply.Failed, state.Task.Failed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apply := &storage.Apply{
				ID:              133,
				ApplyIdentifier: "apply-auto-cutover-hard-fail",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeVitess,
				Environment:     "staging",
				State:           state.Apply.WaitingForCutover,
			}
			task := &storage.Task{
				ID:             465,
				ApplyID:        apply.ID,
				TaskIdentifier: "task-auto-cutover-hard-fail",
				Database:       "testdb",
				DatabaseType:   storage.DatabaseTypeVitess,
				TableName:      "users",
				State:          tc.taskState,
			}
			fakeEngine := &fakeControlEngine{cutoverErr: errors.New("apply deploy request: 403 cutover not permitted")}
			logs := &mockApplyLogStore{}
			client := &LocalClient{
				config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
				storage: &exactProgressStorage{
					applies: &exactProgressApplyStore{apply: apply},
					tasks:   &exactProgressTaskStore{tasks: []*storage.Task{task}},
					logs:    logs,
				},
				planetscaleEngine: fakeEngine,
				logger:            slog.Default(),
			}
			controlReq := &engine.ControlRequest{Database: apply.Database}
			pollState := &atomicPollState{}
			now := time.Now()

			for i := 1; i < maxConsecutiveCutoverFailures; i++ {
				require.False(t, client.autoTriggerCutover(t.Context(), fakeEngine, apply, []*storage.Task{task}, controlReq, pollState, now),
					"the drive must keep retrying below the consecutive-failure bound (attempt %d)", i)
				assert.Equal(t, state.Apply.WaitingForCutover, apply.State)
			}

			require.True(t, client.autoTriggerCutover(t.Context(), fakeEngine, apply, []*storage.Task{task}, controlReq, pollState, now),
				"the drive owner must exit once the bound is reached")
			assert.Equal(t, maxConsecutiveCutoverFailures, fakeEngine.cutoverCount)
			assert.Equal(t, tc.wantApply, apply.State)
			assert.Equal(t, tc.wantTask, task.State)
			assert.Contains(t, apply.ErrorMessage, fmt.Sprintf("cutover failed after %d consecutive attempts", maxConsecutiveCutoverFailures))
			assert.Contains(t, task.ErrorMessage, "403 cutover not permitted")
		})
	}
}

// The engine answers the drive's cutover without taking it on, with no error:
// Spirit does this when the running change was not started with
// defer_cutover. The engine is not cutting over, so each answer counts toward
// the consecutive-failure bound, and the apply settles failed_retryable with
// the engine's reason once the bound is reached, instead of the drive
// re-sending the cutover on every tick forever.
func TestLocalClient_AutoTriggerCutoverCountsRefusalsTowardTheBound(t *testing.T) {
	cases := []struct {
		name        string
		fake        *fakeControlEngine
		wantMessage string
	}{
		{
			name:        "refused with a reason",
			fake:        &fakeControlEngine{cutoverResult: &engine.ControlResult{Accepted: false, Message: "schema change was not started with defer_cutover"}},
			wantMessage: "cutover not accepted: schema change was not started with defer_cutover",
		},
		{
			name:        "refused without a reason",
			fake:        &fakeControlEngine{cutoverResult: &engine.ControlResult{Accepted: false}},
			wantMessage: "cutover not accepted",
		},
		{
			name:        "no answer",
			fake:        &fakeControlEngine{cutoverNoResult: true},
			wantMessage: "cutover not accepted: no response from engine",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			apply := &storage.Apply{
				ID:              135,
				ApplyIdentifier: "apply-auto-cutover-refused",
				Database:        "testdb",
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     "staging",
				State:           state.Apply.WaitingForCutover,
			}
			task := &storage.Task{
				ID:             467,
				ApplyID:        apply.ID,
				TaskIdentifier: "task-auto-cutover-refused",
				Database:       "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "users",
				State:          state.Task.WaitingForCutover,
			}
			client := &LocalClient{
				config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
				storage: &exactProgressStorage{
					applies: &exactProgressApplyStore{apply: apply},
					tasks:   &exactProgressTaskStore{tasks: []*storage.Task{task}},
					logs:    &mockApplyLogStore{},
				},
				spiritEngine: tc.fake,
				logger:       slog.Default(),
			}
			controlReq := &engine.ControlRequest{Database: apply.Database}
			pollState := &atomicPollState{}
			now := time.Now()

			for i := 1; i < maxConsecutiveCutoverFailures; i++ {
				require.False(t, client.autoTriggerCutover(t.Context(), tc.fake, apply, []*storage.Task{task}, controlReq, pollState, now),
					"the drive keeps trying below the consecutive-failure bound (attempt %d)", i)
				assert.Equal(t, i, pollState.consecutiveCutoverFailures, "a refusal must count as a failed attempt")
			}

			require.True(t, client.autoTriggerCutover(t.Context(), tc.fake, apply, []*storage.Task{task}, controlReq, pollState, now),
				"the drive owner must exit once the bound is reached")
			assert.Equal(t, maxConsecutiveCutoverFailures, tc.fake.cutoverCount)
			assert.Equal(t, state.Apply.FailedRetryable, apply.State)
			assert.Equal(t, state.Task.FailedRetryable, task.State)
			assert.Contains(t, apply.ErrorMessage, fmt.Sprintf("cutover failed after %d consecutive attempts", maxConsecutiveCutoverFailures))
			assert.Contains(t, apply.ErrorMessage, tc.wantMessage)
		})
	}
}

// A cutover rejection the engine classifies as permanent (the deploy request
// no longer exists) can never succeed on retry, so the drive fails the apply
// on the first rejection instead of burning the consecutive-failure bound.
func TestLocalClient_AutoTriggerCutoverFailsApplyImmediatelyOnPermanentError(t *testing.T) {
	apply := &storage.Apply{
		ID:              134,
		ApplyIdentifier: "apply-auto-cutover-permanent",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		State:           state.Apply.WaitingForCutover,
	}
	task := &storage.Task{
		ID:             466,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-auto-cutover-permanent",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeVitess,
		TableName:      "users",
		State:          state.Task.WaitingForCutover,
	}
	fakeEngine := &fakeControlEngine{cutoverErr: engine.NewPermanentError("deploy request not found")}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: apply},
			tasks:   &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:    &mockApplyLogStore{},
		},
		planetscaleEngine: fakeEngine,
		logger:            slog.Default(),
	}

	require.True(t, client.autoTriggerCutover(t.Context(), fakeEngine, apply, []*storage.Task{task}, &engine.ControlRequest{Database: apply.Database}, &atomicPollState{}, time.Now()),
		"a permanent rejection must settle the apply on the first attempt")
	assert.Equal(t, 1, fakeEngine.cutoverCount)
	assert.Equal(t, state.Apply.Failed, apply.State)
	assert.Equal(t, state.Task.Failed, task.State)
	assert.Contains(t, apply.ErrorMessage, "deploy request not found")
}

func countLogMessagesContaining(logs []*storage.ApplyLog, want string) int {
	count := 0
	for _, log := range logs {
		if strings.Contains(log.Message, want) {
			count++
		}
	}
	return count
}

func TestLocalClient_StopRejectsVitessCancelledApply(t *testing.T) {
	apply := &storage.Apply{
		ID:              124,
		ApplyIdentifier: "apply-cancelled-local",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		State:           state.Apply.Cancelled,
	}
	task := &storage.Task{
		ID:             457,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-cancelled-local",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeVitess,
		TableName:      "users",
		State:          state.Task.Cancelled,
	}
	fakeEngine := &fakeControlEngine{}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeVitess,
		},
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: apply},
			tasks:   &exactProgressTaskStore{tasks: []*storage.Task{task}},
		},
		planetscaleEngine: fakeEngine,
		logger:            slog.Default(),
	}

	_, err := client.stopOwnedApply(t.Context(), &ternv1.StopRequest{
		ApplyId:     apply.ApplyIdentifier,
		Environment: apply.Environment,
	}, "cli:second")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stop not supported")
	assert.Equal(t, 0, fakeEngine.stopCount)
	assert.Equal(t, state.Apply.Cancelled, apply.State)
}

func TestTaskStateWithNoBackwardProgressPolicyCoversTaskStates(t *testing.T) {
	taskValue := reflect.ValueOf(state.Task)
	taskType := taskValue.Type()

	for i := range taskValue.NumField() {
		taskName := taskType.Field(i).Name
		taskState := taskValue.Field(i).String()
		_, hasProgressRank := activeTaskProgressRank(taskState)
		hasPolicy := state.IsTerminalTaskState(taskState) ||
			blocksActiveEngineProgress(taskState) ||
			isRecoveryState(taskState) ||
			hasProgressRank

		assert.Truef(t, hasPolicy,
			"task state %s=%q must be terminal, operator/control-owned, recovery-owned, or ranked as active progress",
			taskName, taskState)
	}
}

func TestPrepareStoppedTasksForResumeQueuesOnlyStoppedTasks(t *testing.T) {
	completedAt := time.Date(2026, 5, 26, 20, 0, 0, 0, time.UTC)
	for _, applyState := range []string{state.Apply.Pending, state.Apply.Running} {
		t.Run(applyState, func(t *testing.T) {
			stoppedTask := &storage.Task{
				TaskIdentifier: "task-stopped",
				State:          state.Task.Stopped,
				CompletedAt:    &completedAt,
			}
			completedTask := &storage.Task{
				TaskIdentifier: "task-completed",
				State:          state.Task.Completed,
				CompletedAt:    &completedAt,
			}
			client := &LocalClient{
				storage: &exactProgressStorage{
					tasks: &exactProgressTaskStore{tasks: []*storage.Task{stoppedTask, completedTask}},
					controlRequests: &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
						ApplyID:   123,
						Operation: storage.ControlOperationStart,
						Status:    storage.ControlRequestPending,
					}}},
				},
				logger: slog.Default(),
			}
			apply := &storage.Apply{ID: 123, State: applyState}

			controlReq, err := pendingControlRequest(t.Context(), client.storage, apply, storage.ControlOperationStart)
			require.NoError(t, err)
			require.NoError(t, client.prepareStoppedTasksForResume(t.Context(), apply, []*storage.Task{stoppedTask, completedTask}, controlReq != nil))

			assert.Equal(t, state.Task.Pending, stoppedTask.State)
			assert.Nil(t, stoppedTask.CompletedAt)
			assert.Equal(t, state.Task.Completed, completedTask.State)
			assert.Equal(t, &completedAt, completedTask.CompletedAt)
		})
	}
}

func TestPrepareStoppedTasksForResumeIgnoresApplyWithoutStartRequest(t *testing.T) {
	completedAt := time.Date(2026, 5, 26, 20, 0, 0, 0, time.UTC)
	task := &storage.Task{
		TaskIdentifier: "task-stopped",
		State:          state.Task.Stopped,
		CompletedAt:    &completedAt,
	}
	client := &LocalClient{
		storage: &exactProgressStorage{
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			controlRequests: &testControlRequestStore{},
		},
		logger: slog.Default(),
	}

	require.NoError(t, client.prepareStoppedTasksForResume(t.Context(), &storage.Apply{ID: 123, State: state.Apply.Running}, []*storage.Task{task}, false))

	assert.Equal(t, state.Task.Stopped, task.State)
	assert.Equal(t, &completedAt, task.CompletedAt)
}

func TestProgressTableStatusNormalizesEngineStateAndKeepsStoredStateAhead(t *testing.T) {
	tests := []struct {
		name             string
		storedTaskState  string
		engineTableState string
		expected         string
	}{
		{
			name:             "running engine state stays canonical",
			storedTaskState:  state.Task.Pending,
			engineTableState: "copyRows",
			expected:         state.Task.Running,
		},
		{
			name:             "unknown engine state defaults to running",
			storedTaskState:  state.Task.Pending,
			engineTableState: "something_unknown",
			expected:         state.Task.Running,
		},
		{
			name:             "terminal stored state wins over stale engine state",
			storedTaskState:  state.Task.Completed,
			engineTableState: state.Task.Running,
			expected:         state.Task.Completed,
		},
		{
			name:             "stored cutover wait does not move backward to running",
			storedTaskState:  state.Task.WaitingForCutover,
			engineTableState: state.Task.Running,
			expected:         state.Task.WaitingForCutover,
		},
		{
			name:             "stored running does not move backward to pending",
			storedTaskState:  state.Task.Running,
			engineTableState: "queued",
			expected:         state.Task.Running,
		},
		{
			name:             "Vitess defer deploy can pause after deploy request validation",
			storedTaskState:  state.Task.Running,
			engineTableState: state.Task.WaitingForDeploy,
			expected:         state.Task.WaitingForDeploy,
		},
		{
			name:             "terminal engine state can advance active stored state",
			storedTaskState:  state.Task.Running,
			engineTableState: "complete",
			expected:         state.Task.Completed,
		},
		{
			name:             "catch-up advances a running table",
			storedTaskState:  state.Task.Running,
			engineTableState: state.Task.CatchingUp,
			expected:         state.Task.CatchingUp,
		},
		{
			name:             "checksum advances the catch-up phase",
			storedTaskState:  state.Task.CatchingUp,
			engineTableState: state.Task.Checksumming,
			expected:         state.Task.Checksumming,
		},
		{
			name:             "stale catch-up poll does not regress a checksummed table",
			storedTaskState:  state.Task.Checksumming,
			engineTableState: state.Task.CatchingUp,
			expected:         state.Task.Checksumming,
		},
		{
			name:             "post-checksum drain advances the checksum phase",
			storedTaskState:  state.Task.Checksumming,
			engineTableState: state.Task.PostChecksum,
			expected:         state.Task.PostChecksum,
		},
		{
			name:             "stale checksum poll does not regress a post-checksum table",
			storedTaskState:  state.Task.PostChecksum,
			engineTableState: state.Task.Checksumming,
			expected:         state.Task.PostChecksum,
		},
		{
			name:             "stopped engine state can advance active stored state",
			storedTaskState:  state.Task.Running,
			engineTableState: state.Task.Stopped,
			expected:         state.Task.Stopped,
		},
		{
			name:             "deploy wait can advance to running after deploy starts",
			storedTaskState:  state.Task.WaitingForDeploy,
			engineTableState: state.Task.Running,
			expected:         state.Task.Running,
		},
		{
			name:             "operator retryable state is preserved against active engine state",
			storedTaskState:  state.Task.FailedRetryable,
			engineTableState: state.Task.Running,
			expected:         state.Task.FailedRetryable,
		},
		{
			name:             "recovery preserves cutover-ready storage while engine reports row copy",
			storedTaskState:  state.Task.Recovering,
			engineTableState: state.Task.Running,
			expected:         state.Task.Recovering,
		},
		{
			name:             "recovery exits when engine proves cutover readiness",
			storedTaskState:  state.Task.Recovering,
			engineTableState: state.Task.WaitingForCutover,
			expected:         state.Task.WaitingForCutover,
		},
		{
			name:             "recovery ignores cutting over because cutover readiness was not re-established",
			storedTaskState:  state.Task.Recovering,
			engineTableState: state.Task.CuttingOver,
			expected:         state.Task.Recovering,
		},
		{
			name:             "recovery stays visible until engine proves cutover readiness",
			storedTaskState:  state.Task.Recovering,
			engineTableState: state.Task.Pending,
			expected:         state.Task.Recovering,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, taskStateWithNoBackwardProgress(tc.storedTaskState, tc.engineTableState))
		})
	}
}

// Per-table engine states refine a generic running task into the post-copy
// phase they represent, so the stored task — the single render surface for the
// CLI and the PR comment — names the phase instead of a serene complete copy.
// "completed" must never refine the task: for Spirit it means only that the
// table's row copy finished, not that the table cut over.
func TestTablePhaseTaskState(t *testing.T) {
	tests := []struct {
		name       string
		tableState string
		wantPhase  string
		wantOK     bool
	}{
		{name: "applyChangeset", tableState: "applyChangeset", wantPhase: state.Task.CatchingUp, wantOK: true},
		{name: "postChecksum", tableState: "postChecksum", wantPhase: state.Task.PostChecksum, wantOK: true},
		{name: "checksum", tableState: "checksum", wantPhase: state.Task.Checksumming, wantOK: true},
		{name: "cutOver", tableState: "cutOver", wantPhase: state.Task.CuttingOver, wantOK: true},
		{name: "already normalized", tableState: state.Task.CatchingUp, wantPhase: state.Task.CatchingUp, wantOK: true},
		{name: "copyRows", tableState: "copyRows", wantOK: false},
		{name: "completed", tableState: "completed", wantOK: false},
		{name: "empty", tableState: "", wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			phase, ok := tablePhaseTaskState(tc.tableState)
			assert.Equal(t, tc.wantOK, ok)
			assert.Equal(t, tc.wantPhase, phase)
		})
	}
}

func TestRecoveringProtoConversion(t *testing.T) {
	assert.Equal(t, ternv1.State_STATE_RECOVERING, storageStateToProto(state.Apply.Recovering))
	assert.Equal(t, ternv1.State_STATE_RECOVERING, storageStateToProto(state.Task.Recovering))
	assert.Equal(t, ternv1.State_STATE_RECOVERING, storageStateToProto("recovering_cutover"))
	assert.Equal(t, state.Apply.Recovering, ProtoStateToStorage(ternv1.State_STATE_RECOVERING))
}

// dsnLogAttrs describes a target DSN for logging using only the network address
// and database name. The DSN password — even one containing reserved characters
// like '/', '@', and ':' — must never appear in the emitted attributes, and the
// host and database must be reported so operators can trace the target.
func TestDSNLogAttrs(t *testing.T) {
	const password = "p:a/ss@w:rd/with@special"
	dsn := "appuser:" + password + "@tcp(db.example.internal:3306)/orders?parseTime=true"

	attrs := dsnLogAttrs(dsn)

	for _, a := range attrs {
		if s, ok := a.(string); ok {
			assert.NotContains(t, s, password, "log attribute must not contain the DSN password")
		}
	}

	values := attrValues(t, attrs)
	assert.Equal(t, "db.example.internal:3306", values["target_addr"])
	assert.Equal(t, "orders", values["target_db"])
	assert.NotContains(t, values, "target_dsn_prefix", "raw DSN prefix must not be logged")
}

// dsnLogAttrs records that parsing failed without echoing any part of an
// unparseable DSN, so a malformed credential-bearing string never reaches logs.
func TestDSNLogAttrsUnparseable(t *testing.T) {
	const password = "secretpw"
	// Missing the slash before the database name makes ParseDSN fail.
	dsn := "appuser:" + password + "@tcp(db.example.internal:3306)"

	attrs := dsnLogAttrs(dsn)

	for _, a := range attrs {
		if s, ok := a.(string); ok {
			assert.NotContains(t, s, password, "failed-parse log attribute must not contain the DSN password")
		}
	}

	values := attrValues(t, attrs)
	assert.Equal(t, false, values["target_dsn_parsed"])
	assert.NotContains(t, values, "target_addr")
}

// attrValues converts a flat slog key/value attribute slice into a map keyed by
// attribute name for assertions.
func attrValues(t *testing.T, attrs []any) map[string]any {
	t.Helper()
	require.Equal(t, 0, len(attrs)%2, "attributes must form key/value pairs")
	values := make(map[string]any, len(attrs)/2)
	for i := 0; i+1 < len(attrs); i += 2 {
		key, ok := attrs[i].(string)
		require.True(t, ok, "attribute key must be a string")
		values[key] = attrs[i+1]
	}
	return values
}

// listApplyOperationStore is a fake ApplyOperationStore that returns a fixed set
// of operation rows from ListByApply so the aggregate-state projection can be
// exercised without a database.
type listApplyOperationStore struct {
	storage.ApplyOperationStore
	ops []*storage.ApplyOperation
	err error
}

func (s *listApplyOperationStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	return s.ops, s.err
}

// deriveAggregateApplyState projects applies.state over all of an apply's
// operation rows. With one operation per apply the projection equals the current
// deployment's own derived state, so behaviour is unchanged; with a still-active
// sibling the apply stays non-terminal so one deployment's drive cannot clobber
// the rollout-level aggregate.
func TestDeriveAggregateApplyState(t *testing.T) {
	const currentOpID = int64(1)

	taskWith := func(taskState string) *storage.Task {
		id := currentOpID
		return &storage.Task{State: taskState, ApplyOperationID: &id}
	}

	t.Run("one operation per apply matches current deployment derivation", func(t *testing.T) {
		taskStateSets := [][]string{
			{state.Task.Completed},
			{state.Task.Completed, state.Task.Completed},
			{state.Task.Running, state.Task.Pending},
			{state.Task.Failed, state.Task.Completed},
			{state.Task.WaitingForCutover, state.Task.Completed},
			{state.Task.Pending},
		}
		for _, taskStateSet := range taskStateSets {
			tasks := make([]*storage.Task, len(taskStateSet))
			for i, ts := range taskStateSet {
				tasks[i] = taskWith(ts)
			}
			client := &LocalClient{
				storage: &exactProgressStorage{
					applyOperations: &listApplyOperationStore{
						ops: []*storage.ApplyOperation{
							{ID: currentOpID, State: state.ApplyOperation.Pending},
						},
					},
				},
				logger: slog.Default(),
			}
			apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-one-op"}

			got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
			want := state.DeriveApplyState(taskStates(tasks))
			assert.True(t, ok, "task states %v: current op row present, projection must be determined", taskStateSet)
			assert.Equal(t, want, got, "task states %v", taskStateSet)
		}
	})

	t.Run("pending sibling keeps the apply non-terminal", func(t *testing.T) {
		tasks := []*storage.Task{taskWith(state.Task.Completed)}
		client := &LocalClient{
			storage: &exactProgressStorage{
				applyOperations: &listApplyOperationStore{
					ops: []*storage.ApplyOperation{
						{ID: currentOpID, State: state.ApplyOperation.Running},
						{ID: 2, State: state.ApplyOperation.Pending},
					},
				},
			},
			logger: slog.Default(),
		}
		apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-multi-op"}

		got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
		assert.True(t, ok, "current op row present, projection must be determined")
		assert.False(t, state.IsTerminalApplyState(got), "derived state %q must be non-terminal", got)
		assert.False(t, state.IsState(got, state.Apply.Completed), "derived state must not clobber the pending sibling to completed")
	})

	// Under on_failure "continue" a terminally failed deployment does not
	// terminalize the apply while a sibling is still pending: the apply is held
	// running_degraded so the remaining deployment gets its turn, then settles to
	// failed once every sibling is terminal.
	t.Run("continue policy holds the apply degraded past a failed deployment", func(t *testing.T) {
		tasks := []*storage.Task{taskWith(state.Task.Failed)}
		client := &LocalClient{
			storage: &exactProgressStorage{
				applyOperations: &listApplyOperationStore{
					ops: []*storage.ApplyOperation{
						{ID: currentOpID, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailureContinue},
						{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailureContinue},
					},
				},
			},
			logger: slog.Default(),
		}
		apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-continue"}

		got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
		assert.True(t, ok, "current op row present, projection must be determined")
		assert.Equal(t, state.Apply.RunningDegraded, got, "continue policy must hold the apply degraded until the pending sibling settles")
	})

	// In a targets-list rollout under continue, this drive's shard -80 of
	// payments-001 has just failed while its stored row still reads running.
	// That failure orphans payments-001's pending finalizer, and payments-002
	// has completed, so the apply settles failed, exactly as the operator's
	// stored derivation settles it.
	t.Run("continue settles failed past a finalizer this drive's failure orphans", func(t *testing.T) {
		tasks := []*storage.Task{taskWith(state.Task.Failed)}
		started := time.Now()
		op := func(id int64, target, key, kind, opState string) *storage.ApplyOperation {
			return &storage.ApplyOperation{
				ID: id, Deployment: "payments-a", Target: target,
				OperationKey: storage.TargetOperationKey(target, key), OperationKind: kind,
				State: opState, OnFailure: storage.OnFailureContinue, StartedAt: &started,
			}
		}
		pendingFinalizer := op(3, "payments-001", "orders/group_finalizer", storage.ApplyOperationKindGroupFinalizer, state.ApplyOperation.Pending)
		pendingFinalizer.StartedAt = nil
		client := &LocalClient{
			storage: &exactProgressStorage{
				applyOperations: &listApplyOperationStore{
					ops: []*storage.ApplyOperation{
						op(currentOpID, "payments-001", storage.ShardOperationKey("orders", "-80", "orders"), storage.ApplyOperationKindWork, state.ApplyOperation.Running),
						op(2, "payments-001", storage.ShardOperationKey("orders", "80-", "orders"), storage.ApplyOperationKindWork, state.ApplyOperation.Completed),
						pendingFinalizer,
						op(4, "payments-002", storage.ShardOperationKey("orders", "-80", "orders"), storage.ApplyOperationKindWork, state.ApplyOperation.Completed),
						op(5, "payments-002", storage.ShardOperationKey("orders", "80-", "orders"), storage.ApplyOperationKindWork, state.ApplyOperation.Completed),
						op(6, "payments-002", "orders/group_finalizer", storage.ApplyOperationKindGroupFinalizer, state.ApplyOperation.Completed),
					},
				},
			},
			logger: slog.Default(),
		}
		apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-orphaned-finalizer"}

		got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
		assert.True(t, ok, "current op row present, projection must be determined")
		assert.Equal(t, state.Apply.Failed, got, "no row left can move, so the continue rollout takes its failed verdict")
	})

	// Under on_failure "pause" a terminally failed deployment holds the apply
	// paused for a human while a sibling is still pending. An operator release
	// latches the rollout open so the same failure projects running_degraded like
	// continue; a failed release does not latch and the rollout stays paused.
	pauseCases := []struct {
		name      string
		release   *storage.ApplyControlRequest
		wantState string
	}{
		{
			name:      "unreleased pause holds the apply paused",
			release:   nil,
			wantState: state.Apply.Paused,
		},
		{
			name:      "released pause holds the apply degraded like continue",
			release:   &storage.ApplyControlRequest{ApplyID: 7, Operation: storage.ControlOperationRelease, Status: storage.ControlRequestCompleted},
			wantState: state.Apply.RunningDegraded,
		},
		{
			name:      "failed release does not latch and stays paused",
			release:   &storage.ApplyControlRequest{ApplyID: 7, Operation: storage.ControlOperationRelease, Status: storage.ControlRequestFailed},
			wantState: state.Apply.Paused,
		},
	}
	for _, tc := range pauseCases {
		t.Run("pause policy ("+tc.name+")", func(t *testing.T) {
			control := &testControlRequestStore{}
			if tc.release != nil {
				control.requests = []*storage.ApplyControlRequest{tc.release}
			}
			tasks := []*storage.Task{taskWith(state.Task.Failed)}
			client := &LocalClient{
				storage: &exactProgressStorage{
					controlRequests: control,
					applyOperations: &listApplyOperationStore{
						ops: []*storage.ApplyOperation{
							{ID: currentOpID, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailurePause},
							{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailurePause},
						},
					},
				},
				logger: slog.Default(),
			}
			apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-pause"}

			got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
			assert.True(t, ok, "current op row present, projection must be determined")
			assert.Equal(t, tc.wantState, got)
		})
	}

	// A read failure on the release latch leaves the rollout's release state
	// unknown, so the projection fails closed (ok=false) and the caller keeps the
	// stored apply state rather than risk treating an unreleased pause as open.
	t.Run("pause policy (release latch read failure fails closed)", func(t *testing.T) {
		tasks := []*storage.Task{taskWith(state.Task.Failed)}
		client := &LocalClient{
			storage: &exactProgressStorage{
				controlRequests: &errControlRequestStore{err: assert.AnError},
				applyOperations: &listApplyOperationStore{
					ops: []*storage.ApplyOperation{
						{ID: currentOpID, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailurePause},
						{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailurePause},
					},
				},
			},
			logger: slog.Default(),
		}
		apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-pause-readfail"}

		_, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
		assert.False(t, ok, "an unreadable release latch must not terminalize or release the rollout")
	})

	// A rollout with no pause operation never reads the release latch: an
	// unrelated latch read error must not fail the projection closed, since a
	// continue/halt rollout cannot depend on a release.
	t.Run("no pause operation does not read the release latch", func(t *testing.T) {
		tasks := []*storage.Task{taskWith(state.Task.Failed)}
		client := &LocalClient{
			storage: &exactProgressStorage{
				controlRequests: &errControlRequestStore{err: assert.AnError},
				applyOperations: &listApplyOperationStore{
					ops: []*storage.ApplyOperation{
						{ID: currentOpID, State: state.ApplyOperation.Failed, OnFailure: storage.OnFailureContinue},
						{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailureContinue},
					},
				},
			},
			logger: slog.Default(),
		}
		apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-continue-noread"}

		got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
		assert.True(t, ok, "a non-pause rollout must not fail closed on a latch read it never makes")
		assert.Equal(t, state.Apply.RunningDegraded, got, "continue holds the apply degraded past the failed sibling")
	})

	// Default policy (on_failure unset) fails closed: a terminally failed
	// deployment terminalizes the apply even with a pending sibling.
	t.Run("default policy terminalizes the apply on a failed deployment", func(t *testing.T) {
		tasks := []*storage.Task{taskWith(state.Task.Failed)}
		client := &LocalClient{
			storage: &exactProgressStorage{
				applyOperations: &listApplyOperationStore{
					ops: []*storage.ApplyOperation{
						{ID: currentOpID, State: state.ApplyOperation.Failed},
						{ID: 2, State: state.ApplyOperation.Pending},
					},
				},
			},
			logger: slog.Default(),
		}
		apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-halt"}

		got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
		assert.True(t, ok, "current op row present, projection must be determined")
		assert.Equal(t, state.Apply.Failed, got, "default policy must terminalize the apply on a failed deployment")
	})

	// No operation model in use: the tasks carry no apply_operation_id, or the
	// operation store is not configured. There are no siblings, so the per-task
	// derivation is authoritative and may terminalize — this preserves
	// single-writer/legacy behaviour for applies that predate apply_operation_id.
	taskNoOp := func(taskState string) *storage.Task {
		return &storage.Task{State: taskState}
	}
	noOperationModel := map[string]struct {
		tasks []*storage.Task
		store storage.ApplyOperationStore
	}{
		"tasks carry no apply_operation_id": {
			tasks: []*storage.Task{taskNoOp(state.Task.Completed)},
			store: &listApplyOperationStore{ops: []*storage.ApplyOperation{{ID: currentOpID, State: state.ApplyOperation.Pending}}},
		},
		"operation store not configured": {
			tasks: []*storage.Task{taskWith(state.Task.Completed)},
			store: nil,
		},
	}

	for name, tc := range noOperationModel {
		t.Run("no operation model ("+name+") terminalizes from tasks", func(t *testing.T) {
			client := &LocalClient{
				storage: &exactProgressStorage{applyOperations: tc.store},
				logger:  slog.Default(),
			}
			apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-no-op-model"}

			want := state.DeriveApplyState(taskStates(tc.tasks))
			require.True(t, state.IsTerminalApplyState(want), "precondition: per-task derivation is terminal")
			got, ok := client.deriveAggregateApplyState(t.Context(), apply, tc.tasks)
			assert.True(t, ok, "no siblings exist, so a terminal per-task derivation is authoritative")
			assert.Equal(t, want, got)
		})
	}

	// Operation model in use (tasks carry an apply_operation_id) but the sibling
	// rows cannot be read consistently. The sibling states are unknown, so a
	// terminal current-deployment derivation must not become the aggregate: a
	// transient read failure on the last-finishing deployment would otherwise
	// mark the whole apply terminal while siblings are still in flight. The
	// projection is reported undetermined (ok=false) so the caller keeps the
	// stored value for the next poll to reconcile.
	unreadableSiblings := map[string]storage.ApplyOperationStore{
		"operations cannot be read": &listApplyOperationStore{err: assert.AnError},
		"no operation rows found":   &listApplyOperationStore{ops: nil},
		"current operation row missing": &listApplyOperationStore{
			ops: []*storage.ApplyOperation{
				{ID: 2, State: state.ApplyOperation.Pending},
				{ID: 3, State: state.ApplyOperation.Pending},
			},
		},
	}

	for name, store := range unreadableSiblings {
		t.Run("unreadable siblings ("+name+") refuse to terminalize a terminal current deployment", func(t *testing.T) {
			tasks := []*storage.Task{taskWith(state.Task.Completed)}
			client := &LocalClient{
				storage: &exactProgressStorage{applyOperations: store},
				logger:  slog.Default(),
			}
			apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-unreadable-terminal"}

			require.True(t, state.IsTerminalApplyState(state.DeriveApplyState(taskStates(tasks))), "precondition: current deployment derives terminal")
			_, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
			assert.False(t, ok, "must not overwrite stored apply state from a terminal single-op derivation")
		})

		t.Run("unreadable siblings ("+name+") fall back to a non-terminal current deployment", func(t *testing.T) {
			tasks := []*storage.Task{taskWith(state.Task.Running), taskWith(state.Task.Pending)}
			client := &LocalClient{
				storage: &exactProgressStorage{applyOperations: store},
				logger:  slog.Default(),
			}
			apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-unreadable-active"}

			want := state.DeriveApplyState(taskStates(tasks))
			require.False(t, state.IsTerminalApplyState(want), "precondition: current deployment derives non-terminal")
			got, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
			assert.True(t, ok, "non-terminal single-op derivation is a safe fallback")
			assert.Equal(t, want, got)
		})
	}

	// A task set that spans more than one apply operation, or mixes
	// operation-model and legacy rows, cannot be attributed to a single
	// operation. Its per-task derivation is not a meaningful per-operation state,
	// so a terminal derivation must not become the aggregate — the projection
	// fails closed (ok=false) and the caller keeps the stored apply state. This
	// guards the Progress path before its caller scopes the set to one operation.
	opID1, opID2 := int64(1), int64(2)
	ambiguousTaskSets := map[string][]*storage.Task{
		"tasks span multiple operations": {
			{State: state.Task.Completed, ApplyOperationID: &opID1},
			{State: state.Task.Completed, ApplyOperationID: &opID2},
		},
		"tasks mix operation-model and legacy rows": {
			{State: state.Task.Completed, ApplyOperationID: &opID1},
			{State: state.Task.Completed},
		},
	}
	for name, tasks := range ambiguousTaskSets {
		t.Run("ambiguous task set ("+name+") fails closed when terminal", func(t *testing.T) {
			client := &LocalClient{
				storage: &exactProgressStorage{
					applyOperations: &listApplyOperationStore{
						ops: []*storage.ApplyOperation{
							{ID: currentOpID, State: state.ApplyOperation.Running},
							{ID: 2, State: state.ApplyOperation.Pending},
						},
					},
				},
				logger: slog.Default(),
			}
			apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-ambiguous"}

			require.True(t, state.IsTerminalApplyState(state.DeriveApplyState(taskStates(tasks))), "precondition: mixed set derives terminal")
			_, ok := client.deriveAggregateApplyState(t.Context(), apply, tasks)
			assert.False(t, ok, "an ambiguous multi-operation task set must not terminalize the apply")
		})
	}
}

// classifyOperationTasks distinguishes legacy applies (no apply_operation_id)
// from operation-model applies, and rejects ambiguous sets that span multiple
// operations or mix legacy and operation-model rows.
func TestClassifyOperationTasks(t *testing.T) {
	opID1, opID2, opID5 := int64(1), int64(2), int64(5)

	t.Run("empty set is legacy no-op-model", func(t *testing.T) {
		id, usesModel, err := classifyOperationTasks(nil)
		require.NoError(t, err)
		assert.False(t, usesModel)
		assert.Zero(t, id)
	})

	t.Run("all legacy rows is no-op-model", func(t *testing.T) {
		tasks := []*storage.Task{{State: state.Task.Completed}, {State: state.Task.Pending}}
		id, usesModel, err := classifyOperationTasks(tasks)
		require.NoError(t, err)
		assert.False(t, usesModel)
		assert.Zero(t, id)
	})

	t.Run("single shared operation uses the model", func(t *testing.T) {
		tasks := []*storage.Task{
			{State: state.Task.Completed, ApplyOperationID: &opID5},
			{State: state.Task.Running, ApplyOperationID: &opID5},
		}
		id, usesModel, err := classifyOperationTasks(tasks)
		require.NoError(t, err)
		assert.True(t, usesModel)
		assert.Equal(t, int64(5), id)
	})

	t.Run("multiple operations is ambiguous", func(t *testing.T) {
		tasks := []*storage.Task{
			{State: state.Task.Completed, ApplyOperationID: &opID1},
			{State: state.Task.Completed, ApplyOperationID: &opID2},
		}
		_, _, err := classifyOperationTasks(tasks)
		assert.Error(t, err)
	})

	t.Run("mixed legacy and operation rows is ambiguous", func(t *testing.T) {
		tasks := []*storage.Task{
			{State: state.Task.Completed, ApplyOperationID: &opID1},
			{State: state.Task.Completed},
		}
		_, _, err := classifyOperationTasks(tasks)
		assert.Error(t, err)
	})
}

// tasksForOperation filters an apply-wide (possibly multi-operation) task set
// down to a single operation, skipping nil tasks and tasks with no operation id.
func TestTasksForOperation(t *testing.T) {
	opID1, opID2 := int64(1), int64(2)
	tasks := []*storage.Task{
		{TaskIdentifier: "a", ApplyOperationID: &opID1},
		{TaskIdentifier: "b", ApplyOperationID: &opID2},
		{TaskIdentifier: "c", ApplyOperationID: &opID1},
		{TaskIdentifier: "d"},
		nil,
	}
	got := tasksForOperation(tasks, 1)
	require.Len(t, got, 2)
	assert.Equal(t, "a", got[0].TaskIdentifier)
	assert.Equal(t, "c", got[1].TaskIdentifier)
}

// handleAtomicProgressTick must separate "this operation is done" from "the
// apply should quiesce". Under on_failure=continue an operation whose own tasks
// have settled exits its drive while a still-pending sibling holds the apply
// running, so the apply-level wind-down (completed_at, observer teardown, metric
// drop) is deferred to the last sibling. With one operation per apply the
// aggregate equals the operation's own state, so finishing the operation
// quiesces the apply exactly as before.
func TestHandleAtomicProgressTickOperationGate(t *testing.T) {
	const currentOpID = int64(1)

	newApply := func() *storage.Apply {
		return &storage.Apply{
			ID:              7,
			ApplyIdentifier: "apply-op-gate",
			Database:        "testdb",
			State:           state.Apply.Running,
			Options:         storage.MarshalApplyOptions(storage.ApplyOptions{DeferCutover: true}),
		}
	}
	completedEngine := func() *fakeControlEngine {
		return &fakeControlEngine{progressResult: &engine.ProgressResult{
			State:  engine.StateCompleted,
			Tables: []engine.TableProgress{{Namespace: "testdb", Table: "users", State: state.Task.Completed, Progress: 100}},
		}}
	}
	runTick := func(t *testing.T, apply *storage.Apply, ops []*storage.ApplyOperation) (bool, *storage.Apply) {
		t.Helper()
		opID := currentOpID
		tasks := []*storage.Task{{
			TaskIdentifier:   "task-users",
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			State:            state.Task.Running,
			TableName:        "users",
			Namespace:        "testdb",
		}}
		stor := &exactProgressStorage{
			applies:         &snapshotApplyStore{stored: *apply},
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{},
			applyOperations: &listApplyOperationStore{ops: ops},
		}
		client := &LocalClient{storage: stor, logger: slog.Default()}
		ps := &atomicPollState{lastProgressLog: time.Now()}
		done := client.handleAtomicProgressTick(t.Context(), completedEngine(), apply, tasks, &engine.Credentials{}, nil, ps, apply.GetOptions().Map(), false)
		return done, apply
	}

	// A completed operation with a still-pending continue sibling exits its drive
	// but must not terminalize the apply or stamp completed_at.
	t.Run("operation completes while sibling holds the apply running", func(t *testing.T) {
		done, apply := runTick(t, newApply(), []*storage.ApplyOperation{
			{ID: currentOpID, State: state.ApplyOperation.Running, OnFailure: storage.OnFailureContinue},
			{ID: 2, State: state.ApplyOperation.Pending, OnFailure: storage.OnFailureContinue},
		})
		assert.True(t, done, "operation drive must exit once its own tasks are terminal")
		assert.False(t, state.IsTerminalApplyState(apply.State), "the apply must stay non-terminal while the sibling is in flight, got %q", apply.State)
		assert.Nil(t, apply.CompletedAt, "the apply-level wind-down must not stamp completed_at for a finished operation")
	})

	// With one operation per apply the aggregate equals the operation's state, so
	// the apply-level gate fires and terminalizes the apply as before.
	t.Run("single operation terminalizes the apply", func(t *testing.T) {
		done, apply := runTick(t, newApply(), []*storage.ApplyOperation{
			{ID: currentOpID, State: state.ApplyOperation.Running},
		})
		assert.True(t, done, "polling must stop when the apply quiesces")
		assert.Equal(t, state.Apply.Completed, apply.State, "a single-operation apply terminalizes when its operation completes")
		assert.NotNil(t, apply.CompletedAt, "a completed apply stamps completed_at")
	})
}

// A grouped apply holding its revert window is where an operator's cancel meets
// a change that has already cut over. The drive refuses the command — only
// revert or skip-revert can act from there — and then has to keep polling: the
// engine is still working underneath, and a drive that exited on the refusal
// would abandon a live revert window with nobody watching it expire (CO-5).
func TestHandleAtomicProgressTickRefusedCancelInRevertWindowKeepsPolling(t *testing.T) {
	apply := &storage.Apply{
		ID:              11,
		ApplyIdentifier: "apply-revert-window-refusal",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		State:           state.Apply.Running,
	}
	opID := int64(1)
	tasks := []*storage.Task{{
		TaskIdentifier:   "task-users",
		ApplyID:          apply.ID,
		ApplyOperationID: &opID,
		State:            state.Task.RevertWindow,
		TableName:        "users",
		Namespace:        "testdb",
	}}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCancel,
		Status:      storage.ControlRequestPending,
		RequestedBy: "operator",
	}}}
	stor := &exactProgressStorage{
		applies:         &snapshotApplyStore{stored: *apply},
		tasks:           &exactProgressTaskStore{tasks: tasks},
		controlRequests: controlRequests,
		applyOperations: &listApplyOperationStore{ops: []*storage.ApplyOperation{{ID: opID, State: state.ApplyOperation.Running}}},
	}
	client := &LocalClient{storage: stor, logger: slog.Default()}
	eng := &fakeControlEngine{progressResult: &engine.ProgressResult{
		State:  engine.StateRevertWindow,
		Tables: []engine.TableProgress{{Namespace: "testdb", Table: "users", State: state.Task.RevertWindow, Progress: 100}},
	}}
	ps := &atomicPollState{lastProgressLog: time.Now(), stateEnteredAt: time.Now()}

	done := client.handleAtomicProgressTick(t.Context(), eng, apply, tasks, &engine.Credentials{}, nil, ps, apply.GetOptions().Map(), false)

	assert.False(t, done, "a refused cancel is not an operator cancel, so the drive must keep polling the revert window")
	assert.Equal(t, state.Apply.RevertWindow, apply.State,
		"the apply tracks the phase the engine reported, not the command that was refused")
	assert.Equal(t, state.Task.RevertWindow, tasks[0].State, "the cut-over task keeps its revert window")
	resolved, err := controlRequests.GetByOperation(t.Context(), apply.ID, storage.ControlOperationCancel)
	require.NoError(t, err)
	require.NotNil(t, resolved)
	assert.Equal(t, storage.ControlRequestFailed, resolved.Status,
		"the refusal is permanent, so the request resolves rather than being re-collected every tick")
}

// revertWindowTickFixture drives progress ticks for a grouped apply whose
// engine reports an open revert window that the drive first saw long enough
// ago for it to have expired.
type revertWindowTickFixture struct {
	client          *LocalClient
	eng             *fakeControlEngine
	apply           *storage.Apply
	tasks           []*storage.Task
	applies         *snapshotApplyStore
	controlRequests *testControlRequestStore
	logs            *mockApplyLogStore
	ps              *atomicPollState
}

func newRevertWindowTickFixture(opts storage.ApplyOptions) *revertWindowTickFixture {
	apply := &storage.Apply{
		ID:              12,
		ApplyIdentifier: "apply-auto-skip-revert",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		State:           state.Apply.Running,
		Options:         storage.MarshalApplyOptions(opts),
	}
	opID := int64(1)
	tasks := []*storage.Task{{
		TaskIdentifier:   "task-users",
		ApplyID:          apply.ID,
		ApplyOperationID: &opID,
		State:            state.Task.RevertWindow,
		TableName:        "users",
		Namespace:        "testdb",
	}}
	progress := &engine.ProgressResult{
		State:  engine.StateRevertWindow,
		Tables: []engine.TableProgress{{Namespace: "testdb", Table: "users", State: state.Task.RevertWindow, Progress: 100}},
	}
	f := &revertWindowTickFixture{
		eng:             &fakeControlEngine{progressResult: progress},
		apply:           apply,
		tasks:           tasks,
		applies:         &snapshotApplyStore{stored: *apply},
		controlRequests: &testControlRequestStore{},
		logs:            &mockApplyLogStore{},
		ps: &atomicPollState{
			lastProgressLog: time.Now(),
			lastTaskState:   taskStateFromProgressResult(progress),
			stateEnteredAt:  time.Now().Add(-2 * defaultRevertWindowDuration),
		},
	}
	f.client = &LocalClient{
		storage: &exactProgressStorage{
			applies:         f.applies,
			tasks:           &exactProgressTaskStore{tasks: tasks},
			logs:            f.logs,
			controlRequests: f.controlRequests,
			applyOperations: &listApplyOperationStore{ops: []*storage.ApplyOperation{{ID: opID, State: state.ApplyOperation.Running}}},
		},
		logger: slog.Default(),
	}
	return f
}

// claimAgain gives the fixture the poll state a later drive claim starts with:
// the same revert window, and nothing the earlier claim remembered.
func (f *revertWindowTickFixture) claimAgain() {
	f.ps = &atomicPollState{
		lastProgressLog: time.Now(),
		lastTaskState:   f.ps.lastTaskState,
		stateEnteredAt:  f.ps.stateEnteredAt,
	}
}

func (f *revertWindowTickFixture) tick(t *testing.T) bool {
	t.Helper()
	return f.client.handleAtomicProgressTick(t.Context(), f.eng, f.apply, f.tasks, &engine.Credentials{}, nil, f.ps, f.apply.GetOptions().Map(), false)
}

func (f *revertWindowTickFixture) eventCount(eventType, message string) int {
	n := 0
	for _, entry := range f.logs.logs {
		if entry.EventType == eventType && entry.Message == message {
			n++
		}
	}
	return n
}

func (f *revertWindowTickFixture) eventTypeCount(eventType string) int {
	n := 0
	for _, entry := range f.logs.logs {
		if entry.EventType == eventType {
			n++
		}
	}
	return n
}

// recordControlRequest seeds the durable control request row of the given
// operation for the apply, in the given status, as the API leaves it behind.
func (f *revertWindowTickFixture) recordControlRequest(operation storage.ControlOperation, status storage.ControlRequestStatus) {
	f.controlRequests.requests = append(f.controlRequests.requests, &storage.ApplyControlRequest{
		ApplyID:     f.apply.ID,
		Operation:   operation,
		Status:      status,
		RequestedBy: "operator",
	})
}

func (f *revertWindowTickFixture) controlRequestStatus(t *testing.T, operation storage.ControlOperation) storage.ControlRequestStatus {
	t.Helper()
	return f.controlRequest(t, operation).Status
}

func (f *revertWindowTickFixture) controlRequest(t *testing.T, operation storage.ControlOperation) *storage.ApplyControlRequest {
	t.Helper()
	req, err := f.controlRequests.GetByOperation(t.Context(), f.apply.ID, operation)
	require.NoError(t, err)
	require.NotNil(t, req)
	return req
}

// The drive closes a revert window on its own when the window expires or when
// the apply was started with --skip-revert. When the engine rejects that skip,
// the window is still open: the apply keeps showing its revert window rather
// than skipping_revert, the next progress tick retries the skip, and only an
// accepted skip records the window as skipped. The trigger lands on the
// timeline once however many ticks the retry takes.
func TestHandleAtomicProgressTickRetriesRejectedAutoSkipRevert(t *testing.T) {
	for _, tc := range []struct {
		name           string
		options        storage.ApplyOptions
		triggerMessage string
		skipMessage    string
	}{
		{
			name:           "revert window expired",
			triggerMessage: "Revert window expired, skipping revert",
			skipMessage:    "Revert window expired, skip-revert triggered",
		},
		{
			name:           "skip-revert option",
			options:        storage.ApplyOptions{SkipRevert: true},
			triggerMessage: "Auto-skipping revert window (--skip-revert)",
			skipMessage:    "Skip-revert triggered (--skip-revert)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRevertWindowTickFixture(tc.options)
			f.eng.skipRevertErr = errors.New("deploy request is busy")

			assert.False(t, f.tick(t), "a rejected skip keeps the drive polling the revert window")
			assert.Equal(t, 1, f.eng.skipRevertCount)
			assert.False(t, f.ps.revertSkipped, "a rejected skip must not be recorded as done")
			assert.Equal(t, state.Apply.RevertWindow, f.apply.State, "the window is still open, so the apply is not shown as skipping_revert")
			assert.Nil(t, f.applies.stored.RevertSkippedAt, "a rejected skip must not persist the skip-revert signal")
			assert.Zero(t, f.eventCount(storage.LogEventSkipRevertTriggered, tc.skipMessage), "a rejected skip must not be reported as triggered")

			f.eng.skipRevertErr = nil
			assert.False(t, f.tick(t))
			assert.Equal(t, 2, f.eng.skipRevertCount, "the next tick retries the rejected skip")
			assert.True(t, f.ps.revertSkipped)
			assert.Equal(t, state.Apply.SkippingRevert, f.apply.State)
			assert.NotNil(t, f.applies.stored.RevertSkippedAt, "an accepted skip persists the skip-revert signal")

			assert.False(t, f.tick(t))
			assert.Equal(t, 2, f.eng.skipRevertCount, "an accepted skip is not re-sent")
			assert.Equal(t, 1, f.eventCount(storage.LogEventStateTransition, tc.triggerMessage), "the trigger is recorded once across retries")
			assert.Equal(t, 1, f.eventCount(storage.LogEventSkipRevertTriggered, tc.skipMessage), "the accepted skip is recorded once")
		})
	}
}

// The engine accepts a skip-revert, and the write that records it on the apply
// fails. The engine has still closed the window, so the drive does not send the
// skip again and the apply shows skipping_revert. The write is retried at the
// next progress tick with the time the engine accepted the skip, so a driver
// that claims the apply later reads the skip from storage instead of asking
// the engine for it again. The skip is announced on the timeline once.
func TestHandleAtomicProgressTickRetriesFailedRevertSkippedWrite(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options storage.ApplyOptions
		queued  bool
	}{
		{
			name: "revert window expired",
		},
		{
			name:    "skip-revert option",
			options: storage.ApplyOptions{SkipRevert: true},
		},
		{
			name:   "queued operator skip-revert",
			queued: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRevertWindowTickFixture(tc.options)
			if tc.queued {
				f.ps.stateEnteredAt = time.Now() // the window is still open, so only the queued request skips
				f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestPending)
			}
			f.applies.failRevertSkippedWrites = 1

			assert.False(t, f.tick(t))
			assert.Equal(t, 1, f.eng.skipRevertCount)
			assert.True(t, f.ps.revertSkipped, "the engine accepted the skip, so the drive treats it as done")
			assert.Equal(t, state.Apply.SkippingRevert, f.apply.State)
			assert.Nil(t, f.applies.stored.RevertSkippedAt, "the failed write left nothing stored")
			acceptedAt := f.ps.unstoredRevertSkipAt
			require.False(t, acceptedAt.IsZero(), "the drive remembers that the accepted skip is not stored")
			if tc.queued {
				assert.Equal(t, storage.ControlRequestCompleted, f.controlRequestStatus(t, storage.ControlOperationSkipRevert),
					"the engine accepted the skip, so the request completes")
			}

			assert.False(t, f.tick(t))
			assert.Equal(t, 1, f.eng.skipRevertCount, "the drive does not send the accepted skip again")
			assert.Equal(t, 2, f.applies.revertSkippedWrites, "the next tick retries the write")
			require.NotNil(t, f.applies.stored.RevertSkippedAt, "the retried write lands")
			assert.True(t, acceptedAt.Equal(*f.applies.stored.RevertSkippedAt), "the stored time is when the engine accepted the skip")
			assert.True(t, f.ps.unstoredRevertSkipAt.IsZero(), "a stored skip is not retried")

			assert.False(t, f.tick(t))
			assert.Equal(t, 1, f.eng.skipRevertCount)
			assert.Equal(t, 2, f.applies.revertSkippedWrites, "a stored skip is not written again")
			assert.Equal(t, 1, f.eventTypeCount(storage.LogEventSkipRevertTriggered), "the accepted skip is announced once")
		})
	}
}

// A write of the accepted skip that keeps failing is retried at every tick, and
// the drive still never sends the skip to the engine again.
func TestHandleAtomicProgressTickKeepsRetryingFailedRevertSkippedWrite(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.applies.failRevertSkippedWrites = 3

	for range 3 {
		assert.False(t, f.tick(t))
		assert.Nil(t, f.applies.stored.RevertSkippedAt)
	}
	assert.Equal(t, 3, f.applies.revertSkippedWrites, "one write at the skip and one retry per later tick")
	assert.False(t, f.ps.unstoredRevertSkipAt.IsZero())

	assert.False(t, f.tick(t))
	assert.Equal(t, 4, f.applies.revertSkippedWrites)
	assert.NotNil(t, f.applies.stored.RevertSkippedAt)
	assert.Equal(t, 1, f.eng.skipRevertCount, "the engine is asked for the skip once")
}

// The API's skip-revert is accepted by the engine and completes its request,
// but the API's own revert_skipped_at write fails. This drive never saw the
// acceptance. It takes the skip as accepted at once, so the --skip-revert
// apply does not send the skip again on the same tick, and it records the skip
// from the completed request at the first tick storage allows.
func TestHandleAtomicProgressTickRecordsSkipRevertAcceptedByAPI(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{SkipRevert: true})
	f.apply.Engine = storage.EnginePlanetScale
	f.apply.State = state.Apply.RevertWindow
	f.ps.stateEnteredAt = time.Now()
	f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestCompleted)
	f.applies.failRevertSkippedWrites = 1

	assert.False(t, f.tick(t))
	assert.Nil(t, f.applies.stored.RevertSkippedAt, "the failed write left nothing stored")
	assert.True(t, f.ps.revertSkipped, "the completed request proves the skip was accepted, whether or not it is recorded yet")
	assert.Zero(t, f.eng.skipRevertCount, "the tick whose write failed does not send the accepted skip again")

	assert.False(t, f.tick(t))
	assert.NotNil(t, f.applies.stored.RevertSkippedAt, "the next tick records the accepted skip")
	assert.True(t, f.ps.revertSkipped)
	assert.Equal(t, 2, f.applies.revertSkippedWrites)

	assert.False(t, f.tick(t))
	assert.Equal(t, 2, f.applies.revertSkippedWrites, "a recorded skip is not written again")
	assert.Zero(t, f.eng.skipRevertCount, "the drive never sends a skip the API already got accepted")
}

// The API's skip-revert is accepted by the engine and the API records it on the
// apply. The drive's copy of the apply still shows no skip, so it reads the
// stored value back rather than writing it again, and treats the skip as
// accepted from then on.
func TestHandleAtomicProgressTickAdoptsSkipRevertTheAPIRecorded(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.apply.Engine = storage.EnginePlanetScale
	f.apply.State = state.Apply.RevertWindow
	f.ps.stateEnteredAt = time.Now() // the window is still open, so nothing skips it automatically
	f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestCompleted)
	recordedByAPI := time.Now().Add(-time.Minute).Truncate(time.Second)
	f.applies.stored.RevertSkippedAt = &recordedByAPI

	assert.False(t, f.tick(t))
	assert.Zero(t, f.applies.revertSkippedWrites, "the value the API stored is not written again")
	require.NotNil(t, f.applies.stored.RevertSkippedAt)
	assert.True(t, recordedByAPI.Equal(*f.applies.stored.RevertSkippedAt), "the API's time is kept")
	assert.True(t, f.ps.revertSkipped, "the drive treats the recorded skip as accepted")
	assert.Zero(t, f.eng.skipRevertCount, "the drive never sends a skip the API already got accepted")
}

// A pending skip-revert is not an accepted one: the drive sends it to the
// engine itself and records it once.
func TestHandleAtomicProgressTickSendsPendingSkipRevertItself(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.apply.Engine = storage.EnginePlanetScale
	f.apply.State = state.Apply.RevertWindow
	f.ps.stateEnteredAt = time.Now()
	f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestPending)

	assert.False(t, f.tick(t))
	assert.Equal(t, 1, f.eng.skipRevertCount, "the drive sends the pending skip itself")
	assert.Equal(t, 1, f.applies.revertSkippedWrites, "the skip is recorded once, by the drive that sent it")
}

// The skip is recorded with the time its request completed, which is when the
// engine accepted it, not the time the drive repaired the record.
func TestHandleAtomicProgressTickRecordsSkipRevertWithItsAcceptanceTime(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.apply.Engine = storage.EnginePlanetScale
	f.apply.State = state.Apply.RevertWindow
	f.ps.stateEnteredAt = time.Now()
	f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestCompleted)
	completedAt := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	f.controlRequests.requests[0].CompletedAt = &completedAt

	assert.False(t, f.tick(t))
	require.NotNil(t, f.applies.stored.RevertSkippedAt)
	assert.True(t, completedAt.Equal(*f.applies.stored.RevertSkippedAt), "stored %v want %v", f.applies.stored.RevertSkippedAt, completedAt)
}

// Outside the revert phase and on other engines a completed skip-revert
// request is not read as an unrecorded skip, so nothing is written.
func TestReconcileAcceptedRevertSkipGates(t *testing.T) {
	for name, mutate := range map[string]func(f *revertWindowTickFixture){
		"running apply": func(f *revertWindowTickFixture) { f.apply.State = state.Apply.Running },
		"other engine":  func(f *revertWindowTickFixture) { f.apply.Engine = storage.EngineSpirit },
	} {
		t.Run(name, func(t *testing.T) {
			f := newRevertWindowTickFixture(storage.ApplyOptions{})
			f.apply.Engine = storage.EnginePlanetScale
			f.apply.State = state.Apply.RevertWindow
			f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestCompleted)
			mutate(f)
			acceptedAt, err := reconcileAcceptedRevertSkip(t.Context(), f.client.storage, f.client.logger, f.apply)
			require.NoError(t, err)
			assert.Nil(t, acceptedAt)
			assert.Zero(t, f.applies.revertSkippedWrites)
		})
	}
}

// A skip the API got accepted but nobody could record escalates the way the
// drive's own unrecorded skip does: once it has outlived the escalation window,
// the apply timeline records it once while the retries keep going.
func TestHandleAtomicProgressTickEscalatesUnrecordedSkipRevertAcceptedByAPI(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.apply.Engine = storage.EnginePlanetScale
	f.apply.State = state.Apply.RevertWindow
	f.ps.stateEnteredAt = time.Now()
	f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestCompleted)
	completedAt := time.Now().Add(-autoSkipRevertEscalationAfter)
	f.controlRequests.requests[0].CompletedAt = &completedAt
	f.applies.failRevertSkippedWrites = 3

	assert.False(t, f.tick(t))
	assert.False(t, f.tick(t))
	assert.Equal(t, 1, f.eventTypeCount(storage.LogEventError), "the persisting write failure lands on the timeline")
	assert.False(t, f.tick(t))
	assert.Equal(t, 1, f.eventTypeCount(storage.LogEventError), "the timeline records the escalation once")

	assert.False(t, f.tick(t))
	require.NotNil(t, f.applies.stored.RevertSkippedAt)
	assert.True(t, completedAt.Equal(*f.applies.stored.RevertSkippedAt), "the landed write keeps the time the skip was accepted")
	assert.Zero(t, f.eng.skipRevertCount, "the drive never sends a skip the API already got accepted")
}

// The tick that finds the apply completed is the drive's last. When the
// tick's first write of an accepted skip fails, the drive writes it once more
// before it stores the terminal state, so the completed apply still records
// that its revert was skipped.
func TestHandleAtomicProgressTickRecordsSkipRevertBeforeSettling(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.apply.Engine = storage.EnginePlanetScale
	f.apply.State = state.Apply.RevertWindow
	f.ps.stateEnteredAt = time.Now()
	f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestCompleted)
	f.applies.failRevertSkippedWrites = 1
	f.eng.progressResult = &engine.ProgressResult{
		State:  engine.StateCompleted,
		Tables: []engine.TableProgress{{Namespace: "testdb", Table: "users", State: state.Task.Completed, Progress: 100}},
	}

	assert.True(t, f.tick(t), "the completed apply ends the drive")
	assert.Equal(t, state.Apply.Completed, f.applies.stored.State)
	assert.Equal(t, 2, f.applies.revertSkippedWrites, "the tick's write fails and the drive writes once more before settling")
	assert.NotNil(t, f.applies.stored.RevertSkippedAt, "the completed apply records the accepted skip")
}

// A revert_skipped_at write that keeps failing stays at Warn while the failure
// is recent. Once it has outlived the escalation window the apply timeline
// records it once, the retries keep going, and a write that lands still
// records the skip with the time the engine accepted it.
func TestHandleAtomicProgressTickEscalatesPersistentRevertSkippedWriteFailure(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.applies.failRevertSkippedWrites = 4

	assert.False(t, f.tick(t))
	require.False(t, f.ps.unstoredRevertSkipAt.IsZero())
	assert.False(t, f.tick(t))
	assert.Zero(t, f.eventTypeCount(storage.LogEventError), "a recent write failure is not escalated")

	acceptedAt := time.Now().Add(-autoSkipRevertEscalationAfter)
	f.ps.unstoredRevertSkipAt = acceptedAt
	assert.False(t, f.tick(t))
	assert.Equal(t, 1, f.eventTypeCount(storage.LogEventError), "the persisting write failure lands on the timeline")
	assert.False(t, f.tick(t))
	assert.Equal(t, 1, f.eventTypeCount(storage.LogEventError), "the timeline records the escalation once")

	assert.False(t, f.tick(t))
	require.NotNil(t, f.applies.stored.RevertSkippedAt)
	assert.True(t, f.applies.stored.RevertSkippedAt.Equal(acceptedAt), "the landed write keeps the time the engine accepted the skip")
	assert.True(t, f.ps.unstoredRevertSkipAt.IsZero())
	assert.Equal(t, 1, f.eng.skipRevertCount, "the engine is asked for the skip once")
}

// While the engine keeps rejecting the automatic skip of an expired revert
// window, the window is still open, so an operator's revert queued in the
// meantime is carried out on the next tick instead of being stranded behind a
// skip that never happened. The revert takes precedence over retrying the skip.
func TestHandleAtomicProgressTickHonorsQueuedRevertWhileAutoSkipRevertFails(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.eng.skipRevertErr = errors.New("deploy request is busy")

	assert.False(t, f.tick(t))
	require.Equal(t, 1, f.eng.skipRevertCount)
	require.False(t, f.ps.revertSkipped)

	f.recordControlRequest(storage.ControlOperationRevert, storage.ControlRequestPending)
	assert.False(t, f.tick(t))

	assert.Equal(t, 1, f.eng.revertCount, "the queued revert reaches the engine")
	assert.Equal(t, 1, f.eng.skipRevertCount, "a revert this tick takes precedence over retrying the skip")
	assert.Equal(t, storage.ControlRequestCompleted, f.controlRequestStatus(t, storage.ControlOperationRevert), "the carried-out revert resolves its request")
	assert.Nil(t, f.applies.stored.RevertSkippedAt, "the window was reverted, never skipped")

	assert.False(t, f.tick(t))
	assert.Equal(t, 1, f.eng.skipRevertCount, "a lagging revert-window state cannot trigger a skip after revert")
}

// revertWindowRefusals are the answers an engine gives when it refuses a
// revert-window control without an error: a result it did not accept, with or
// without a reason, and no result at all. Each names the reason the refusal
// resolves on, which is the one the API's immediate path reports for the same
// answer.
func revertWindowRefusals(operation string) []struct {
	name     string
	result   *engine.ControlResult
	noResult bool
	reason   string
} {
	return []struct {
		name     string
		result   *engine.ControlResult
		noResult bool
		reason   string
	}{
		{name: "refused with a reason", result: &engine.ControlResult{Message: "deploy request #7 is locked by another operation"}, reason: "deploy request #7 is locked by another operation"},
		{name: "refused without a reason", result: &engine.ControlResult{}, reason: "the engine did not accept the " + operation},
		{name: "no result", noResult: true, reason: "the engine returned no result for the " + operation},
	}
}

// autoSkipRevertRefusedEvent is the apply timeline's record of an automatic
// skip-revert the engine refused for the given reason.
func autoSkipRevertRefusedEvent(reason string) string {
	return fmt.Sprintf("The engine refused to close the revert window (%s). SchemaBot will not retry the automatic skip unless this apply is picked up again, such as after a restart. Run skip-revert to keep the changes or revert to undo them", reason)
}

// A drive that holds an apply remembers that the engine refused the automatic
// skip of its revert window, and does not ask again. A drive that claims the
// apply later starts with no such memory, so it asks the engine once more: a
// refusal is recorded on the timeline again and silences that drive in turn,
// which is what the timeline's refusal event tells the operator to expect.
func TestHandleAtomicProgressTickAsksAgainOnALaterDriveClaimAfterRefusedAutoSkipRevert(t *testing.T) {
	const reason = "deploy request #7 is locked by another operation"
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.eng.skipRevertResult = &engine.ControlResult{Message: reason}
	refusalEvent := autoSkipRevertRefusedEvent(reason)

	assert.False(t, f.tick(t))
	assert.False(t, f.tick(t))
	require.Equal(t, 1, f.eng.skipRevertCount, "the drive that was refused does not ask again")
	require.Equal(t, 1, f.eventCount(storage.LogEventError, refusalEvent))

	f.claimAgain()
	assert.False(t, f.tick(t), "a refused skip keeps the later drive polling the revert window")
	assert.Equal(t, 2, f.eng.skipRevertCount, "a later drive claim asks the engine once more")
	assert.Equal(t, 2, f.eventCount(storage.LogEventError, refusalEvent), "the later drive records the engine's answer")
	assert.Equal(t, state.Apply.RevertWindow, f.apply.State, "the window is still open")
	assert.Nil(t, f.applies.stored.RevertSkippedAt, "a refused skip must not persist the skip-revert signal")

	assert.False(t, f.tick(t))
	assert.Equal(t, 2, f.eng.skipRevertCount, "the later drive does not ask again either")
	assert.Equal(t, 2, f.eventCount(storage.LogEventError, refusalEvent))
}

// The drive closes a revert window on its own when the window expires or when
// the apply was started with --skip-revert. An engine that refuses that skip
// without an error has answered for good, so the drive does not ask again for
// the rest of its claim: the refusal lands on the apply timeline once with the
// engine's reason, the window stays open and the apply keeps showing it, and
// an operator's skip-revert queued afterwards is still carried out.
func TestHandleAtomicProgressTickStopsAskingAfterRefusedAutoSkipRevert(t *testing.T) {
	for _, trigger := range []struct {
		name        string
		options     storage.ApplyOptions
		skipMessage string
	}{
		{name: "revert window expired", skipMessage: "Revert window expired, skip-revert triggered"},
		{name: "skip-revert option", options: storage.ApplyOptions{SkipRevert: true}, skipMessage: "Skip-revert triggered (--skip-revert)"},
	} {
		for _, refusal := range revertWindowRefusals("skip-revert") {
			t.Run(trigger.name+"/"+refusal.name, func(t *testing.T) {
				f := newRevertWindowTickFixture(trigger.options)
				f.eng.skipRevertResult = refusal.result
				f.eng.skipRevertNoResult = refusal.noResult
				refusalEvent := autoSkipRevertRefusedEvent(refusal.reason)

				assert.False(t, f.tick(t), "a refused skip keeps the drive polling the revert window")
				assert.Equal(t, 1, f.eng.skipRevertCount)
				assert.False(t, f.ps.revertSkipped, "a refused skip must not be recorded as done")
				assert.Equal(t, state.Apply.RevertWindow, f.apply.State, "the window is still open, so the apply is not shown as skipping_revert")
				assert.Nil(t, f.applies.stored.RevertSkippedAt, "a refused skip must not persist the skip-revert signal")
				assert.Zero(t, f.eventCount(storage.LogEventSkipRevertTriggered, trigger.skipMessage), "a refused skip must not be reported as triggered")
				assert.Equal(t, 1, f.eventCount(storage.LogEventError, refusalEvent), "the refusal lands on the timeline with the engine's reason")

				f.eng.skipRevertResult = nil
				f.eng.skipRevertNoResult = false
				assert.False(t, f.tick(t))
				assert.False(t, f.tick(t))
				assert.Equal(t, 1, f.eng.skipRevertCount, "a refused skip is not sent again")
				assert.Equal(t, 1, f.eventCount(storage.LogEventError, refusalEvent), "the refusal is recorded once")
				assert.Equal(t, state.Apply.RevertWindow, f.apply.State)

				f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestPending)
				assert.False(t, f.tick(t))
				assert.Equal(t, 2, f.eng.skipRevertCount, "an operator's skip-revert still reaches the engine")
				assert.Equal(t, storage.ControlRequestCompleted, f.controlRequestStatus(t, storage.ControlOperationSkipRevert))
				assert.True(t, f.ps.revertSkipped)
				assert.Equal(t, state.Apply.SkippingRevert, f.apply.State)
				assert.NotNil(t, f.applies.stored.RevertSkippedAt)
			})
		}
	}
}

// An operator's queued skip-revert that the engine refuses without an error is
// answered: the request fails with the engine's reason, the same reason the
// API's immediate path reports, and is not sent again. Nothing is recorded as
// skipped, so the window stays open.
func TestHandleAtomicProgressTickFailsRefusedQueuedSkipRevert(t *testing.T) {
	for _, refusal := range revertWindowRefusals("skip-revert") {
		t.Run(refusal.name, func(t *testing.T) {
			f := newRevertWindowTickFixture(storage.ApplyOptions{})
			f.ps.stateEnteredAt = time.Now() // the window is still open, so only the queued request skips
			f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestPending)
			f.eng.skipRevertResult = refusal.result
			f.eng.skipRevertNoResult = refusal.noResult

			assert.False(t, f.tick(t), "a refused skip keeps the drive polling the revert window")
			assert.Equal(t, 1, f.eng.skipRevertCount)
			req := f.controlRequest(t, storage.ControlOperationSkipRevert)
			assert.Equal(t, storage.ControlRequestFailed, req.Status, "a refused skip resolves the request rather than leaving it for the next tick")
			assert.Equal(t, refusal.reason, req.ErrorMessage)
			assert.True(t, hasLogMessageContaining(f.logs.logs, "Pending skip_revert request rejected: "+refusal.reason), "the refusal lands on the timeline")
			assert.False(t, f.ps.revertSkipped)
			assert.Nil(t, f.applies.stored.RevertSkippedAt)
			assert.Equal(t, state.Apply.RevertWindow, f.apply.State)

			f.eng.skipRevertResult = nil
			f.eng.skipRevertNoResult = false
			assert.False(t, f.tick(t))
			assert.Equal(t, 1, f.eng.skipRevertCount, "a failed request is not sent again")
			assert.False(t, f.ps.revertSkipped)
		})
	}
}

// An operator's queued revert that the engine refuses without an error is
// answered: the request fails with the engine's reason and is not sent again,
// and the window is not treated as reverted.
func TestHandleAtomicProgressTickFailsRefusedQueuedRevert(t *testing.T) {
	for _, refusal := range revertWindowRefusals("revert") {
		t.Run(refusal.name, func(t *testing.T) {
			f := newRevertWindowTickFixture(storage.ApplyOptions{})
			f.ps.stateEnteredAt = time.Now() // the window is still open, so no expiry skip competes with the revert
			f.recordControlRequest(storage.ControlOperationRevert, storage.ControlRequestPending)
			f.eng.revertResult = refusal.result
			f.eng.revertNoResult = refusal.noResult

			assert.False(t, f.tick(t))
			assert.Equal(t, 1, f.eng.revertCount)
			req := f.controlRequest(t, storage.ControlOperationRevert)
			assert.Equal(t, storage.ControlRequestFailed, req.Status, "a refused revert resolves the request rather than leaving it for the next tick")
			assert.Equal(t, refusal.reason, req.ErrorMessage)
			assert.True(t, hasLogMessageContaining(f.logs.logs, "Pending revert request rejected: "+refusal.reason), "the refusal lands on the timeline")
			assert.False(t, f.ps.revertTriggered, "a refused revert must not fence the window as reverted")
			assert.False(t, hasLogMessageContaining(f.logs.logs, "Revert triggered by user"), "a refused revert must not be reported as triggered")

			f.eng.revertResult = nil
			f.eng.revertNoResult = false
			assert.False(t, f.tick(t))
			assert.Equal(t, 1, f.eng.revertCount, "a failed request is not sent again")
			assert.False(t, f.ps.revertTriggered)
		})
	}
}

// An engine's refusal answers the one command it was sent. While the engine is
// still answering an operator's queued revert or skip-revert, the API fails
// that command on its own attempt and the operator sends it again, which
// re-arms the same request row for the newer command. The refusal that then
// comes back belongs to the older command: the newer one stays pending with no
// reason recorded against it, no rejection lands on the timeline, and the next
// tick sends it to the engine, which carries it out.
func TestHandleAtomicProgressTickLeavesNewerRevertWindowCommandPending(t *testing.T) {
	const refusal = "deploy request #7 is locked by another operation"
	for _, tc := range []struct {
		name      string
		operation storage.ControlOperation
		refuse    func(eng *fakeControlEngine)
		accept    func(eng *fakeControlEngine)
		sent      func(eng *fakeControlEngine) int
	}{
		{
			name:      "revert",
			operation: storage.ControlOperationRevert,
			refuse:    func(eng *fakeControlEngine) { eng.revertResult = &engine.ControlResult{Message: refusal} },
			accept:    func(eng *fakeControlEngine) { eng.revertResult = nil },
			sent:      func(eng *fakeControlEngine) int { return eng.revertCount },
		},
		{
			name:      "skip-revert",
			operation: storage.ControlOperationSkipRevert,
			refuse:    func(eng *fakeControlEngine) { eng.skipRevertResult = &engine.ControlResult{Message: refusal} },
			accept:    func(eng *fakeControlEngine) { eng.skipRevertResult = nil },
			sent:      func(eng *fakeControlEngine) int { return eng.skipRevertCount },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRevertWindowTickFixture(storage.ApplyOptions{})
			f.ps.stateEnteredAt = time.Now() // the window is still open, so only the queued request acts on it
			f.recordControlRequest(tc.operation, storage.ControlRequestPending)
			f.controlRequests.requests[0].ID = 41
			tc.refuse(f.eng)
			f.eng.duringRevertWindowControl = func() {
				f.eng.duringRevertWindowControl = nil
				require.NoError(t, f.controlRequests.FailPending(t.Context(), f.apply.ID, tc.operation, "the engine refused the API's own attempt"))
				_, alreadyPending, err := f.controlRequests.RequestPending(t.Context(), &storage.ApplyControlRequest{
					ApplyID:     f.apply.ID,
					Operation:   tc.operation,
					RequestedBy: "second-operator",
				})
				require.NoError(t, err)
				require.False(t, alreadyPending, "the second command re-arms the settled row")
			}

			assert.False(t, f.tick(t))
			assert.Equal(t, 1, tc.sent(f.eng))
			req := f.controlRequest(t, tc.operation)
			assert.Equal(t, storage.ControlRequestPending, req.Status, "the refusal answers the command the engine was sent, not the one recorded after it")
			assert.Empty(t, req.ErrorMessage)
			assert.Equal(t, "second-operator", req.RequestedBy)
			assert.False(t, hasLogMessageContaining(f.logs.logs, "request rejected"), "no rejection is recorded against a command the engine never saw")

			tc.accept(f.eng)
			f.tick(t)
			assert.Equal(t, 2, tc.sent(f.eng), "the next tick sends the newer command")
			assert.Equal(t, storage.ControlRequestCompleted, f.controlRequestStatus(t, tc.operation))
		})
	}
}

// An engine that is not ready for a revert-window control yet says so with a
// not-ready error rather than a refusal. That is not an answer: an operator's
// request stays pending and the automatic skip is asked again, and the next
// tick carries the control out once the engine accepts it.
func TestHandleAtomicProgressTickRetriesNotReadyRevertWindowControls(t *testing.T) {
	notReady := engine.NewNotReadyError("deploy request #7 is still deploying")
	t.Run("queued skip-revert", func(t *testing.T) {
		f := newRevertWindowTickFixture(storage.ApplyOptions{})
		f.ps.stateEnteredAt = time.Now()
		f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestPending)
		f.eng.skipRevertErr = notReady

		assert.False(t, f.tick(t))
		assert.Equal(t, 1, f.eng.skipRevertCount)
		assert.Equal(t, storage.ControlRequestPending, f.controlRequestStatus(t, storage.ControlOperationSkipRevert), "a not-ready engine leaves the request for the next tick")

		f.eng.skipRevertErr = nil
		assert.False(t, f.tick(t))
		assert.Equal(t, 2, f.eng.skipRevertCount, "the next tick sends the skip again")
		assert.Equal(t, storage.ControlRequestCompleted, f.controlRequestStatus(t, storage.ControlOperationSkipRevert))
		assert.True(t, f.ps.revertSkipped)
	})
	t.Run("queued revert", func(t *testing.T) {
		f := newRevertWindowTickFixture(storage.ApplyOptions{})
		f.ps.stateEnteredAt = time.Now()
		f.recordControlRequest(storage.ControlOperationRevert, storage.ControlRequestPending)
		f.eng.revertErr = notReady

		assert.False(t, f.tick(t))
		assert.Equal(t, 1, f.eng.revertCount)
		assert.Equal(t, storage.ControlRequestPending, f.controlRequestStatus(t, storage.ControlOperationRevert), "a not-ready engine leaves the request for the next tick")

		f.eng.revertErr = nil
		assert.False(t, f.tick(t))
		assert.Equal(t, 2, f.eng.revertCount, "the next tick sends the revert again")
		assert.Equal(t, storage.ControlRequestCompleted, f.controlRequestStatus(t, storage.ControlOperationRevert))
		assert.True(t, f.ps.revertTriggered)
	})
	t.Run("automatic skip-revert", func(t *testing.T) {
		f := newRevertWindowTickFixture(storage.ApplyOptions{})
		f.eng.skipRevertErr = notReady

		assert.False(t, f.tick(t))
		assert.Equal(t, 1, f.eng.skipRevertCount)
		assert.False(t, f.ps.revertSkipped)

		f.eng.skipRevertErr = nil
		assert.False(t, f.tick(t))
		assert.Equal(t, 2, f.eng.skipRevertCount, "the next tick asks for the skip again")
		assert.True(t, f.ps.revertSkipped)
		assert.Equal(t, state.Apply.SkippingRevert, f.apply.State)
	})
}

// Most reverts are carried out by the API, which completes the durable revert
// request itself; the drive only sees progress still reporting the revert
// window. Every path that could skip that window — the --skip-revert option,
// the window's expiry, and an operator's queued skip-revert — reads the
// completed revert request and sends nothing to the engine, so the skip cannot
// race a revert the drive never saw accepted.
func TestHandleAtomicProgressTickSendsNoSkipAfterAPIAcceptedRevert(t *testing.T) {
	for _, tc := range []struct {
		name      string
		options   storage.ApplyOptions
		queueSkip bool
	}{
		{name: "revert window expired"},
		{name: "skip-revert option", options: storage.ApplyOptions{SkipRevert: true}},
		{name: "queued skip-revert", queueSkip: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRevertWindowTickFixture(tc.options)
			f.recordControlRequest(storage.ControlOperationRevert, storage.ControlRequestCompleted)
			if tc.queueSkip {
				f.recordControlRequest(storage.ControlOperationSkipRevert, storage.ControlRequestPending)
			}

			assert.False(t, f.tick(t), "the drive keeps polling until the engine reports the revert")
			assert.Zero(t, f.eng.skipRevertCount, "no skip may follow an accepted revert")
			assert.Zero(t, f.eng.revertCount, "the completed request is not re-sent")
			assert.True(t, f.ps.revertTriggered, "the drive adopts the durable acceptance")
			assert.False(t, f.ps.revertSkipped)
			assert.Nil(t, f.applies.stored.RevertSkippedAt)
			assert.Equal(t, state.Apply.RevertWindow, f.apply.State)
			assert.Zero(t, f.eventTypeCount(storage.LogEventSkipRevertTriggered))
			if tc.queueSkip {
				assert.Equal(t, storage.ControlRequestPending, f.controlRequestStatus(t, storage.ControlOperationSkipRevert),
					"the skip request is left for the terminal settlement to resolve")
			}

			assert.False(t, f.tick(t))
			assert.Zero(t, f.eng.skipRevertCount, "later ticks stay fenced")
		})
	}
}

// A drive that carries out a queued revert and then loses its lease hands the
// apply to a fresh drive with no in-memory state. The fresh drive reads the
// completed revert request and does not skip the still-reported window.
func TestHandleAtomicProgressTickFreshDriveSendsNoSkipAfterAcceptedRevert(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.recordControlRequest(storage.ControlOperationRevert, storage.ControlRequestPending)

	assert.False(t, f.tick(t))
	require.Equal(t, 1, f.eng.revertCount)
	require.Equal(t, storage.ControlRequestCompleted, f.controlRequestStatus(t, storage.ControlOperationRevert))
	require.Zero(t, f.eng.skipRevertCount)

	f.ps = &atomicPollState{
		lastProgressLog: time.Now(),
		lastTaskState:   f.ps.lastTaskState,
		stateEnteredAt:  f.ps.stateEnteredAt,
		revertSkipped:   f.applies.stored.RevertSkippedAt != nil,
	}
	assert.False(t, f.tick(t))
	assert.Zero(t, f.eng.skipRevertCount, "the fresh drive must not skip a window that was reverted before it claimed the apply")
	assert.Equal(t, 1, f.eng.revertCount, "the completed request is not re-sent")
	assert.True(t, f.ps.revertTriggered)
}

// When storage cannot say whether a revert was accepted, the drive sends no
// skip that tick rather than guessing; the next tick asks again and skips once
// storage answers.
func TestHandleAtomicProgressTickSendsNoSkipWhileRevertAcceptanceIsUnknown(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options storage.ApplyOptions
	}{
		{name: "revert window expired"},
		{name: "skip-revert option", options: storage.ApplyOptions{SkipRevert: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRevertWindowTickFixture(tc.options)
			f.controlRequests.getByOperationErr = errors.New("storage unavailable")

			assert.False(t, f.tick(t))
			assert.Zero(t, f.eng.skipRevertCount, "an unknown revert outcome fails closed")
			assert.False(t, f.ps.revertTriggered)
			assert.False(t, f.ps.revertSkipped)

			f.controlRequests.getByOperationErr = nil
			assert.False(t, f.tick(t))
			assert.Equal(t, 1, f.eng.skipRevertCount, "the next tick asks storage again and skips")
			assert.True(t, f.ps.revertSkipped)
		})
	}
}

// A skip the engine keeps failing is retried at every progress tick. The first
// failures are routine and stay at Warn; once the failure has outlived the
// escalation window the apply timeline records it once and the retries keep
// going, and an accepted skip still closes the window.
func TestHandleAtomicProgressTickEscalatesPersistentAutoSkipRevertFailure(t *testing.T) {
	f := newRevertWindowTickFixture(storage.ApplyOptions{})
	f.eng.skipRevertErr = errors.New("deploy request is busy")

	assert.False(t, f.tick(t))
	assert.Equal(t, 1, f.eng.skipRevertCount)
	assert.False(t, f.ps.autoSkipRevertFailingSince.IsZero(), "the first failure starts the escalation clock")
	assert.Zero(t, f.eventTypeCount(storage.LogEventError), "a recent failure is not escalated")

	f.ps.autoSkipRevertFailingSince = time.Now().Add(-autoSkipRevertEscalationAfter)
	assert.False(t, f.tick(t))
	assert.Equal(t, 2, f.eng.skipRevertCount, "the drive keeps retrying past the escalation window")
	assert.Equal(t, 1, f.eventTypeCount(storage.LogEventError), "the persisting failure lands on the timeline")

	assert.False(t, f.tick(t))
	assert.Equal(t, 3, f.eng.skipRevertCount)
	assert.Equal(t, 1, f.eventTypeCount(storage.LogEventError), "the timeline records the escalation once")

	f.eng.skipRevertErr = nil
	assert.False(t, f.tick(t))
	assert.Equal(t, 4, f.eng.skipRevertCount)
	assert.True(t, f.ps.revertSkipped, "an accepted skip after escalation still closes the window")
	assert.Equal(t, 1, f.eventCount(storage.LogEventSkipRevertTriggered, "Revert window expired, skip-revert triggered"))
}

func TestHandleAtomicProgressTickPersistsMetadataOnceAndStopsAfterLeaseLoss(t *testing.T) {
	operationID := int64(91)
	apply := &storage.Apply{ID: 91, ApplyIdentifier: "apply-progress-metadata", Database: "testdb", State: state.Apply.Running}
	tasks := []*storage.Task{{
		ApplyID: apply.ID, ApplyOperationID: &operationID, TaskIdentifier: "task-progress-metadata", State: state.Task.Running, TableName: "users",
	}}
	store := &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{{ID: operationID, State: state.ApplyOperation.Running}}}
	client := &LocalClient{
		storage: &exactProgressStorage{
			applies: &snapshotApplyStore{stored: *apply}, tasks: &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{}, applyOperations: store,
		},
		logger: slog.Default(),
	}
	eng := &fakeControlEngine{progressResult: &engine.ProgressResult{
		State: engine.StateRunning, Metadata: map[string]string{"phase": "preflight", "step": "1"},
		Tables: []engine.TableProgress{{Table: "users", State: state.Task.Running}},
	}}
	ps := &atomicPollState{lastProgressLog: time.Now()}

	assert.False(t, client.handleAtomicProgressTick(t.Context(), eng, apply, tasks, &engine.Credentials{}, nil, ps, nil, false))
	assert.Equal(t, 1, store.progressWrites)
	assert.False(t, client.handleAtomicProgressTick(t.Context(), eng, apply, tasks, &engine.Credentials{}, nil, ps, nil, false))
	assert.Equal(t, 1, store.progressWrites)

	store.progressSaveErr = storage.ErrApplyLeaseLost
	eng.progressResult.Metadata["step"] = "2"
	assert.False(t, client.handleAtomicProgressTick(t.Context(), eng, apply, tasks, &engine.Credentials{}, nil, ps, nil, false))
	assert.Equal(t, 2, store.progressWrites)
	eng.progressResult.Metadata["step"] = "3"
	assert.False(t, client.handleAtomicProgressTick(t.Context(), eng, apply, tasks, &engine.Credentials{}, nil, ps, nil, false))
	assert.Equal(t, 2, store.progressWrites)
}

// Under an ordered-cutover policy a multi-deployment operation runs its copy
// phase and then parks at the barrier: the copy drive must exit (release the
// claim) so the operator can persist the operation row at waiting_for_cutover
// and the deployment-ordered cutover claim can drive the swap later. A drive
// that is not releasing at the barrier (single-op / manual --defer-cutover)
// keeps polling and holds the claim for a manual cutover.
func TestHandleAtomicProgressTickReleasesAtCutoverBarrier(t *testing.T) {
	newApply := func() *storage.Apply {
		return &storage.Apply{
			ID:              9,
			ApplyIdentifier: "apply-barrier-park",
			Database:        "testdb",
			State:           state.Apply.Running,
			Options:         storage.MarshalApplyOptions(storage.ApplyOptions{DeferCutover: true}),
		}
	}
	waitingForCutoverEngine := func() *fakeControlEngine {
		return &fakeControlEngine{progressResult: &engine.ProgressResult{
			State:  engine.StateWaitingForCutover,
			Tables: []engine.TableProgress{{Namespace: "testdb", Table: "users", State: state.Task.WaitingForCutover, Progress: 100}},
		}}
	}
	runTick := func(t *testing.T, releaseAtCutoverBarrier bool) (bool, *storage.Apply) {
		t.Helper()
		apply := newApply()
		opID := int64(1)
		tasks := []*storage.Task{{
			TaskIdentifier:   "task-users",
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			State:            state.Task.Running,
			TableName:        "users",
			Namespace:        "testdb",
		}}
		stor := &exactProgressStorage{
			applies:         &snapshotApplyStore{stored: *apply},
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{},
			applyOperations: &listApplyOperationStore{ops: []*storage.ApplyOperation{{ID: opID, State: state.ApplyOperation.Running}}},
		}
		client := &LocalClient{storage: stor, logger: slog.Default()}
		ps := &atomicPollState{lastProgressLog: time.Now()}
		done := client.handleAtomicProgressTick(t.Context(), waitingForCutoverEngine(), apply, tasks, &engine.Credentials{}, nil, ps, apply.GetOptions().Map(), releaseAtCutoverBarrier)
		return done, apply
	}

	t.Run("barrier auto-park exits the drive without terminalizing", func(t *testing.T) {
		done, apply := runTick(t, true)
		assert.True(t, done, "the copy drive must exit so the operation can be persisted parked")
		assert.False(t, state.IsTerminalApplyState(apply.State), "a parked operation must not terminalize the apply, got %q", apply.State)
		assert.Nil(t, apply.CompletedAt, "a parked operation must not stamp completed_at")
	})

	t.Run("manual defer keeps polling for a manual cutover", func(t *testing.T) {
		done, apply := runTick(t, false)
		assert.False(t, done, "a manual --defer-cutover drive must keep polling for a manual cutover")
		assert.Nil(t, apply.CompletedAt, "waiting for cutover must not stamp completed_at")
	})
}

// When a sharded engine reaches an active state but cannot report per-shard or
// row-copy progress for a reason that persists for the whole apply (the target
// resolved without a vtgate DSN), the drive surfaces it once per apply at Warn —
// always visible in Datadog without enabling debug logging. It fires once (not
// per poll), stays silent during setup states, and stays silent for transient
// reasons (schema change context still being discovered, shard rows not yet
// registered) that can self-heal on a later poll.
func TestHandleAtomicProgressTickPerShardUnavailableWarn(t *testing.T) {
	newApply := func() *storage.Apply {
		return &storage.Apply{
			ID:              11,
			ApplyIdentifier: "apply-pershard-unavailable",
			Database:        "testdb",
			DatabaseType:    storage.DatabaseTypeVitess,
			State:           state.Apply.Running,
		}
	}
	engineWithReason := func(es engine.State, reason string) *fakeControlEngine {
		return &fakeControlEngine{progressResult: &engine.ProgressResult{
			State:                       es,
			PerShardProgressUnavailable: reason,
		}}
	}
	engineAt := func(es engine.State) *fakeControlEngine {
		return engineWithReason(es, engine.PerShardUnavailableNoVtgateDSN)
	}
	runTicks := func(t *testing.T, eng *fakeControlEngine, ticks int) []capturedLog {
		t.Helper()
		apply := newApply()
		opID := int64(1)
		tasks := []*storage.Task{{
			TaskIdentifier:   "task-users",
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			State:            state.Task.Running,
			TableName:        "users",
			Namespace:        "testdb",
		}}
		stor := &exactProgressStorage{
			applies:         &snapshotApplyStore{stored: *apply},
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{},
			applyOperations: &listApplyOperationStore{ops: []*storage.ApplyOperation{{ID: opID, State: state.ApplyOperation.Running}}},
		}
		var records []capturedLog
		client := &LocalClient{storage: stor, logger: slog.New(captureHandler{records: &records})}
		ps := &atomicPollState{lastProgressLog: time.Now()}
		for range ticks {
			client.handleAtomicProgressTick(t.Context(), eng, apply, tasks, &engine.Credentials{}, nil, ps, apply.GetOptions().Map(), false)
		}
		return records
	}

	unavailableWarnings := func(records []capturedLog) []capturedLog {
		var out []capturedLog
		for _, r := range records {
			if r.level == slog.LevelWarn && r.msg == "per-shard progress unavailable: per-shard and row-copy progress will not be reported for this apply" {
				out = append(out, r)
			}
		}
		return out
	}

	t.Run("warns once per apply with the reason on an active state", func(t *testing.T) {
		warnings := unavailableWarnings(runTicks(t, engineAt(engine.StateRunning), 3))
		require.Len(t, warnings, 1, "the degraded-visibility warning must fire exactly once across polls")
		assert.Equal(t, engine.PerShardUnavailableNoVtgateDSN, warnings[0].attrs["reason"])
		assert.Equal(t, "apply-pershard-unavailable", warnings[0].attrs["apply_id"])
	})

	t.Run("stays silent during setup states", func(t *testing.T) {
		warnings := unavailableWarnings(runTicks(t, engineAt(engine.StateWaitingForDeploy), 3))
		assert.Empty(t, warnings, "no warning before the apply reaches an active copy state")
	})

	t.Run("stays silent for transient reasons that can self-heal", func(t *testing.T) {
		for _, reason := range []string{engine.PerShardUnavailableNoChangeContext, engine.PerShardUnavailableNoShardRows} {
			warnings := unavailableWarnings(runTicks(t, engineWithReason(engine.StateRunning, reason), 3))
			assert.Empty(t, warnings, "reason %s can resolve on a later poll and must not latch a warning", reason)
		}
	})
}

// capturedLog records a single emitted log record's level, message, and
// attributes for assertions.
type capturedLog struct {
	level slog.Level
	msg   string
	attrs map[string]any
	keys  []string
}

// captureHandler is a minimal slog.Handler that records every emitted record so
// tests can assert on level, message, and attributes — including attrs bound
// with Logger.With, so tests can prove bound-logger inheritance.
type captureHandler struct {
	records *[]capturedLog
	bound   []slog.Attr
}

func (h captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h captureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any, len(h.bound)+r.NumAttrs())
	keys := make([]string, 0, len(h.bound)+r.NumAttrs())
	for _, a := range h.bound {
		attrs[a.Key] = a.Value.Any()
		keys = append(keys, a.Key)
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		keys = append(keys, a.Key)
		return true
	})
	*h.records = append(*h.records, capturedLog{level: r.Level, msg: r.Message, attrs: attrs, keys: keys})
	return nil
}

func (h captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.bound = append(slices.Clip(h.bound), attrs...)
	return h
}
func (h captureHandler) WithGroup(string) slog.Handler { return h }

// requireCapturedLog returns the first captured record with the given message,
// failing the test when none exists.
func requireCapturedLog(t *testing.T, records []capturedLog, msg string) capturedLog {
	t.Helper()
	for _, rec := range records {
		if rec.msg == msg {
			return rec
		}
	}
	t.Fatalf("expected a log record with message %q; got %d records", msg, len(records))
	return capturedLog{}
}

// A canonical, positive revert_window_duration in metadata is honored, while an
// empty value falls back to the engine default. A malformed or non-positive
// value — which the server never writes but an embedder populating metadata
// directly can — fails observably: it warns with the offending value and the
// engine default rather than silently defaulting.
func TestLocalClient_RevertWindowDuration(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		want      time.Duration
		wantWarn  bool
		warnValue string
	}{
		{name: "honors a valid positive duration", value: "45m", want: 45 * time.Minute},
		{name: "empty uses engine default", value: "", want: defaultRevertWindowDuration},
		{name: "unparseable warns and uses default", value: "not-a-duration", want: defaultRevertWindowDuration, wantWarn: true, warnValue: "not-a-duration"},
		{name: "zero warns and uses default", value: "0s", want: defaultRevertWindowDuration, wantWarn: true, warnValue: "0s"},
		{name: "negative warns and uses default", value: "-5m", want: defaultRevertWindowDuration, wantWarn: true, warnValue: "-5m"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var records []capturedLog
			client := &LocalClient{
				config: LocalConfig{
					Database: "orders",
					Metadata: map[string]string{"revert_window_duration": tc.value},
				},
				logger: slog.New(captureHandler{records: &records}),
			}

			got := client.revertWindowDuration(client.logger.With("database", client.config.Database))
			assert.Equal(t, tc.want, got)

			var warnings []capturedLog
			for _, r := range records {
				if r.level == slog.LevelWarn {
					warnings = append(warnings, r)
				}
			}

			if !tc.wantWarn {
				assert.Empty(t, warnings, "no warning expected")
				return
			}

			require.Len(t, warnings, 1, "exactly one warning expected")
			w := warnings[0]
			assert.Equal(t, tc.warnValue, w.attrs["value"])
			assert.Equal(t, "orders", w.attrs["database"])
			assert.Equal(t, defaultRevertWindowDuration, w.attrs["default"])
		})
	}
}

// MySQL targets come in two shapes. A target DSN that already names a database
// is the local-DSN shape: the namespace is an organizational label and the
// configured DSN is used unchanged. A namespace-free target DSN is the
// inventory/data-plane shape: the concrete namespace is the connection schema
// and must be injected per operation, so a missing namespace is an error.
// Vitess credentials carry engine metadata and never inject a MySQL schema.
func TestLocalClient_CredentialsNamespaceResolution(t *testing.T) {
	t.Run("local DSN with database keeps configured DSN regardless of namespace", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/orders",
		}, logger: slog.Default()}

		creds, err := c.credentialsForMySQLNamespace("ignored-label")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/orders", creds.DSN)

		creds, err = c.credentialsForMySQLNamespace("")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/orders", creds.DSN)
	})

	t.Run("namespace-free DSN injects the namespace as the connection schema", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
		}, logger: slog.Default()}

		creds, err := c.credentialsForMySQLNamespace("orders_schema")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/orders_schema", creds.DSN)
	})

	t.Run("pull namespace must match database-bound DSN", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/orders_schema",
		}, logger: slog.Default()}

		creds, physical, err := c.credentialsForMySQLPullNamespace("orders_schema")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/orders_schema", creds.DSN)
		assert.Equal(t, "orders_schema", physical)

		_, _, err = c.credentialsForMySQLPullNamespace("audit_schema")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not match requested namespace")
	})

	t.Run("pull namespace-free DSN injects the namespace as the connection schema", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
		}, logger: slog.Default()}

		creds, physical, err := c.credentialsForMySQLPullNamespace("orders_schema")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/orders_schema", creds.DSN)
		assert.Equal(t, "orders_schema", physical)
	})

	t.Run("namespace-free DSN without a namespace is an error", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
		}, logger: slog.Default()}

		_, err := c.credentialsForMySQLNamespace("")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "namespace is required")
	})

	t.Run("credentialsForTask uses the task namespace for a namespace-free DSN", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
		}, logger: slog.Default()}

		creds, err := c.credentialsForTask(&storage.Task{Namespace: "orders_schema"})
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/orders_schema", creds.DSN)
	})

	t.Run("credentialsForGroupedApply injects the plan namespace", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
		}, logger: slog.Default()}

		creds, err := c.credentialsForGroupedApply(&storage.Plan{
			Namespaces: map[string]*storage.NamespacePlanData{"orders_schema": {}},
		})
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/orders_schema", creds.DSN)
	})

	t.Run("credentialsForGroupedApply fails closed unless exactly one namespace", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
		}, logger: slog.Default()}

		_, err := c.credentialsForGroupedApply(&storage.Plan{Namespaces: nil})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exactly one namespace")

		_, err = c.credentialsForGroupedApply(&storage.Plan{
			Namespaces: map[string]*storage.NamespacePlanData{"a": {}, "b": {}},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exactly one namespace")
	})

	t.Run("Vitess credentials carry metadata and never inject a schema", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeVitess,
			TargetDSN: "vtgate-dsn",
			Metadata:  map[string]string{"organization": "acme"},
		}, logger: slog.Default()}

		creds, err := c.credentialsForTask(&storage.Task{Namespace: "ignored"})
		require.NoError(t, err)
		assert.Equal(t, "vtgate-dsn", creds.DSN)
		assert.Equal(t, "acme", creds.Metadata["organization"])
	})
}

// recordingSignalChecker records the deferred cutover signal request so tests
// can assert the request database stays canonical while the credentials DSN
// carries the physical schema.
type recordingSignalChecker struct {
	engine.Engine
	req *engine.DeferredCutoverSignalRequest
}

func (e *recordingSignalChecker) DeferredCutoverSignalExists(_ context.Context, req *engine.DeferredCutoverSignalRequest) (bool, error) {
	e.req = req
	return true, nil
}

// Per-deployment schema overrides map a requested (canonical) MySQL namespace
// to the physical schema name at the data-plane seam: the canonical name stays
// in requests, plans, tasks, and pull responses; the physical name only enters
// the connection schema. A non-empty map is a strict allowlist and requires a
// namespace-free target DSN.
func TestLocalClient_SchemaOverrides(t *testing.T) {
	overrides := map[string]string{"bikeshare": "bikeshare_eu_qa"}
	newClient := func() *LocalClient {
		return &LocalClient{config: LocalConfig{
			Type:            storage.DatabaseTypeMySQL,
			TargetDSN:       "root@tcp(localhost:3306)/",
			SchemaOverrides: overrides,
		}, logger: slog.Default()}
	}

	t.Run("credentials inject the mapped physical schema", func(t *testing.T) {
		creds, err := newClient().credentialsForMySQLNamespace("bikeshare")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/bikeshare_eu_qa", creds.DSN)
	})

	t.Run("unmapped canonical namespace fails closed", func(t *testing.T) {
		_, err := newClient().credentialsForMySQLNamespace("orders")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not authorize MySQL namespace")
	})

	t.Run("pull credentials inject the mapped physical schema", func(t *testing.T) {
		creds, physical, err := newClient().credentialsForMySQLPullNamespace("bikeshare")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/bikeshare_eu_qa", creds.DSN)
		assert.Equal(t, "bikeshare_eu_qa", physical)
	})

	t.Run("task credentials map the persisted canonical namespace", func(t *testing.T) {
		creds, err := newClient().credentialsForTask(&storage.Task{Namespace: "bikeshare"})
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/bikeshare_eu_qa", creds.DSN)
	})

	t.Run("grouped apply credentials map the plan namespace", func(t *testing.T) {
		creds, err := newClient().credentialsForGroupedApply(&storage.Plan{
			Namespaces: map[string]*storage.NamespacePlanData{"bikeshare": {}},
		})
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/bikeshare_eu_qa", creds.DSN)
	})

	t.Run("namespace discovery returns canonical keys, not physical names", func(t *testing.T) {
		namespaces, err := newClient().discoverPullNamespaces(t.Context())
		require.NoError(t, err)
		assert.Equal(t, []string{"bikeshare"}, namespaces)
	})

	t.Run("no overrides preserves identity mapping", func(t *testing.T) {
		c := &LocalClient{config: LocalConfig{
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
		}, logger: slog.Default()}

		creds, err := c.credentialsForMySQLNamespace("bikeshare")
		require.NoError(t, err)
		assert.Equal(t, "root@tcp(localhost:3306)/bikeshare", creds.DSN)
	})

	t.Run("deferred cutover signal lookup sends physical DSN with canonical database", func(t *testing.T) {
		checker := &recordingSignalChecker{}
		c := &LocalClient{
			config: LocalConfig{
				Type:            storage.DatabaseTypeMySQL,
				TargetDSN:       "root@tcp(localhost:3306)/",
				SchemaOverrides: overrides,
			},
			spiritEngine: checker,
			logger:       slog.Default(),
		}

		exists, supported, err := c.deferredCutoverSignalExists(t.Context(),
			&storage.Apply{ApplyIdentifier: "apply-1", Database: "bikeshare"},
			[]*storage.Task{{Namespace: "bikeshare"}},
		)
		require.NoError(t, err)
		assert.True(t, supported)
		assert.True(t, exists)
		require.NotNil(t, checker.req)
		assert.Equal(t, "bikeshare", checker.req.Database)
		assert.Equal(t, "root@tcp(localhost:3306)/bikeshare_eu_qa", checker.req.Credentials.DSN)
	})

	t.Run("NewLocalClient rejects overrides for Vitess targets", func(t *testing.T) {
		_, err := NewLocalClient(LocalConfig{
			Database:        "bikeshare",
			Type:            storage.DatabaseTypeVitess,
			SchemaOverrides: overrides,
		}, nil, slog.Default())
		require.ErrorContains(t, err, `only supported for mysql and postgres, not "vitess"`)
	})

	t.Run("NewLocalClient rejects more than one mapping", func(t *testing.T) {
		_, err := NewLocalClient(LocalConfig{
			Database:  "bikeshare",
			Type:      storage.DatabaseTypeMySQL,
			TargetDSN: "root@tcp(localhost:3306)/",
			SchemaOverrides: map[string]string{
				"bikeshare": "bikeshare_eu_qa",
				"orders":    "orders_eu_qa",
			},
		}, nil, slog.Default())
		require.ErrorContains(t, err, "exactly one mapping")
	})

	t.Run("NewLocalClient rejects an empty physical schema name", func(t *testing.T) {
		_, err := NewLocalClient(LocalConfig{
			Database:        "bikeshare",
			Type:            storage.DatabaseTypeMySQL,
			TargetDSN:       "root@tcp(localhost:3306)/",
			SchemaOverrides: map[string]string{"bikeshare": ""},
		}, nil, slog.Default())
		require.ErrorContains(t, err, "must not be empty")
	})

	t.Run("NewLocalClient rejects an unsafe physical schema name", func(t *testing.T) {
		_, err := NewLocalClient(LocalConfig{
			Database:        "bikeshare",
			Type:            storage.DatabaseTypeMySQL,
			TargetDSN:       "root@tcp(localhost:3306)/",
			SchemaOverrides: map[string]string{"bikeshare": "bikeshare-eu-qa"},
		}, nil, slog.Default())
		require.ErrorContains(t, err, "unsupported character")
	})

	t.Run("NewLocalClient rejects overrides with a database-bearing DSN", func(t *testing.T) {
		_, err := NewLocalClient(LocalConfig{
			Database:        "bikeshare",
			Type:            storage.DatabaseTypeMySQL,
			TargetDSN:       "root@tcp(localhost:3306)/bikeshare_eu_qa",
			SchemaOverrides: overrides,
		}, nil, slog.Default())
		require.ErrorContains(t, err, "namespace-free")
	})

	t.Run("NewLocalClient accepts overrides with a namespace-free DSN", func(t *testing.T) {
		client, err := NewLocalClient(LocalConfig{
			Database:        "bikeshare",
			Type:            storage.DatabaseTypeMySQL,
			TargetDSN:       "root@tcp(localhost:3306)/",
			SchemaOverrides: overrides,
		}, nil, slog.Default())
		require.NoError(t, err)
		require.NotNil(t, client)
	})
}

func TestLocalClient_PlanNamespaceUsesConfiguredDatabase(t *testing.T) {
	client := &LocalClient{config: LocalConfig{
		Database: "testdb",
		Type:     storage.DatabaseTypeMySQL,
	}}

	assert.Equal(t, "testdb", client.planNamespace(""))
	assert.Equal(t, "testdb", client.planNamespace("default"))
	assert.Equal(t, "analytics", client.planNamespace("analytics"))
}

func TestNewLocalClientTableOwnerValidation(t *testing.T) {
	_, err := NewLocalClient(LocalConfig{Database: "bikeshare", Type: storage.DatabaseTypeMySQL, TableOwner: "app_owner"}, nil, slog.Default())
	require.ErrorContains(t, err, `table_owner is only supported for postgres, not "mysql"`)

	client, err := NewLocalClient(LocalConfig{Database: "bikeshare", Type: storage.DatabaseTypePostgres, TableOwner: "app_owner"}, nil, slog.Default())
	require.NoError(t, err)
	require.NotNil(t, client)
	assert.Equal(t, "app_owner", client.config.TableOwner)
}

// A database type without a built-in engine is served by a registered factory,
// so an embedding service can supply an engine this build does not include.
func TestNewLocalClientUsesRegisteredEngine(t *testing.T) {
	fake := &fakeControlEngine{}
	c, err := NewLocalClient(LocalConfig{
		Database: "db",
		Type:     "customengine",
		EngineFactories: map[string]EngineFactory{
			"customengine": func(LocalConfig, *slog.Logger) (engine.Engine, error) { return fake, nil },
		},
	}, nil, slog.Default())
	require.NoError(t, err)
	assert.Same(t, fake, c.getEngine())
}

// Built-in engine types ignore the registry.
func TestNewLocalClientBuiltinEngineIgnoresRegistry(t *testing.T) {
	c, err := NewLocalClient(LocalConfig{Database: "db", Type: storage.DatabaseTypeMySQL}, nil, slog.Default())
	require.NoError(t, err)
	assert.NotNil(t, c.getEngine())
}

func TestNewLocalClientUsesPostgresEngine(t *testing.T) {
	metadata := map[string]string{"cluster": "aurora-postgres"}
	c, err := NewLocalClient(LocalConfig{
		Database:  "orders",
		Type:      storage.DatabaseTypePostgres,
		TargetDSN: "postgres://localhost:5432/orders",
		Metadata:  metadata,
	}, nil, slog.Default())
	require.NoError(t, err)

	assert.Equal(t, storage.EnginePostgres, c.getEngine().Name())
	assert.Equal(t, "postgres://localhost:5432/orders", c.credentials().DSN)
	assert.Equal(t, metadata, c.credentials().Metadata)
	assert.Equal(t, ternv1.Engine_ENGINE_POSTGRES, c.protoEngine())
}

func TestNewLocalClientConfiguresPostgresTableSizeLimit(t *testing.T) {
	c, err := NewLocalClient(LocalConfig{
		Database:                              "orders",
		Type:                                  storage.DatabaseTypePostgres,
		PostgresNativeSafeTableSizeLimitBytes: 4 << 30,
	}, nil, slog.Default())
	require.NoError(t, err)
	eng, ok := c.getEngine().(*postgresengine.Engine)
	require.True(t, ok)
	assert.Equal(t, int64(4<<30), eng.TableSizeLimit())
}

// A PostgreSQL drop is quarantined only when the server states the opt-in in
// the pending_drops metadata key, as a MySQL drop is: the key absent or false
// drops the table, so an embedder that never opted in never leaves quarantine
// schemas on its targets.
func TestNewLocalClientQuarantinesPostgresDropsOnlyWhenPendingDropsIsOn(t *testing.T) {
	for name, tc := range map[string]struct {
		metadata map[string]string
		want     bool
	}{
		"key absent":  {metadata: nil, want: false},
		"turned off":  {metadata: map[string]string{"pending_drops": "false"}, want: false},
		"turned on":   {metadata: map[string]string{"pending_drops": "true"}, want: true},
		"other value": {metadata: map[string]string{"pending_drops": "yes"}, want: false},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := NewLocalClient(LocalConfig{
				Database: "orders",
				Type:     storage.DatabaseTypePostgres,
				Metadata: tc.metadata,
			}, nil, slog.Default())
			require.NoError(t, err)
			eng, ok := c.getEngine().(*postgresengine.Engine)
			require.True(t, ok)
			assert.Equal(t, tc.want, eng.PendingDrops())
		})
	}
}

// The configured concurrent index bound reaches the PostgreSQL engine the
// local client builds, so a configured value governs every concurrent build
// instead of silently reverting to the default.
func TestNewLocalClientConfiguresPostgresConcurrentIndexMaxDuration(t *testing.T) {
	c, err := NewLocalClient(LocalConfig{
		Database:                           "orders",
		Type:                               storage.DatabaseTypePostgres,
		PostgresConcurrentIndexMaxDuration: 36 * time.Hour,
		PostgresValidateMaxDuration:        12 * time.Hour,
	}, nil, slog.Default())
	require.NoError(t, err)
	eng, ok := c.getEngine().(*postgresengine.Engine)
	require.True(t, ok)
	assert.Equal(t, 36*time.Hour, eng.ConcurrentIndexMaxDuration())
	assert.Equal(t, 12*time.Hour, eng.ValidateMaxDuration())
}

// A type with no built-in engine and no registered factory fails closed.
func TestNewLocalClientErrorsWhenEngineUnregistered(t *testing.T) {
	_, err := NewLocalClient(LocalConfig{Database: "db", Type: "customengine"}, nil, slog.Default())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no engine registered")
}

func TestNewLocalClientPropagatesEngineFactoryError(t *testing.T) {
	_, err := NewLocalClient(LocalConfig{
		Database: "db",
		Type:     "customengine",
		EngineFactories: map[string]EngineFactory{
			"customengine": func(LocalConfig, *slog.Logger) (engine.Engine, error) {
				return nil, errors.New("init failed")
			},
		},
	}, nil, slog.Default())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "init failed")
}

// A factory that returns a nil engine must fail closed rather than yield a
// client that no-ops or panics on first use.
func TestNewLocalClientFactoryReturningNilFailsClosed(t *testing.T) {
	_, err := NewLocalClient(LocalConfig{
		Database: "db",
		Type:     "customengine",
		EngineFactories: map[string]EngineFactory{
			"customengine": func(LocalConfig, *slog.Logger) (engine.Engine, error) { return nil, nil },
		},
	}, nil, slog.Default())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nil engine")
}

// A registered key mapped to a nil factory must fail closed rather than panic
// when the factory would be invoked.
func TestNewLocalClientNilFactoryFailsClosed(t *testing.T) {
	_, err := NewLocalClient(LocalConfig{
		Database:        "db",
		Type:            "customengine",
		EngineFactories: map[string]EngineFactory{"customengine": nil},
	}, nil, slog.Default())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is nil")
}

type namedEngine struct {
	engine.Engine
	name string
}

func (e namedEngine) Name() string { return e.name }

// fakeSchemaPullEngine is a registered engine that implements the SchemaPuller
// capability, standing in for an embedder-supplied engine that answers pull.
type fakeSchemaPullEngine struct {
	engine.Engine
	pullReq  *ternv1.PullSchemaRequest
	pullResp *ternv1.PullSchemaResponse
	pullErr  error
}

func (e *fakeSchemaPullEngine) Name() string { return storage.EngineStrata }

func (e *fakeSchemaPullEngine) PullSchema(_ context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	e.pullReq = req
	return e.pullResp, e.pullErr
}

func newCustomEngineClient(t *testing.T, dbType string, eng engine.Engine) *LocalClient {
	t.Helper()
	client, err := NewLocalClient(LocalConfig{
		Database: "orders",
		Type:     dbType,
		EngineFactories: map[string]EngineFactory{
			dbType: func(LocalConfig, *slog.Logger) (engine.Engine, error) { return eng, nil },
		},
	}, nil, slog.Default())
	require.NoError(t, err)
	return client
}

// A pull for a database type without a built-in pull path is answered by the
// registered engine's SchemaPuller capability, with the request forwarded
// intact and the engine's response returned as-is.
func TestLocalClient_PullSchemaDelegatesToEngineCapability(t *testing.T) {
	fake := &fakeSchemaPullEngine{
		pullResp: &ternv1.PullSchemaResponse{
			Database:    "orders",
			Type:        storage.DatabaseTypeStrata,
			Environment: "staging",
			Namespaces: map[string]*ternv1.PulledNamespace{
				"orders": {Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL);\n"}},
			},
			TableCount: 1,
		},
	}
	client := newCustomEngineClient(t, storage.DatabaseTypeStrata, fake)

	resp, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{
		Database:    "orders",
		Type:        storage.DatabaseTypeStrata,
		Environment: "staging",
		Namespace:   "orders",
	})

	require.NoError(t, err)
	assert.Same(t, fake.pullResp, resp)
	require.NotNil(t, fake.pullReq)
	assert.Equal(t, "orders", fake.pullReq.Database)
	assert.Equal(t, "orders", fake.pullReq.Namespace)
}

// A registered engine without the SchemaPuller capability fails closed with
// the typed sentinel the gRPC server maps to codes.Unimplemented.
func TestLocalClient_PullSchemaEngineWithoutCapabilityUnsupported(t *testing.T) {
	client := newCustomEngineClient(t, storage.DatabaseTypeStrata, &fakeControlEngine{})

	_, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})

	require.ErrorIs(t, err, ErrPullSchemaUnsupportedType)
	assert.Contains(t, err.Error(), "engine does not support schema pull")
}

// A PostgreSQL pull reaches the built-in engine rather than the MySQL-shaped
// pull path or the unsupported-capability fallback.
func TestLocalClient_PullSchemaPostgresReachesEngine(t *testing.T) {
	client, err := NewLocalClient(LocalConfig{
		Database: "orders",
		Type:     storage.DatabaseTypePostgres,
	}, nil, slog.Default())
	require.NoError(t, err)

	_, err = client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})

	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrPullSchemaUnsupportedType)
	assert.Contains(t, err.Error(), "DSN credentials are required")
}

// A request whose type disagrees with the client's configured type is a
// malformed request, reported as such even when the configured type would
// otherwise be delegated or unsupported.
func TestLocalClient_PullSchemaTypeMismatchBeforeDelegation(t *testing.T) {
	client := newCustomEngineClient(t, storage.DatabaseTypeStrata, &fakeControlEngine{})

	_, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{
		Database: "orders",
		Type:     storage.DatabaseTypeMySQL,
	})

	require.ErrorIs(t, err, ErrPullSchemaInvalidRequest)
}

// An engine that implements the capability but fails its pull surfaces the
// failure as an ordinary error with database context — never as the
// unsupported-type sentinel, which would misreport an engine defect as a
// missing capability.
func TestLocalClient_PullSchemaEngineErrorIsNotUnsupported(t *testing.T) {
	client := newCustomEngineClient(t, storage.DatabaseTypeStrata, &fakeSchemaPullEngine{
		pullErr: errors.New("topo server unreachable"),
	})

	_, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})

	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrPullSchemaUnsupportedType)
	assert.ErrorContains(t, err, "topo server unreachable")
	assert.ErrorContains(t, err, "orders")
}

// An engine that returns neither a response nor an error is a broken
// capability; the client fails closed instead of handing callers a nil pull.
// The failure is an internal error, never the unsupported-type sentinel: the
// engine does implement the capability, so a broken contract must stay loud
// rather than read as an expected 501.
func TestLocalClient_PullSchemaEngineNilResponseFailsClosed(t *testing.T) {
	client := newCustomEngineClient(t, storage.DatabaseTypeStrata, &fakeSchemaPullEngine{})

	_, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})

	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrPullSchemaUnsupportedType)
	assert.Contains(t, err.Error(), "nil response")
}

// The reported proto engine reflects the engine actually backing the client, so
// a registered engine is not misreported as the Spirit default.
func TestLocalClientProtoEngineReflectsRegisteredEngine(t *testing.T) {
	c, err := NewLocalClient(LocalConfig{
		Database: "db",
		Type:     "customengine",
		EngineFactories: map[string]EngineFactory{
			"customengine": func(LocalConfig, *slog.Logger) (engine.Engine, error) {
				return namedEngine{name: storage.EngineStrata}, nil
			},
		},
	}, nil, slog.Default())
	require.NoError(t, err)
	assert.Equal(t, ternv1.Engine_ENGINE_STRATA, c.protoEngine())
}

// shardProgressProto renders the per-shard breakdown from the persisted rows when
// present, and falls back to the live engine result only until the operator drive
// has written them.
func TestShardProgressProto(t *testing.T) {
	// The breakdown renders from the persisted rows — the single read surface.
	stored := []*storage.Task{
		{Shard: "-80", State: state.Task.Completed, RowsCopied: 100, RowsTotal: 100, ETASeconds: 5, CutoverAttempts: 1},
		{Shard: "80-", State: state.Task.Running, RowsCopied: 20, RowsTotal: 100},
	}
	out := shardProgressProto(stored)
	require.Len(t, out, 2)
	assert.Equal(t, "-80", out[0].Shard)
	assert.Equal(t, int64(100), out[0].RowsCopied)
	assert.Equal(t, int64(5), out[0].EtaSeconds)
	assert.Equal(t, int32(1), out[0].CutoverAttempts)
	assert.Equal(t, "80-", out[1].Shard)

	// No persisted rows: empty breakdown (no live fallback).
	assert.Nil(t, shardProgressProto(nil))
}

// One shard has a row total and no ETA yet, and the other reports 45s left
// before it reports a row total. The data plane's table ETA and the PR
// comment's rollup read the same shards, so both say 45s.
func TestStoredShardETAMatchesTheCommentRollup(t *testing.T) {
	stored := []*storage.Task{
		{Shard: "-80", State: state.Task.Running, RowsCopied: 400, RowsTotal: 1000},
		{Shard: "80-", State: state.Task.Running, RowsCopied: 50, ETASeconds: 45},
	}
	copies := make([]presentation.ShardCopy, 0, len(stored))
	for _, sh := range stored {
		copies = append(copies, presentation.ShardCopy{Status: sh.State, RowsCopied: sh.RowsCopied, RowsTotal: sh.RowsTotal, ETASeconds: int64(sh.ETASeconds)})
	}

	_, _, eta, _ := aggregateStoredShards(stored)
	assert.Equal(t, int64(45), eta)
	assert.Equal(t, int64(45), presentation.RollUpShardedTable(copies, 2).ETASeconds)
}

// Progress renders each table's per-shard breakdown only from the persisted
// shard rows the operator drive wrote, grouped by (namespace, table). The live
// engine result is never the read surface, so a live-only shard the engine
// reports is ignored.
func TestLocalClient_VitessProgressRendersShardsFromStored(t *testing.T) {
	operationID := int64(99)
	apply := &storage.Apply{ID: 42, ApplyIdentifier: "apply-stored-shards", DatabaseType: storage.DatabaseTypeVitess, Engine: storage.EnginePlanetScale}
	perTableTask := &storage.Task{
		ID: 7, ApplyID: apply.ID, ApplyOperationID: &operationID,
		TaskIdentifier: "task-users", Database: "testdb", DatabaseType: storage.DatabaseTypeVitess,
		Engine: storage.EnginePlanetScale, Namespace: "commerce", TableName: "users",
		State: state.Task.Running, DDLAction: "alter",
	}
	// Persisted per-shard rows (shard != "") for the operation.
	shardRows := []*storage.Task{
		{ApplyID: apply.ID, ApplyOperationID: &operationID, Namespace: "commerce", TableName: "users", Shard: "-80", State: state.Task.Running, RowsCopied: 40, RowsTotal: 100, ETASeconds: 7},
		{ApplyID: apply.ID, ApplyOperationID: &operationID, Namespace: "commerce", TableName: "users", Shard: "80-", State: state.Task.Running, RowsCopied: 60, RowsTotal: 100, ETASeconds: 3},
	}
	// The live engine result reports a single, different shard; stored must win.
	eng := &fakeControlEngine{externallyAuthoritative: true, progressResult: &engine.ProgressResult{
		State:       engine.StateRunning,
		ResumeState: &engine.ResumeState{MigrationContext: "ctx", Metadata: `{}`},
		Tables: []engine.TableProgress{{
			Namespace: "commerce", Table: "users", State: state.Task.Running, Progress: 99,
			Shards: []engine.ShardProgress{{Shard: "live-only", State: state.Task.Running, RowsCopied: 1, RowsTotal: 100}},
		}},
	}}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{perTableTask}, shardRows: shardRows},
			applyOperations: &exactProgressApplyOperationStore{data: &storage.EngineResumeState{ApplyOperationID: operationID, MigrationContext: "ctx", Metadata: `{}`}},
		},
		planetscaleEngine: eng,
		logger:            slog.Default(),
	}

	progress, err := client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: apply.ApplyIdentifier, Environment: "staging"})
	require.NoError(t, err)
	require.Len(t, progress.Tables, 1)

	// The table headline is the aggregate of the stored shard rows (40+60 of
	// 100+100 = 50%), not the live engine result (which reported 99%).
	assert.Equal(t, int64(100), progress.Tables[0].RowsCopied)
	assert.Equal(t, int64(200), progress.Tables[0].RowsTotal)
	assert.Equal(t, int32(50), progress.Tables[0].PercentComplete, "aggregate is computed from stored shards, not the live result")
	// The two shards report 7s and 3s left. Shards cannot share work, so the
	// table finishes with the slower one.
	assert.Equal(t, int64(7), progress.Tables[0].EtaSeconds, "the table ETA is the slowest shard's")

	shards := progress.Tables[0].Shards
	require.Len(t, shards, 2, "renders the two persisted shards, not the single live one")
	assert.Equal(t, "-80", shards[0].Shard)
	assert.Equal(t, "80-", shards[1].Shard)
	assert.Equal(t, int64(40), shards[0].RowsCopied)
	for _, sh := range shards {
		assert.NotEqual(t, "live-only", sh.Shard, "stored rows are preferred over the live engine result")
	}
}

// Progress renders a non-sharded table's headline figures — rows, percent,
// checksum progress, and ETA — from the stored task row the operator drive
// maintains, so a running MySQL apply shows the same copy estimate on the CLI
// and PR progress surfaces that the data plane computed.
func TestLocalClient_ProgressRendersNonShardedTableFromStoredTask(t *testing.T) {
	apply := &storage.Apply{
		ID:              42,
		ApplyIdentifier: "apply-nonsharded-eta",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Running,
	}
	task := &storage.Task{
		ID:                  7,
		ApplyID:             apply.ID,
		TaskIdentifier:      "task-users",
		Database:            "testdb",
		DatabaseType:        storage.DatabaseTypeMySQL,
		Engine:              storage.EngineSpirit,
		TableName:           "users",
		State:               state.Task.Running,
		DDLAction:           "alter",
		RowsCopied:          400,
		RowsTotal:           1000,
		ProgressPercent:     40,
		ETASeconds:          90,
		ChecksumRowsChecked: 10,
		ChecksumRowsTotal:   1000,
		Throttled:           true,
		ThrottleReason:      "replica-lag 12s > 10s",
	}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: apply},
			tasks:   &exactProgressTaskStore{tasks: []*storage.Task{task}},
		},
		logger: slog.Default(),
	}

	progress, err := client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: apply.ApplyIdentifier, Environment: "staging"})
	require.NoError(t, err)
	require.Len(t, progress.Tables, 1)

	tp := progress.Tables[0]
	assert.Equal(t, "users", tp.TableName)
	assert.Equal(t, int32(40), tp.PercentComplete)
	assert.Equal(t, int64(400), tp.RowsCopied)
	assert.Equal(t, int64(1000), tp.RowsTotal)
	assert.Equal(t, int64(90), tp.EtaSeconds, "ETA comes from the stored task row")
	assert.Equal(t, int64(10), tp.ChecksumRowsChecked)
	assert.Equal(t, int64(1000), tp.ChecksumRowsTotal)
	assert.True(t, tp.Throttled, "throttle state comes from the stored task row")
	assert.Equal(t, "replica-lag 12s > 10s", tp.ThrottleReason)
	assert.Empty(t, tp.Shards, "a non-sharded table has no per-shard breakdown")
}

// Progress serves each table's own failure reason from its stored task row, so
// a multi-table apply where one table failed (for example an engine preflight
// rejection) reports the error on exactly that table — the control plane and
// the PR comment can attribute the failure to the right table instead of
// showing a bare failed row.
func TestLocalClient_ProgressCarriesPerTableErrorMessage(t *testing.T) {
	apply := &storage.Apply{
		ID:              43,
		ApplyIdentifier: "apply-table-error",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Failed,
	}
	failedTask := &storage.Task{
		ID:             8,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-users",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Engine:         storage.EngineSpirit,
		TableName:      "users",
		State:          state.Task.Failed,
		DDLAction:      "alter",
		ErrorMessage:   "engine preflight: enumReorder check failed for table users",
	}
	completedTask := &storage.Task{
		ID:             9,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-orders",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Engine:         storage.EngineSpirit,
		TableName:      "orders",
		State:          state.Task.Completed,
		DDLAction:      "alter",
	}
	// An earlier table's failure ends the sequential apply, so a table still
	// pending is cancelled rather than run.
	blockedTask := &storage.Task{
		ID:             10,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-payments",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Engine:         storage.EngineSpirit,
		TableName:      "payments",
		State:          state.Task.Cancelled,
		DDLAction:      "alter",
	}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies: &exactProgressApplyStore{apply: apply},
			tasks:   &exactProgressTaskStore{tasks: []*storage.Task{failedTask, completedTask, blockedTask}},
		},
		logger: slog.Default(),
	}

	progress, err := client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: apply.ApplyIdentifier, Environment: "staging"})
	require.NoError(t, err)
	require.Len(t, progress.Tables, 3)

	byTable := make(map[string]*ternv1.TableProgress, len(progress.Tables))
	for _, tp := range progress.Tables {
		byTable[tp.TableName] = tp
	}
	require.Contains(t, byTable, "users")
	require.Contains(t, byTable, "orders")
	require.Contains(t, byTable, "payments")
	assert.Equal(t, "engine preflight: enumReorder check failed for table users", byTable["users"].ErrorMessage)
	assert.Empty(t, byTable["orders"].ErrorMessage, "a table that did not fail carries no error")
	assert.Empty(t, byTable["payments"].ErrorMessage,
		"a table cancelled because an earlier table's failure ended the apply has no error of its own, so the root-cause table stays identifiable")
}

// A database configured locally without an api_url and one resolved through
// inventory without one both address the public PlanetScale API. The two
// paths default in different packages, so the defaults are held equal here.
func TestPlanetScaleDefaultAPIURLsAgree(t *testing.T) {
	assert.Equal(t, inventory.DefaultPlanetScaleAPIURL, psclient.DefaultBaseURL)
}

// finishingTaskStore serves the tasks as they were before the drive finished
// them on the first read, and as the drive left them on every read after,
// standing in for a DROP that records its copy and finishes between a
// progress read of the tasks and its read of the verdict.
type finishingTaskStore struct {
	storage.TaskStore
	before []*storage.Task
	after  []*storage.Task
	reads  int
}

func (s *finishingTaskStore) GetByApplyID(context.Context, int64) ([]*storage.Task, error) {
	s.reads++
	if s.reads == 1 {
		return s.before, nil
	}
	return s.after, nil
}

// A DROP can record the copy it moved and finish after Progress reads the
// tasks but before it reads the verdict. The answer overlays a terminal
// verdict, and a caller stops polling on it, so it must carry each task as
// the drive left it, copy included, not as the first read found it. The same
// holds for an answer scoped to one operation, in Progress and BatchProgress.
func TestLocalClient_ProgressServesFinalTasksUnderATerminalVerdict(t *testing.T) {
	ordersCopy := engine.MovedCopy{
		SourceNamespace: "testdb", SourceTable: "orders",
		QuarantineNamespace: "_pending_drops", QuarantineTable: "_orders_20261212", DropID: "drop-orders",
	}
	operationID := int64(3)
	newTask := func(taskState string, copies []engine.MovedCopy) *storage.Task {
		return &storage.Task{
			ID: 15, ApplyID: 47, ApplyOperationID: &operationID, TaskIdentifier: "task-drop-orders",
			Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, Engine: storage.EngineSpirit,
			Namespace: "testdb", TableName: "orders", DDLAction: "drop", State: taskState,
			MovedCopies: copies,
		}
	}
	operation := &storage.ApplyOperation{ID: 3, ApplyID: 47, State: state.Apply.Completed}
	newClient := func() (*LocalClient, *finishingTaskStore) {
		apply := &storage.Apply{
			ID: 47, ApplyIdentifier: "apply-drop-finishes", DatabaseType: storage.DatabaseTypeMySQL,
			Engine: storage.EngineSpirit, State: state.Apply.Completed,
		}
		tasks := &finishingTaskStore{
			before: []*storage.Task{newTask(state.Task.Running, nil)},
			after:  []*storage.Task{newTask(state.Task.Completed, []engine.MovedCopy{ordersCopy})},
		}
		return &LocalClient{
			config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
			storage: &exactProgressStorage{
				applies:         &exactProgressApplyStore{apply: apply},
				tasks:           tasks,
				applyOperations: &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{operation}},
			},
			logger: slog.Default(),
		}, tasks
	}
	requireFinalTask := func(t *testing.T, progress *ternv1.ProgressResponse) {
		t.Helper()
		require.Len(t, progress.Tables, 1)
		assert.Equal(t, ternv1.State_STATE_COMPLETED, progress.State)
		assert.Equal(t, state.Task.Completed, progress.Tables[0].Status, "the task reads as the drive left it")
		require.Len(t, progress.Tables[0].MovedCopies, 1, "the copy the DROP recorded before the verdict travels with it")
		served := progress.Tables[0].MovedCopies[0]
		assert.Equal(t, ordersCopy.QuarantineTable, served.GetQuarantineTable())
		assert.Equal(t, ordersCopy.DropID, served.GetDropId())
	}

	t.Run("whole apply", func(t *testing.T) {
		client, tasks := newClient()
		progress, err := client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: "apply-drop-finishes"})
		require.NoError(t, err)
		requireFinalTask(t, progress)
		assert.Equal(t, 2, tasks.reads, "the tasks are read again once, after the verdict")
	})
	t.Run("one operation", func(t *testing.T) {
		client, _ := newClient()
		progress, err := client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: "apply-drop-finishes", ApplyOperationId: "3"})
		require.NoError(t, err)
		requireFinalTask(t, progress)
	})
	t.Run("batch", func(t *testing.T) {
		client, _ := newClient()
		batch, err := client.BatchProgress(t.Context(), &ternv1.BatchProgressRequest{ApplyId: "apply-drop-finishes", ApplyOperationIds: []string{"3"}})
		require.NoError(t, err)
		require.Len(t, batch.Operations, 1)
		requireFinalTask(t, batch.Operations[0].Progress)
	})
	t.Run("batch with a running operation first", func(t *testing.T) {
		client, tasks := newClient()
		runningOp := int64(4)
		running := newTask(state.Task.Running, nil)
		running.ID, running.ApplyOperationID, running.TaskIdentifier, running.TableName = 16, &runningOp, "task-alter-users", "users"
		running.DDLAction = "alter"
		tasks.before = append(tasks.before, running)
		tasks.after = append(tasks.after, running)
		client.storage.(*exactProgressStorage).applyOperations = &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{
			operation, {ID: runningOp, ApplyID: 47, State: state.Apply.Running},
		}}

		batch, err := client.BatchProgress(t.Context(), &ternv1.BatchProgressRequest{ApplyId: "apply-drop-finishes", ApplyOperationIds: []string{"4", "3"}})

		require.NoError(t, err)
		require.Len(t, batch.Operations, 2)
		first := batch.Operations[0].Progress
		require.Len(t, first.Tables, 1)
		assert.Equal(t, "users", first.Tables[0].TableName, "the running operation serves only its own task")
		assert.Equal(t, state.Task.Running, first.Tables[0].Status)
		requireFinalTask(t, batch.Operations[1].Progress)
		assert.Equal(t, 2, tasks.reads, "the completed operation's entry reads the tasks again, once")
	})
	t.Run("every task already terminal", func(t *testing.T) {
		client, tasks := newClient()
		tasks.before = tasks.after
		progress, err := client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: "apply-drop-finishes"})
		require.NoError(t, err)
		requireFinalTask(t, progress)
		assert.Equal(t, 1, tasks.reads, "a terminal row is already final, so the tasks are read once")
	})
}

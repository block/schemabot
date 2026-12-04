//go:build integration

// Package integration contains integration tests that exercise multiple components
// together — some use Docker containers (e.g. MySQL via testcontainers), others
// instantiate server structs and gRPC clients in-process.
package integration

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"
	"github.com/testcontainers/testcontainers-go"
	"google.golang.org/grpc"

	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/testutil"
)

var (
	// Target MySQL - where Spirit applies schema changes
	targetDSN string

	// Tern storage MySQL - used by gRPC server (simulates remote Tern's storage)
	ternStorageDSN string

	// SchemaBot storage MySQL - plans, tasks, applies, locks
	schemabotDSN string

	// gRPC server backed by LocalClient
	grpcAddr   string
	grpcClient tern.Client

	cleanupFuncs []func()

	// builtBinaries holds the binaries buildBinary has built, keyed by name
	// and package, in a directory that lives as long as the test binary.
	builtBinaries struct {
		mu    sync.Mutex
		dir   string
		paths map[string]string
	}
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	binDir, err := os.MkdirTemp("", "schemabot-integration-bin-")
	if err != nil {
		log.Fatalf("Failed to create binary directory: %v", err)
	}
	builtBinaries.dir = binDir
	builtBinaries.paths = map[string]string{}
	cleanupFuncs = append(cleanupFuncs, func() { _ = os.RemoveAll(binDir) })

	// Start MySQL container for target databases (where Spirit applies schema changes)
	targetContainer, err := startMySQLContainer(ctx, "target-e2e-mysql", "target_test", nil)
	if err != nil {
		log.Fatalf("Failed to start target MySQL container: %v", err)
	}
	cleanupFuncs = append(cleanupFuncs, func() {
		if os.Getenv("DEBUG") == "" {
			_ = targetContainer.Terminate(ctx)
		}
	})

	targetDSN, err = testutil.MySQLDSN(ctx, targetContainer, "target_test", "parseTime=true")
	if err != nil {
		log.Fatalf("Failed to build target DSN: %v", err)
	}

	// Start MySQL container for Tern storage (simulates remote Tern's separate storage)
	ternStorageContainer, err := startMySQLContainer(ctx, "tern-storage-e2e-mysql", "tern_storage", &schema.MySQLFS)
	if err != nil {
		log.Fatalf("Failed to start Tern storage MySQL container: %v", err)
	}
	cleanupFuncs = append(cleanupFuncs, func() {
		if os.Getenv("DEBUG") == "" {
			_ = ternStorageContainer.Terminate(ctx)
		}
	})

	ternStorageDSN, err = testutil.MySQLDSN(ctx, ternStorageContainer, "tern_storage", "parseTime=true")
	if err != nil {
		log.Fatalf("Failed to build Tern storage DSN: %v", err)
	}

	// Start MySQL container for SchemaBot storage (plans, tasks, applies, locks)
	schemabotContainer, err := startMySQLContainer(ctx, "schemabot-e2e-mysql", "schemabot_test", &schema.MySQLFS)
	if err != nil {
		log.Fatalf("Failed to start SchemaBot MySQL container: %v", err)
	}
	cleanupFuncs = append(cleanupFuncs, func() {
		if os.Getenv("DEBUG") == "" {
			_ = schemabotContainer.Terminate(ctx)
		}
	})

	schemabotDSN, err = testutil.MySQLDSN(ctx, schemabotContainer, "schemabot_test", "parseTime=true")
	if err != nil {
		log.Fatalf("Failed to build SchemaBot storage DSN: %v", err)
	}

	// Start gRPC server backed by LocalClient with its own storage (simulates remote Tern)
	grpcAddr, err = startTernGRPC(ctx, targetDSN, ternStorageDSN)
	if err != nil {
		log.Fatalf("Failed to start Tern gRPC server: %v", err)
	}

	// Create gRPC client (simulating SchemaBot talking to external Tern over gRPC)
	grpcClient, err = tern.NewGRPCClient(tern.Config{Address: grpcAddr})
	if err != nil {
		log.Fatalf("Failed to create gRPC client: %v", err)
	}
	cleanupFuncs = append(cleanupFuncs, func() { _ = grpcClient.Close() })

	code := m.Run()

	// Cleanup in reverse order
	for _, v := range slices.Backward(cleanupFuncs) {
		v()
	}

	os.Exit(code)
}

func startMySQLContainer(ctx context.Context, baseName, dbName string, schemaFS *embed.FS) (testcontainers.Container, error) {
	req := testutil.MySQLContainerRequest("mysql:8.0", dbName)
	req.Name = containerName(baseName)

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
		Reuse:            os.Getenv("DEBUG") != "",
	})
	if err != nil {
		return nil, err
	}

	// Apply schema if provided
	if schemaFS != nil {
		dsn, err := testutil.MySQLDSN(ctx, container, dbName, "parseTime=true", "multiStatements=true")
		if err != nil {
			_ = container.Terminate(ctx)
			return nil, fmt.Errorf("build mysql dsn: %w", err)
		}

		db, err := sql.Open("block-mysql", dsn)
		if err != nil {
			_ = container.Terminate(ctx)
			return nil, fmt.Errorf("open db for schema: %w", err)
		}
		defer func() { _ = db.Close() }()

		if err := testutil.PingMySQL(ctx, db); err != nil {
			_ = container.Terminate(ctx)
			return nil, err
		}

		if err := applySchemaFS(ctx, db, *schemaFS); err != nil {
			_ = container.Terminate(ctx)
			return nil, fmt.Errorf("apply schema: %w", err)
		}
	}

	return container, nil
}

func applySchemaFS(ctx context.Context, db *sql.DB, schemaFS embed.FS) error {
	entries, err := schemaFS.ReadDir("mysql")
	if err != nil {
		return fmt.Errorf("read schema directory: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		content, err := schemaFS.ReadFile("mysql/" + entry.Name())
		if err != nil {
			return fmt.Errorf("read schema file %s: %w", entry.Name(), err)
		}
		// Extract table name from CREATE TABLE statement to drop first (idempotent for reused containers)
		contentStr := string(content)
		if tableName := extractTableName(contentStr); tableName != "" {
			if _, err := db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
				return fmt.Errorf("drop table %s: %w", tableName, err)
			}
		}
		if _, err := db.ExecContext(ctx, contentStr); err != nil {
			return fmt.Errorf("execute schema %s: %w", entry.Name(), err)
		}
	}

	return nil
}

// extractTableName extracts the table name from a CREATE TABLE statement.
func extractTableName(content string) string {
	re := regexp.MustCompile(`(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(\w+)`)
	matches := re.FindStringSubmatch(content)
	if len(matches) >= 2 {
		return matches[1]
	}
	return ""
}

// startTernGRPC starts a gRPC server backed by LocalClient (simulates a remote Tern service).
// This proves SchemaBot can communicate with any service implementing the Tern proto over gRPC.
// Uses separate storage (ternStorageDSN) from SchemaBot to simulate production architecture.
func startTernGRPC(ctx context.Context, targetDSN, storageDSN string) (grpcAddress string, err error) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	targetCfg, err := mysql.ParseDSN(targetDSN)
	if err != nil {
		return "", fmt.Errorf("parse target DSN: %w", err)
	}
	databaseName := targetCfg.DBName
	if databaseName == "" || databaseName == "target_test" {
		// The package-level gRPC server uses testdb so CLI-focused tests have a stable database name.
		databaseName = "testdb"
	}

	adminCfg := *targetCfg
	adminCfg.DBName = ""
	adminCfg.MultiStatements = true

	// Create the target database before starting the remote Tern service.
	targetDB, err := sql.Open("block-mysql", adminCfg.FormatDSN())
	if err != nil {
		return "", fmt.Errorf("open target db: %w", err)
	}
	defer utils.CloseAndLog(targetDB)
	if err := testutil.PingMySQL(ctx, targetDB); err != nil {
		return "", fmt.Errorf("reach target db: %w", err)
	}
	if _, err := targetDB.ExecContext(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %s", quoteIdentifier(databaseName))); err != nil {
		return "", fmt.Errorf("create target database %s: %w", databaseName, err)
	}

	clientCfg := *targetCfg
	clientCfg.DBName = databaseName
	clientDSN := clientCfg.FormatDSN()

	// Open Tern storage (separate from SchemaBot storage, simulates production architecture)
	storageDB, err := sql.Open("block-mysql", storageDSN)
	if err != nil {
		return "", fmt.Errorf("open storage db: %w", err)
	}
	storage := mysqlstore.New(storageDB)
	cleanupFuncs = append(cleanupFuncs, func() { _ = storageDB.Close() })

	// Create LocalClient backed by Tern storage
	localClient, err := tern.NewLocalClient(tern.LocalConfig{
		Database:  databaseName,
		Type:      "mysql",
		TargetDSN: clientDSN,
	}, storage, logger)
	if err != nil {
		return "", fmt.Errorf("create local client: %w", err)
	}
	cleanupFuncs = append(cleanupFuncs, func() { _ = localClient.Close() })

	// A dispatch queues the apply in Tern storage for the data plane's own
	// operator; without an operator a dispatched apply would sit pending
	// forever. The shared remote-tern operator claims queued work and routes
	// each drive to the client registered for its deployment.
	if err := registerRemoteTern(storage, logger, databaseName, localClient); err != nil {
		return "", fmt.Errorf("register remote tern %s: %w", databaseName, err)
	}
	cleanupFuncs = append(cleanupFuncs, stopRemoteTernOperator)

	// Wrap LocalClient in gRPC server (simulates remote Tern)
	grpcSrv := grpc.NewServer()
	ternGRPCServer := newGRPCServer(localClient)
	registerGRPCServer(ternGRPCServer, grpcSrv)
	cleanupFuncs = append(cleanupFuncs, func() { grpcSrv.GracefulStop() })

	// Start gRPC server on random port
	grpcListener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "localhost:0")
	if err != nil {
		return "", fmt.Errorf("listen grpc: %w", err)
	}
	grpcAddress = grpcListener.Addr().String()

	// The listener is bound before Serve starts, so the address is usable as
	// soon as this returns: a dial waits in the listen backlog until Serve
	// accepts it, and an RPC waits while its connection is still connecting,
	// until gRPC's connect timeout or the caller's deadline, whichever is
	// first.
	go func() { _ = grpcSrv.Serve(grpcListener) }()

	return grpcAddress, nil
}

func quoteIdentifier(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// containerName generates a unique container name based on the git branch.
func containerName(base string) string {
	out, err := exec.CommandContext(context.Background(), "git", "rev-parse", "--abbrev-ref", "HEAD").Output()
	if err != nil {
		return base
	}
	branch := strings.TrimSpace(string(out))
	if branch == "" || branch == "HEAD" {
		return base
	}
	sanitized := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '-'
	}, branch)
	return base + "-" + sanitized
}

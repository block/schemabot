package awsdeploy

import (
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testSettings(engine string) Settings {
	return Settings{
		Name: "schemabot", Region: "us-west-2", Engine: engine,
		Bucket:       StateBucketName("123456789012", "us-west-2"),
		ModuleSource: "github.com/block/schemabot//terraform/aws?ref=v1.2.3",
		Image:        "ghcr.io/block/schemabot:v1.2.3", DeletionProtection: true,
	}
}

// The root folder calls the module with the shop sample on the state server,
// keeps its state in the account's bucket, and seeds with the engine's client.
func TestWriteRoot(t *testing.T) {
	for _, tc := range []struct {
		engine, dsn, image, seed string
	}{
		{"postgres", `"postgres://${local.database.username}:${local.password}@${local.database.host}:${local.database.port}/shop"`, "postgres:17-alpine", "CREATE DATABASE shop"},
		{"mysql", `"${local.database.username}:${local.password}@tcp(${local.database.host}:${local.database.port})/shop"`, "mysql:8.4", "CREATE DATABASE IF NOT EXISTS shop"},
	} {
		t.Run(tc.engine, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, WriteRoot(dir, testSettings(tc.engine)))

			main, err := os.ReadFile(filepath.Join(dir, "main.tf"))
			require.NoError(t, err)
			assert.Contains(t, string(main), `bucket       = "schemabot-tfstate-123456789012-us-west-2"`)
			assert.Contains(t, string(main), `key          = "schemabot/terraform.tfstate"`)
			assert.Contains(t, string(main), `source = "github.com/block/schemabot//terraform/aws?ref=v1.2.3"`)
			assert.Contains(t, string(main), `image = "ghcr.io/block/schemabot:v1.2.3"`)
			assert.Contains(t, string(main), `engine = "`+tc.engine+`"`)
			assert.Contains(t, string(main), `type = "`+tc.engine+`"`)
			assert.Contains(t, string(main), "shop_dsn   = "+tc.dsn)
			assert.Contains(t, string(main), "public.ecr.aws/docker/library/"+tc.image)
			assert.NotContains(t, string(main), "deletion_protection", "a created server keeps the module's deletion protection")

			seed, err := os.ReadFile(filepath.Join(dir, "seed.sh"))
			require.NoError(t, err)
			assert.Contains(t, string(seed), tc.seed)
		})
	}
}

// Destroy first applies the root folder with deletion protection and the
// final snapshot off.
func TestWriteRootWithoutDeletionProtection(t *testing.T) {
	settings := testSettings("postgres")
	settings.DeletionProtection = false
	dir := t.TempDir()
	require.NoError(t, WriteRoot(dir, settings))

	main, err := os.ReadFile(filepath.Join(dir, "main.tf"))
	require.NoError(t, err)
	assert.Contains(t, string(main), "deletion_protection = false")
	assert.Contains(t, string(main), "final_snapshot      = false", "a destroyed setup leaves no snapshot to bill")
}

func TestSettingsValidate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Settings)
		want   string
	}{
		{"upper-case name", func(s *Settings) { s.Name = "SchemaBot" }, `name "SchemaBot"`},
		{"name ending in a hyphen", func(s *Settings) { s.Name = "schemabot-" }, `name "schemabot-"`},
		{"name too long", func(s *Settings) { s.Name = "a123456789012345678901234567890123" }, "2 to 32"},
		{"name too short", func(s *Settings) { s.Name = "a" }, "2 to 32"},
		{"two hyphens in a row", func(s *Settings) { s.Name = "demo--shop" }, "two in a row"},
		{"name starting with a digit", func(s *Settings) { s.Name = "1schemabot" }, `name "1schemabot"`},
		{"unknown engine", func(s *Settings) { s.Engine = "oracle" }, `database type "oracle"`},
		{"no region", func(s *Settings) { s.Region = "" }, "no AWS region"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := testSettings("postgres")
			tc.change(&settings)
			require.ErrorContains(t, settings.Validate(), tc.want)
			assert.ErrorContains(t, WriteRoot(t.TempDir(), settings), tc.want, "nothing is written for settings the module would refuse")
		})
	}
	require.NoError(t, testSettings("mysql").Validate())
	for _, name := range []string{"ab", "demo-shop-2", "a1234567890123456789012345678901"} {
		settings := testSettings("mysql")
		settings.Name = name
		assert.NoError(t, settings.Validate(), name)
	}
}

// A release pins the module and the image to its own tag; any other build,
// including one `make build` stamps with git describe, uses main and the
// newest image built from it.
func TestReleaseSources(t *testing.T) {
	module, image, release := ReleaseSources("v0.1.92")
	assert.True(t, release)
	assert.Equal(t, "github.com/block/schemabot//terraform/aws?ref=v0.1.92", module)
	assert.Equal(t, "ghcr.io/block/schemabot:v0.1.92", image)

	module, image, release = ReleaseSources("v0.2.0-rc.1")
	assert.True(t, release)
	assert.Equal(t, "github.com/block/schemabot//terraform/aws?ref=v0.2.0-rc.1", module)
	assert.Equal(t, "ghcr.io/block/schemabot:v0.2.0-rc.1", image)

	for _, version := range []string{"dev", "", "v0.1", "84ae863", "v0.1.92-3-gabcdef0", "v0.1.92-dirty", "v0.1.92-3-gabcdef0-dirty"} {
		module, image, release = ReleaseSources(version)
		assert.False(t, release, version)
		assert.Equal(t, "github.com/block/schemabot//terraform/aws?ref=main", module, version)
		assert.Equal(t, "ghcr.io/block/schemabot:latest", image, version)
	}
}

func TestStateBucketNameFitsS3(t *testing.T) {
	name := StateBucketName("123456789012", "ap-southeast-2")
	assert.Equal(t, "schemabot-tfstate-123456789012-ap-southeast-2", name)
	assert.LessOrEqual(t, len(name), 63, "S3 bucket names are at most 63 characters")
}

var updateExamples = flag.Bool("update", false, "rewrite terraform/aws/examples from WriteRoot")

// The examples in terraform/aws/examples are WriteRoot's output, calling the
// module from the repository, so CI can validate the root folder create
// writes. Run `go test ./pkg/awsdeploy -run TestExamples -update` to rewrite
// them after changing the template.
func TestExamplesMatchWriteRoot(t *testing.T) {
	for _, engine := range []string{"mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			settings := testSettings(engine)
			settings.ModuleSource = "../.."
			settings.Image = "ghcr.io/block/schemabot:latest"
			example := filepath.Join("..", "..", "terraform", "aws", "examples", "sample-"+engine)
			if *updateExamples {
				require.NoError(t, WriteRoot(example, settings))
			}
			written := t.TempDir()
			require.NoError(t, WriteRoot(written, settings))
			for _, name := range []string{"main.tf", "seed.sh"} {
				want, err := os.ReadFile(filepath.Join(written, name))
				require.NoError(t, err)
				got, err := os.ReadFile(filepath.Join(example, name))
				require.NoError(t, err, "run go test ./pkg/awsdeploy -run TestExamples -update")
				assert.Equal(t, string(want), string(got), "%s is out of date: run go test ./pkg/awsdeploy -run TestExamples -update", filepath.Join(example, name))
			}
		})
	}
}

// Once create connects a GitHub App, the root folder passes its credentials
// to the module from the files create-app saved.
func TestWriteRootWithGitHub(t *testing.T) {
	settings := testSettings("postgres")
	settings.GitHub = &GitHubApp{
		AppID:             123456,
		PrivateKeyFile:    "/Users/alex/.schemabot/credentials/schemabot-alex/private-key.pem",
		WebhookSecretFile: "/Users/alex/.schemabot/credentials/schemabot-alex/webhook-secret",
	}
	dir := t.TempDir()
	require.NoError(t, WriteRoot(dir, settings))

	main, err := os.ReadFile(filepath.Join(dir, "main.tf"))
	require.NoError(t, err)
	assert.Contains(t, string(main), `  github_app = {
    app_id         = "123456"
    private_key    = file("/Users/alex/.schemabot/credentials/schemabot-alex/private-key.pem")
    webhook_secret = trimspace(file("/Users/alex/.schemabot/credentials/schemabot-alex/webhook-secret"))
  }`)
}

func TestHCLStringEscapesTemplates(t *testing.T) {
	assert.Equal(t, `"/tmp/a b/c"`, hclString("/tmp/a b/c"))
	assert.Equal(t, `"/tmp/$${x}/%%{y}/\"q\""`, hclString(`/tmp/${x}/%{y}/"q"`))
}

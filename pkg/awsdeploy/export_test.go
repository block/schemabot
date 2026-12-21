package awsdeploy

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An export copies the root folder unchanged, so it plans against the same
// state with no changes, and adds the checklist for production.
func TestExport(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, WriteRoot(dir, testSettings("postgres")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".terraform.lock.hcl"), []byte("# lock\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "schemabot-aws.json"), []byte("{}\n"), 0o600))
	target := filepath.Join(t.TempDir(), "schemabot-terraform")

	require.NoError(t, Export(dir, target, testSettings("postgres")))

	for _, name := range []string{"main.tf", "seed.sh", ".terraform.lock.hcl"} {
		want, err := os.ReadFile(filepath.Join(dir, name))
		require.NoError(t, err)
		got, err := os.ReadFile(filepath.Join(target, name))
		require.NoError(t, err)
		assert.Equal(t, string(want), string(got), name)
	}
	readme, err := os.ReadFile(filepath.Join(target, "README.md"))
	require.NoError(t, err)
	assert.Contains(t, string(readme), "## Taking it to production")
	assert.Contains(t, string(readme), "**Pin a release.**")
	assert.NoFileExists(t, filepath.Join(target, "schemabot-aws.json"), "the CLI's own record stays behind")
}

// A setup Terraform never ran in has no lock file to copy.
func TestExportWithoutALockFile(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, WriteRoot(dir, testSettings("mysql")))
	target := filepath.Join(t.TempDir(), "out")

	require.NoError(t, Export(dir, target, testSettings("mysql")))
	assert.FileExists(t, filepath.Join(target, "main.tf"))
	assert.NoFileExists(t, filepath.Join(target, ".terraform.lock.hcl"))
}

// An export never writes over someone's files.
func TestExportRefusesAFolderWithFiles(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, WriteRoot(dir, testSettings("postgres")))
	target := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(target, "main.tf"), []byte("# mine\n"), 0o600))

	require.ErrorContains(t, Export(dir, target, testSettings("postgres")), "is not empty")
	mine, err := os.ReadFile(filepath.Join(target, "main.tf"))
	require.NoError(t, err)
	assert.Equal(t, "# mine\n", string(mine))
}

// A setup with a connected App exports a folder that takes the App's
// credentials as Terraform variables, not from the files on the machine that
// created it, so the folder runs anywhere. No credential is copied into it.
func TestExportTakesTheAppCredentialsAsVariables(t *testing.T) {
	dir := t.TempDir()
	settings := testSettings("postgres")
	settings.GitHub = &GitHubApp{
		AppID:             1234,
		PrivateKeyFile:    "/home/alex/.schemabot/credentials/schemabot-alex/private-key.pem",
		WebhookSecretFile: "/home/alex/.schemabot/credentials/schemabot-alex/webhook-secret",
	}
	require.NoError(t, WriteRoot(dir, settings))
	target := filepath.Join(t.TempDir(), "out")

	require.NoError(t, Export(dir, target, settings))

	main, err := os.ReadFile(filepath.Join(target, "main.tf"))
	require.NoError(t, err)
	assert.NotContains(t, string(main), "/home/alex", "the export reads nothing from the machine that created it")
	assert.Contains(t, string(main), `app_id         = "1234"`)
	assert.Contains(t, string(main), "private_key    = var.github_private_key")
	assert.Contains(t, string(main), "webhook_secret = trimspace(var.github_webhook_secret)")
	assert.Contains(t, string(main), `variable "github_private_key"`)
	assert.Contains(t, string(main), `variable "github_webhook_secret"`)

	created, err := os.ReadFile(filepath.Join(dir, "main.tf"))
	require.NoError(t, err)
	assert.Contains(t, string(created), "file(\"/home/alex/.schemabot/credentials/schemabot-alex/private-key.pem\")",
		"the folder create runs in keeps reading the saved files")
	assert.NotContains(t, string(created), "variable \"github_private_key\"")
}

// A setup built from a checkout records its module as a path from the
// setup's folder. The export points at the same module from its own folder,
// so Terraform still finds it there.
func TestExportKeepsAModuleOnDiskReachable(t *testing.T) {
	root := t.TempDir()
	module := filepath.Join(root, "checkout", "terraform", "aws")
	require.NoError(t, os.MkdirAll(module, 0o755))
	dir := filepath.Join(root, "config", "aws", "schemabot")
	settings := testSettings("postgres")
	settings.ModuleSource = "../../../checkout/terraform/aws"
	require.NoError(t, WriteRoot(dir, settings))
	target := filepath.Join(root, "exports", "schemabot-terraform")

	require.NoError(t, Export(dir, target, settings))
	main, err := os.ReadFile(filepath.Join(target, "main.tf"))
	require.NoError(t, err)
	assert.Contains(t, string(main), `source = "../../checkout/terraform/aws"`)
}

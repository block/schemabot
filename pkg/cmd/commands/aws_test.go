package commands

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/cmd/client"
)

// A first setup on a machine with no profiles becomes the default, so
// `schemabot databases` works with no flag. A machine that already has a
// default keeps it.
func TestSaveAWSProfileBecomesDefaultOnlyWithoutOne(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	madeDefault, err := saveAWSProfile(t.Context(), "aws", "https://sc-abc.ecs.us-west-2.on.aws", "token-one")
	require.NoError(t, err)
	assert.True(t, madeDefault)

	require.NoError(t, client.UpdateConfig(t.Context(), func(cfg *client.Config) error {
		cfg.Profiles["work"] = client.Profile{Endpoint: "https://schemabot.example.com"}
		cfg.DefaultProfile = "work"
		return nil
	}))
	madeDefault, err = saveAWSProfile(t.Context(), "aws", "https://sc-def.ecs.us-west-2.on.aws", "token-two")
	require.NoError(t, err)
	assert.False(t, madeDefault)

	cfg, err := client.LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, "work", cfg.DefaultProfile)
	assert.Equal(t, client.Profile{Endpoint: "https://sc-def.ecs.us-west-2.on.aws", Token: "token-two"}, cfg.Profiles["aws"],
		"a new create replaces the profile's URL and token")
}

// Destroy removes the profile only while it points at the deleted setup.
func TestRemoveAWSProfile(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	_, err := saveAWSProfile(t.Context(), "aws", "https://sc-abc.ecs.us-west-2.on.aws", "token")
	require.NoError(t, err)

	require.NoError(t, removeAWSProfile(t.Context(), "aws", "https://sc-other.ecs.us-west-2.on.aws"))
	cfg, err := client.LoadConfig()
	require.NoError(t, err)
	assert.Contains(t, cfg.Profiles, "aws", "a profile pointed elsewhere stays")

	require.NoError(t, removeAWSProfile(t.Context(), "aws", "https://sc-abc.ecs.us-west-2.on.aws"))
	cfg, err = client.LoadConfig()
	require.NoError(t, err)
	assert.NotContains(t, cfg.Profiles, "aws")
	assert.Empty(t, cfg.DefaultProfile, "the deleted setup is no longer the default")
}

// An existing setup keeps its database type: changing it would replace the
// database that holds SchemaBot's state.
func TestAWSCreateKeepsTheDatabaseType(t *testing.T) {
	previous := &awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Engine: "postgres"}}

	engine, err := (&AWSCreateCmd{awsSetupFlags: awsSetupFlags{Name: "schemabot"}}).engine(previous)
	require.NoError(t, err)
	assert.Equal(t, "postgres", engine)

	engine, err = (&AWSCreateCmd{awsSetupFlags: awsSetupFlags{Name: "schemabot"}, Type: "postgres"}).engine(previous)
	require.NoError(t, err)
	assert.Equal(t, "postgres", engine)

	_, err = (&AWSCreateCmd{awsSetupFlags: awsSetupFlags{Name: "schemabot"}, Type: "mysql"}).engine(previous)
	require.ErrorContains(t, err, "schemabot already uses postgres; changing it would delete that database")
}

// A new setup takes --type without asking.
func TestAWSCreateTakesTheTypeFlag(t *testing.T) {
	engine, err := (&AWSCreateCmd{Type: "mysql"}).engine(nil)
	require.NoError(t, err)
	assert.Equal(t, "mysql", engine)
}

// The setup a create records is what status and destroy read back.
func TestAWSSetupRoundTrips(t *testing.T) {
	dir := t.TempDir()
	setup := awsSetup{Settings: awsdeploy.Settings{
		Name: "schemabot", Region: "us-west-2", Engine: "mysql", Bucket: "schemabot-tfstate-123456789012-us-west-2",
		ModuleSource: "github.com/block/schemabot//terraform/aws?ref=v1.2.3", Image: "ghcr.io/block/schemabot:v1.2.3",
		DeletionProtection: true,
	}, Profile: "aws"}
	require.NoError(t, writeAWSSetup(dir, setup))

	read, err := readAWSSetup(dir)
	require.NoError(t, err)
	assert.Equal(t, setup, *read)
}

// Once exported, a setup is run from the user's folder, and the commands that
// would change it refuse rather than undo the user's changes.
func TestAWSExportedSetupRefusesChanges(t *testing.T) {
	setup := awsSetup{Settings: awsdeploy.Settings{Name: "schemabot"}, ExportedTo: "/home/alex/schemabot-terraform"}
	for _, command := range []string{"create", "destroy", "export"} {
		err := setup.refuseExported(command)
		require.ErrorContains(t, err, "schemabot was exported to /home/alex/schemabot-terraform and is managed there now")
		assert.ErrorContains(t, err, "aws "+command)
	}
	require.NoError(t, awsSetup{Settings: awsdeploy.Settings{Name: "schemabot"}}.refuseExported("create"))
}

// export reads the setup create recorded, copies it, and records where it
// went, so later commands know the setup is the user's now.
func TestAWSExportRecordsTheFolder(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir, err := awsSetupDir("schemabot")
	require.NoError(t, err)
	setup := awsSetup{Settings: awsdeploy.Settings{
		Name: "schemabot", Region: "us-west-2", Engine: "postgres", Bucket: "schemabot-tfstate-123456789012-us-west-2",
		ModuleSource: "github.com/block/schemabot//terraform/aws?ref=v1.2.3", Image: "ghcr.io/block/schemabot:v1.2.3",
		DeletionProtection: true,
	}, Profile: "aws"}
	require.NoError(t, awsdeploy.WriteRoot(dir, setup.Settings))
	require.NoError(t, writeAWSSetup(dir, setup))
	target := filepath.Join(t.TempDir(), "mine")

	require.NoError(t, (&AWSExportCmd{awsSetupFlags: awsSetupFlags{Name: "schemabot"}, Dir: target}).Run())

	assert.FileExists(t, filepath.Join(target, "main.tf"))
	read, err := readAWSSetup(dir)
	require.NoError(t, err)
	assert.Equal(t, target, read.ExportedTo)
	assert.ErrorContains(t, (&AWSExportCmd{awsSetupFlags: awsSetupFlags{Name: "schemabot"}, Dir: filepath.Join(t.TempDir(), "again")}).Run(), "managed there now")
}

// While one command works on a setup, create, destroy and export refuse to
// start on it, so none can undo what another is doing: a destroy waiting at
// its prompt cannot delete a setup export has just handed over.
func TestAWSSetupCommandsWaitForEachOther(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir, err := awsSetupDir("trial")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, writeAWSSetup(dir, awsSetup{Settings: awsdeploy.Settings{Name: "trial", Region: "us-west-2", Engine: "postgres"}}))

	unlock, err := lockAWSSetup(dir, "trial")
	require.NoError(t, err)

	_, _, _, err = loadLockedAWSSetup("trial")
	require.ErrorContains(t, err, "another `schemabot aws` command is working on trial; wait for it to finish")
	require.ErrorContains(t, (&AWSExportCmd{awsSetupFlags: awsSetupFlags{Name: "trial"}}).Run(), "wait for it to finish")
	require.ErrorContains(t, (&AWSDestroyCmd{awsSetupFlags: awsSetupFlags{Name: "trial"}}).Run(t.Context()), "wait for it to finish")

	unlock()
	_, setup, release, err := loadLockedAWSSetup("trial")
	require.NoError(t, err)
	defer release()
	assert.Equal(t, "trial", setup.Name)
}

// Locking a setup that does not exist says so, and leaves no folder behind.
func TestAWSSetupLockOfAMissingSetup(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	_, _, _, err := loadLockedAWSSetup("nope")
	require.ErrorContains(t, err, "no setup named nope on this machine")
	dir, err := awsSetupDir("nope")
	require.NoError(t, err)
	assert.NoDirExists(t, dir)
}

// A suggested command names the setup when it is not the default one, so
// following it acts on the same setup.
func TestAWSSetupNameFlag(t *testing.T) {
	assert.Empty(t, awsSetupFlags{Name: defaultAWSSetupName}.nameFlag())
	assert.Equal(t, " --name team", awsSetupFlags{Name: "team"}.nameFlag())
}

// A destroyed setup no longer holds its name: the next create may use the
// other database, and status and destroy say it is gone.
func TestAWSDestroyedSetupFreesItsName(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	destroyed := &awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Engine: "postgres", Region: "us-west-2"}, Destroyed: true}
	assert.Nil(t, liveAWSSetup(destroyed))

	cmd := &AWSCreateCmd{awsSetupFlags: awsSetupFlags{Name: "schemabot"}, Type: "mysql"}
	engine, err := cmd.engine(liveAWSSetup(destroyed))
	require.NoError(t, err)
	assert.Equal(t, "mysql", engine)

	dir, err := awsSetupDir("schemabot")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, writeAWSSetup(dir, *destroyed))
	_, _, err = loadAWSSetup("schemabot")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "schemabot was destroyed; `schemabot aws create --name schemabot` makes it again")
}

// An existing setup stays in the account and region that hold its state:
// other credentials or another region are refused before anything is
// created or written.
func TestAWSCreateRefusesToMoveASetup(t *testing.T) {
	setup := awsSetup{Settings: awsdeploy.Settings{
		Name: "schemabot", Region: "us-west-2", Bucket: awsdeploy.StateBucketName("123456789012", "us-west-2"),
	}}
	require.NoError(t, setup.refuseMove("123456789012", "us-west-2"))

	err := setup.refuseMove("123456789012", "eu-west-1")
	require.Error(t, err)
	assert.Equal(t, "schemabot is in us-west-2, not eu-west-1; pass --region us-west-2, or use another --name", err.Error())

	err = setup.refuseMove("210987654321", "us-west-2")
	require.Error(t, err)
	assert.Equal(t, "schemabot keeps its state in schemabot-tfstate-123456789012-us-west-2, in another AWS account than 210987654321; sign in to the account that created it, or use another --name", err.Error())
}

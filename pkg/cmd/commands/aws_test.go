package commands

import (
	"os"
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

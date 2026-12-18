package commands

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
)

// clearAWSProfileEnv leaves no profile or keys in the environment, and AWS
// config files that the test writes.
func clearAWSProfileEnv(t *testing.T) (config, credentials string) {
	t.Helper()
	for _, name := range []string{"AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} {
		t.Setenv(name, "")
	}
	dir := t.TempDir()
	config, credentials = filepath.Join(dir, "config"), filepath.Join(dir, "credentials")
	t.Setenv("AWS_CONFIG_FILE", config)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credentials)
	return config, credentials
}

// The profile list comes from both AWS files: the config file's first,
// default leading and the rest by name, then the profiles only the
// credentials file has. Each shows the account and role or the way it signs
// in, and the sections that are not profiles are left out.
func TestAWSProfilesComeFromTheConfigFiles(t *testing.T) {
	config, credentials := clearAWSProfileEnv(t)
	require.NoError(t, os.WriteFile(config, []byte(`# A role whose source profile has keys only in the credentials file.
[profile sandbox]
role_arn = arn:aws:iam::123456789012:role/Admin
source_profile = keys

[sso-session corp]
sso_start_url = https://example.awsapps.com/start
sso_region = us-east-1
sso_account_id = 999999999999

[default]
sso_session = corp
sso_account_id = 111122223333
sso_role_name = ReadOnly
region = us-west-2

[profile console]
login_session = arn:aws:iam::444455556666:user/alex
s3 =
  role_arn = arn:aws:iam::777777777777:role/Nested

[profile plain]
region = eu-west-1

[services local]
s3 =
  endpoint_url = http://localhost:9000
`), 0o600))
	require.NoError(t, os.WriteFile(credentials, []byte(`[keys]
aws_access_key_id = AKIDEXAMPLE
aws_secret_access_key = secret

[default]
`), 0o600))

	profiles, err := listAWSProfiles()
	require.NoError(t, err)
	assert.Equal(t, []awsProfileChoice{
		{Name: "default", Detail: "1111-2222-3333 · ReadOnly"},
		{Name: "console", Detail: "console sign-in"},
		{Name: "plain"},
		{Name: "sandbox", Detail: "1234-5678-9012 · Admin"},
		{Name: "keys", Detail: "access keys"},
	}, profiles)
}

// Tools that sign in through a browser can write tens of thousands of
// profiles into the credentials file. Listing them reads that file once, so
// the list arrives without a wait that grows with every profile.
func TestAWSProfilesFromALargeCredentialsFile(t *testing.T) {
	config, credentials := clearAWSProfileEnv(t)
	require.NoError(t, os.WriteFile(config, []byte("[default]\nregion = us-west-2\n"), 0o600))
	var file strings.Builder
	for i := range 20000 {
		fmt.Fprintf(&file, "[team-%05d--admin]\naws_access_key_id = AKIDEXAMPLE\naws_secret_access_key = secret\naws_session_token = token\n\n", i)
	}
	require.NoError(t, os.WriteFile(credentials, []byte(file.String()), 0o600))

	profiles, err := listAWSProfiles()
	require.NoError(t, err)
	require.Len(t, profiles, 20001)
	assert.Equal(t, awsProfileChoice{Name: "default"}, profiles[0])
	assert.Equal(t, awsProfileChoice{Name: "team-00000--admin", Detail: "access keys"}, profiles[1])
	assert.Equal(t, awsProfileChoice{Name: "team-19999--admin", Detail: "access keys"}, profiles[20000])
}

// Without AWS files there is nothing to choose from.
func TestAWSProfilesWithoutFiles(t *testing.T) {
	clearAWSProfileEnv(t)
	profiles, err := listAWSProfiles()
	require.NoError(t, err)
	assert.Empty(t, profiles)
}

// A named profile is used without asking, in the order the AWS CLI reads
// one: the flag, then keys in the environment, which mean no profile, then
// the profile the environment names, then the one the setup was created
// with.
func TestAWSProfileSettlesWithoutAsking(t *testing.T) {
	clearAWSProfileEnv(t)
	profile, decided := settleAWSProfile("", "")
	assert.False(t, decided)
	assert.Empty(t, profile)

	profile, decided = settleAWSProfile("", "recorded")
	assert.True(t, decided)
	assert.Equal(t, "recorded", profile)

	t.Setenv("AWS_DEFAULT_PROFILE", "staging")
	profile, _ = settleAWSProfile("", "recorded")
	assert.Equal(t, "staging", profile)

	t.Setenv("AWS_PROFILE", "sandbox")
	profile, _ = settleAWSProfile("", "recorded")
	assert.Equal(t, "sandbox", profile)

	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	profile, decided = settleAWSProfile("", "recorded")
	assert.True(t, decided)
	assert.Empty(t, profile, "keys in the environment come before the profile it names")
	assert.Empty(t, awsEnvProfile(), "a setup made with keys records no profile")

	profile, _ = settleAWSProfile("flag", "recorded")
	assert.Equal(t, "flag", profile)
}

// A profile someone names replaces access keys in the environment, so the
// AWS SDK and Terraform sign in with it, and the setup records it, rather
// than signing in to the keys' account under the profile's name.
func TestAWSNamedProfileReplacesEnvironmentKeys(t *testing.T) {
	clearAWSProfileEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "token")
	require.NoError(t, applyAWSProfile("sandbox", ""))
	for _, name := range awsEnvKeys {
		_, set := os.LookupEnv(name)
		assert.False(t, set, name)
	}
	assert.Equal(t, "sandbox", os.Getenv("AWS_PROFILE"))
	assert.Equal(t, "sandbox", awsEnvProfile())
}

// Create uses a named profile or the one the setup was created with. With
// nothing named, it leaves the choice to the wizard when someone is at the
// terminal; otherwise it uses the only profile there is, and with several
// leaves the SDK's default in place.
func TestAWSCreateSettlesTheProfile(t *testing.T) {
	config, _ := clearAWSProfileEnv(t)
	require.NoError(t, os.WriteFile(config, []byte("[profile only]\nregion = us-west-2\n"), 0o600))
	cmd := &AWSCreateCmd{}
	choose, err := cmd.settleProfile("", true)
	require.NoError(t, err)
	assert.True(t, choose, "the wizard finds the profiles while its screen is up")
	assert.Empty(t, os.Getenv("AWS_PROFILE"))

	choose, err = cmd.settleProfile("", false)
	require.NoError(t, err)
	assert.False(t, choose)
	assert.Equal(t, "only", os.Getenv("AWS_PROFILE"))
	assert.Equal(t, "only", awsEnvProfile(), "the setup records the profile create used")

	t.Setenv("AWS_PROFILE", "")
	require.NoError(t, os.WriteFile(config, []byte("[default]\n[profile sandbox]\n"), 0o600))
	choose, err = cmd.settleProfile("", false)
	require.NoError(t, err)
	assert.False(t, choose)
	assert.Empty(t, os.Getenv("AWS_PROFILE"), "with nobody to ask, the SDK's default stays")

	choose, err = cmd.settleProfile("sandbox", true)
	require.NoError(t, err)
	assert.False(t, choose)
	assert.Equal(t, "sandbox", os.Getenv("AWS_PROFILE"), "a setup signs in with the profile it was created with")
}

// Status and destroy refuse an account other than the setup's, and say
// which profile reaches it when create recorded one.
func TestAWSSetupRefusesAnotherAccount(t *testing.T) {
	setup := awsSetup{Settings: awsdeploy.Settings{Name: "trial", Region: "us-west-2", Bucket: awsdeploy.StateBucketName("123456789012", "us-west-2")}}
	require.NoError(t, setup.refuseOtherAccount("123456789012"))
	require.EqualError(t, setup.refuseOtherAccount("444455556666"), "trial is in another AWS account than 4444-5555-6666, the one you are signed in to; sign in to the account that created it")
	setup.AWSProfile = "sandbox"
	require.EqualError(t, setup.refuseOtherAccount("444455556666"), "trial is in another AWS account than 4444-5555-6666, the one you are signed in to; pass --aws-profile sandbox")
}

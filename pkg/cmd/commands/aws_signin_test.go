package commands

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeAWSCLI puts an aws command on PATH that prints version.
func fakeAWSCLI(t *testing.T, version string) {
	t.Helper()
	dir := t.TempDir()
	script := "#!/bin/sh\necho 'aws-cli/" + version + " Python/3.13.0 Darwin/25.0.0 exe/arm64'\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "aws"), []byte(script), 0o755))
	t.Setenv("PATH", dir)
}

// Without the AWS CLI there is no sign-in to offer, and the error says how
// to install it.
func TestAWSSignInNeedsTheAWSCLI(t *testing.T) {
	clearAWSProfileEnv(t)
	t.Setenv("PATH", t.TempDir())
	_, err := awsSignInCommand(t.Context())
	var unusable *awsCLIUnusable
	require.ErrorAs(t, err, &unusable)
	assert.Equal(t, "is not installed", unusable.problem)
	assert.Contains(t, err.Error(), "the AWS CLI is not installed. Install it ")
	assert.Contains(t, err.Error(), "https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html")
	if runtime.GOOS == "darwin" {
		assert.Contains(t, err.Error(), "`brew install awscli`")
	}
}

// Console sign-in, `aws login`, needs AWS CLI 2.32; SSO sign-in needs
// version 2; a version the CLI does not report lets the sign-in run.
func TestAWSCLIVersionGatesTheSignIn(t *testing.T) {
	require.NoError(t, checkAWSCLIVersion("", false))
	require.NoError(t, checkAWSCLIVersion("2.32.0", false))
	require.NoError(t, checkAWSCLIVersion("3.0.1", false))
	require.NoError(t, checkAWSCLIVersion("2.15.0", true))
	require.ErrorContains(t, checkAWSCLIVersion("2.31.9", false), "the AWS CLI is version 2.31.9, and `aws login` needs 2.32 or newer. Update it ")
	require.ErrorContains(t, checkAWSCLIVersion("1.33.0", true), "the AWS CLI is version 1.33.0, and `aws sso login` needs version 2. Update it ")
	require.ErrorContains(t, checkAWSCLIVersion("1.33.0", false), "`aws login` needs 2.32 or newer")
}

// The sign-in command fits the profile: console sign-in for a plain
// profile, once the installed CLI is new enough, naming the profile when
// AWS_PROFILE picked it.
func TestAWSSignInCommandReadsTheCLIVersion(t *testing.T) {
	config, _ := clearAWSProfileEnv(t)
	require.NoError(t, os.WriteFile(config, []byte("[profile sandbox]\nregion = us-west-2\n"), 0o600))
	t.Setenv("AWS_PROFILE", "sandbox")

	fakeAWSCLI(t, "2.31.0")
	_, err := awsSignInCommand(t.Context())
	require.ErrorContains(t, err, "the AWS CLI is version 2.31.0, and `aws login` needs 2.32 or newer")

	fakeAWSCLI(t, "2.33.1")
	command, err := awsSignInCommand(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{"aws", "login", "--profile", "sandbox"}, command)
}

// Credentials that need a sign-in the CLI cannot run name both problems
// and both ways out; any other failure to find the sign-in is wrapped.
func TestAWSSignInBlockedByTheCLI(t *testing.T) {
	signIn := &awsSignInNeeded{err: errors.New("no credentials")}
	require.EqualError(t, signIn.blockedBy(&awsCLIUnusable{problem: "is not installed", fix: "Install it"}),
		"you are not signed in to AWS (no credentials, or the session ended), and the AWS CLI that signs you in is not installed. Install it, then run this again. Or set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	require.EqualError(t, signIn.blockedBy(errors.New("boom")), "sign in to AWS: boom")
}

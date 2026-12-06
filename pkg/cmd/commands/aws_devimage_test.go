package commands

import (
	"errors"
	"slices"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
)

// The module beside the checkout is a path from the setup's Terraform
// folder that starts with ../, which Terraform reads from disk.
func TestAWSCheckout_ModuleSource(t *testing.T) {
	source, err := awsCheckout{Root: "/src/schemabot"}.moduleSource("/home/alex/.config/schemabot/aws/schemabot")
	require.NoError(t, err)
	assert.Equal(t, "../../../../../../src/schemabot/terraform/aws", source)
}

// Building from a checkout needs Docker and the AWS CLI, and create says
// which is missing before it shows the plan.
func TestCheckBuildTools(t *testing.T) {
	have := func(tools ...string) func(string) (string, error) {
		return func(name string) (string, error) {
			if slices.Contains(tools, name) {
				return "/usr/bin/" + name, nil
			}
			return "", errors.New("not found")
		}
	}
	require.NoError(t, checkBuildTools(have("docker", "aws")))
	require.EqualError(t, checkBuildTools(have("aws")), "building SchemaBot from this checkout needs docker: install it, or pass --image")
	require.EqualError(t, checkBuildTools(have()), "building SchemaBot from this checkout needs docker and aws: install it, or pass --image")
}

// A sign-in prompt says which of the cases it is.
func TestAWSSignInNeeded_Reason(t *testing.T) {
	expired := &awsSignInNeeded{err: &smithy.GenericAPIError{Code: "ExpiredToken"}}
	assert.Equal(t, "your session expired", expired.reason())
	refused := &awsSignInNeeded{err: &smithy.GenericAPIError{Code: "InvalidClientTokenId"}}
	assert.Equal(t, "AWS refused your credentials", refused.reason())
	missing := &awsSignInNeeded{err: errors.New("no EC2 IMDS role found")}
	assert.Equal(t, "no credentials, or the session ended", missing.reason())
	assert.Contains(t, missing.Error(), "run `aws sso login` or `aws login`")
	assert.True(t, rejectedCredentialCodes["ExpiredToken"])
	assert.False(t, rejectedCredentialCodes["AccessDenied"], "a denied call is a permission to fix, not a sign-in")
}

// Inside a checkout, --image and --module-source each replace only their
// own default: the image flag keeps the checkout's module, and the module
// flag still builds the server from the checkout.
func TestAWSCreatePicksEachSourceOnItsOwn(t *testing.T) {
	const dir = "/home/alex/.config/schemabot/aws/schemabot"
	checkout := &awsCheckout{Root: "/src/schemabot", Commit: "abc1234"}
	defaults := func() *awsSetup {
		setup := &awsSetup{}
		setup.ModuleSource, setup.Image, _ = awsdeploy.ReleaseSources("dev")
		return setup
	}

	setup := defaults()
	build, note, err := (&AWSCreateCmd{}).pickSources(setup, false, checkout, dir)
	require.NoError(t, err)
	assert.Equal(t, checkout, build)
	assert.Equal(t, "built from this checkout at abc1234", note)
	assert.Equal(t, "../../../../../../src/schemabot/terraform/aws", setup.ModuleSource)

	setup = defaults()
	build, note, err = (&AWSCreateCmd{Image: "ghcr.io/acme/schemabot:test"}).pickSources(setup, false, checkout, dir)
	require.NoError(t, err)
	assert.Nil(t, build, "an image flag builds nothing")
	assert.Equal(t, "ghcr.io/acme/schemabot:test", note)
	assert.Equal(t, "ghcr.io/acme/schemabot:test", setup.Image)
	assert.Equal(t, "../../../../../../src/schemabot/terraform/aws", setup.ModuleSource, "the module still comes from the checkout")

	setup = defaults()
	build, note, err = (&AWSCreateCmd{ModuleSource: "github.com/acme/schemabot//terraform/aws?ref=test"}).pickSources(setup, false, checkout, dir)
	require.NoError(t, err)
	assert.Equal(t, checkout, build, "the server is still built from the checkout")
	assert.Equal(t, "built from this checkout at abc1234", note)
	assert.Equal(t, "github.com/acme/schemabot//terraform/aws?ref=test", setup.ModuleSource)

	setup = defaults()
	build, note, err = (&AWSCreateCmd{}).pickSources(setup, false, nil, dir)
	require.NoError(t, err)
	assert.Nil(t, build)
	assert.Equal(t, "ghcr.io/block/schemabot:latest (newest build of main)", note)
	assert.Equal(t, "github.com/block/schemabot//terraform/aws?ref=main", setup.ModuleSource)
}

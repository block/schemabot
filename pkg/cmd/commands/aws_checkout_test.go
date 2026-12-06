package commands

import (
	"errors"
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

// Inside a checkout, a build that is not a release uses the checkout's
// module and the newest image of main, pinned by the digest sources looked
// up: create never builds an image.
// --image and --module-source each replace only their own default, and a
// release uses its own tag for both.
func TestAWSCreatePicksEachSourceOnItsOwn(t *testing.T) {
	const dir = "/home/alex/.config/schemabot/aws/schemabot"
	checkout := &awsCheckout{Root: "/src/schemabot"}
	const newest = "ghcr.io/block/schemabot@sha256:dd3f507048e5cb9f08ecdc0bbc3dcd54c5128f23d32cc59b1f76e9171379b8c5"
	defaults := func(version string) (*awsSetup, bool) {
		setup := &awsSetup{}
		var release bool
		setup.ModuleSource, setup.Image, release = awsdeploy.ReleaseSources(version)
		if !release {
			setup.Image = newest
		}
		return setup, release
	}

	setup, release := defaults("v0.1.91-166-g89044b2b6")
	note, err := (&AWSCreateCmd{}).pickSources(setup, release, checkout, dir)
	require.NoError(t, err)
	assert.Equal(t, "ghcr.io/block/schemabot:latest (main, sha256:dd3f507048e5)", note)
	assert.Equal(t, newest, setup.Image)
	assert.Equal(t, "../../../../../../src/schemabot/terraform/aws", setup.ModuleSource)

	setup, release = defaults("v0.1.91-166-g89044b2b6")
	note, err = (&AWSCreateCmd{Image: "ghcr.io/acme/schemabot:test"}).pickSources(setup, release, checkout, dir)
	require.NoError(t, err)
	assert.Equal(t, "ghcr.io/acme/schemabot:test", note)
	assert.Equal(t, "ghcr.io/acme/schemabot:test", setup.Image)
	assert.Equal(t, "../../../../../../src/schemabot/terraform/aws", setup.ModuleSource, "the module still comes from the checkout")

	setup, release = defaults("v0.1.91-166-g89044b2b6")
	_, err = (&AWSCreateCmd{ModuleSource: "github.com/acme/schemabot//terraform/aws?ref=test"}).pickSources(setup, release, checkout, dir)
	require.NoError(t, err)
	assert.Equal(t, "github.com/acme/schemabot//terraform/aws?ref=test", setup.ModuleSource)

	setup, release = defaults("v0.1.91-166-g89044b2b6")
	note, err = (&AWSCreateCmd{}).pickSources(setup, release, nil, dir)
	require.NoError(t, err)
	assert.Equal(t, "ghcr.io/block/schemabot:latest (main, sha256:dd3f507048e5)", note)
	assert.Equal(t, newest, setup.Image)
	assert.Equal(t, "github.com/block/schemabot//terraform/aws?ref=main", setup.ModuleSource)

	setup, release = defaults("v0.1.92")
	note, err = (&AWSCreateCmd{}).pickSources(setup, release, nil, dir)
	require.NoError(t, err)
	assert.Equal(t, "ghcr.io/block/schemabot:v0.1.92", note)
	assert.Equal(t, "github.com/block/schemabot//terraform/aws?ref=v0.1.92", setup.ModuleSource)
}

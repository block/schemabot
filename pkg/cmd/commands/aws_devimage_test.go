package commands

import (
	"errors"
	"slices"
	"testing"

	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

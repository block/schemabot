package awsdeploy

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAtLeast(t *testing.T) {
	for version, want := range map[string]bool{
		"1.10.0": true, "1.10.5": true, "1.17.2": true, "2.0.0": true,
		"1.9.8": false, "0.15.5": false, "1": false, "": false, "x.y": false,
	} {
		assert.Equal(t, want, atLeast(version, minTerraform), version)
	}
}

// The CLI reads the outputs it needs from `terraform output -json`, which
// wraps each value with its type and sensitivity.
func TestParseOutputs(t *testing.T) {
	outputs, err := parseOutputs([]byte(`{
  "url": {"sensitive": false, "type": "string", "value": "https://sc-abc.ecs.us-west-2.on.aws"},
  "webhook_url": {"sensitive": false, "type": "string", "value": "https://sc-abc.ecs.us-west-2.on.aws/webhook"},
  "api_tokens_secret_arn": {"sensitive": false, "type": "string", "value": "arn:aws:secretsmanager:us-west-2:123456789012:secret:schemabot/api-tokens"},
  "log_group": {"sensitive": false, "type": "string", "value": "/ecs/schemabot"},
  "seed": {"sensitive": false, "type": ["object", {}], "value": {
    "cluster": "schemabot",
    "task_definition": "arn:aws:ecs:us-west-2:123456789012:task-definition/schemabot-seed:1",
    "subnet_ids": ["subnet-a", "subnet-b"],
    "security_group": "sg-0123"
  }}
}`))
	require.NoError(t, err)
	assert.Equal(t, "https://sc-abc.ecs.us-west-2.on.aws", outputs.URL)
	assert.Equal(t, "https://sc-abc.ecs.us-west-2.on.aws/webhook", outputs.WebhookURL)
	assert.Equal(t, "arn:aws:secretsmanager:us-west-2:123456789012:secret:schemabot/api-tokens", outputs.APITokensSecretARN)
	assert.Equal(t, "/ecs/schemabot", outputs.LogGroup)
	assert.Equal(t, "schemabot", outputs.Seed.Cluster)
	assert.Equal(t, "arn:aws:ecs:us-west-2:123456789012:task-definition/schemabot-seed:1", outputs.Seed.TaskDefinition)
	assert.Equal(t, []string{"subnet-a", "subnet-b"}, outputs.Seed.SubnetIDs)
	assert.Equal(t, "sg-0123", outputs.Seed.SecurityGroup)
}

func TestParseOutputsOfAnEmptyState(t *testing.T) {
	_, err := parseOutputs([]byte(`{}`))
	require.ErrorIs(t, err, ErrNoOutputs)
}

package awsdeploy

import (
	"io"
	"os"
	"path/filepath"
	"strings"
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

// fakeTerraform is a terraform that records each command it is given and
// answers `state list` with state, one address to a line.
func fakeTerraform(t *testing.T, state string) (Terraform, func() []string) {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "calls")
	script := "#!/bin/sh\necho \"$*\" >> " + log + "\nif [ \"$1 $2\" = \"state list\" ]; then printf '%s' \"" + state + "\"; fi\n"
	binary := filepath.Join(dir, "terraform")
	require.NoError(t, os.WriteFile(binary, []byte(script), 0o700))
	calls := func() []string {
		data, err := os.ReadFile(log)
		require.NoError(t, err)
		return strings.Split(strings.TrimSpace(string(data)), "\n")
	}
	return Terraform{Binary: binary, Dir: dir, Stdout: io.Discard, Stderr: io.Discard}, calls
}

// Before a destroy, deletion protection comes off the database with an
// apply of the database alone, so nothing else in the setup is changed.
func TestUnprotectDatabaseAppliesOnlyTheDatabase(t *testing.T) {
	tf, calls := fakeTerraform(t, databaseAddress+"\n")
	applied, err := tf.UnprotectDatabase(t.Context())
	require.NoError(t, err)
	assert.True(t, applied)
	assert.Equal(t, []string{
		"state list " + databaseAddress,
		"apply -input=false -auto-approve -target=" + databaseAddress,
	}, calls())
}

// A setup whose create failed before the database existed, or whose
// destroy already deleted it, gets no apply at all: a full apply would
// build the missing parts back before the destroy could start.
func TestUnprotectDatabaseSkipsAStateWithoutADatabase(t *testing.T) {
	tf, calls := fakeTerraform(t, "")
	applied, err := tf.UnprotectDatabase(t.Context())
	require.NoError(t, err)
	assert.False(t, applied)
	assert.Equal(t, []string{"state list " + databaseAddress}, calls())
}

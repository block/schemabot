package commands

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/awsdeploy"
)

// Destroy shows the account it deletes from, everything it deletes, what it
// leaves, and that the data goes with no snapshot, before it asks.
func TestRenderAWSDestroyPlan(t *testing.T) {
	setup := awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Region: "us-west-2", Engine: "postgres", Bucket: "schemabot-tfstate-123456789012-us-west-2"}, Profile: "aws"}
	identity := awsIdentity{Account: "123456789012", Alias: "acme-dev", ARN: "arn:aws:sts::123456789012:assumed-role/Admin/alex"}

	got := renderAWSDestroyPlan(newAWSStyles(&bytes.Buffer{}), setup, identity)

	for _, want := range []string{
		"delete from AWS",
		"✓ Account   1234-5678-9012  acme-dev",
		"✓ Region    us-west-2",
		"╭─ Deletes schemabot ",
		"− SchemaBot server     ECS Express and its load balancer",
		"− PostgreSQL database  SchemaBot's state and the shop sample",
		"− CLI profile          aws",
		"✓ State bucket         the history of every change",
		"no snapshot is kept: it is gone for good",
	} {
		assert.Contains(t, got, want)
	}
	assert.NotContains(t, got, "GitHub App", "a setup with no App lists none")
	for line := range strings.SplitSeq(strings.TrimRight(got, "\n"), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "│") {
			assert.Equal(t, awsPlanWidth+4, len([]rune(line)), "every box line is as wide as the box: %q", line)
		}
	}
}

// The App and its test repository stay on GitHub, and the box says so.
func TestRenderAWSDestroyPlanKeepsTheGitHubApp(t *testing.T) {
	dir := writeSavedTestApp(t, t.TempDir(), "schemabot-alex", 123)
	setup := awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Region: "us-west-2", Engine: "mysql", GitHub: &awsdeploy.GitHubApp{AppID: 123, PrivateKeyFile: dir + "/private-key.pem", WebhookSecretFile: dir + "/webhook-secret"}}, Profile: "aws"}

	got := renderAWSDestroyPlan(newAWSStyles(&bytes.Buffer{}), setup, awsIdentity{Account: "123456789012"})

	assert.Contains(t, got, "− MySQL database")
	assert.Contains(t, got, "✓ GitHub App           schemabot-alex and its test repository")
}

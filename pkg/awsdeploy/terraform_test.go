package awsdeploy

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

// Terraform's machine-readable apply output names each resource as it
// starts and finishes, which is what create's progress bar counts.
func TestParseApplyEvent(t *testing.T) {
	start, err := ParseApplyEvent([]byte(`{"@level":"info","@message":"module.schemabot.aws_db_instance.database: Creating...","type":"apply_start","hook":{"resource":{"addr":"module.schemabot.aws_db_instance.database","resource_type":"aws_db_instance"},"action":"create"}}`))
	require.NoError(t, err)
	assert.Equal(t, "apply_start", start.Type)
	assert.Equal(t, "module.schemabot.aws_db_instance.database: Creating...", start.Message)
	assert.Equal(t, "module.schemabot.aws_db_instance.database", start.Address)
	assert.Equal(t, "aws_db_instance", start.ResourceType)
	assert.Equal(t, "create", start.Action)
	assert.True(t, start.Changes())

	progress, err := ParseApplyEvent([]byte(`{"type":"apply_progress","hook":{"resource":{"addr":"a.b","resource_type":"aws_db_instance"},"action":"create","elapsed_seconds":130}}`))
	require.NoError(t, err)
	assert.Equal(t, 130*time.Second, progress.Elapsed)

	read, err := ParseApplyEvent([]byte(`{"type":"apply_start","hook":{"resource":{"addr":"data.aws_vpc.default","resource_type":"aws_vpc"},"action":"read"}}`))
	require.NoError(t, err)
	assert.False(t, read.Changes(), "a data source read changes nothing")

	plan, err := ParseApplyEvent([]byte(`{"type":"change_summary","changes":{"add":28,"change":2,"import":0,"remove":1,"operation":"plan"}}`))
	require.NoError(t, err)
	assert.Equal(t, 31, plan.Planned)
	applied, err := ParseApplyEvent([]byte(`{"type":"change_summary","changes":{"add":28,"change":2,"import":0,"remove":1,"operation":"apply"}}`))
	require.NoError(t, err)
	assert.Zero(t, applied.Planned, "only the plan's summary says how many resources the apply changes")

	diagnostic, err := ParseApplyEvent([]byte(`{"@level":"error","type":"diagnostic","diagnostic":{"severity":"error","summary":"creating RDS DB Instance","detail":"quota exceeded"}}`))
	require.NoError(t, err)
	assert.Equal(t, "error", diagnostic.Severity)
	assert.Equal(t, "creating RDS DB Instance", diagnostic.Summary)
	assert.Equal(t, "quota exceeded", diagnostic.Detail)

	_, err = ParseApplyEvent([]byte(`Terraform crashed!`))
	require.Error(t, err)
	_, err = ParseApplyEvent([]byte(`{"@message":"no type"}`))
	require.Error(t, err)
}

// fakeTerraform is a terraform that prints script's output and exits with
// code.
func fakeTerraform(t *testing.T, output string, code int) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "output"), []byte(output), 0o600))
	script := fmt.Sprintf("#!/bin/sh\necho \"$@\" > %q\ncat %q\nexit %d\n",
		filepath.Join(dir, "args"), filepath.Join(dir, "output"), code)
	binary := filepath.Join(dir, "terraform")
	require.NoError(t, os.WriteFile(binary, []byte(script), 0o700))
	return binary
}

// The apply hands each event to the caller as it happens and writes the
// line Terraform would print to the log.
func TestApplyJSON_ReportsEachEventAndLogsTheMessage(t *testing.T) {
	binary := fakeTerraform(t, `{"type":"change_summary","@message":"Plan: 2 to add","changes":{"add":2,"operation":"plan"}}
{"type":"apply_start","@message":"x: Creating...","hook":{"resource":{"addr":"x","resource_type":"aws_ecs_cluster"},"action":"create"}}
{"type":"apply_complete","@message":"x: Creation complete","hook":{"resource":{"addr":"x","resource_type":"aws_ecs_cluster"},"action":"create"}}
`, 0)
	var log bytes.Buffer
	var types []string
	err := Terraform{Binary: binary, Dir: t.TempDir(), Stdout: &log, Stderr: io.Discard}.ApplyJSON(t.Context(), func(e ApplyEvent) {
		types = append(types, e.Type)
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"change_summary", "apply_start", "apply_complete"}, types)
	assert.Equal(t, "Plan: 2 to add\nx: Creating...\nx: Creation complete\n", log.String())
	args, err := os.ReadFile(filepath.Join(filepath.Dir(binary), "args"))
	require.NoError(t, err)
	assert.Equal(t, "apply -input=false -auto-approve -json\n", string(args))
}

// The destroy reports each resource it deletes, as the apply reports each
// it creates, and counts them from the plan it runs.
func TestDestroyJSON_ReportsEachDeletion(t *testing.T) {
	binary := fakeTerraform(t, `{"type":"change_summary","@message":"Plan: 0 to add, 0 to change, 2 to destroy.","changes":{"remove":2,"operation":"plan"}}
{"type":"apply_start","@message":"x: Destroying...","hook":{"resource":{"addr":"x","resource_type":"aws_db_instance"},"action":"delete"}}
{"type":"apply_complete","@message":"x: Destruction complete","hook":{"resource":{"addr":"x","resource_type":"aws_db_instance"},"action":"delete"}}
`, 0)
	var log bytes.Buffer
	var events []ApplyEvent
	err := Terraform{Binary: binary, Dir: t.TempDir(), Stdout: &log, Stderr: io.Discard}.DestroyJSON(t.Context(), func(e ApplyEvent) {
		events = append(events, e)
	})
	require.NoError(t, err)
	require.Len(t, events, 3)
	assert.Equal(t, 2, events[0].Planned)
	assert.Equal(t, "delete", events[1].Action)
	assert.True(t, events[1].Changes())
	assert.Equal(t, "Plan: 0 to add, 0 to change, 2 to destroy.\nx: Destroying...\nx: Destruction complete\n", log.String())
	args, err := os.ReadFile(filepath.Join(filepath.Dir(binary), "args"))
	require.NoError(t, err)
	assert.Equal(t, "destroy -input=false -auto-approve -json\n", string(args))
}

// A failed apply names Terraform's errors, so the person sees what failed
// without opening the log, and the log keeps each error's detail, which says
// why.
func TestApplyJSON_NamesTheErrorsOfAFailedApply(t *testing.T) {
	binary := fakeTerraform(t, `{"type":"diagnostic","@message":"Error: creating RDS DB Instance","diagnostic":{"severity":"error","summary":"creating RDS DB Instance","detail":"quota exceeded"}}
{"type":"diagnostic","@message":"Warning: deprecated","diagnostic":{"severity":"warning","summary":"deprecated"}}
`, 1)
	var log bytes.Buffer
	err := Terraform{Binary: binary, Dir: t.TempDir(), Stdout: &log, Stderr: io.Discard}.ApplyJSON(t.Context(), func(ApplyEvent) {})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "creating RDS DB Instance")
	assert.NotContains(t, err.Error(), "deprecated")
	assert.Contains(t, log.String(), "Error: creating RDS DB Instance\nquota exceeded\n", "the log says why, not only what")
}

// stateTerraform is a terraform that records each command it is given and
// answers `state list` with state, one address to a line.
func stateTerraform(t *testing.T, state string) (Terraform, func() []string) {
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
	tf, calls := stateTerraform(t, databaseAddress+"\n")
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
	tf, calls := stateTerraform(t, "")
	applied, err := tf.UnprotectDatabase(t.Context())
	require.NoError(t, err)
	assert.False(t, applied)
	assert.Equal(t, []string{"state list " + databaseAddress}, calls())
}

// What a setup already has is read from its state by resource type,
// whichever module holds each resource.
func TestResourceTypesReadsTheState(t *testing.T) {
	tf, calls := stateTerraform(t, databaseAddress+"\nmodule.schemabot.aws_iam_role.task\nmodule.schemabot.data.aws_vpc.selected\naws_s3_object.marker\n")
	require.NoError(t, os.Mkdir(filepath.Join(tf.Dir, ".terraform"), 0o700))
	types, err := tf.ResourceTypes(t.Context())
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"aws_db_instance": true, "aws_iam_role": true, "data.aws_vpc": true, "aws_s3_object": true}, types)
	assert.Equal(t, []string{"state list"}, calls())
}

// A root folder Terraform never set up has nothing yet, and Terraform does
// not run.
func TestResourceTypesOfARootNeverSetUp(t *testing.T) {
	tf, _ := stateTerraform(t, databaseAddress+"\n")
	types, err := tf.ResourceTypes(t.Context())
	require.NoError(t, err)
	assert.Empty(t, types)
	_, err = os.Stat(filepath.Join(tf.Dir, "calls"))
	assert.ErrorIs(t, err, os.ErrNotExist, "terraform ran")
}

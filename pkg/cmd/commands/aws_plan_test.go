package commands

import (
	"bytes"
	"strings"
	"testing"

	"charm.land/lipgloss/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
)

func testAWSPlan() awsCreatePlan {
	return awsCreatePlan{
		Identity: awsIdentity{
			Account:      "123456789012",
			Alias:        "acme-dev",
			ARN:          "arn:aws:sts::123456789012:assumed-role/Admin/alex",
			RegionSource: "from AWS_REGION",
		},
		Setup: awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Region: "us-west-2", Engine: "postgres"}},
		Image: "ghcr.io/block/schemabot:v0.1.91",
		Undo:  "schemabot aws destroy",
	}
}

// Before it asks, create shows which account and region it is about to
// change and where each came from, every resource it creates with its
// size and monthly cost, the total an hour and a month, and how to undo it.
func TestRenderAWSPlan_ShowsTheAccountEveryResourceAndTheCost(t *testing.T) {
	plan := testAWSPlan()
	plan.ConnectsGitHub = true
	text := renderAWSPlan(newAWSStyles(&bytes.Buffer{}), plan)

	for _, want := range []string{
		"SchemaBot  /  create on AWS",
		"Account   1234-5678-9012  acme-dev",
		"as assumed-role/Admin/alex",
		"Region    us-west-2  from AWS_REGION · --region changes it",
		"╭─ Creates ─",
		"+ SchemaBot server     ECS Express, 0.25 vCPU, 512 MiB",
		"+ Load balancer        the server's public HTTPS URL",
		"+ PostgreSQL database  RDS db.t4g.micro, 20 GB",
		"→ GitHub App           you create it in your browser next",
		"$7/mo", "$14/mo", "free",
		"Cost    ≈ $0.07 an hour · ≈ $50 a month",
		"Image   ghcr.io/block/schemabot:v0.1.91",
		"Undo    schemabot aws destroy",
	} {
		assert.Contains(t, text, want)
	}
	assert.NotContains(t, text, "\x1b[", "a stream that is not a color terminal gets plain text")
}

// Every line of the plan box is as wide as its border, so the right edge
// stays straight whatever the rows hold.
func TestRenderAWSPlan_DrawsAStraightBox(t *testing.T) {
	for name, plan := range map[string]awsCreatePlan{
		"create": testAWSPlan(),
		"update with everything": func() awsCreatePlan {
			p := testAWSPlan()
			p.Updating, p.ConnectsGitHub = true, true
			p.Setup.Engine = "mysql"
			p.Image = "ghcr.io/block/schemabot:latest (main, sha256:dd3f507048e5)"
			return p
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			var widths []int
			for line := range strings.SplitSeq(renderAWSPlan(newAWSStyles(&bytes.Buffer{}), plan), "\n") {
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "╭") || strings.HasPrefix(trimmed, "│") || strings.HasPrefix(trimmed, "╰") {
					widths = append(widths, lipgloss.Width(line))
				}
			}
			require.NotEmpty(t, widths)
			for _, w := range widths {
				assert.Equal(t, awsPlanWidth+4, w)
			}
		})
	}
}

// Running create again on a setup that exists says it updates it.
func TestRenderAWSPlan_SaysItUpdatesAnExistingSetup(t *testing.T) {
	plan := testAWSPlan()
	plan.Updating = true
	text := renderAWSPlan(newAWSStyles(&bytes.Buffer{}), plan)
	assert.Contains(t, text, "╭─ Updates schemabot ─")
	assert.Contains(t, text, "~ SchemaBot server")
	assert.Contains(t, awsConsentQuestion(newAWSStyles(&bytes.Buffer{}), plan), "Update it in 1234-5678-9012 (acme-dev), us-west-2?")
}

// Running create again after one failed or was stopped says it finishes
// that setup, rather than updating it.
func TestRenderAWSPlan_SaysItFinishesAnUnfinishedSetup(t *testing.T) {
	plan := testAWSPlan()
	plan.Updating, plan.Resuming = true, true
	text := renderAWSPlan(newAWSStyles(&bytes.Buffer{}), plan)
	assert.Contains(t, text, "╭─ Finishes schemabot ─")
	assert.Contains(t, text, "+ SchemaBot server")
	assert.Contains(t, awsConsentQuestion(newAWSStyles(&bytes.Buffer{}), plan), "Finish it in 1234-5678-9012 (acme-dev), us-west-2?")
}

// A create finishes an unfinished one only when no flag asks for other
// sources, and skips the apply only when that create applied exactly the
// same settings.
func TestAWSCreateFinishesAnUnfinishedCreate(t *testing.T) {
	settings := awsdeploy.Settings{Name: "schemabot", Region: "us-west-2", Engine: "postgres",
		Image: "ghcr.io/block/schemabot@sha256:dd3f507048e5cb9f08ecdc0bbc3dcd54c5128f23d32cc59b1f76e9171379b8c5"}
	applied := &awsSetup{Settings: settings, Unfinished: &awsUnfinished{Applied: true}}
	finished := &awsSetup{Settings: settings}

	assert.True(t, (&AWSCreateCmd{}).resumes(applied))
	assert.False(t, (&AWSCreateCmd{}).resumes(finished), "a finished setup is updated, not finished")
	assert.False(t, (&AWSCreateCmd{}).resumes(nil))
	assert.False(t, (&AWSCreateCmd{Image: "ghcr.io/acme/schemabot:test"}).resumes(applied), "another image is an update")
	assert.False(t, (&AWSCreateCmd{ModuleSource: "../schemabot/terraform/aws"}).resumes(applied), "another module is an update")

	assert.True(t, appliedBefore(applied, settings))
	assert.False(t, appliedBefore(finished, settings), "a finished setup applies again, so create still repairs drift")
	assert.False(t, appliedBefore(&awsSetup{Settings: settings, Unfinished: &awsUnfinished{}}, settings), "the apply had not finished")
	changed := settings
	changed.Image = "ghcr.io/block/schemabot:v0.1.92"
	assert.False(t, appliedBefore(applied, changed), "other settings need the apply")
}

// The note for an image an earlier create picked reads the same as when it
// was first picked.
func TestImageNoteFor(t *testing.T) {
	assert.Equal(t, "ghcr.io/block/schemabot:latest (main, sha256:dd3f507048e5)",
		imageNoteFor("ghcr.io/block/schemabot@sha256:dd3f507048e5cb9f08ecdc0bbc3dcd54c5128f23d32cc59b1f76e9171379b8c5"))
	assert.Equal(t, "ghcr.io/block/schemabot:v0.1.92", imageNoteFor("ghcr.io/block/schemabot:v0.1.92"))
}

// The yes is to one account and region, which the question names.
func TestAWSConsentQuestion_NamesTheAccountAndRegion(t *testing.T) {
	s := newAWSStyles(&bytes.Buffer{})
	assert.Equal(t, "\n  Create it in 1234-5678-9012 (acme-dev), us-west-2?", awsConsentQuestion(s, testAWSPlan()))
	plan := testAWSPlan()
	plan.Identity.Alias = ""
	assert.Equal(t, "\n  Create it in 1234-5678-9012, us-west-2?", awsConsentQuestion(s, plan))
}

func TestAWSIdentityFormatting(t *testing.T) {
	assert.Equal(t, "1234-5678-9012", formatAWSAccount("123456789012"))
	assert.Equal(t, "12345", formatAWSAccount("12345"))
	assert.Equal(t, "assumed-role/Admin/alex", shortARN("arn:aws:sts::123456789012:assumed-role/Admin/alex"))
	assert.Equal(t, "user/alex", shortARN("arn:aws:iam::123456789012:user/alex"))
	assert.Equal(t, "not-an-arn", shortARN("not-an-arn"))
	assert.Equal(t, "$7/mo", monthly(7.2))
	assert.Equal(t, "<$1", monthly(0.5))
}

// The region line says where the region came from, in the order the AWS
// SDK looks.
func TestAWSRegionSource(t *testing.T) {
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_DEFAULT_PROFILE", "")
	assert.Equal(t, "from --region", awsRegionSource("us-east-1"))
	assert.Equal(t, "from AWS profile default", awsRegionSource(""))
	t.Setenv("AWS_DEFAULT_PROFILE", "staging")
	assert.Equal(t, "from AWS profile staging", awsRegionSource(""), "the SDK reads AWS_DEFAULT_PROFILE when AWS_PROFILE is unset")
	t.Setenv("AWS_PROFILE", "sandbox")
	assert.Equal(t, "from AWS profile sandbox", awsRegionSource(""))
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")
	assert.Equal(t, "from AWS_DEFAULT_REGION", awsRegionSource(""))
	t.Setenv("AWS_REGION", "us-west-2")
	assert.Equal(t, "from AWS_REGION", awsRegionSource(""))
}

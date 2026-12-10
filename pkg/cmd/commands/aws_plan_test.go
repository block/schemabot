package commands

import (
	"bytes"
	"strings"
	"testing"

	"charm.land/lipgloss/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/githubmanifest"
	"github.com/block/schemabot/pkg/ui"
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
		"→ GitHub App           you create it in your browser first",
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
			p.Existing, p.ConnectsGitHub = testAWSExisting(), true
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

// testAWSExisting is a setup that has everything create makes, applied
// with testAWSPlan's module and an older image.
func testAWSExisting() *awsExisting {
	return &awsExisting{
		Resources: map[string]bool{
			"aws_ecs_express_gateway_service": true, "aws_db_instance": true,
			"aws_secretsmanager_secret": true, "aws_iam_role": true, "aws_cloudwatch_log_group": true,
		},
		Image:      "ghcr.io/block/schemabot:v0.1.90",
		Seeded:     true,
		CLIProfile: true,
	}
}

// renderPlainAWSPlan is the plan and its question without color.
func renderPlainAWSPlan(plan awsCreatePlan) (box, question string) {
	s := newAWSStyles(&bytes.Buffer{})
	return renderAWSPlan(s, plan), awsConsentQuestion(s, plan)
}

// Running create again on a setup that has everything shows what is set up
// and marks only what the run changes: here the server's image.
func TestRenderAWSPlan_ShowsWhatAnExistingSetupHasAndWhatChanges(t *testing.T) {
	plan := testAWSPlan()
	plan.Setup.Profile = "aws"
	plan.Setup.Image = "ghcr.io/block/schemabot@sha256:dd3f507048e5cb9f08ecdc0bbc3dcd54c5128f23d32cc59b1f76e9171379b8c5"
	plan.Existing = testAWSExisting()
	text, question := renderPlainAWSPlan(plan)
	assert.Contains(t, text, "╭─ Updates schemabot ─")
	assert.Regexp(t, `~ SchemaBot server +new image sha256:dd3f507048e5 +\$7/mo`, text)
	for _, want := range []string{"✓ Load balancer", "✓ PostgreSQL database", "✓ Secrets, IAM roles", "✓ Logs and state", "✓ Shop sample", "✓ CLI profile"} {
		assert.Contains(t, text, want)
	}
	assert.Contains(t, text, "profile aws for this CLI")
	assert.Contains(t, text, "✓ set up  ·  ~ changes")
	assert.Equal(t, "\n  Update schemabot in AWS account 1234-5678-9012 (acme-dev), us-west-2?", question)
}

// A setup whose apply finished but whose later steps did not shows that its
// AWS resources are there and that the shop sample and the CLI profile are
// still missing, and create offers to finish it.
func TestRenderAWSPlan_ShowsWhatAnExistingSetupIsMissing(t *testing.T) {
	plan := testAWSPlan()
	plan.Setup.Profile = "aws"
	plan.Existing = testAWSExisting()
	plan.Existing.Image = plan.Setup.Image
	plan.Existing.Seeded, plan.Existing.CLIProfile = false, false
	delete(plan.Existing.Resources, "aws_cloudwatch_log_group")
	text, question := renderPlainAWSPlan(plan)
	assert.Contains(t, text, "╭─ Finishes schemabot ─")
	assert.Contains(t, text, "✓ SchemaBot server")
	assert.Contains(t, text, "✓ PostgreSQL database")
	assert.Contains(t, text, "+ Logs and state")
	assert.Contains(t, text, "+ Shop sample")
	assert.Contains(t, text, "+ CLI profile")
	assert.Contains(t, text, "✓ set up  ·  + missing")
	assert.NotContains(t, text, "~ ")
	assert.Equal(t, "\n  Finish schemabot in AWS account 1234-5678-9012 (acme-dev), us-west-2?", question)
}

// A setup that has everything, run again with the same module and image,
// changes nothing, and create says it only checks it.
func TestRenderAWSPlan_ChecksASetupThatHasEverything(t *testing.T) {
	plan := testAWSPlan()
	plan.Existing = testAWSExisting()
	plan.Existing.Image = plan.Setup.Image
	plan.Existing.GitHubApp = true
	plan.GitHubApp = "schemabot-alex"
	text, question := renderPlainAWSPlan(plan)
	assert.Contains(t, text, "╭─ Checks schemabot ─")
	assert.Regexp(t, `✓ GitHub App +schemabot-alex, connected`, text)
	assert.NotContains(t, text, "+ ")
	assert.NotContains(t, text, "~ ")
	assert.Equal(t, "\n  Check schemabot in AWS account 1234-5678-9012 (acme-dev), us-west-2?", question)
}

// Another module can change any resource the setup has, so every resource
// that is there is marked as changing.
func TestRenderAWSPlan_MarksEveryResourceWhenTheModuleChanges(t *testing.T) {
	plan := testAWSPlan()
	plan.Setup.ModuleSource = "github.com/block/schemabot//terraform/aws?ref=v0.1.92"
	plan.Existing = testAWSExisting()
	plan.Existing.Image = plan.Setup.Image
	plan.Existing.ModuleSource = "github.com/block/schemabot//terraform/aws?ref=v0.1.91"
	text, _ := renderPlainAWSPlan(plan)
	assert.Contains(t, text, "╭─ Updates schemabot ─")
	for _, want := range []string{"~ SchemaBot server", "~ Load balancer", "~ PostgreSQL database", "~ Secrets, IAM roles", "~ Logs and state", "✓ Shop sample"} {
		assert.Contains(t, text, want)
	}
}

// Running create again after one failed or was stopped says it finishes
// that setup, rather than updating it, even once its apply had finished.
func TestRenderAWSPlan_SaysItFinishesAnUnfinishedSetup(t *testing.T) {
	plan := testAWSPlan()
	plan.Resuming = true
	plan.Existing = testAWSExisting()
	plan.Existing.Image = plan.Setup.Image
	text, question := renderPlainAWSPlan(plan)
	assert.Contains(t, text, "╭─ Finishes schemabot ─")
	assert.Contains(t, text, "✓ SchemaBot server")
	assert.Equal(t, "\n  Finish schemabot in AWS account 1234-5678-9012 (acme-dev), us-west-2?", question)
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

// The yes is to one setup in one account and region, which the question
// names.
func TestAWSConsentQuestion_NamesTheAccountAndRegion(t *testing.T) {
	s := newAWSStyles(&bytes.Buffer{})
	assert.Equal(t, "\n  Create schemabot in AWS account 1234-5678-9012 (acme-dev), us-west-2?", awsConsentQuestion(s, testAWSPlan()))
	plan := testAWSPlan()
	plan.Identity.Alias = ""
	assert.Equal(t, "\n  Create schemabot in AWS account 1234-5678-9012, us-west-2?", awsConsentQuestion(s, plan))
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

// An App created before, named with --github-app or kept from a destroyed
// setup, is listed by its slug instead of the browser step.
func TestRenderAWSPlan_ListsASavedGitHubApp(t *testing.T) {
	plan := testAWSPlan()
	plan.GitHubApp = "schemabot-alex"
	text, _ := renderPlainAWSPlan(plan)
	assert.Regexp(t, `\+ GitHub App +schemabot-alex, saved on this computer +free`, text)
	assert.NotContains(t, text, "in your browser")
}

// --github-app naming another App than the setup runs as marks the App as
// changing.
func TestRenderAWSPlan_MarksAnotherGitHubApp(t *testing.T) {
	plan := testAWSPlan()
	plan.Existing = testAWSExisting()
	plan.Existing.GitHubApp = true
	plan.GitHubApp, plan.GitHubAppChanges = "schemabot-other", true
	text, _ := renderPlainAWSPlan(plan)
	assert.Regexp(t, `~ GitHub App +schemabot-other takes over`, text)
}

// create ends with the two ways on from a setup someone tried: export it to
// run for real, or destroy it. The commands line up so each reads as an
// option.
func TestPrintAWSWaysOn(t *testing.T) {
	var out bytes.Buffer
	printAWSWaysOn(&out, newAWSStyles(&out), "schemabot aws export --name demo", "schemabot aws destroy --name demo")
	assert.Equal(t, "\n"+
		"  Keep it?         schemabot aws export --name demo   hands you its Terraform to run for real\n"+
		"  Done trying it?  schemabot aws destroy --name demo  removes what create made, so nothing keeps billing\n"+
		"  Guide            "+ui.AWSRunForRealDocURL+"\n",
		out.String())
	assert.Equal(t, "schemabot aws export --name demo", awsExportCommand(awsSetupFlags{Name: "demo"}))
}

// A saved App the operator reused lists where its demo pull request goes:
// a new test repository create makes, or the one that still holds the shop
// sample.
func TestRenderAWSPlan_ListsTheTestRepositoryOfAReusedApp(t *testing.T) {
	plan := testAWSPlan()
	plan.GitHubApp = "schemabot-alex"
	plan.NewTestRepo = &githubmanifest.Saved{App: githubmanifest.App{Slug: "schemabot-alex"}}
	text, _ := renderPlainAWSPlan(plan)
	assert.Regexp(t, `\+ Test repository +a new one with the shop sample +free`, text)

	plan.NewTestRepo = nil
	plan.Setup.Demo = &awsDemo{Repo: "alex/schemabot-test", AppSlug: "schemabot-alex"}
	text, _ = renderPlainAWSPlan(plan)
	assert.Regexp(t, `Test repository +alex/schemabot-test`, text)
	assert.NotContains(t, text, "a new one")
}

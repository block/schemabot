//go:build awsdemo

package commands

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/block/schemabot/pkg/awsdeploy"
)

// TestAWSCreateDemo drives the screens of `schemabot aws create` for the
// guide's animation: the sign-in check, the costed plan, the consent prompt,
// the step list and the closing message. The views are the production ones;
// the account, the URL and Terraform's events are fictional, and nothing
// reaches AWS. Times are compressed, so a step that takes minutes on AWS
// takes seconds here.
//
// scripts/render-aws-create-demo.sh builds this into a binary and records it
// in a terminal, where the wizard reads its keys from the keyboard. It exits the
// process when it is done, so the recording ends on the CLI's own output
// rather than on the test runner's.
func TestAWSCreateDemo(t *testing.T) {
	out := os.Stdout
	style := newAWSStyles(out)
	ctx := t.Context()

	whoAmI := func() (awsIdentity, error) {
		time.Sleep(1500 * time.Millisecond)
		return awsIdentity{
			Config:       aws.Config{Region: "us-west-2"},
			Account:      "123456789012",
			Alias:        "acme-dev",
			ARN:          "arn:aws:sts::123456789012:assumed-role/Admin/alex",
			RegionSource: "from AWS profile default",
		}, nil
	}
	prepare := func(identity awsIdentity, engine string) (awsCreatePlan, *awsCheckout, error) {
		time.Sleep(600 * time.Millisecond)
		return awsCreatePlan{
			Identity: identity,
			Setup:    awsSetup{Settings: awsdeploy.Settings{Name: "schemabot", Region: "us-west-2", Engine: engine}, Profile: awsProfileName},
			Image:    "ghcr.io/block/schemabot:v0.1.92",
			Undo:     "schemabot aws destroy",
			// A fresh run at a terminal connects a GitHub App, so the plan
			// lists it.
			ConnectsGitHub: true,
		}, nil, nil
	}
	if _, _, err := runAWSCreateWizard(ctx, awsWizardInput{whoAmI: whoAmI, prepare: prepare}); err != nil {
		t.Fatalf("run the wizard: %v", err)
	}

	steps := []awsStep{
		{Title: "Prepare Terraform", Run: func(ctx context.Context, r awsStepReport) error {
			time.Sleep(1500 * time.Millisecond)
			r.Note("created the state bucket")
			return nil
		}},
		{Title: "Create SchemaBot and its database", Hint: "the database takes about ten minutes", Run: demoAWSApply},
		{Title: "Load the shop sample", Run: func(ctx context.Context, r awsStepReport) error {
			time.Sleep(1800 * time.Millisecond)
			return nil
		}},
		{Title: "Connect this CLI", Run: func(ctx context.Context, r awsStepReport) error {
			time.Sleep(500 * time.Millisecond)
			r.Note("profile " + awsProfileName)
			return nil
		}},
		{Title: "Wait for SchemaBot to answer", Run: func(ctx context.Context, r awsStepReport) error {
			time.Sleep(1500 * time.Millisecond)
			return nil
		}},
	}
	if err := runAWSSteps(ctx, out, "/Users/alex/.schemabot/aws/schemabot/create.log", steps); err != nil {
		t.Fatalf("run the steps: %v", err)
	}
	printAWSRunning(out, style, "https://sb-4f2a9c.ecs.us-west-2.on.aws", awsProfileName, true)
	_, _ = fmt.Fprintln(out)
	os.Exit(0)
}

// demoAWSApply feeds the step's tracker the events `terraform apply -json`
// sends while it creates the setup: quick resources first, then the
// database, which takes longest, alongside the server.
func demoAWSApply(ctx context.Context, r awsStepReport) error {
	tracker := newAWSApplyTracker("postgres", r)
	tracker.on(awsdeploy.ApplyEvent{Type: "change_summary", Planned: 30})
	quick := []string{
		"random_password", "aws_secretsmanager_secret", "aws_secretsmanager_secret_version",
		"aws_iam_role", "aws_iam_role_policy", "aws_iam_role", "aws_iam_role_policy_attachment",
		"aws_cloudwatch_log_group", "aws_security_group", "aws_vpc_security_group_ingress_rule",
		"aws_vpc_security_group_egress_rule", "aws_db_subnet_group", "aws_db_parameter_group",
		"aws_ecs_cluster", "aws_iam_role", "aws_secretsmanager_secret", "aws_secretsmanager_secret_version",
		"aws_iam_role_policy",
	}
	for i, kind := range quick {
		address := fmt.Sprintf("module.schemabot.%s.r%d", kind, i)
		tracker.on(awsdeploy.ApplyEvent{Type: "apply_start", Address: address, ResourceType: kind, Action: "create"})
		time.Sleep(180 * time.Millisecond)
		tracker.on(awsdeploy.ApplyEvent{Type: "apply_complete", Address: address, ResourceType: kind, Action: "create"})
	}
	database := "module.schemabot.aws_db_instance.database"
	tracker.on(awsdeploy.ApplyEvent{Type: "apply_start", Address: database, ResourceType: "aws_db_instance", Action: "create"})
	time.Sleep(4 * time.Second)
	rest := []string{
		"aws_secretsmanager_secret_version", "aws_iam_role_policy", "aws_secretsmanager_secret_version",
		"aws_cloudwatch_log_group", "aws_iam_role_policy", "aws_secretsmanager_secret_version",
		"aws_iam_role_policy", "aws_ecs_express_gateway_service", "aws_vpc_security_group_ingress_rule",
		"aws_iam_role_policy", "aws_secretsmanager_secret_version",
	}
	tracker.on(awsdeploy.ApplyEvent{Type: "apply_complete", Address: database, ResourceType: "aws_db_instance", Action: "create"})
	for i, kind := range rest {
		address := fmt.Sprintf("module.schemabot.%s.s%d", kind, i)
		tracker.on(awsdeploy.ApplyEvent{Type: "apply_start", Address: address, ResourceType: kind, Action: "create"})
		wait := 220 * time.Millisecond
		if kind == "aws_ecs_express_gateway_service" {
			wait = 2500 * time.Millisecond
		}
		time.Sleep(wait)
		tracker.on(awsdeploy.ApplyEvent{Type: "apply_complete", Address: address, ResourceType: kind, Action: "create"})
	}
	return ctx.Err()
}

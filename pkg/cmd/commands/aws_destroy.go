package commands

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/ui"
)

// AWSDestroyCmd deletes a setup.
type AWSDestroyCmd struct {
	awsSetupFlags
	awsProfileFlags
	Yes bool `short:"y" help:"Delete without asking to type the name"`
}

func (cmd *AWSDestroyCmd) Run(ctx context.Context) error {
	out := os.Stdout
	style := newAWSStyles(out)
	dir, setup, release, err := loadLockedAWSSetup(cmd.Name)
	if err != nil {
		return err
	}
	defer release()
	if err := setup.refuseExported("destroy"); err != nil {
		return err
	}
	terraform, err := awsdeploy.FindTerraform(ctx)
	if err != nil {
		return err
	}
	if err := applyAWSProfile(cmd.AWSProfile, setup.AWSProfile); err != nil {
		return err
	}
	identity, err := signInAWS(ctx, setup.Region, os.Stdin, out)
	if err != nil {
		return err
	}
	if err := setup.refuseOtherAccount(identity.Account); err != nil {
		return err
	}
	_, _ = fmt.Fprint(out, renderAWSDestroyPlan(style, setup, identity))
	if !cmd.Yes {
		if !ui.IsTerminal(os.Stdin) {
			return fmt.Errorf("pass --yes to delete %s without a terminal", setup.Name)
		}
		_, _ = fmt.Fprintf(out, "\n  %s ", style.bold.Render("Type "+setup.Name+" to delete it:"))
		answer, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if err != nil && answer == "" {
			return fmt.Errorf("read the confirmation: %w", err)
		}
		if strings.TrimSpace(answer) != setup.Name {
			_, _ = fmt.Fprintf(out, "\n  %s\n", style.faint.Render("Nothing was deleted."))
			return nil
		}
	}

	logPath := filepath.Join(dir, "destroy.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("open the log %s: %w", logPath, err)
	}
	defer utils.CloseAndLog(logFile)
	tf := awsdeploy.Terraform{Binary: terraform, Dir: dir, Stdout: logFile, Stderr: logFile}
	var outputs awsdeploy.Outputs
	var outputsErr error
	steps := []awsStep{
		{
			Title: "Prepare Terraform",
			Run: func(ctx context.Context, r awsStepReport) error {
				// Deletion protection comes off the server in an apply of
				// the server alone, so the destroy that follows can delete
				// it. A destroy that stops part way leaves some of the
				// setup deleted, so a create after it has to apply again
				// rather than finish from the unfinished create's record.
				setup.DeletionProtection = false
				setup.Unfinished = nil
				if err := awsdeploy.WriteRoot(dir, setup.Settings); err != nil {
					return err
				}
				if err := writeAWSSetup(dir, setup); err != nil {
					return err
				}
				if err := tf.Init(ctx); err != nil {
					return err
				}
				outputs, outputsErr = tf.Outputs(ctx)
				if outputsErr != nil && !errors.Is(outputsErr, awsdeploy.ErrNoOutputs) {
					return outputsErr
				}
				return nil
			},
		},
		{
			Title: "Turn off deletion protection",
			Run: func(ctx context.Context, r awsStepReport) error {
				unprotected, err := tf.UnprotectDatabase(ctx)
				if err != nil {
					return err
				}
				if !unprotected {
					r.Note("no database to protect")
				}
				return nil
			},
		},
		{
			Title:  "Delete SchemaBot and its database",
			Hint:   "the database takes several minutes",
			Tracks: true,
			Run: func(ctx context.Context, r awsStepReport) error {
				return tf.DestroyJSON(ctx, newAWSApplyTracker(setup.Engine, r).on)
			},
		},
		{
			Title: "Disconnect this CLI",
			Run: func(ctx context.Context, r awsStepReport) error {
				if err := awsdeploy.ClearSeeded(ctx, s3.NewFromConfig(identity.Config), setup.Bucket, setup.Name); err != nil {
					return err
				}
				if outputsErr != nil {
					slog.Info("aws destroy has no server URL to match a CLI profile against", "name", setup.Name, "region", setup.Region, "profile", setup.Profile)
					r.Note("no profile to remove")
					return nil
				}
				if err := removeAWSProfile(ctx, setup.Profile, outputs.URL); err != nil {
					return err
				}
				r.Note("removed profile " + setup.Profile)
				return nil
			},
		},
	}
	undo := cliname.Name() + " aws destroy" + cmd.nameFlag()
	if err := runAWSSteps(ctx, out, logPath, steps); err != nil {
		if errors.Is(err, errAWSStepsStopped) {
			slog.Info("aws destroy stopped with ctrl+c", "name", setup.Name, "region", setup.Region, "account", identity.Account, "error", err)
			_, _ = fmt.Fprintf(out, "\n  %s %s\n", style.strong(style.amber).Render("Stopped."), "Part of the setup may be deleted already.")
			printAWSDestroyResume(out, style, undo, logPath)
			return nil
		}
		_, _ = fmt.Fprintln(out)
		printAWSDestroyResume(out, style, undo, logPath)
		return err
	}
	setup.Destroyed = true
	if err := writeAWSSetup(dir, setup); err != nil {
		return err
	}
	printAWSDestroyed(out, style, setup)
	return nil
}

// renderAWSDestroyPlan draws the account check and the box of what destroy
// deletes and what it leaves.
func renderAWSDestroyPlan(s awsStyles, setup awsSetup, identity awsIdentity) string {
	var b strings.Builder
	b.WriteString("\n  " + s.heading("delete from AWS") + "\n\n")
	account := s.bold.Render(formatAWSAccount(identity.Account))
	if identity.Alias != "" {
		account += "  " + identity.Alias
	}
	check := s.green.Render("✓")
	_, _ = fmt.Fprintf(&b, "  %s %-9s %s\n", check, "Account", account)
	_, _ = fmt.Fprintf(&b, "    %-9s %s\n", "", s.faint.Render("as "+shortARN(identity.ARN)))
	_, _ = fmt.Fprintf(&b, "  %s %-9s %s\n\n", check, "Region", s.bold.Render(setup.Region))

	gone := s.red.Render("−")
	kept := s.green.Render("✓")
	row := func(sign, name, detail string) string {
		return fmt.Sprintf("%s %s %s", sign, s.strong(s.sky).Render(padRight(name, 20)), s.faint.Render(detail))
	}
	body := []string{
		"",
		row(gone, "SchemaBot server", "ECS Express and its load balancer"),
		row(gone, engineTitle(setup.Engine)+" database", "SchemaBot's state and the shop sample"),
		row(gone, "Secrets, IAM roles", "config, database password, API token"),
		row(gone, "Logs", "CloudWatch logs"),
		row(gone, "CLI profile", setup.Profile),
		"",
		row(kept, "State bucket", "the history of every change"),
	}
	if setup.GitHub != nil {
		body = append(body, row(kept, "GitHub App", gitHubAppSlug(setup.GitHub)+" and its test repository"))
	}
	costs := awsdeploy.EstimateCost()
	total := awsdeploy.TotalHourly(costs)
	body = append(body, "",
		fmt.Sprintf("%s %s", s.faint.Render(padRight("Saves", 7)), s.strong(s.amber).Render(fmt.Sprintf("≈ $%.0f a month", total*awsdeploy.HoursPerMonth))),
		fmt.Sprintf("%s %s", s.faint.Render(padRight("Data", 7)), s.strong(s.red).Render("no snapshot is kept: it is gone for good")),
		"",
	)
	b.WriteString(drawBox(s, "Deletes "+setup.Name, body, awsPlanWidth))
	return b.String()
}

// printAWSDestroyResume says that running destroy again finishes the job,
// and where its log is.
func printAWSDestroyResume(out io.Writer, style awsStyles, undo, logPath string) {
	_, _ = fmt.Fprintf(out, "  %s %s %s\n", style.faint.Render("Run"), style.pink.Render(undo), style.faint.Render("again to delete the rest."))
	_, _ = fmt.Fprintf(out, "  %s %s\n", style.faint.Render("The full log is in"), logPath)
}

// printAWSDestroyed says the setup is gone, and what is left of it.
func printAWSDestroyed(out io.Writer, style awsStyles, setup awsSetup) {
	_, _ = fmt.Fprintf(out, "\n  %s %s\n", style.green.Render("✓"), style.bold.Render("Deleted "+setup.Name))
	_, _ = fmt.Fprintf(out, "    %s\n", style.faint.Render("The state bucket "+setup.Bucket+" stays, with the history of every change."))
	if setup.GitHub != nil {
		_, _ = fmt.Fprintf(out, "    %s\n", style.faint.Render("The GitHub App "+gitHubAppLabel(setup.GitHub)+" and its test repository stay on GitHub;"))
		_, _ = fmt.Fprintf(out, "    %s %s %s\n", style.faint.Render("a later"), style.pink.Render(cliname.Name()+" aws create"), style.faint.Render("points the App at the new server."))
	}
	_, _ = fmt.Fprintln(out)
}

package commands

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/awsdeploy"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/filelock"
	"github.com/block/schemabot/pkg/githubmanifest"
	"github.com/block/schemabot/pkg/ui"
)

// AWSCmd runs SchemaBot on the user's own AWS account.
type AWSCmd struct {
	Create  AWSCreateCmd  `cmd:"" help:"Run SchemaBot on your AWS account, with a sample database to try it on" group:"commands"`
	Status  AWSStatusCmd  `cmd:"" help:"Show the SchemaBot that aws create made, and whether it answers" group:"commands"`
	Destroy AWSDestroyCmd `cmd:"" help:"Delete the SchemaBot that aws create made, its database included" group:"commands"`
	Export  AWSExportCmd  `cmd:"" help:"Hand the Terraform for the SchemaBot that aws create made over to you, to run it for real" group:"commands"`
}

// awsSetupFlags name one setup and where it runs.
type awsSetupFlags struct {
	Name   string `help:"Name of the service and the prefix of every AWS resource" default:"schemabot"`
	Region string `help:"AWS region (default: AWS_REGION or your AWS config)"`
}

// AWSCreateCmd creates or updates a setup.
type AWSCreateCmd struct {
	awsSetupFlags
	awsProfileFlags
	Type string `help:"Database for SchemaBot's state and the shop sample: mysql or postgres" enum:",mysql,postgres" default:""`
	Yes  bool   `short:"y" help:"Create without asking to confirm"`
	// NoGitHub skips connecting a GitHub App, which needs a browser.
	NoGitHub bool `name:"no-github" help:"Skip creating a GitHub App and the demo pull request" xor:"github"`
	// GitHubApp runs SchemaBot as an App create-app saved before, instead
	// of creating one in the browser.
	GitHubApp string `name:"github-app" help:"Run SchemaBot as a GitHub App you created before: its slug, or the folder holding its credentials" xor:"github"`

	// ModuleSource and Image replace the release's module and image, for
	// testing a build of SchemaBot itself.
	ModuleSource string `name:"module-source" hidden:"" help:"Terraform module source to use instead of the release's"`
	Image        string `hidden:"" help:"Container image to use instead of the release's"`
}

// awsProfileName is the CLI profile a setup's endpoint and token go in,
// unless --profile names another.
const awsProfileName = "aws"

// awsSetup is what a create recorded about a setup, so status and destroy
// work on the same one.
type awsSetup struct {
	awsdeploy.Settings
	Profile string `json:"profile"`
	// AWSProfile is the AWS profile create signed in with, so status and
	// destroy sign in to the same account without being told. It is empty
	// when the credentials came from the environment or the SDK's default.
	AWSProfile string `json:"aws_profile,omitempty"`
	// Demo is a demo pull request create has yet to finish. It is recorded
	// before the steps that can fail, so a later create picks the demo up
	// where it stopped.
	Demo *awsDemo `json:"demo,omitempty"`
	// ExportedTo is the folder export copied the Terraform to. From then on
	// Terraform runs there, and the CLI no longer changes the setup.
	ExportedTo string `json:"exported_to,omitempty"`
	// Destroyed is true once a destroy deleted everything the setup had, so
	// the name can be created again anywhere and with either database.
	Destroyed bool `json:"destroyed,omitempty"`
	// Unfinished is a create that failed or was stopped before its steps
	// finished. The next create finishes it from the same sources and skips
	// what already ran, instead of starting over.
	Unfinished *awsUnfinished `json:"unfinished,omitempty"`
}

// awsUnfinished is what an unfinished create got done.
type awsUnfinished struct {
	// Applied is true once Terraform applied the setup's settings, so a
	// create that finishes it reads the outputs instead of applying again.
	Applied bool `json:"applied,omitempty"`
}

// resumes reports whether create finishes the unfinished create previous
// recorded: one was recorded, and no flag asks for other sources.
func (cmd *AWSCreateCmd) resumes(previous *awsSetup) bool {
	return previous != nil && previous.Unfinished != nil && cmd.Image == "" && cmd.ModuleSource == ""
}

// appliedBefore reports whether an unfinished create already applied
// exactly these settings, so finishing it does not need Terraform again.
func appliedBefore(previous *awsSetup, settings awsdeploy.Settings) bool {
	return previous != nil && previous.Unfinished != nil && previous.Unfinished.Applied && reflect.DeepEqual(previous.Settings, settings)
}

// refuseExported stops a command that would change a setup someone now runs
// from their own Terraform folder: it would undo their changes.
func (s awsSetup) refuseExported(command string) error {
	if s.ExportedTo == "" {
		return nil
	}
	return fmt.Errorf("%s was exported to %s and is managed there now; run Terraform in that folder instead of `%s aws %s`", s.Name, s.ExportedTo, cliname.Name(), command)
}

// liveAWSSetup is the setup a create builds on: the recorded one, unless a
// destroy deleted it.
func liveAWSSetup(previous *awsSetup) *awsSetup {
	if previous == nil || previous.Destroyed {
		return nil
	}
	return previous
}

// refuseMove refuses to point an existing setup at another account or
// region. Its Terraform state is in a bucket named for its own account and
// region, so a create with other credentials would start a second setup
// under the same name and leave status and destroy reading the wrong one.
func (s awsSetup) refuseMove(account, region string) error {
	if s.Region != region {
		return fmt.Errorf("%s is in %s, not %s; pass --region %s, or use another --name", s.Name, s.Region, region, s.Region)
	}
	if s.Bucket != awsdeploy.StateBucketName(account, region) {
		return fmt.Errorf("%s keeps its state in %s, in another AWS account than %s; %s, or use another --name", s.Name, s.Bucket, account, s.signInHint())
	}
	return nil
}

// refuseOtherAccount stops status and destroy signed in to another account
// than the setup's: its state is in a bucket named for its account.
func (s awsSetup) refuseOtherAccount(account string) error {
	if s.Bucket == awsdeploy.StateBucketName(account, s.Region) {
		return nil
	}
	return fmt.Errorf("%s is in another AWS account than %s, the one you are signed in to; %s", s.Name, formatAWSAccount(account), s.signInHint())
}

// signInHint says how to sign in to the setup's account: with the profile
// create used, when it recorded one.
func (s awsSetup) signInHint() string {
	if s.AWSProfile != "" {
		return "pass --aws-profile " + s.AWSProfile
	}
	return "sign in to the account that created it"
}

func (cmd *AWSCreateCmd) Run(ctx context.Context, g *Globals) error {
	out := os.Stdout
	style := newAWSStyles(out)
	// Checking Terraform runs it, which takes a moment, so it runs while
	// the wizard draws and asks; the plan waits for it.
	findTerraform := sync.OnceValues(func() (string, error) { return awsdeploy.FindTerraform(ctx) })
	// Its error reaches the operator from the plan, which calls it again.
	go func() { _, _ = findTerraform() }()
	dir, err := awsSetupDir(cmd.Name)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	unlock, err := lockAWSSetup(dir, cmd.Name)
	if err != nil {
		return err
	}
	defer unlock()
	recorded, err := readAWSSetup(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if recorded != nil {
		if err := recorded.refuseExported("create"); err != nil {
			return err
		}
	}
	previous := liveAWSSetup(recorded)
	prepare := func(identity awsIdentity, engine string, github awsGitHubChoice) (awsCreatePlan, error) {
		if previous != nil {
			if err := previous.refuseMove(identity.Account, identity.Config.Region); err != nil {
				return awsCreatePlan{}, err
			}
		}
		terraform, err := findTerraform()
		if err != nil {
			return awsCreatePlan{}, err
		}
		return cmd.plan(ctx, g, dir, terraform, recorded, previous, identity, engine, github)
	}

	var plan awsCreatePlan
	asks := awsCanAsk(os.Stdin, out) && !cmd.Yes
	var recordedProfile string
	if recorded != nil {
		recordedProfile = recorded.AWSProfile
	}
	choose, err := cmd.settleProfile(recordedProfile, asks)
	if err != nil {
		return err
	}
	if asks {
		engine, engineSource, err := cmd.fixedEngine(previous)
		if err != nil {
			return err
		}
		savedApp, err := cmd.offeredGitHubApp(ctx, recorded, previous)
		if err != nil {
			return err
		}
		plan, err = runAWSCreateWizard(ctx, awsWizardInput{
			whoAmI:        func() (awsIdentity, error) { return awsWhoAmI(ctx, cmd.Region) },
			prepare:       prepare,
			engine:        engine,
			engineSource:  engineSource,
			chooseProfile: choose,
			savedApp:      savedApp,
			checkApp: func(saved githubmanifest.Saved, engine string) (awsAppCheck, error) {
				return checkSavedApp(ctx, githubAPIURL, runGH, saved, engine)
			},
		})
		if errors.Is(err, errAWSCreateCancelled) {
			slog.Debug("create cancelled in the wizard; nothing was created")
			return nil
		}
		if err != nil {
			return err
		}
	} else {
		identity, err := signInAWS(ctx, cmd.Region, os.Stdin, out)
		if err != nil {
			return err
		}
		engine, err := cmd.engine(previous)
		if err != nil {
			return err
		}
		plan, err = prepare(identity, engine, awsGitHubChoice{})
		if err != nil {
			return err
		}
		_, _ = fmt.Fprint(out, renderAWSPlan(style, plan))
		if !cmd.Yes {
			ok, err := confirm(os.Stdin, out, awsConsentQuestion(style, plan))
			if err != nil {
				return err
			}
			if !ok {
				_, _ = fmt.Fprintln(out, "\nCancelled. Nothing was created.")
				return nil
			}
		}
	}
	setup := plan.Setup
	cfg := plan.Identity.Config

	// The GitHub App comes first, before anything in AWS: the one apply then
	// starts SchemaBot with it, and the rest runs without anyone at the
	// browser.
	var newApp *githubmanifest.Saved
	// githubLater says what to do before a later create connects GitHub or
	// finishes the demo pull request; empty when nothing waits on it.
	var githubLater string
	switch {
	case plan.ConnectsGitHub:
		ready, missing := githubReady(ctx, exec.LookPath)
		if !ready {
			slog.Info("aws create leaves GitHub for later", "name", setup.Name, "region", setup.Region, "missing", missing)
			githubLater = "To connect GitHub, " + missing
			break
		}
		printAWSConnectGitHubNext(out, style)
		saved, err := createGitHubApp(ctx, out, style, &setup)
		if err != nil {
			return fmt.Errorf("create the GitHub App; nothing was created in AWS: %w", err)
		}
		newApp = &saved
	case plan.NewTestRepo != nil:
		// The demo pull request for an App the operator reused goes in a
		// new test repository, made before anything in AWS like a new App.
		repo, err := createTestRepoForApp(ctx, runGH, githubAPIURL, *plan.NewTestRepo, setup.Engine, out)
		if err != nil {
			return fmt.Errorf("create the test repository; nothing was created in AWS: %w", err)
		}
		setup.Demo = &awsDemo{Repo: repo, AppSlug: plan.NewTestRepo.App.Slug}
	case setup.Demo != nil:
		// An earlier create connected the App but stopped before SchemaBot
		// planned the demo pull request.
		if ready, missing := githubReady(ctx, exec.LookPath); !ready {
			slog.Info("aws create leaves the demo pull request for later", "name", setup.Name, "region", setup.Region, "missing", missing)
			githubLater = "To finish the demo pull request, " + missing
		}
	}

	logPath := filepath.Join(dir, "create.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("open the log %s: %w", logPath, err)
	}
	defer utils.CloseAndLog(logFile)
	s3Client := s3.NewFromConfig(cfg)
	terraform, err := findTerraform()
	if err != nil {
		return err
	}
	tf := awsdeploy.Terraform{Binary: terraform, Dir: dir, Stdout: logFile, Stderr: logFile}
	var outputs awsdeploy.Outputs
	var madeDefault bool
	var steps []awsStep
	skipApply := appliedBefore(previous, setup.Settings)
	// Creating the database is the long wait; a setup that has one only
	// updates SchemaBot around it.
	applyTitle, applyHint := "Create SchemaBot and its database", "the database takes about ten minutes"
	if plan.Existing != nil && plan.Existing.has("aws_db_instance") {
		applyTitle, applyHint = "Update SchemaBot", ""
	}
	setup.Unfinished = &awsUnfinished{Applied: skipApply}
	steps = append(steps,
		awsStep{
			Title: "Prepare Terraform",
			Run: func(ctx context.Context, r awsStepReport) error {
				created, err := awsdeploy.EnsureStateBucket(ctx, s3Client, setup.Bucket, setup.Region)
				if err != nil {
					return err
				}
				if created {
					r.Note("created the state bucket")
				}
				if err := awsdeploy.WriteRoot(dir, setup.Settings); err != nil {
					return err
				}
				if err := writeAWSSetup(dir, setup); err != nil {
					return err
				}
				return tf.Init(ctx)
			},
		},
		awsStep{
			Title:  applyTitle,
			Hint:   applyHint,
			Tracks: !skipApply,
			Run: func(ctx context.Context, r awsStepReport) error {
				if skipApply {
					slog.Info("aws create skips the apply an unfinished create already ran", "name", setup.Name, "region", setup.Region, "account", plan.Identity.Account)
					r.Note("done before")
				} else if err := tf.ApplyJSON(ctx, newAWSApplyTracker(setup.Engine, r).on); err != nil {
					return err
				}
				created, err := tf.Outputs(ctx)
				if err != nil {
					return err
				}
				outputs = created
				setup.Unfinished.Applied = true
				return writeAWSSetup(dir, setup)
			},
		},
		awsStep{
			Title: "Load the shop sample",
			Run: func(ctx context.Context, r awsStepReport) error {
				seeded, err := awsdeploy.Seeded(ctx, s3Client, setup.Bucket, setup.Name)
				if err != nil {
					return err
				}
				if seeded {
					r.Note("already there")
					return nil
				}
				if err := awsdeploy.RunSeed(ctx, ecs.NewFromConfig(cfg), outputs); err != nil {
					return err
				}
				return awsdeploy.MarkSeeded(ctx, s3Client, setup.Bucket, setup.Name)
			},
		},
		awsStep{
			Title: "Connect this CLI",
			Run: func(ctx context.Context, r awsStepReport) error {
				token, err := awsdeploy.APIToken(ctx, secretsmanager.NewFromConfig(cfg), outputs.APITokensSecretARN, "cli")
				if err != nil {
					return err
				}
				madeDefault, err = saveAWSProfile(ctx, setup.Profile, outputs.URL, token)
				if err != nil {
					return err
				}
				r.Note("profile " + setup.Profile)
				return nil
			},
		},
		awsStep{
			Title: "Wait for SchemaBot to answer",
			Run: func(ctx context.Context, _ awsStepReport) error {
				healthCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
				defer cancel()
				if err := awsdeploy.WaitHealthy(healthCtx, http.DefaultClient, outputs.URL); err != nil {
					return fmt.Errorf("SchemaBot was created but does not answer yet; check its logs in %s: %w", outputs.LogGroup, err)
				}
				return nil
			},
		},
	)
	if setup.GitHub != nil {
		steps = append(steps, pointGitHubAppStep(&setup, &outputs))
	}
	var demo demoResult
	runsDemo := setup.Demo != nil && githubLater == ""
	if runsDemo {
		steps = append(steps, demoSteps(runGH, &setup, dir, &demo)...)
	}
	if err := runAWSSteps(ctx, out, logPath, steps); err != nil {
		if errors.Is(err, errAWSStepsStopped) {
			slog.Info("aws create stopped with ctrl+c", "name", setup.Name, "region", setup.Region, "account", plan.Identity.Account, "error", err)
			printAWSStopped(out, style, cmd.rerunCommand(), plan.Undo, logPath)
			return nil
		}
		printAWSFailed(out, style, cmd.rerunCommand(), plan.Undo, logPath)
		return err
	}
	setup.Unfinished = nil
	if err := writeAWSSetup(dir, setup); err != nil {
		return err
	}

	// With a demo pull request, create ends on it alone: the pull request,
	// how to apply it, and the guide, which covers the server and the CLI
	// too.
	showsDemo := demo.URL != ""
	if !showsDemo {
		printAWSRunning(out, style, outputs.URL, setup.Profile, madeDefault)
	}
	switch {
	case newApp != nil:
		printNewGitHubApp(out, style, *newApp, demo, outputs.LogGroup)
	case runsDemo:
		printDemoResult(out, style, demo, outputs.LogGroup)
	case githubLater != "":
		_, _ = fmt.Fprintf(out, "\n%s and run `%s` again.\n", githubLater, cmd.rerunCommand())
	case setup.GitHub != nil:
		printGitHubConnected(out, style, plan.GitHubApp)
	default:
		_, _ = fmt.Fprintf(out, "\n  %s\n    %s\n", "Webhook URL for a GitHub App", style.blue.Render(outputs.WebhookURL))
	}
	printAWSWaysOn(out, style, awsExportCommand(cmd.awsSetupFlags), plan.Undo)
	if !showsDemo {
		_, _ = fmt.Fprintf(out, "  %s\n", style.faint.Render("Terraform folder: "+dir))
	}
	return nil
}

// awsDeployGuide is the guide to running SchemaBot on AWS for real: your
// own network, storage, databases, GitHub App and production.
const awsDeployGuide = "https://github.com/block/schemabot/blob/main/docs/deploy-aws.md"

// printAWSWaysOn ends create with the two ways on from a setup someone
// tried: export it to run for real, or destroy it so nothing keeps billing,
// and the guide to running it for real.
func printAWSWaysOn(out io.Writer, style awsStyles, export, destroy string) {
	width := max(len(export), len(destroy))
	line := func(label, command, does string) {
		_, _ = fmt.Fprintf(out, "  %s  %s  %s\n", style.faint.Render(fmt.Sprintf("%-15s", label)), style.pink.Render(fmt.Sprintf("%-*s", width, command)), style.faint.Render(does))
	}
	_, _ = fmt.Fprintln(out)
	line("Keep it?", export, "hands you its Terraform to run for real")
	line("Done trying it?", destroy, "removes what create made, so nothing keeps billing")
	_, _ = fmt.Fprintf(out, "  %s  %s\n", style.faint.Render(fmt.Sprintf("%-15s", "Guide")), style.blue.Render(awsDeployGuide))
}

// printAWSConnectGitHubNext says what connecting GitHub does before the
// browser opens for it, and that nothing after it needs the browser.
func printAWSConnectGitHubNext(out io.Writer, style awsStyles) {
	_, _ = fmt.Fprintf(out, "\n  %s\n    %s\n    %s\n\n", style.bold.Render("First: create the GitHub App"),
		style.faint.Render("Your browser opens to create the App SchemaBot comments as."),
		style.faint.Render("Then create builds SchemaBot and opens a demo pull request on its own."))
}

// printAWSRunning says where SchemaBot runs, which CLI profile reaches it,
// and the first command to try.
func printAWSRunning(out io.Writer, style awsStyles, url, profile string, madeDefault bool) {
	profileFlag := " --profile " + profile
	if madeDefault {
		profileFlag = ""
	}
	_, _ = fmt.Fprintf(out, "\n  %s %s  %s\n", style.green.Render("✓"), style.bold.Render("SchemaBot is running"), style.blue.Render(url))
	profileNote := fmt.Sprintf("The CLI profile %q holds its URL and an API token", profile)
	if madeDefault {
		profileNote += ", and is your default profile"
	}
	_, _ = fmt.Fprintf(out, "    %s\n\n  Try it\n    %s\n", style.faint.Render(profileNote+"."), style.pink.Render(cliname.Name()+" databases"+profileFlag))
}

// printAWSStopped tells the operator who stopped create with ctrl+c what
// is left and the two ways on: run create again to finish, or destroy to
// remove what it made.
func printAWSStopped(out io.Writer, style awsStyles, rerun, undo, logPath string) {
	_, _ = fmt.Fprintf(out, "\n  %s %s\n", style.strong(style.amber).Render("Stopped."), "Anything create made so far stays in your AWS account.")
	printAWSResume(out, style, rerun, undo, logPath)
}

// printAWSFailed says how to finish a create whose step failed: the error
// itself follows, from the command's caller.
func printAWSFailed(out io.Writer, style awsStyles, rerun, undo, logPath string) {
	_, _ = fmt.Fprintln(out)
	printAWSResume(out, style, rerun, undo, logPath)
}

// printAWSResume says that running create again finishes from where it
// stopped, and how to remove what it made instead.
func printAWSResume(out io.Writer, style awsStyles, rerun, undo, logPath string) {
	_, _ = fmt.Fprintf(out, "  %s %s %s %s\n", style.faint.Render("Run"), style.pink.Render(rerun), style.faint.Render("again to finish from where it stopped, or"), style.pink.Render(undo)+style.faint.Render(" to remove it."))
	_, _ = fmt.Fprintf(out, "  %s %s\n", style.faint.Render("The full log is in"), logPath)
}

// sources picks the module and image the setup runs, and never builds
// either. A release uses its own tag for both, and any other build runs the
// newest image of main, pinned by its digest so that each create rolls the
// service to the build that is newest then. Run inside a SchemaBot
// checkout, a build that is not a release uses the module beside it, which
// Terraform reads from disk, so trying a change to the module is one
// command. --module-source and --image each replace their own default. It
// returns the image as the plan describes it.
func (cmd *AWSCreateCmd) sources(ctx context.Context, version, dir string, setup *awsSetup) (string, error) {
	var release bool
	setup.ModuleSource, setup.Image, release = awsdeploy.ReleaseSources(version)
	if !release && cmd.Image == "" {
		newest, err := awsdeploy.NewestMainImage(ctx, http.DefaultClient)
		if err != nil {
			return "", fmt.Errorf("find the newest SchemaBot image of main, or pass --image: %w", err)
		}
		setup.Image = newest
	}
	var checkout *awsCheckout
	if !release && cmd.ModuleSource == "" {
		found, err := findSchemaBotCheckout(ctx)
		if err != nil {
			return "", err
		}
		checkout = found
	}
	return cmd.pickSources(setup, release, checkout, dir)
}

// pickSources settles the module and the image from the release defaults
// already in setup, the checkout create runs in, if any, and the flags. It
// returns the image as the plan describes it.
func (cmd *AWSCreateCmd) pickSources(setup *awsSetup, release bool, checkout *awsCheckout, dir string) (string, error) {
	switch {
	case cmd.ModuleSource != "":
		setup.ModuleSource = cmd.ModuleSource
	case checkout != nil:
		moduleSource, err := checkout.moduleSource(dir)
		if err != nil {
			return "", err
		}
		setup.ModuleSource = moduleSource
	}
	switch {
	case cmd.Image != "":
		setup.Image = cmd.Image
		return cmd.Image, nil
	case release:
		return setup.Image, nil
	}
	return newestMainNote(setup.Image), nil
}

// imageNoteFor describes an image an earlier create picked: a pinned build
// of main as newestMainNote does, any other image by its name.
func imageNoteFor(image string) string {
	if strings.Contains(image, "@") {
		return newestMainNote(image)
	}
	return image
}

// newestMainNote describes a pinned build of main for the plan: the tag it
// was resolved from, and the start of its digest.
func newestMainNote(image string) string {
	repository, digest, pinned := strings.Cut(image, "@")
	if !pinned {
		return image + " (newest build of main)"
	}
	return fmt.Sprintf("%s:latest (main, %.19s)", repository, digest)
}

// plan works out what create will do in the account it signed in to, with
// the database chosen: the setup's settings, where the server's image comes
// from, and what the plan box shows.
func (cmd *AWSCreateCmd) plan(ctx context.Context, g *Globals, dir, terraform string, recorded, previous *awsSetup, identity awsIdentity, engine string, github awsGitHubChoice) (awsCreatePlan, error) {
	cfg := identity.Config
	setup := awsSetup{Settings: awsdeploy.Settings{
		Name: cmd.Name, Region: cfg.Region, Engine: engine,
		Bucket: awsdeploy.StateBucketName(identity.Account, cfg.Region), DeletionProtection: true,
	}, Profile: g.Profile, AWSProfile: awsEnvProfile()}
	if previous != nil {
		// A connected App stays connected when create runs again.
		setup.GitHub = previous.GitHub
		setup.Demo = previous.Demo
	} else if recorded != nil && recorded.GitHub != nil {
		// A destroy leaves the App on GitHub, so create connects it again
		// rather than making another. Its demo pull request went to the old
		// server, so it is not picked up.
		setup.GitHub = recorded.GitHub
	}
	app, changes, err := cmd.githubApp(setup.GitHub)
	if err != nil {
		return awsCreatePlan{}, err
	}
	if changes {
		setup.Demo = nil
	}
	setup.GitHub = app
	var newTestRepo *githubmanifest.Saved
	if github.App != nil {
		// The operator chose, in the wizard, to run SchemaBot as an App
		// saved on this computer.
		setup.GitHub = savedGitHubApp(*github.App)
		switch {
		case github.NewRepo:
			newTestRepo = github.App
		case github.Repo != "":
			setup.Demo = &awsDemo{Repo: github.Repo, AppSlug: github.App.App.Slug}
		}
	}
	if setup.Profile == "" {
		setup.Profile = awsProfileName
	}
	resuming := cmd.resumes(previous)
	var imageNote string
	if resuming {
		// Finishing an unfinished create keeps the module and image it
		// started with: a newer build of main would turn the finish into an
		// update, and the apply it already ran would run again.
		setup.ModuleSource, setup.Image = previous.ModuleSource, previous.Image
		imageNote = imageNoteFor(previous.Image)
	} else {
		note, err := cmd.sources(ctx, g.Version, dir, &setup)
		if err != nil {
			return awsCreatePlan{}, err
		}
		imageNote = note
	}
	if err := setup.Validate(); err != nil {
		return awsCreatePlan{}, err
	}
	var existing *awsExisting
	if previous != nil {
		found, err := findAWSExisting(ctx, awsdeploy.Terraform{Binary: terraform, Dir: dir}, s3.NewFromConfig(cfg), previous)
		if err != nil {
			return awsCreatePlan{}, err
		}
		existing = found
	}
	plan := awsCreatePlan{
		Identity:         identity,
		Setup:            setup,
		Existing:         existing,
		Resuming:         resuming,
		Image:            imageNote,
		ConnectsGitHub:   cmd.connectsGitHub(setup),
		GitHubApp:        gitHubAppSlug(setup.GitHub),
		GitHubAppChanges: changes,
		NewTestRepo:      newTestRepo,
		Undo:             awsUndoCommand(cmd.awsSetupFlags),
	}
	return plan, nil
}

// findAWSExisting finds what a setup that exists already has: the
// resources in its Terraform state, the shop sample, this CLI's profile for
// it, and its GitHub App. It reads the state and one S3 marker, and changes
// nothing.
func findAWSExisting(ctx context.Context, tf awsdeploy.Terraform, s3Client *s3.Client, previous *awsSetup) (*awsExisting, error) {
	resources, err := tf.ResourceTypes(ctx)
	if err != nil {
		return nil, fmt.Errorf("find what setup %s already has: %w", previous.Name, err)
	}
	seeded, err := awsdeploy.Seeded(ctx, s3Client, previous.Bucket, previous.Name)
	if err != nil {
		return nil, fmt.Errorf("find what setup %s already has: %w", previous.Name, err)
	}
	config, err := client.LoadConfig()
	if err != nil {
		return nil, fmt.Errorf("find what setup %s already has: %w", previous.Name, err)
	}
	_, hasProfile := config.Profiles[previous.Profile]
	existing := &awsExisting{
		Resources:    resources,
		Image:        previous.Image,
		ModuleSource: previous.ModuleSource,
		Seeded:       seeded,
		CLIProfile:   hasProfile,
		GitHubApp:    previous.GitHub != nil,
	}
	slog.Info("aws create found an existing setup", "name", previous.Name, "region", previous.Region,
		"resources", len(resources), "seeded", seeded, "cli_profile", hasProfile, "github_app", existing.GitHubApp)
	return existing, nil
}

// settleProfile picks the AWS profile create signs in with when nobody
// needs to be asked: the one named, the one the setup used, or the only one
// there is. With someone to ask it returns true, and the wizard finds the
// profiles while its screen is up; with nobody to ask, several profiles
// leave the AWS SDK's default profile in place.
func (cmd *AWSCreateCmd) settleProfile(recorded string, asks bool) (bool, error) {
	if profile, decided := settleAWSProfile(cmd.AWSProfile, recorded); decided {
		if profile == "" {
			slog.Debug("AWS access keys in the environment; no AWS profile is used")
			return false, nil
		}
		return false, useAWSProfile(profile)
	}
	if asks {
		return true, nil
	}
	profiles, err := listAWSProfiles()
	if err != nil {
		return false, err
	}
	if len(profiles) == 1 {
		return false, useAWSProfile(profiles[0].Name)
	}
	slog.Debug("no AWS profile named and nobody to ask; the AWS SDK picks its default", "profiles", len(profiles))
	return false, nil
}

// fixedEngine is the database when nobody needs to be asked: the one the
// setup already has, or --type, with where it came from for the wizard to
// say. Both are empty when the operator picks.
func (cmd *AWSCreateCmd) fixedEngine(previous *awsSetup) (engine, source string, err error) {
	if previous != nil {
		engine, err := cmd.engine(previous)
		return engine, "this setup's database", err
	}
	if cmd.Type != "" {
		return cmd.Type, "from --type", nil
	}
	return "", "", nil
}

// rerunCommand is the create command that picks this setup up again, with
// the name, region, module and image it was given, so following it never
// starts another or finishes this one from different sources.
func (cmd *AWSCreateCmd) rerunCommand() string {
	command := cliname.Name() + " aws create" + cmd.nameFlag()
	if cmd.Region != "" {
		command += " --region " + shellQuoteArg(cmd.Region)
	}
	if cmd.ModuleSource != "" {
		command += " --module-source " + shellQuoteArg(cmd.ModuleSource)
	}
	if cmd.Image != "" {
		command += " --image " + shellQuoteArg(cmd.Image)
	}
	return command
}

// offeredGitHubApp is the App saved on this computer that the wizard offers
// to run SchemaBot as: the newest one, when create would otherwise make a
// new App and gh can check it. nil when there is none to offer.
func (cmd *AWSCreateCmd) offeredGitHubApp(ctx context.Context, recorded, previous *awsSetup) (*githubmanifest.Saved, error) {
	switch {
	case cmd.GitHubApp != "", cmd.NoGitHub:
		return nil, nil
	case previous != nil && previous.GitHub != nil:
		return nil, nil
	case recorded != nil && recorded.GitHub != nil:
		return nil, nil
	}
	root, err := githubmanifest.DefaultCredentialsDir()
	if err != nil {
		return nil, err
	}
	saved, err := newestSavedApp(root)
	if err != nil || saved == nil {
		return nil, err
	}
	if ready, missing := githubReady(ctx, exec.LookPath); !ready {
		slog.Info("aws create does not offer a saved GitHub App: gh cannot check it", "app", saved.App.Slug, "missing", missing)
		return nil, nil
	}
	return saved, nil
}

// githubApp is the App the setup runs as: the one --github-app names, or
// current. changes is true when --github-app names another App than
// current.
func (cmd *AWSCreateCmd) githubApp(current *awsdeploy.GitHubApp) (app *awsdeploy.GitHubApp, changes bool, err error) {
	if cmd.GitHubApp == "" {
		return current, false, nil
	}
	root, err := githubmanifest.DefaultCredentialsDir()
	if err != nil {
		return nil, false, err
	}
	saved, err := findGitHubApp(cmd.GitHubApp, root)
	if err != nil {
		return nil, false, fmt.Errorf("--github-app %s: %w", cmd.GitHubApp, err)
	}
	slog.Info("aws create runs SchemaBot as a saved GitHub App", "app", saved.App.Slug, "app_id", saved.App.ID, "dir", saved.Dir)
	return savedGitHubApp(saved), current != nil && current.AppID != saved.App.ID, nil
}

// gitHubAppSlug names app by its slug, or by its ID when its saved
// credentials cannot be read; empty when there is no App.
func gitHubAppSlug(app *awsdeploy.GitHubApp) string {
	if app == nil {
		return ""
	}
	saved, err := githubmanifest.ReadSaved(filepath.Dir(app.PrivateKeyFile))
	if err != nil {
		slog.Warn("could not read the setup's GitHub App", "app_id", app.AppID, "error", err)
		return fmt.Sprintf("App %d", app.AppID)
	}
	return saved.App.Slug
}

// connectsGitHub reports whether create connects a GitHub App this run: the
// setup has none yet, the user did not opt out, and someone is at the
// terminal to click through the browser.
func (cmd *AWSCreateCmd) connectsGitHub(setup awsSetup) bool {
	return setup.GitHub == nil && !cmd.NoGitHub && ui.IsTerminal(os.Stdin) && ui.IsTerminal(os.Stdout)
}

// engine picks the database type: the flag, then the type the setup already
// has, then a question when someone is at the terminal. The type of an
// existing setup never changes, since that would replace its database.
func (cmd *AWSCreateCmd) engine(previous *awsSetup) (string, error) {
	if previous != nil {
		if cmd.Type != "" && cmd.Type != previous.Engine {
			return "", fmt.Errorf("%s already uses %s; changing it would delete that database. Run `%s aws destroy` first, or use another --name", cmd.Name, previous.Engine, cliname.Name())
		}
		return previous.Engine, nil
	}
	if cmd.Type != "" {
		return cmd.Type, nil
	}
	if !ui.IsTerminal(os.Stdin) {
		return "", fmt.Errorf("pass --type mysql or --type postgres")
	}
	reader := bufio.NewReader(os.Stdin)
	for {
		_, _ = fmt.Fprint(os.Stdout, "Database for SchemaBot's state and the shop sample (postgres or mysql) [postgres]: ")
		answer, err := reader.ReadString('\n')
		if err != nil && answer == "" {
			return "", fmt.Errorf("read the database type: %w", err)
		}
		switch strings.ToLower(strings.TrimSpace(answer)) {
		case "", "postgres", "postgresql":
			return "postgres", nil
		case "mysql":
			return "mysql", nil
		}
	}
}

// AWSStatusCmd shows a setup.
type AWSStatusCmd struct {
	awsSetupFlags
	awsProfileFlags
}

func (cmd *AWSStatusCmd) Run(ctx context.Context) error {
	out := os.Stdout
	dir, setup, err := loadAWSSetup(cmd.Name)
	if err != nil {
		return err
	}
	terraform, err := awsdeploy.FindTerraform(ctx)
	if err != nil {
		return err
	}
	if err := applyAWSProfile(cmd.AWSProfile, setup.AWSProfile); err != nil {
		return err
	}
	identity, err := loadAWS(ctx, setup.Region, io.Discard)
	if err != nil {
		return err
	}
	if err := setup.refuseOtherAccount(identity.Account); err != nil {
		return err
	}
	tf := awsdeploy.Terraform{Binary: terraform, Dir: dir, Stdout: io.Discard, Stderr: os.Stderr}
	outputs, err := tf.Outputs(ctx)
	if errors.Is(err, awsdeploy.ErrNoOutputs) {
		_, _ = fmt.Fprintf(out, "%s is not created. Run `%s aws create --name %s`.\n", setup.Name, cliname.Name(), setup.Name)
		return nil
	}
	if err != nil {
		return err
	}
	answer := "answers"
	healthCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := awsdeploy.WaitHealthy(healthCtx, http.DefaultClient, outputs.URL); err != nil {
		answer = "does not answer; check its logs in " + outputs.LogGroup
	}
	_, _ = fmt.Fprintf(out, "%s in %s: %s %s\n", setup.Name, setup.Region, outputs.URL, answer)
	_, _ = fmt.Fprintf(out, "Database: %s, with the shop sample\n", engineTitle(setup.Engine))
	_, _ = fmt.Fprintf(out, "Image: %s\n", setup.Image)
	_, _ = fmt.Fprintf(out, "CLI profile: %s\n", setup.Profile)
	if setup.GitHub != nil {
		_, _ = fmt.Fprintf(out, "GitHub App: %s\n", gitHubAppLabel(setup.GitHub))
	}
	if setup.ExportedTo != "" {
		_, _ = fmt.Fprintf(out, "Terraform folder: %s, exported from %s (state in s3://%s)\n", setup.ExportedTo, dir, setup.Bucket)
		return nil
	}
	_, _ = fmt.Fprintf(out, "Terraform folder: %s (state in s3://%s)\n", dir, setup.Bucket)
	_, _ = fmt.Fprintf(out, "\nTo run it for real, `%s aws export%s` hands you the Terraform and a checklist for production.\n", cliname.Name(), cmd.nameFlag())
	return nil
}

// AWSExportCmd copies a setup's Terraform into a folder the user owns.
type AWSExportCmd struct {
	awsSetupFlags
	Dir string `arg:"" optional:"" help:"Folder to export into; it must be empty or not exist (default: ./<name>-terraform)"`
}

func (cmd *AWSExportCmd) Run() error {
	out := os.Stdout
	dir, setup, release, err := loadLockedAWSSetup(cmd.Name)
	if err != nil {
		return err
	}
	defer release()
	if err := setup.refuseExported("export"); err != nil {
		return err
	}
	target := cmd.Dir
	if target == "" {
		target = setup.Name + "-terraform"
	}
	target, err = filepath.Abs(target)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", cmd.Dir, err)
	}
	if err := awsdeploy.Export(dir, target, setup.Settings); err != nil {
		return err
	}
	setup.ExportedTo = target
	if err := writeAWSSetup(dir, setup); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "Exported %s to %s\n", setup.Name, target)
	_, _ = fmt.Fprintf(out, "It keeps the same state in s3://%s, so a plan there shows no changes:\n\n", setup.Bucket)
	_, _ = fmt.Fprintf(out, "  cd %s\n", target)
	if app := setup.GitHub; app != nil {
		// The folder takes the App's credentials as variables, so it runs
		// on any machine; on this one they are in the files create-app saved.
		_, _ = fmt.Fprintf(out, "  export TF_VAR_github_private_key=\"$(cat %s)\"\n", shellQuoteArg(app.PrivateKeyFile))
		_, _ = fmt.Fprintf(out, "  export TF_VAR_github_webhook_secret=\"$(cat %s)\"\n", shellQuoteArg(app.WebhookSecretFile))
	}
	_, _ = fmt.Fprint(out, "  terraform init\n  terraform plan\n\n")
	_, _ = fmt.Fprintf(out, "From now on, change it there; `%s aws create` and `destroy` leave it alone.\n", cliname.Name())
	_, _ = fmt.Fprintln(out, "README.md in that folder lists the steps to take it to production.")
	_, _ = fmt.Fprintf(out, "Guide: %s\n", awsDeployGuide)
	return nil
}

// loadAWS loads the AWS credentials and region the AWS CLI would use, and
// says which account they reach before anything is changed.
func loadAWS(ctx context.Context, region string, out io.Writer) (awsIdentity, error) {
	identity, err := signInAWS(ctx, region, os.Stdin, out)
	if err != nil {
		return awsIdentity{}, err
	}
	profile := ""
	if name := awsEnvProfile(); name != "" {
		profile = ", AWS profile " + name
	}
	_, _ = fmt.Fprintf(out, "AWS account %s as %s, region %s%s\n", identity.Account, identity.ARN, identity.Config.Region, profile)
	return identity, nil
}

// awsSetupDir is where a setup's Terraform folder lives.
func awsSetupDir(name string) (string, error) {
	configPath, err := client.ConfigPath()
	if err != nil {
		return "", fmt.Errorf("find the CLI config folder: %w", err)
	}
	return filepath.Join(filepath.Dir(configPath), "aws", name), nil
}

const awsSetupFile = "schemabot-aws.json"

// awsSetupLockFile is the file create, destroy and export lock while they
// work on a setup.
const awsSetupLockFile = ".schemabot-aws.lock"

// defaultAWSSetupName is the name a setup gets when --name is not passed.
const defaultAWSSetupName = "schemabot"

// nameFlag is the --name flag that names this setup in a suggested command,
// or nothing for the default setup.
func (f awsSetupFlags) nameFlag() string {
	if f.Name == defaultAWSSetupName {
		return ""
	}
	return " --name " + shellQuoteArg(f.Name)
}

// lockAWSSetup holds the lock on the setup in dir until release runs. Create,
// destroy and export each hold it from the moment they read the setup until
// they finish, so none acts on what another is changing: a destroy waiting at
// its prompt cannot delete a setup that export has just handed over, and a
// create cannot take one back.
func lockAWSSetup(dir, name string) (release func(), err error) {
	lock, err := filelock.Lock(filepath.Join(dir, awsSetupLockFile))
	if errors.Is(err, filelock.ErrBusy) {
		return nil, fmt.Errorf("another `%s aws` command is working on %s; wait for it to finish", cliname.Name(), name)
	}
	if err != nil {
		return nil, fmt.Errorf("lock setup %s: %w", name, err)
	}
	return func() { utils.CloseAndLog(lock) }, nil
}

// loadLockedAWSSetup locks the named setup, then reads it.
func loadLockedAWSSetup(name string) (dir string, setup awsSetup, release func(), err error) {
	dir, err = awsSetupDir(name)
	if err != nil {
		return "", awsSetup{}, nil, err
	}
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return "", awsSetup{}, nil, noAWSSetupError(name)
	}
	release, err = lockAWSSetup(dir, name)
	if err != nil {
		return "", awsSetup{}, nil, err
	}
	dir, setup, err = loadAWSSetup(name)
	if err != nil {
		release()
		return "", awsSetup{}, nil, err
	}
	return dir, setup, release, nil
}

func readAWSSetup(dir string) (*awsSetup, error) {
	data, err := os.ReadFile(filepath.Join(dir, awsSetupFile))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", filepath.Join(dir, awsSetupFile), err)
	}
	var setup awsSetup
	if err := json.Unmarshal(data, &setup); err != nil {
		return nil, fmt.Errorf("read %s: %w", filepath.Join(dir, awsSetupFile), err)
	}
	return &setup, nil
}

func writeAWSSetup(dir string, setup awsSetup) error {
	data, err := json.MarshalIndent(setup, "", "  ")
	if err != nil {
		return fmt.Errorf("encode the setup of %s: %w", setup.Name, err)
	}
	if err := os.WriteFile(filepath.Join(dir, awsSetupFile), append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("write %s: %w", filepath.Join(dir, awsSetupFile), err)
	}
	return nil
}

func noAWSSetupError(name string) error {
	return fmt.Errorf("no setup named %s on this machine; `%s aws create --name %s` makes one", name, cliname.Name(), name)
}

func loadAWSSetup(name string) (string, awsSetup, error) {
	dir, err := awsSetupDir(name)
	if err != nil {
		return "", awsSetup{}, err
	}
	setup, err := readAWSSetup(dir)
	if errors.Is(err, os.ErrNotExist) {
		return "", awsSetup{}, noAWSSetupError(name)
	}
	if err != nil {
		return "", awsSetup{}, err
	}
	if setup.Destroyed {
		return "", awsSetup{}, fmt.Errorf("%s was destroyed; `%s aws create --name %s` makes it again", name, cliname.Name(), name)
	}
	return dir, *setup, nil
}

// saveAWSProfile points the profile at the setup and stores its token. It
// becomes the default profile only when there is none, and reports whether
// it did.
func saveAWSProfile(ctx context.Context, name, endpoint, token string) (bool, error) {
	var madeDefault bool
	err := client.UpdateConfig(ctx, func(cfg *client.Config) error {
		cfg.Profiles[name] = client.Profile{Endpoint: endpoint, Token: token}
		if cfg.DefaultProfile == "" {
			cfg.DefaultProfile = name
		}
		madeDefault = cfg.DefaultProfile == name
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("save CLI profile %s: %w", name, err)
	}
	return madeDefault, nil
}

// removeAWSProfile removes the profile when it still points at the deleted
// setup, and leaves it alone when someone has pointed it elsewhere.
func removeAWSProfile(ctx context.Context, name, endpoint string) error {
	err := client.UpdateConfig(ctx, func(cfg *client.Config) error {
		profile, ok := cfg.Profiles[name]
		if !ok || !sameEndpoint(profile.Endpoint, endpoint) {
			return nil
		}
		delete(cfg.Profiles, name)
		if cfg.DefaultProfile == name {
			cfg.DefaultProfile = ""
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("remove CLI profile %s: %w", name, err)
	}
	return nil
}

func confirm(in *os.File, out io.Writer, question string) (bool, error) {
	if !ui.IsTerminal(in) {
		return false, fmt.Errorf("pass --yes to create without a terminal")
	}
	_, _ = fmt.Fprintf(out, "%s [y/N]: ", question)
	answer, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && answer == "" {
		return false, fmt.Errorf("read the answer: %w", err)
	}
	answer = strings.ToLower(strings.TrimSpace(answer))
	return answer == "y" || answer == "yes", nil
}

func engineTitle(engine string) string {
	if engine == "mysql" {
		return "MySQL"
	}
	return "PostgreSQL"
}

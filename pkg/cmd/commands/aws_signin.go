package commands

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"

	"github.com/block/schemabot/pkg/ui"
)

// awsIdentity is who the AWS credentials sign in as, and where.
type awsIdentity struct {
	Config aws.Config
	// Account is the 12-digit account ID, and Alias the account's name in
	// IAM when it has one and the credentials may read it.
	Account string
	Alias   string
	// ARN is the user or role the credentials belong to.
	ARN string
	// RegionSource says where the region came from, for a person checking
	// it is the one they meant.
	RegionSource string
}

// signInAWS loads the AWS credentials and checks them with STS. When they
// are missing or expired and someone is at the terminal, it offers to run
// the AWS CLI's sign-in and tries once more.
func signInAWS(ctx context.Context, region string, in *os.File, out io.Writer) (awsIdentity, error) {
	check := func() (awsIdentity, error) { return awsWhoAmI(ctx, region) }
	identity, err := withSpinner(out, "Checking your AWS sign-in", check)
	if err == nil {
		return identity, nil
	}
	var signIn *awsSignInNeeded
	if !errors.As(err, &signIn) || !awsCanAsk(in, out) {
		return awsIdentity{}, err
	}
	command := awsSignInCommand(ctx)
	if command == nil {
		return awsIdentity{}, err
	}
	style := newAWSStyles(out)
	_, _ = fmt.Fprintf(out, "\n  %s You are not signed in to AWS %s\n", style.amber.Render("!"), style.faint.Render("("+signIn.reason()+")"))
	ok, confirmErr := confirmDefaultYes(in, out, fmt.Sprintf("  Sign in now with `%s`?", strings.Join(command, " ")))
	if confirmErr != nil {
		return awsIdentity{}, confirmErr
	}
	if !ok {
		return awsIdentity{}, err
	}
	if err := runAWSSignIn(ctx, command); err != nil {
		return awsIdentity{}, err
	}
	return withSpinner(out, "Checking your AWS sign-in", check)
}

// runAWSSignIn runs the AWS CLI's sign-in on the terminal.
func runAWSSignIn(ctx context.Context, command []string) error {
	login := exec.CommandContext(ctx, command[0], command[1:]...)
	login.Stdin, login.Stdout, login.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := login.Run(); err != nil {
		return fmt.Errorf("sign in to AWS with `%s`: %w", strings.Join(command, " "), err)
	}
	return nil
}

// awsCanAsk reports whether someone is at the terminal to answer a
// question: the answer is read from in and the question written to out.
func awsCanAsk(in *os.File, out io.Writer) bool {
	f, ok := out.(*os.File)
	return ok && ui.IsTerminal(f) && ui.IsTerminal(in)
}

// awsSignInNeeded means the credentials are missing, expired or refused,
// which signing in again fixes.
type awsSignInNeeded struct{ err error }

func (e *awsSignInNeeded) Error() string {
	return fmt.Sprintf("sign in to AWS (run `aws sso login` or `aws login`, or set AWS credentials): %v", e.err)
}

func (e *awsSignInNeeded) Unwrap() error { return e.err }

// reason is the short form for a person: which of the cases it is.
func (e *awsSignInNeeded) reason() string {
	var apiErr smithy.APIError
	if errors.As(e.err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "ExpiredToken", "ExpiredTokenException", "RequestExpired":
			return "your session expired"
		}
		return "AWS refused your credentials"
	}
	return "no credentials, or the session ended"
}

// rejectedCredentialCodes are the STS errors that mean the credentials
// themselves are no good.
var rejectedCredentialCodes = map[string]bool{
	"ExpiredToken":                true,
	"ExpiredTokenException":       true,
	"RequestExpired":              true,
	"InvalidClientTokenId":        true,
	"UnrecognizedClientException": true,
	"SignatureDoesNotMatch":       true,
}

// awsWhoAmI loads the AWS config and asks STS who the credentials are.
func awsWhoAmI(ctx context.Context, region string) (awsIdentity, error) {
	var options []func(*awsconfig.LoadOptions) error
	if region != "" {
		options = append(options, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, options...)
	if err != nil {
		return awsIdentity{}, fmt.Errorf("load AWS config: %w", err)
	}
	if cfg.Region == "" {
		return awsIdentity{}, fmt.Errorf("no AWS region: pass --region, or set AWS_REGION or a region in your AWS config")
	}
	if _, err := cfg.Credentials.Retrieve(ctx); err != nil {
		return awsIdentity{}, &awsSignInNeeded{err: err}
	}
	caller, err := sts.NewFromConfig(cfg).GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && rejectedCredentialCodes[apiErr.ErrorCode()] {
			return awsIdentity{}, &awsSignInNeeded{err: err}
		}
		return awsIdentity{}, fmt.Errorf("check your AWS credentials with STS in %s: %w", cfg.Region, err)
	}
	return awsIdentity{
		Config:       cfg,
		Account:      aws.ToString(caller.Account),
		ARN:          aws.ToString(caller.Arn),
		Alias:        awsAccountAlias(ctx, cfg),
		RegionSource: awsRegionSource(region),
	}, nil
}

// awsAccountAlias is the account's IAM alias, or nothing when it has none
// or the credentials may not read it. It only helps a person recognize the
// account, so it never stops a command.
func awsAccountAlias(ctx context.Context, cfg aws.Config) string {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	aliases, err := iam.NewFromConfig(cfg).ListAccountAliases(ctx, &iam.ListAccountAliasesInput{})
	if err != nil {
		slog.Debug("read the AWS account alias; the plan shows the account ID alone", "error", err)
		return ""
	}
	if len(aliases.AccountAliases) == 0 {
		return ""
	}
	return aliases.AccountAliases[0]
}

// awsRegionSource says where the AWS SDK found the region, in the order it
// looks.
func awsRegionSource(flag string) string {
	switch {
	case flag != "":
		return "from --region"
	case os.Getenv("AWS_REGION") != "":
		return "from AWS_REGION"
	case os.Getenv("AWS_DEFAULT_REGION") != "":
		return "from AWS_DEFAULT_REGION"
	}
	return "from AWS profile " + awsProfile()
}

// awsProfile is the AWS profile the SDK reads: AWS_PROFILE, then
// AWS_DEFAULT_PROFILE, then the default profile.
func awsProfile() string {
	for _, name := range []string{"AWS_PROFILE", "AWS_DEFAULT_PROFILE"} {
		if profile := os.Getenv(name); profile != "" {
			return profile
		}
	}
	return "default"
}

// awsSignInCommand is the AWS CLI command that signs the profile in: SSO
// for a profile set up for it, and console sign-in for any other. It is nil
// when the AWS CLI is not installed.
func awsSignInCommand(ctx context.Context) []string {
	if _, err := exec.LookPath("aws"); err != nil {
		return nil
	}
	profile := awsProfile()
	var command []string
	shared, err := awsconfig.LoadSharedConfigProfile(ctx, profile)
	if err == nil && (shared.SSOSessionName != "" || shared.SSOStartURL != "") {
		command = []string{"aws", "sso", "login"}
	} else {
		command = []string{"aws", "login"}
	}
	if os.Getenv("AWS_PROFILE") != "" {
		command = append(command, "--profile", profile)
	}
	return command
}

// shortARN drops the partition and account from an ARN, which the account
// line already shows: assumed-role/Admin/alex rather than
// arn:aws:sts::123456789012:assumed-role/Admin/alex.
func shortARN(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) < 6 {
		return arn
	}
	return parts[5]
}

// formatAWSAccount writes an account ID the way the AWS console does:
// 1234-5678-9012.
func formatAWSAccount(account string) string {
	if len(account) != 12 {
		return account
	}
	return account[:4] + "-" + account[4:8] + "-" + account[8:]
}

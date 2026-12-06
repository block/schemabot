package commands

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws/arn"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
)

// awsProfileFlags pick the AWS profile a command signs in with.
type awsProfileFlags struct {
	AWSProfile string `name:"aws-profile" help:"AWS profile to sign in with (default: AWS_PROFILE, or the one the setup was created with)"`
}

// awsProfileChoice is a profile in the AWS config files, with what the
// files say about where it signs in, for a person picking one.
type awsProfileChoice struct {
	Name string
	// Detail is the account and role the profile signs in to, or how it
	// signs in, when the files say; empty when they do not.
	Detail string
}

// settleAWSProfile is the AWS profile a command uses without asking anyone,
// in the order the AWS SDK and CLI read one: --aws-profile, AWS_PROFILE,
// AWS_DEFAULT_PROFILE, then the profile the setup was created with. Access
// keys in the environment come before any profile, so with them set no
// profile is used. decided is false when nothing settles it, which leaves
// the choice to the person at the terminal or to the SDK's default profile.
func settleAWSProfile(flag, recorded string) (profile string, decided bool) {
	if flag != "" {
		return flag, true
	}
	if profile := awsEnvProfile(); profile != "" {
		return profile, true
	}
	if os.Getenv("AWS_ACCESS_KEY_ID") != "" {
		return "", true
	}
	if recorded != "" {
		return recorded, true
	}
	return "", false
}

// awsEnvProfile is the profile the environment names: AWS_PROFILE, then
// AWS_DEFAULT_PROFILE. It is empty when neither is set, and when access keys
// in the environment take the place of a profile. A setup records it, so
// status and destroy sign in to the same account.
func awsEnvProfile() string {
	for _, name := range []string{"AWS_PROFILE", "AWS_DEFAULT_PROFILE"} {
		if profile := os.Getenv(name); profile != "" {
			return profile
		}
	}
	return ""
}

// useAWSProfile makes profile the one the AWS SDK, Terraform and the AWS CLI
// read for the rest of the command, as if AWS_PROFILE had named it.
func useAWSProfile(profile string) error {
	if err := os.Setenv("AWS_PROFILE", profile); err != nil {
		return fmt.Errorf("use AWS profile %s: %w", profile, err)
	}
	slog.Debug("using AWS profile", "profile", profile)
	return nil
}

// applyAWSProfile settles the profile for a command that never asks: status
// and destroy. A profile nobody named leaves the SDK's default in place.
func applyAWSProfile(flag, recorded string) error {
	profile, decided := settleAWSProfile(flag, recorded)
	if !decided || profile == "" {
		slog.Debug("no AWS profile named; the AWS SDK picks its default", "recorded", recorded)
		return nil
	}
	return useAWSProfile(profile)
}

// awsConfigFiles are the AWS config and credentials files, where the SDK and
// the AWS CLI look for them.
func awsConfigFiles() (config, credentials string) {
	config = os.Getenv("AWS_CONFIG_FILE")
	if config == "" {
		config = awsconfig.DefaultSharedConfigFilename()
	}
	credentials = os.Getenv("AWS_SHARED_CREDENTIALS_FILE")
	if credentials == "" {
		credentials = awsconfig.DefaultSharedCredentialsFilename()
	}
	return config, credentials
}

// awsSharedProfile reads one profile from the AWS config files.
func awsSharedProfile(ctx context.Context, name string) (awsconfig.SharedConfig, error) {
	config, credentials := awsConfigFiles()
	return awsconfig.LoadSharedConfigProfile(ctx, name, func(o *awsconfig.LoadSharedConfigOptions) {
		o.ConfigFiles = []string{config}
		o.CredentialsFiles = []string{credentials}
	})
}

// listAWSProfiles is every profile in the AWS config and credentials files:
// the config file's first, default leading and the rest by name, then those
// only the credentials file names, by name. It reads the files alone and
// never calls AWS, which would be slow and would start a sign-in for every
// SSO profile. Tools that sign in through a browser can write thousands of
// profiles into the credentials file, so it reads that file once, and the
// detail of each profile comes from the config file alone.
func listAWSProfiles(ctx context.Context) ([]awsProfileChoice, error) {
	config, credentials := awsConfigFiles()
	// The SDK reads one profile at a time and has no list, so the names
	// come from the section headers, and the SDK reads each configured one.
	configured, err := awsProfileNames(config, true)
	if err != nil {
		return nil, err
	}
	keyed, err := awsProfileNames(credentials, false)
	if err != nil {
		return nil, err
	}
	hasKeys := make(map[string]bool, len(keyed))
	for _, name := range keyed {
		hasKeys[name] = true
	}
	configured = sortedUnique(configured, true)
	choices := make([]awsProfileChoice, 0, len(configured)+len(keyed))
	inConfig := make(map[string]bool, len(configured))
	for _, name := range configured {
		inConfig[name] = true
		detail := awsProfileDetail(ctx, config, name)
		if detail == "" && hasKeys[name] {
			detail = "access keys"
		}
		choices = append(choices, awsProfileChoice{Name: name, Detail: detail})
	}
	for _, name := range sortedUnique(keyed, false) {
		if !inConfig[name] {
			// The credentials file holds nothing but keys.
			choices = append(choices, awsProfileChoice{Name: name, Detail: "access keys"})
		}
	}
	return choices, nil
}

// sortedUnique sorts names and drops repeats, putting default first when
// defaultFirst says so.
func sortedUnique(names []string, defaultFirst bool) []string {
	seen := make(map[string]bool, len(names))
	unique := make([]string, 0, len(names))
	for _, name := range names {
		if !seen[name] {
			seen[name] = true
			unique = append(unique, name)
		}
	}
	sort.SliceStable(unique, func(i, j int) bool {
		if defaultFirst && (unique[i] == "default") != (unique[j] == "default") {
			return unique[i] == "default"
		}
		return unique[i] < unique[j]
	})
	return unique
}

// awsProfileNames reads the profile names from one AWS file's section
// headers. The config file names a profile [profile NAME], or [default];
// its other sections, such as [sso-session NAME], are not profiles. The
// credentials file names a profile [NAME]. A file that does not exist has no
// profiles.
func awsProfileNames(path string, config bool) ([]string, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		slog.Debug("no AWS file to read profiles from", "path", path)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read AWS profiles from %s: %w", path, err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			slog.Debug("close the AWS file", "path", path, "error", err)
		}
	}()
	var names []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "[") || !strings.HasSuffix(line, "]") {
			continue
		}
		fields := strings.Fields(strings.TrimSuffix(strings.TrimPrefix(line, "["), "]"))
		switch {
		case !config && len(fields) == 1:
			names = append(names, fields[0])
		case config && len(fields) == 1 && fields[0] == "default":
			names = append(names, "default")
		case config && len(fields) == 2 && fields[0] == "profile":
			names = append(names, fields[1])
		default:
			slog.Debug("skipping an AWS file section that is not a profile", "path", path, "section", line)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read AWS profiles from %s: %w", path, err)
	}
	return names, nil
}

// awsProfileDetail says where a profile in the config file signs in, as far
// as that file says: the account and role of an SSO or role profile, or how
// it signs in. It leaves the credentials file out, which only adds keys and
// can be large enough to make reading it once per profile take minutes.
func awsProfileDetail(ctx context.Context, config, name string) string {
	shared, err := awsconfig.LoadSharedConfigProfile(ctx, name, func(o *awsconfig.LoadSharedConfigOptions) {
		o.ConfigFiles = []string{config}
		// An empty list, not nil: nil means the default credentials file.
		o.CredentialsFiles = []string{}
	})
	if err != nil {
		slog.Debug("read an AWS profile for the profile list", "profile", name, "error", err)
		return ""
	}
	switch {
	case shared.SSOAccountID != "":
		return formatAWSAccount(shared.SSOAccountID) + " · " + shared.SSORoleName
	case shared.RoleARN != "":
		role, err := arn.Parse(shared.RoleARN)
		if err != nil {
			return shared.RoleARN
		}
		return formatAWSAccount(role.AccountID) + " · " + strings.TrimPrefix(role.Resource, "role/")
	case shared.LoginSession != "":
		return "console sign-in"
	}
	return ""
}

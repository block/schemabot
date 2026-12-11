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

// awsEnvKeys are the environment variables that hold access keys, which the
// AWS SDK, Terraform and the AWS CLI use before any profile the environment
// names.
var awsEnvKeys = []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"}

// settleAWSProfile is the AWS profile a command uses without asking anyone,
// in the order the AWS CLI reads one: --aws-profile, then access keys in the
// environment, which mean no profile, then AWS_PROFILE, AWS_DEFAULT_PROFILE,
// and the profile the setup was created with. decided is false when nothing
// settles it, which leaves the choice to the person at the terminal or to
// the SDK's default profile.
func settleAWSProfile(flag, recorded string) (profile string, decided bool) {
	if flag != "" {
		return flag, true
	}
	if os.Getenv("AWS_ACCESS_KEY_ID") != "" {
		return "", true
	}
	if profile := awsEnvProfile(); profile != "" {
		return profile, true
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
	if os.Getenv("AWS_ACCESS_KEY_ID") != "" {
		return ""
	}
	for _, name := range []string{"AWS_PROFILE", "AWS_DEFAULT_PROFILE"} {
		if profile := os.Getenv(name); profile != "" {
			return profile
		}
	}
	return ""
}

// useAWSProfile makes profile the one the AWS SDK, Terraform and the AWS CLI
// read for the rest of the command, as if AWS_PROFILE had named it. A profile
// someone named or picked replaces access keys in the environment, as the
// AWS CLI's --profile does: the keys would otherwise come first, and the
// command would sign in to their account while the setup recorded the
// profile.
func useAWSProfile(profile string) error {
	for _, name := range awsEnvKeys {
		if os.Getenv(name) == "" {
			continue
		}
		if err := os.Unsetenv(name); err != nil {
			return fmt.Errorf("use AWS profile %s instead of %s: %w", profile, name, err)
		}
		slog.Info("the AWS profile replaces access keys in the environment", "profile", profile, "variable", name)
	}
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
// only the credentials file names, by name. It reads each file once and
// never calls AWS, which would be slow and would start a sign-in for every
// SSO profile. Tools that sign in through a browser can write thousands of
// profiles into the credentials file, and a config file can hold hundreds,
// so it parses each file a single time rather than once per profile.
func listAWSProfiles() ([]awsProfileChoice, error) {
	config, credentials := awsConfigFiles()
	// The SDK reads one profile at a time, reparsing the whole file each
	// time and resolving where its keys come from, so the list parses the
	// files itself.
	settings, err := readAWSProfiles(config, true)
	if err != nil {
		return nil, err
	}
	keyed, err := readAWSProfiles(credentials, false)
	if err != nil {
		return nil, err
	}
	hasKeys := make(map[string]bool, len(keyed.names))
	for _, name := range keyed.names {
		hasKeys[name] = true
	}
	configured := sortedUnique(settings.names, true)
	choices := make([]awsProfileChoice, 0, len(configured)+len(keyed.names))
	inConfig := make(map[string]bool, len(configured))
	for _, name := range configured {
		inConfig[name] = true
		detail := awsProfileDetail(settings.values[name])
		if detail == "" && hasKeys[name] {
			detail = "access keys"
		}
		choices = append(choices, awsProfileChoice{Name: name, Detail: detail})
	}
	for _, name := range sortedUnique(keyed.names, false) {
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

// awsFileProfiles are the profiles one AWS file names, in file order, with
// the settings of each when they were read.
type awsFileProfiles struct {
	names []string
	// values holds each profile's settings by lower-case key; nil for the
	// credentials file, whose settings are only keys.
	values map[string]map[string]string
}

// readAWSProfiles reads the profiles from one AWS file's section headers,
// and, for the config file, the settings under each. The config file names
// a profile [profile NAME], or [default]; its other sections, such as
// [sso-session NAME], are not profiles. The credentials file names a profile
// [NAME]. A file that does not exist has no profiles.
func readAWSProfiles(path string, config bool) (awsFileProfiles, error) {
	var profiles awsFileProfiles
	if config {
		profiles.values = map[string]map[string]string{}
	}
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		slog.Debug("no AWS file to read profiles from", "path", path)
		return profiles, nil
	}
	if err != nil {
		return profiles, fmt.Errorf("read AWS profiles from %s: %w", path, err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			slog.Debug("close the AWS file", "path", path, "error", err)
		}
	}()
	// current is the settings of the profile being read; nil inside a
	// section that is not a profile.
	var current map[string]string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		raw := scanner.Text()
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			name, ok := awsProfileSection(line, config)
			current = nil
			if !ok {
				slog.Debug("skipping an AWS file section that is not a profile", "path", path, "section", line)
				continue
			}
			profiles.names = append(profiles.names, name)
			if config {
				if profiles.values[name] == nil {
					profiles.values[name] = map[string]string{}
				}
				current = profiles.values[name]
			}
			continue
		}
		// An indented line is a nested setting, such as an s3 option.
		if current == nil || raw[0] == ' ' || raw[0] == '\t' {
			continue
		}
		if key, value, ok := strings.Cut(line, "="); ok {
			current[strings.ToLower(strings.TrimSpace(key))] = strings.TrimSpace(value)
		}
	}
	if err := scanner.Err(); err != nil {
		return profiles, fmt.Errorf("read AWS profiles from %s: %w", path, err)
	}
	return profiles, nil
}

// awsProfileSection is the profile a section header names, if it names one.
func awsProfileSection(header string, config bool) (string, bool) {
	fields := strings.Fields(strings.TrimSuffix(strings.TrimPrefix(header, "["), "]"))
	switch {
	case !config && len(fields) == 1:
		return fields[0], true
	case config && len(fields) == 1 && fields[0] == "default":
		return "default", true
	case config && len(fields) == 2 && fields[0] == "profile":
		return fields[1], true
	}
	return "", false
}

// awsProfileDetail says where a profile signs in, as far as its settings in
// the config file say: the account and role of an SSO or role profile, or
// how it signs in. It reads the settings alone and never resolves where a
// role's source profile gets its keys, so a role whose source profile has
// keys only in the credentials file still shows its account and role.
func awsProfileDetail(settings map[string]string) string {
	switch {
	case settings["sso_account_id"] != "":
		return formatAWSAccount(settings["sso_account_id"]) + " · " + settings["sso_role_name"]
	case settings["role_arn"] != "":
		role, err := arn.Parse(settings["role_arn"])
		if err != nil {
			return settings["role_arn"]
		}
		return formatAWSAccount(role.AccountID) + " · " + strings.TrimPrefix(role.Resource, "role/")
	case settings["login_session"] != "":
		return "console sign-in"
	}
	return ""
}

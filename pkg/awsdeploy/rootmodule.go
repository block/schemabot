// Package awsdeploy runs SchemaBot on a user's AWS account with the
// terraform/aws module: it writes a small Terraform root folder that calls the
// module, keeps its state in S3, and runs Terraform there.
package awsdeploy

import (
	"bytes"
	"embed"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"text/template"
)

//go:embed root/main.tf.tmpl root/seed-mysql.sh root/seed-postgres.sh
var rootFiles embed.FS

var mainTemplate = template.Must(template.New("main.tf.tmpl").Funcs(template.FuncMap{"hcl": hclString}).ParseFS(rootFiles, "root/main.tf.tmpl"))

// hclString quotes s as an HCL string literal, escaping the template
// sequences HCL would otherwise expand.
func hclString(s string) string {
	quoted := strconv.Quote(s)
	quoted = strings.ReplaceAll(quoted, "${", "$${")
	return strings.ReplaceAll(quoted, "%{", "%%{")
}

// moduleRepository is where Terraform downloads the module from.
const moduleRepository = "github.com/block/schemabot//terraform/aws"

// imageRepository is the released SchemaBot container image.
const imageRepository = "ghcr.io/block/schemabot"

// releaseVersion matches a released CLI version, whose tag exists for both
// the module and the image: a version tag, with an alpha, beta or rc
// suffix at most. A build from a checkout is not a release even when its
// version starts with one: git describe adds the commits since the tag and
// the commit itself (v0.1.92-3-gabcdef0), and -dirty for uncommitted
// changes.
var releaseVersion = regexp.MustCompile(`^v\d+\.\d+\.\d+(-(alpha|beta|rc)(\.\d+)?)?$`)

// validName is a name every resource the module creates accepts. RDS
// identifiers are the strictest: lower-case letters, digits and hyphens,
// starting with a letter, with no hyphen at the end or two in a row.
var validName = regexp.MustCompile(`^[a-z](-?[a-z0-9])*$`)

// maxNameLength is the longest name every resource accepts.
const maxNameLength = 32

// Settings describe one SchemaBot setup on AWS.
type Settings struct {
	// Name is the service name and the prefix of every resource.
	Name string
	// Region is the AWS region everything runs in.
	Region string
	// Engine is the RDS engine for state and the shop sample: mysql or postgres.
	Engine string
	// Bucket is the S3 bucket that holds the Terraform state.
	Bucket string
	// ModuleSource is where Terraform gets the module.
	ModuleSource string
	// Image is the SchemaBot container image.
	Image string
	// DeletionProtection keeps RDS from deleting the server. Only destroy
	// turns it off, and with it the final snapshot, so deleting a setup
	// leaves nothing behind that bills.
	DeletionProtection bool
	// GitHub is the App SchemaBot runs as, once create has connected one.
	GitHub *GitHubApp `json:",omitempty"`
	// Exported writes the root folder for export: the App's credentials come
	// from Terraform variables instead of files on the machine that created
	// the setup, so the folder runs anywhere.
	Exported bool `json:"-"`
}

// GitHubApp points at the credentials `schemabot github create-app` saved.
// Terraform reads the files, so the keys never pass through the CLI's record
// of the setup.
type GitHubApp struct {
	AppID             int64
	PrivateKeyFile    string
	WebhookSecretFile string
}

// Validate reports the first setting the module would refuse.
func (s Settings) Validate() error {
	if len(s.Name) < 2 || len(s.Name) > maxNameLength || !validName.MatchString(s.Name) {
		return fmt.Errorf("name %q: use 2 to %d lower-case letters, digits and hyphens, starting with a letter, with no hyphen at the end or two in a row", s.Name, maxNameLength)
	}
	if s.Engine != "mysql" && s.Engine != "postgres" {
		return fmt.Errorf("database type %q: use mysql or postgres", s.Engine)
	}
	if s.Region == "" {
		return fmt.Errorf("no AWS region: pass --region, or set AWS_REGION or a region in your AWS config")
	}
	return nil
}

// ReleaseSources returns the module source and image for a CLI version. A
// release uses its own tag for both, so the CLI, the module and the server
// match. Any other build uses the newest build of main.
func ReleaseSources(cliVersion string) (moduleSource, image string, release bool) {
	if releaseVersion.MatchString(cliVersion) {
		return moduleRepository + "?ref=" + cliVersion, imageRepository + ":" + cliVersion, true
	}
	return moduleRepository + "?ref=main", imageRepository + ":latest", false
}

// WriteRoot writes the Terraform root folder for s into dir: main.tf, which
// calls the module, and seed.sh, the script the sample task runs.
func WriteRoot(dir string, s Settings) error {
	if err := s.Validate(); err != nil {
		return err
	}
	var main bytes.Buffer
	if err := mainTemplate.Execute(&main, s); err != nil {
		return fmt.Errorf("render main.tf for %s: %w", s.Name, err)
	}
	seed, err := rootFiles.ReadFile("root/seed-" + s.Engine + ".sh")
	if err != nil {
		return fmt.Errorf("read the %s seed script: %w", s.Engine, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	for name, content := range map[string][]byte{"main.tf": main.Bytes(), "seed.sh": seed} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			return fmt.Errorf("write %s: %w", filepath.Join(dir, name), err)
		}
	}
	return nil
}

// StateBucketName is the S3 bucket for an account's Terraform state in a
// region. Bucket names are global, so it carries the account ID.
func StateBucketName(account, region string) string {
	return "schemabot-tfstate-" + account + "-" + region
}

package awsdeploy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
)

// minTerraform is the oldest Terraform the module supports: the S3 backend's
// own state locking arrived in 1.10.
var minTerraform = [2]int{1, 10}

// Terraform runs the terraform binary in one root folder.
type Terraform struct {
	// Binary is the terraform executable.
	Binary string
	// Dir is the root folder Terraform runs in.
	Dir string
	// Stdout and Stderr receive Terraform's progress.
	Stdout, Stderr io.Writer
}

// FindTerraform returns the terraform on PATH, refusing one older than the
// module supports.
func FindTerraform(ctx context.Context) (string, error) {
	binary, err := exec.LookPath("terraform")
	if err != nil {
		return "", fmt.Errorf("terraform is not installed: install Terraform %d.%d or newer (https://developer.hashicorp.com/terraform/install) and run this again", minTerraform[0], minTerraform[1])
	}
	out, err := exec.CommandContext(ctx, binary, "version", "-json").Output()
	if err != nil {
		return "", fmt.Errorf("run %s version: %w", binary, err)
	}
	var v struct {
		Version string `json:"terraform_version"`
	}
	if err := json.Unmarshal(out, &v); err != nil {
		return "", fmt.Errorf("read the version %s reports: %w", binary, err)
	}
	if !atLeast(v.Version, minTerraform) {
		return "", fmt.Errorf("terraform %s is too old: install Terraform %d.%d or newer", v.Version, minTerraform[0], minTerraform[1])
	}
	return binary, nil
}

// atLeast reports whether a version such as 1.17.2 is at least min.
func atLeast(version string, min [2]int) bool {
	parts := strings.SplitN(version, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return false
	}
	return major > min[0] || (major == min[0] && minor >= min[1])
}

// Init downloads the module and providers and connects the S3 backend.
func (t Terraform) Init(ctx context.Context) error {
	return t.run(ctx, "init", "-input=false", "-upgrade")
}

// Apply creates or updates everything in the root folder. The caller has
// already asked the user to confirm.
func (t Terraform) Apply(ctx context.Context) error {
	return t.run(ctx, "apply", "-input=false", "-auto-approve")
}

// Destroy deletes everything in the root folder. The caller has already asked
// the user to confirm.
func (t Terraform) Destroy(ctx context.Context) error {
	return t.run(ctx, "destroy", "-input=false", "-auto-approve")
}

// databaseAddress is the database server in the root folder's state.
const databaseAddress = "module.schemabot.aws_db_instance.database[0]"

// UnprotectDatabase applies the root folder to the database server alone, so
// a root written with deletion protection off turns it off on the server
// before a destroy. It applies nothing, and reports false, when the state
// holds no database: then there is nothing to protect, and a full apply
// would instead build back whatever a failed create or a stopped destroy
// left missing.
func (t Terraform) UnprotectDatabase(ctx context.Context) (bool, error) {
	cmd := exec.CommandContext(ctx, t.Binary, "state", "list", databaseAddress)
	cmd.Dir = t.Dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return false, fmt.Errorf("terraform state list in %s: %w: %s", t.Dir, err, strings.TrimSpace(stderr.String()))
	}
	if strings.TrimSpace(string(out)) == "" {
		return false, nil
	}
	if err := t.run(ctx, "apply", "-input=false", "-auto-approve", "-target="+databaseAddress); err != nil {
		return false, err
	}
	return true, nil
}

// Outputs are the root folder's outputs that the CLI reads.
type Outputs struct {
	URL                string `json:"url"`
	WebhookURL         string `json:"webhook_url"`
	APITokensSecretARN string `json:"api_tokens_secret_arn"`
	LogGroup           string `json:"log_group"`
	Seed               struct {
		Cluster        string   `json:"cluster"`
		TaskDefinition string   `json:"task_definition"`
		SubnetIDs      []string `json:"subnet_ids"`
		SecurityGroup  string   `json:"security_group"`
	} `json:"seed"`
}

// ErrNoOutputs means the state holds no outputs: nothing has been created.
var ErrNoOutputs = errors.New("nothing has been created yet")

// Outputs reads the outputs from the state.
func (t Terraform) Outputs(ctx context.Context) (Outputs, error) {
	cmd := exec.CommandContext(ctx, t.Binary, "output", "-json")
	cmd.Dir = t.Dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return Outputs{}, fmt.Errorf("terraform output in %s: %w: %s", t.Dir, err, strings.TrimSpace(stderr.String()))
	}
	return parseOutputs(out)
}

func parseOutputs(out []byte) (Outputs, error) {
	var raw map[string]struct {
		Value json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(out, &raw); err != nil {
		return Outputs{}, fmt.Errorf("read terraform outputs: %w", err)
	}
	if len(raw) == 0 {
		return Outputs{}, ErrNoOutputs
	}
	values := map[string]json.RawMessage{}
	for name, output := range raw {
		values[name] = output.Value
	}
	flat, err := json.Marshal(values)
	if err != nil {
		return Outputs{}, fmt.Errorf("read terraform outputs: %w", err)
	}
	var outputs Outputs
	if err := json.Unmarshal(flat, &outputs); err != nil {
		return Outputs{}, fmt.Errorf("read terraform outputs: %w", err)
	}
	return outputs, nil
}

func (t Terraform) run(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, t.Binary, args...)
	cmd.Dir = t.Dir
	cmd.Stdout = t.Stdout
	cmd.Stderr = t.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("terraform %s in %s: %w", args[0], t.Dir, err)
	}
	return nil
}

package awsdeploy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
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

// ResourceTypes are the types of the resources in the root folder's state,
// such as aws_db_instance, so a person can see what a setup already has. A
// root folder Terraform never set up has nothing in its state yet.
func (t Terraform) ResourceTypes(ctx context.Context) (map[string]bool, error) {
	types := map[string]bool{}
	if _, err := os.Stat(filepath.Join(t.Dir, ".terraform")); errors.Is(err, os.ErrNotExist) {
		return types, nil
	} else if err != nil {
		return nil, fmt.Errorf("check whether Terraform is set up in %s: %w", t.Dir, err)
	}
	addresses, err := t.stateList(ctx)
	if err != nil {
		return nil, err
	}
	for _, address := range addresses {
		types[resourceType(address)] = true
	}
	return types, nil
}

// stateList is the address of every resource in the root folder's state,
// or of those addresses names.
func (t Terraform) stateList(ctx context.Context, addresses ...string) ([]string, error) {
	cmd := exec.CommandContext(ctx, t.Binary, append([]string{"state", "list"}, addresses...)...)
	cmd.Dir = t.Dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("terraform state list in %s: %w: %s", t.Dir, err, strings.TrimSpace(stderr.String()))
	}
	return strings.Fields(string(out)), nil
}

// resourceType is the type in a state address such as
// module.schemabot.aws_db_instance.database[0]: what follows the modules
// that hold it.
func resourceType(address string) string {
	parts := strings.Split(address, ".")
	for len(parts) > 2 && parts[0] == "module" {
		parts = parts[2:]
	}
	if len(parts) > 1 && parts[0] == "data" {
		return "data." + parts[1]
	}
	return parts[0]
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
	found, err := t.stateList(ctx, databaseAddress)
	if err != nil {
		return false, err
	}
	if len(found) == 0 {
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
	cmd := t.command(ctx, args...)
	cmd.Stdout = t.Stdout
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("terraform %s in %s: %w", args[0], t.Dir, err)
	}
	return nil
}

// command runs Terraform in the root folder. Cancelling ctx interrupts it
// rather than killing it, so Terraform finishes the calls it has in flight,
// records them in the state and releases the state lock before it exits.
// The cancel is the only interrupt Terraform gets, since it runs in a
// process group of its own.
func (t Terraform) command(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, t.Binary, args...)
	cmd.Dir = t.Dir
	cmd.Stderr = t.Stderr
	ownProcessGroup(cmd)
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	return cmd
}

// ApplyEvent is one event from Terraform's machine-readable apply output.
type ApplyEvent struct {
	// Type is Terraform's event type, such as apply_start, apply_progress,
	// apply_complete, apply_errored, change_summary or diagnostic.
	Type string
	// Message is the line Terraform would print for a person.
	Message string
	// Address and ResourceType name the resource an apply_* event is about,
	// and Action is what happens to it: create, update, delete or replace.
	Address      string
	ResourceType string
	Action       string
	// Elapsed is how long the resource has been changing.
	Elapsed time.Duration
	// Planned is how many resources the apply changes, on the
	// change_summary of the plan the apply runs.
	Planned int
	// Severity, Summary and Detail describe a diagnostic.
	Severity string
	Summary  string
	Detail   string
}

// Changes reports whether an apply event is about a resource that changes,
// rather than a data source being read.
func (e ApplyEvent) Changes() bool {
	switch e.Action {
	case "create", "update", "delete", "replace":
		return true
	}
	return false
}

// ApplyJSON creates or updates everything in the root folder like Apply,
// writes the line Terraform would print for each event to Stdout, and hands
// each event to on as it happens. The caller has already asked the user to
// confirm.
func (t Terraform) ApplyJSON(ctx context.Context, on func(ApplyEvent)) error {
	return t.streamJSON(ctx, "apply", on)
}

// DestroyJSON deletes everything in the root folder like Destroy, and
// reports each event as ApplyJSON does. The caller has already asked the
// user to confirm.
func (t Terraform) DestroyJSON(ctx context.Context, on func(ApplyEvent)) error {
	return t.streamJSON(ctx, "destroy", on)
}

// streamJSON runs terraform apply or destroy with its machine-readable
// output, writing the line Terraform would print for each event to Stdout
// and handing each event to on.
func (t Terraform) streamJSON(ctx context.Context, verb string, on func(ApplyEvent)) error {
	cmd := t.command(ctx, verb, "-input=false", "-auto-approve", "-json")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("terraform %s in %s: %w", verb, t.Dir, err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("terraform %s in %s: %w", verb, t.Dir, err)
	}
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var errored []string
	for scanner.Scan() {
		event, err := ParseApplyEvent(scanner.Bytes())
		if err != nil {
			// Terraform prints a line that is not an event only when
			// something outside the JSON UI writes to stdout, such as a
			// provider crash; keep it for the person reading the log.
			_, _ = fmt.Fprintln(t.Stdout, scanner.Text())
			continue
		}
		_, _ = fmt.Fprintln(t.Stdout, event.Message)
		if event.Type == "diagnostic" && event.Detail != "" {
			// The message is only the summary; the detail is what says why,
			// and the log is where the operator is sent to find it.
			_, _ = fmt.Fprintln(t.Stdout, event.Detail)
		}
		if event.Type == "diagnostic" && event.Severity == "error" {
			errored = append(errored, event.Summary)
		}
		on(event)
	}
	scanErr := scanner.Err()
	waitErr := cmd.Wait()
	if waitErr != nil {
		if len(errored) > 0 {
			return fmt.Errorf("terraform %s in %s: %s: %w", verb, t.Dir, strings.Join(errored, "; "), waitErr)
		}
		return fmt.Errorf("terraform %s in %s: %w", verb, t.Dir, waitErr)
	}
	if scanErr != nil {
		return fmt.Errorf("read terraform %s output in %s: %w", verb, t.Dir, scanErr)
	}
	return nil
}

// ParseApplyEvent reads one line of Terraform's machine-readable output.
func ParseApplyEvent(line []byte) (ApplyEvent, error) {
	var raw struct {
		Type    string `json:"type"`
		Message string `json:"@message"`
		Hook    struct {
			Resource struct {
				Addr         string `json:"addr"`
				ResourceType string `json:"resource_type"`
			} `json:"resource"`
			Action         string  `json:"action"`
			ElapsedSeconds float64 `json:"elapsed_seconds"`
		} `json:"hook"`
		Changes struct {
			Add       int    `json:"add"`
			Change    int    `json:"change"`
			Remove    int    `json:"remove"`
			Operation string `json:"operation"`
		} `json:"changes"`
		Diagnostic struct {
			Severity string `json:"severity"`
			Summary  string `json:"summary"`
			Detail   string `json:"detail"`
		} `json:"diagnostic"`
	}
	if err := json.Unmarshal(line, &raw); err != nil {
		return ApplyEvent{}, fmt.Errorf("read terraform event: %w", err)
	}
	if raw.Type == "" {
		return ApplyEvent{}, fmt.Errorf("read terraform event: no type")
	}
	event := ApplyEvent{
		Type:         raw.Type,
		Message:      raw.Message,
		Address:      raw.Hook.Resource.Addr,
		ResourceType: raw.Hook.Resource.ResourceType,
		Action:       raw.Hook.Action,
		Elapsed:      time.Duration(raw.Hook.ElapsedSeconds * float64(time.Second)),
		Severity:     raw.Diagnostic.Severity,
		Summary:      raw.Diagnostic.Summary,
		Detail:       raw.Diagnostic.Detail,
	}
	if raw.Type == "change_summary" && raw.Changes.Operation == "plan" {
		event.Planned = raw.Changes.Add + raw.Changes.Change + raw.Changes.Remove
	}
	return event, nil
}

package commands

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// awsCheckout is a SchemaBot checkout that create builds the server from,
// so a build that is not a release runs the code it was built from.
type awsCheckout struct {
	Root   string
	Commit string
}

// awsDevRepository is the ECR repository scripts/aws-dev-image.sh pushes to.
func awsDevRepository() string {
	if repo := os.Getenv("SCHEMABOT_DEV_REPO"); repo != "" {
		return repo
	}
	return "schemabot-dev"
}

// findSchemaBotCheckout returns the SchemaBot checkout the current folder is
// in, or nil when it is in none.
func findSchemaBotCheckout(ctx context.Context) (*awsCheckout, error) {
	root, ok := gitTopLevel(ctx)
	if !ok {
		return nil, nil
	}
	goMod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if errors.Is(err, os.ErrNotExist) {
		slog.Debug("not building from a checkout: the git checkout has no go.mod", "root", root)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", filepath.Join(root, "go.mod"), err)
	}
	if !strings.HasPrefix(string(goMod), "module github.com/block/schemabot\n") {
		slog.Debug("not building from a checkout: the git checkout is not SchemaBot", "root", root)
		return nil, nil
	}
	for _, need := range []string{"scripts/aws-dev-image.sh", "terraform/aws/main.tf"} {
		if !fileExists(filepath.Join(root, need)) {
			slog.Debug("not building from a checkout: it is too old to build an image for AWS", "root", root, "missing", need)
			return nil, nil
		}
	}
	commit, err := exec.CommandContext(ctx, "git", "-C", root, "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return nil, fmt.Errorf("read the commit of %s: %w", root, err)
	}
	return &awsCheckout{Root: root, Commit: strings.TrimSpace(string(commit))}, nil
}

// gitTopLevel is the root of the git checkout the current folder is in.
func gitTopLevel(ctx context.Context) (string, bool) {
	out, err := exec.CommandContext(ctx, "git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		slog.Debug("not building from a checkout: the current folder is not in a git checkout", "error", err)
		return "", false
	}
	return strings.TrimSpace(string(out)), true
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// checkBuildTools reports what building from a checkout needs and is
// missing, before anything is created.
func checkBuildTools(lookPath func(string) (string, error)) error {
	var missing []string
	for _, tool := range []string{"docker", "aws"} {
		if _, err := lookPath(tool); err != nil {
			missing = append(missing, tool)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("building SchemaBot from this checkout needs %s: install it, or pass --image", strings.Join(missing, " and "))
}

// moduleSource is the module in the checkout, as a path from the setup's
// Terraform folder. Terraform reads a source that starts with ../ from disk.
func (c awsCheckout) moduleSource(dir string) (string, error) {
	rel, err := filepath.Rel(dir, filepath.Join(c.Root, "terraform", "aws"))
	if err != nil {
		return "", fmt.Errorf("find the module in %s from %s: %w", c.Root, dir, err)
	}
	rel = filepath.ToSlash(rel)
	if !strings.HasPrefix(rel, "../") && !strings.HasPrefix(rel, "./") {
		rel = "./" + rel
	}
	return rel, nil
}

// buildImage builds the server from the checkout and pushes it to ECR in
// the region, writing the build's output to log. It returns the image.
func (c awsCheckout) buildImage(ctx context.Context, region string, log io.Writer) (string, error) {
	script := filepath.Join(c.Root, "scripts", "aws-dev-image.sh")
	cmd := exec.CommandContext(ctx, script, region)
	cmd.Dir = c.Root
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = log
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("build SchemaBot from %s with %s: %w", c.Root, script, err)
	}
	lines := strings.Fields(stdout.String())
	if len(lines) == 0 {
		return "", fmt.Errorf("build SchemaBot from %s: %s printed no image", c.Root, script)
	}
	return lines[len(lines)-1], nil
}

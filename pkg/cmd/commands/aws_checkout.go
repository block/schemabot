package commands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// awsCheckout is a SchemaBot checkout whose Terraform module create uses,
// so a build that is not a release runs the module it was built with.
type awsCheckout struct {
	Root string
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
		slog.Debug("not using a checkout's module: the git checkout has no go.mod", "root", root)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", filepath.Join(root, "go.mod"), err)
	}
	if !strings.HasPrefix(string(goMod), "module github.com/block/schemabot\n") {
		slog.Debug("not using a checkout's module: the git checkout is not SchemaBot", "root", root)
		return nil, nil
	}
	if !fileExists(filepath.Join(root, "terraform", "aws", "main.tf")) {
		slog.Debug("not using the checkout's module: it has no AWS module", "root", root)
		return nil, nil
	}
	return &awsCheckout{Root: root}, nil
}

// gitTopLevel is the root of the git checkout the current folder is in.
func gitTopLevel(ctx context.Context) (string, bool) {
	out, err := exec.CommandContext(ctx, "git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		slog.Debug("not using a checkout's module: the current folder is not in a git checkout", "error", err)
		return "", false
	}
	return strings.TrimSpace(string(out)), true
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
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

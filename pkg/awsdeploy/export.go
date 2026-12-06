package awsdeploy

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

//go:embed root/README.md
var exportReadme []byte

// exportedFiles are the root folder's files an export copies. The lock file
// pins the provider versions the setup was created with, so the first plan in
// the new folder matches; it is absent only if Terraform never ran. main.tf is
// written fresh from the setup's settings.
var exportedFiles = []string{"seed.sh", ".terraform.lock.hcl"}

// Export copies the root folder in dir, which s describes, to target, with a
// README holding the checklist for production. The copy keeps the same S3
// state, so a plan there shows no changes. Its main.tf takes a connected
// App's credentials as variables instead of reading the files on this
// machine, so it runs on any machine; no credential is copied into it.
// target must be empty or not exist, so an export never overwrites
// someone's files.
func Export(dir, target string, s Settings) error {
	entries, err := os.ReadDir(target)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return fmt.Errorf("read %s: %w", target, err)
	case len(entries) > 0:
		return fmt.Errorf("%s is not empty; export into a new folder", target)
	}
	if err := os.MkdirAll(target, 0o755); err != nil {
		return fmt.Errorf("create %s: %w", target, err)
	}
	s.Exported = true
	moduleSource, err := rebaseModuleSource(dir, target, s.ModuleSource)
	if err != nil {
		return err
	}
	s.ModuleSource = moduleSource
	var main bytes.Buffer
	if err := mainTemplate.Execute(&main, s); err != nil {
		return fmt.Errorf("render main.tf for %s: %w", s.Name, err)
	}
	if err := os.WriteFile(filepath.Join(target, "main.tf"), main.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", filepath.Join(target, "main.tf"), err)
	}
	for _, name := range exportedFiles {
		content, err := os.ReadFile(filepath.Join(dir, name))
		if errors.Is(err, fs.ErrNotExist) && name == ".terraform.lock.hcl" {
			continue
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", filepath.Join(dir, name), err)
		}
		if err := os.WriteFile(filepath.Join(target, name), content, 0o644); err != nil {
			return fmt.Errorf("write %s: %w", filepath.Join(target, name), err)
		}
	}
	if err := os.WriteFile(filepath.Join(target, "README.md"), exportReadme, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", filepath.Join(target, "README.md"), err)
	}
	return nil
}

// rebaseModuleSource keeps a module on disk reachable from the exported
// folder. Terraform reads a source that starts with ./ or ../ as a path from
// the folder it runs in, so a module from a checkout, recorded as a path from
// the setup's folder, is worked out again from target. Any other source is
// an address that reads the same from anywhere.
func rebaseModuleSource(dir, target, source string) (string, error) {
	if !strings.HasPrefix(source, "./") && !strings.HasPrefix(source, "../") {
		return source, nil
	}
	module, err := filepath.Abs(filepath.Join(dir, filepath.FromSlash(source)))
	if err != nil {
		return "", fmt.Errorf("find the module %s from %s: %w", source, dir, err)
	}
	from, err := filepath.Abs(target)
	if err != nil {
		return "", fmt.Errorf("find %s: %w", target, err)
	}
	rel, err := filepath.Rel(from, module)
	if err != nil {
		return "", fmt.Errorf("find the module %s from %s: %w", module, target, err)
	}
	rel = filepath.ToSlash(rel)
	if !strings.HasPrefix(rel, "../") {
		rel = "./" + rel
	}
	return rel, nil
}

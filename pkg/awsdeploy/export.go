package awsdeploy

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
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

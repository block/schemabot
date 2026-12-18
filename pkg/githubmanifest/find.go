package githubmanifest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// appDirPrefix starts the name of every directory Save creates. Save's
// staging directories start with a dot, so they never match.
const appDirPrefix = "github-app-"

// DefaultCredentialsDir is where create-app saves each App's credentials:
// ~/.schemabot/credentials.
func DefaultCredentialsDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("find the home directory for ~/.schemabot/credentials: %w", err)
	}
	return filepath.Join(home, ".schemabot", "credentials"), nil
}

// FindSaved returns every App that Save left under root, ordered by
// directory. A root that does not exist holds no Apps. An entry named like
// an App directory that does not hold all of an App's files, holds an empty
// secret, or leaves a secret readable by other users is an error, so a
// half-deleted or exposed App is reported rather than skipped. A symbolic
// link to an App directory is followed, and a file named like one is
// skipped with a warning.
func FindSaved(root string) ([]Saved, error) {
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read saved GitHub Apps in %s: %w", root, err)
	}
	var found []Saved
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), appDirPrefix) {
			slog.Debug("skipped an entry that create-app did not save", "path", filepath.Join(root, e.Name()))
			continue
		}
		dir := filepath.Join(root, e.Name())
		info, err := os.Stat(dir)
		if err != nil {
			return nil, fmt.Errorf("read the saved GitHub App in %s: %w", dir, err)
		}
		if !info.IsDir() {
			slog.Warn("skipped a file named like a saved GitHub App; create-app saves each App in a directory", "path", dir)
			continue
		}
		saved, err := ReadSaved(dir)
		if err != nil {
			return nil, err
		}
		found = append(found, saved)
	}
	sort.Slice(found, func(i, j int) bool { return found[i].Dir < found[j].Dir })
	return found, nil
}

// ReadSaved reads one App directory that Save wrote.
func ReadSaved(dir string) (Saved, error) {
	data, err := os.ReadFile(filepath.Join(dir, AppFile))
	if err != nil {
		return Saved{}, fmt.Errorf("read the saved GitHub App in %s: %w", dir, err)
	}
	var app App
	if err := json.Unmarshal(data, &app); err != nil {
		return Saved{}, fmt.Errorf("decode %s in %s: %w", AppFile, dir, err)
	}
	if app.ID == 0 {
		return Saved{}, fmt.Errorf("%s in %s has no app ID", AppFile, dir)
	}
	saved := Saved{
		App:           app,
		Dir:           dir,
		PrivateKey:    filepath.Join(dir, PrivateKeyFile),
		WebhookSecret: filepath.Join(dir, WebhookSecretFile),
	}
	for _, path := range []string{saved.PrivateKey, saved.WebhookSecret} {
		if err := checkSecretFile(path); err != nil {
			return Saved{}, fmt.Errorf("the saved GitHub App %s in %s: %w", app.Slug, dir, err)
		}
	}
	logo := filepath.Join(dir, LogoFile)
	if _, err := os.Stat(logo); err == nil {
		saved.Logo = logo
	} else {
		slog.Debug("the saved GitHub App has no logo file", "app", app.Slug, "dir", dir, "error", err)
	}
	return saved, nil
}

// checkSecretFile confirms that a secret Save wrote is still a private,
// readable, non-empty file, so a server never starts with an App whose
// credentials cannot work.
func checkSecretFile(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", path)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("%s is readable by other users (mode %04o); run chmod 600 on it", path, perm)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return fmt.Errorf("%s is empty", path)
	}
	return nil
}

package githubmanifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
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
// directory. A root that does not exist holds no Apps. A directory that Save
// created but that no longer holds all of an App's files is an error, so a
// half-deleted App is reported rather than skipped.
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
		if !e.IsDir() || !strings.HasPrefix(e.Name(), appDirPrefix) {
			continue
		}
		saved, err := readSaved(filepath.Join(root, e.Name()))
		if err != nil {
			return nil, err
		}
		found = append(found, saved)
	}
	sort.Slice(found, func(i, j int) bool { return found[i].Dir < found[j].Dir })
	return found, nil
}

// readSaved reads one App directory that Save wrote.
func readSaved(dir string) (Saved, error) {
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
		info, err := os.Stat(path)
		if err != nil {
			return Saved{}, fmt.Errorf("the saved GitHub App %s in %s: %w", app.Slug, dir, err)
		}
		if !info.Mode().IsRegular() {
			return Saved{}, fmt.Errorf("the saved GitHub App %s in %s: %s is not a regular file", app.Slug, dir, path)
		}
	}
	return saved, nil
}

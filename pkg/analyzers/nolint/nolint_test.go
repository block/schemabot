// Package nolint keeps lint suppressions out of SchemaBot: when a linter
// flags code, the code changes.
package nolint

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var directive = regexp.MustCompile(`//\s*nolint\b`)

func TestNoLintSuppressions(t *testing.T) {
	assert.Empty(t, suppressions(t, filepath.Join("..", "..", "..")),
		"fix the code the linter flags instead of suppressing it with a nolint comment")
}

// suppressions lists every nolint directive under root as "path:line".
func suppressions(t *testing.T, root string) []string {
	var found []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && strings.HasPrefix(d.Name(), ".") && path != root {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(data), "\n") {
			if directive.MatchString(line) {
				found = append(found, fmt.Sprintf("%s:%d", rel, i+1))
			}
		}
		return nil
	})
	require.NoError(t, err)
	return found
}

// Package nolint keeps lint suppressions out of SchemaBot: when a linter
// flags code, the code changes. It is a repository check run as a test, not
// an analyzer like its neighbors under pkg/analyzers.
package nolint

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// directive matches a comment that is a nolint directive, in either comment
// form. Prose that mentions one later in a comment, or a string literal that
// holds one, is not a directive.
var directive = regexp.MustCompile(`^(//|/\*)\s*nolint\b`)

func TestNoLintSuppressions(t *testing.T) {
	assert.Empty(t, suppressions(t, filepath.Join("..", "..", "..")),
		"fix the code the linter flags instead of suppressing it with a nolint comment")
}

// suppressions lists every nolint directive in the Go files under root as
// "path:line". Fixtures under testdata are not compiled or linted, so they
// are skipped.
func suppressions(t *testing.T, root string) []string {
	var found []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && path != root && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		for _, group := range f.Comments {
			for _, c := range group.List {
				if directive.MatchString(c.Text) {
					found = append(found, fmt.Sprintf("%s:%d", rel, fset.Position(c.Pos()).Line))
				}
			}
		}
		return nil
	})
	require.NoError(t, err)
	return found
}

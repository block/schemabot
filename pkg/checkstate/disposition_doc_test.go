package checkstate

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The CLI guide's disposition table is the reference an operator reads for the
// codes `checks show` prints, so it must list every reason code and nothing
// else. A code added here without a row, or a row left behind by a removed
// code, fails this test.
func TestCLIGuideListsEveryDisposition(t *testing.T) {
	t.Parallel()

	assert.Equal(t, reasonCodesInSource(t), dispositionsInCLIGuide(t),
		"docs/cli.md#dispositions must have exactly one row per Reason constant in checkstate.go")
}

// reasonCodesInSource reads the value of every Reason* constant declared in
// checkstate.go, sorted.
func reasonCodesInSource(t *testing.T) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "checkstate.go", nil, 0)
	require.NoError(t, err)

	var codes []string
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			codes = append(codes, reasonValues(t, spec.(*ast.ValueSpec))...)
		}
	}
	require.NotEmpty(t, codes, "no Reason constants found in checkstate.go")
	slices.Sort(codes)
	return codes
}

func reasonValues(t *testing.T, spec *ast.ValueSpec) []string {
	t.Helper()
	var values []string
	for i, name := range spec.Names {
		if !strings.HasPrefix(name.Name, "Reason") || i >= len(spec.Values) {
			continue
		}
		lit, ok := spec.Values[i].(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			continue
		}
		value, err := strconv.Unquote(lit.Value)
		require.NoError(t, err)
		values = append(values, value)
	}
	return values
}

var dispositionRow = regexp.MustCompile("^\\| `([a-z_]+)` \\|")

// dispositionsInCLIGuide reads the first column of the table under the CLI
// guide's "Dispositions" heading, sorted.
func dispositionsInCLIGuide(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile("../../docs/cli.md")
	require.NoError(t, err)

	_, section, found := strings.Cut(string(raw), "\n#### Dispositions\n")
	require.True(t, found, "docs/cli.md has no \"#### Dispositions\" heading")
	if end := strings.Index(section, "\n#"); end >= 0 {
		section = section[:end]
	}

	var codes []string
	for line := range strings.SplitSeq(section, "\n") {
		if match := dispositionRow.FindStringSubmatch(line); match != nil {
			codes = append(codes, match[1])
		}
	}
	slices.Sort(codes)
	return codes
}

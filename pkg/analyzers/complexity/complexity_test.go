// Package complexity keeps SchemaBot's functions from growing past a size a
// reader can hold in their head.
package complexity

import (
	"bufio"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	maxComplexity = 30
	maxLines      = 150
	baselineFile  = "baseline.txt"
)

var update = flag.Bool("update", false, "rewrite baseline.txt from the current code")

// funcSize is a function's cyclomatic complexity and its length in lines.
type funcSize struct {
	complexity, lines int
}

// TestFunctionsStayUnderTheLimits fails when a function crosses the complexity
// or length limit, or when a function that is already over one grows. The
// functions over a limit today are listed in baseline.txt with their current
// size, so the list can only get shorter and its entries smaller.
func TestFunctionsStayUnderTheLimits(t *testing.T) {
	current := overLimit(t, filepath.Join("..", "..", ".."))
	if *update {
		require.NoError(t, os.WriteFile(baselineFile, formatBaseline(current), 0o600))
		return
	}
	baseline := readBaseline(t)
	for _, key := range slices.Sorted(maps.Keys(current)) {
		now := current[key]
		was, listed := baseline[key]
		if !listed {
			assert.Failf(t, "new function over the limit",
				"%s has complexity %d and %d lines; the limits are %d and %d. Split it along its steps, or turn a long chain of branches into a table.",
				key, now.complexity, now.lines, maxComplexity, maxLines)
			continue
		}
		if now.complexity > was.complexity || now.lines > was.lines {
			assert.Failf(t, "function over the limit grew",
				"%s grew from complexity %d and %d lines to %d and %d. Move the new work into a helper with its own name rather than growing the function.",
				key, was.complexity, was.lines, now.complexity, now.lines)
		}
	}
}

// overLimit measures every non-test, non-generated function under pkg/ and
// cmd/ and returns those over either limit, keyed by file and function name.
func overLimit(t *testing.T, root string) map[string]funcSize {
	t.Helper()
	m := measurer{t: t, root: root, fset: token.NewFileSet(), sizes: map[string]funcSize{}}
	for _, dir := range []string{"pkg", "cmd"} {
		require.NoError(t, filepath.WalkDir(filepath.Join(root, dir), m.visit), "measure functions under %s", dir)
	}
	return m.sizes
}

// measurer collects the functions over a limit, keyed by file and name.
type measurer struct {
	t     *testing.T
	root  string
	fset  *token.FileSet
	sizes map[string]funcSize
}

func (m measurer) visit(path string, d fs.DirEntry, err error) error {
	if err != nil {
		return err
	}
	if d.IsDir() && d.Name() == "testdata" {
		return filepath.SkipDir
	}
	if !isProductionGoFile(path, d) {
		return nil
	}
	return m.file(path)
}

func isProductionGoFile(path string, d fs.DirEntry) bool {
	isGo := !d.IsDir() && strings.HasSuffix(path, ".go")
	return isGo && !strings.HasSuffix(path, "_test.go")
}

func (m measurer) file(path string) error {
	file, err := parser.ParseFile(m.fset, path, nil, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	if ast.IsGenerated(file) {
		return nil
	}
	rel, err := filepath.Rel(m.root, path)
	if err != nil {
		return fmt.Errorf("relative path of %s: %w", path, err)
	}
	for _, decl := range file.Decls {
		m.decl(filepath.ToSlash(rel), decl)
	}
	return nil
}

// decl measures a function declaration, or each function literal a
// package-level var assigns, named by its variable.
func (m measurer) decl(rel string, decl ast.Decl) {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Body != nil {
			m.function(rel, funcName(d), d, d.Body)
		}
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			m.varFuncs(rel, spec)
		}
	}
}

func (m measurer) varFuncs(rel string, spec ast.Spec) {
	vs, ok := spec.(*ast.ValueSpec)
	if !ok {
		return
	}
	for i, value := range vs.Values {
		if lit, ok := value.(*ast.FuncLit); ok && i < len(vs.Names) {
			m.function(rel, vs.Names[i].Name, lit, lit.Body)
		}
	}
}

// function records a function or function literal when it is over a limit.
func (m measurer) function(rel, name string, fn ast.Node, body *ast.BlockStmt) {
	key := rel + " " + name
	_, seen := m.sizes[key]
	require.False(m.t, seen, "%s names two functions over the limit; the baseline cannot tell them apart", key)
	size := funcSize{
		complexity: cyclomatic(body),
		lines:      m.fset.Position(fn.End()).Line - m.fset.Position(fn.Pos()).Line + 1,
	}
	if size.complexity > maxComplexity || size.lines > maxLines {
		m.sizes[key] = size
	}
}

// cyclomatic counts the independent paths through a function body: one, plus
// one per branch point.
func cyclomatic(body *ast.BlockStmt) int {
	paths := 1
	ast.Inspect(body, func(n ast.Node) bool {
		paths += branchPoints(n)
		return true
	})
	return paths
}

// branchPoints is one for an if, a loop, a non-default case, or an && or ||,
// and zero for any other node.
func branchPoints(n ast.Node) int {
	switch node := n.(type) {
	case *ast.IfStmt, *ast.ForStmt, *ast.RangeStmt:
		return 1
	case *ast.CaseClause:
		return boolToInt(node.List != nil)
	case *ast.CommClause:
		return boolToInt(node.Comm != nil)
	case *ast.BinaryExpr:
		return boolToInt(node.Op == token.LAND || node.Op == token.LOR)
	}
	return 0
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// funcName names a function as Receiver.Method, or by its bare name.
func funcName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	recv := fn.Recv.List[0].Type
	if star, ok := recv.(*ast.StarExpr); ok {
		recv = star.X
	}
	switch generic := recv.(type) {
	case *ast.IndexExpr:
		recv = generic.X
	case *ast.IndexListExpr:
		recv = generic.X
	}
	if ident, ok := recv.(*ast.Ident); ok {
		return ident.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}

func readBaseline(t *testing.T) map[string]funcSize {
	t.Helper()
	f, err := os.Open(baselineFile)
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()
	baseline := map[string]funcSize{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		var path, name string
		var size funcSize
		_, err := fmt.Sscanf(line, "%s %s %d %d", &path, &name, &size.complexity, &size.lines)
		require.NoError(t, err, "baseline line %q", line)
		baseline[path+" "+name] = size
	}
	require.NoError(t, scanner.Err())
	return baseline
}

func formatBaseline(sizes map[string]funcSize) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "# Functions over complexity %d or %d lines, with their current size.\n", maxComplexity, maxLines)
	b.WriteString("# Columns: file, function, complexity, lines. Regenerate with:\n")
	b.WriteString("#   go test ./pkg/analyzers/complexity -update\n")
	for _, key := range slices.Sorted(maps.Keys(sizes)) {
		fmt.Fprintf(&b, "%s %d %d\n", key, sizes[key].complexity, sizes[key].lines)
	}
	return []byte(b.String())
}

// TestOverLimitMeasuresDeclaredFunctionsAndVarLiterals measures a fixture tree:
// an oversized function and an oversized package-level function literal are
// reported, while a small function and an oversized test function are not.
func TestOverLimitMeasuresDeclaredFunctionsAndVarLiterals(t *testing.T) {
	root := t.TempDir()
	branches := strings.Repeat("\tif x > 0 {\n\t\tx--\n\t}\n", maxComplexity)
	big := func(name string) string { return "func " + name + "(x int) int {\n" + branches + "\treturn x\n}\n" }
	writeTree(t, root, map[string]string{
		"pkg/x/x.go":      "package x\n\n" + big("Big") + "\nvar bigLiteral = " + big("") + "\nfunc small() {}\n",
		"pkg/x/x_test.go": "package x\n\n" + big("bigTest"),
		"cmd/y/main.go":   "package main\n\nfunc main() {}\n",
	})

	assert.Equal(t, map[string]funcSize{
		"pkg/x/x.go Big":        {complexity: maxComplexity + 1, lines: 3*maxComplexity + 3},
		"pkg/x/x.go bigLiteral": {complexity: maxComplexity + 1, lines: 3*maxComplexity + 3},
	}, overLimit(t, root))
}

func writeTree(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		path := filepath.Join(root, rel)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
}

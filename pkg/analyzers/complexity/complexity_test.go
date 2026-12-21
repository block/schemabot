// Package complexity keeps SchemaBot's functions from growing past a
// cyclomatic complexity a reader can hold in their head.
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
	maxComplexity = 15
	baselineFile  = "baseline.txt"
	updateCommand = "go test ./pkg/analyzers/complexity -update"
)

var update = flag.Bool("update", false, "rewrite baseline.txt from the current code")

// TestFunctionsStayUnderTheComplexityLimit fails when a function crosses the
// complexity limit, or when a function that is already over it grows. The
// functions over the limit today are listed in baseline.txt with their current
// complexity, so the list can only get shorter and its entries smaller.
func TestFunctionsStayUnderTheComplexityLimit(t *testing.T) {
	current := overLimit(t, filepath.Join("..", "..", ".."))
	if *update {
		require.NoError(t, os.WriteFile(baselineFile, formatBaseline(current), 0o600))
		return
	}
	for _, problem := range compare(readBaseline(t), current) {
		assert.Fail(t, problem)
	}
}

// compare lists every way the code differs from the baseline. The baseline
// must match the code exactly: a function that shrinks or drops under the
// limit fails until the baseline records it, so a stale allowance can never
// absorb later growth unseen.
func compare(baseline, current map[string]int) []string {
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(current)) {
		was, listed := baseline[key]
		now := current[key]
		switch {
		case !listed:
			problems = append(problems, fmt.Sprintf("%s has complexity %d; the limit is %d. Split it along its steps, or turn a long chain of branches into a table.", key, now, maxComplexity))
		case now > was:
			problems = append(problems, fmt.Sprintf("%s grew from complexity %d to %d. Move the new work into a helper with its own name rather than adding branches to the function.", key, was, now))
		case now < was:
			problems = append(problems, fmt.Sprintf("%s shrank from complexity %d to %d. Run %s so the baseline records it.", key, was, now, updateCommand))
		}
	}
	for _, key := range slices.Sorted(maps.Keys(baseline)) {
		if _, ok := current[key]; !ok {
			problems = append(problems, fmt.Sprintf("%s is no longer over the limit, or no longer exists. Run %s to remove it from the baseline.", key, updateCommand))
		}
	}
	return problems
}

// overLimit measures every non-test, non-generated function in the module and
// returns the complexity of those over the limit, keyed by file and function
// name.
func overLimit(t *testing.T, root string) map[string]int {
	t.Helper()
	m := measurer{t: t, root: root, fset: token.NewFileSet(), sizes: map[string]int{}, names: map[string]int{}}
	require.NoError(t, filepath.WalkDir(root, m.visit), "measure functions under %s", root)
	return m.sizes
}

// measurer collects the functions over the limit, keyed by file and name.
// names counts every function seen under each key, so a repeated name such as
// a second init gets an ordinal instead of colliding with the first.
type measurer struct {
	t     *testing.T
	root  string
	fset  *token.FileSet
	sizes map[string]int
	names map[string]int
}

func (m measurer) visit(path string, d fs.DirEntry, err error) error {
	if err != nil {
		return err
	}
	if d.IsDir() && isSkippedDir(path, m.root, d.Name()) {
		return filepath.SkipDir
	}
	if !isProductionGoFile(path, d) {
		return nil
	}
	return m.file(path)
}

// isSkippedDir skips test fixtures and hidden directories such as .git.
func isSkippedDir(path, root, name string) bool {
	return path != root && (name == "testdata" || strings.HasPrefix(name, "."))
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

// decl measures a function declaration, or each function literal in a
// package-level var's value, named by its variable.
func (m measurer) decl(rel string, decl ast.Decl) {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Body != nil {
			m.function(rel, funcName(d), d.Body)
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
		if i < len(vs.Names) {
			m.literals(rel, vs.Names[i].Name, value)
		}
	}
}

// literals measures each function literal in a var's value, whether the value
// is the literal itself or a composite literal such as a map of handlers. A
// literal nested inside another is part of the outer one's complexity.
func (m measurer) literals(rel, name string, value ast.Expr) {
	ast.Inspect(value, func(n ast.Node) bool {
		lit, ok := n.(*ast.FuncLit)
		if ok {
			m.function(rel, name, lit.Body)
		}
		return !ok
	})
}

// function records a function or function literal when it is over the limit.
func (m measurer) function(rel, name string, body *ast.BlockStmt) {
	key := rel + " " + name
	m.names[key]++
	if n := m.names[key]; n > 1 {
		key = fmt.Sprintf("%s#%d", key, n)
	}
	if complexity := cyclomatic(body); complexity > maxComplexity {
		m.sizes[key] = complexity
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

func readBaseline(t *testing.T) map[string]int {
	t.Helper()
	f, err := os.Open(baselineFile)
	require.NoError(t, err)
	defer func() { require.NoError(t, f.Close()) }()
	baseline := map[string]int{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		var path, name string
		var complexity int
		_, err := fmt.Sscanf(line, "%s %s %d", &path, &name, &complexity)
		require.NoError(t, err, "baseline line %q", line)
		baseline[path+" "+name] = complexity
	}
	require.NoError(t, scanner.Err())
	return baseline
}

func formatBaseline(sizes map[string]int) []byte {
	var b strings.Builder
	excess := 0
	for _, size := range sizes {
		excess += size - maxComplexity
	}
	fmt.Fprintf(&b, "# Functions over cyclomatic complexity %d, with their current complexity.\n", maxComplexity)
	fmt.Fprintf(&b, "# Progress: %d functions over the limit, %d branches over it in total. Both should only go down.\n", len(sizes), excess)
	b.WriteString("# Columns: file, function, complexity. Regenerate with:\n")
	b.WriteString("#   go test ./pkg/analyzers/complexity -update\n")
	for _, key := range slices.Sorted(maps.Keys(sizes)) {
		fmt.Fprintf(&b, "%s %d\n", key, sizes[key])
	}
	return []byte(b.String())
}

// TestOverLimitMeasuresDeclaredFunctionsAndVarLiterals measures a fixture tree:
// oversized functions, package-level function literals (alone or in a map),
// and two init functions are reported wherever they live in the module, while
// a small function, an oversized test function and a fixture under testdata
// are not.
func TestOverLimitMeasuresDeclaredFunctionsAndVarLiterals(t *testing.T) {
	root := t.TempDir()
	branches := strings.Repeat("\tif x > 0 {\n\t\tx--\n\t}\n", maxComplexity)
	big := func(name string) string { return "func " + name + "(x int) int {\n" + branches + "\treturn x\n}\n" }
	bigInit := "func init() {\n\tx := 0\n" + branches + "\t_ = x\n}\n"
	writeTree(t, root, map[string]string{
		"pkg/x/x.go":            "package x\n\n" + big("Big") + "\nvar bigLiteral = " + big("") + "\nvar table = map[string]func(int) int{\"a\": " + strings.TrimSuffix(big(""), "\n") + ",\n}\n\n" + bigInit + bigInit + "\nfunc small() {}\n",
		"pkg/x/x_test.go":       "package x\n\n" + big("bigTest"),
		"tools/y/y.go":          "package y\n\n" + big("Tool"),
		"pkg/x/testdata/z/z.go": "package z\n\n" + big("Fixture"),
	})

	assert.Equal(t, map[string]int{
		"pkg/x/x.go Big":        maxComplexity + 1,
		"pkg/x/x.go bigLiteral": maxComplexity + 1,
		"pkg/x/x.go table":      maxComplexity + 1,
		"pkg/x/x.go init":       maxComplexity + 1,
		"pkg/x/x.go init#2":     maxComplexity + 1,
		"tools/y/y.go Tool":     maxComplexity + 1,
	}, overLimit(t, root))
}

// TestCompareRequiresTheBaselineToMatchTheCode checks each way the code can
// differ from the baseline: a new function over the limit, one that grew, one
// that shrank, and one that left the list. An unchanged entry passes.
func TestCompareRequiresTheBaselineToMatchTheCode(t *testing.T) {
	baseline := map[string]int{"a.go Same": 20, "a.go Grew": 20, "a.go Shrank": 20, "a.go Gone": 20}
	current := map[string]int{"a.go Same": 20, "a.go Grew": 21, "a.go Shrank": 19, "a.go New": 16}

	assert.Equal(t, []string{
		"a.go Grew grew from complexity 20 to 21. Move the new work into a helper with its own name rather than adding branches to the function.",
		"a.go New has complexity 16; the limit is 15. Split it along its steps, or turn a long chain of branches into a table.",
		"a.go Shrank shrank from complexity 20 to 19. Run " + updateCommand + " so the baseline records it.",
		"a.go Gone is no longer over the limit, or no longer exists. Run " + updateCommand + " to remove it from the baseline.",
	}, compare(baseline, current))
}

func writeTree(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for rel, content := range files {
		path := filepath.Join(root, rel)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	}
}

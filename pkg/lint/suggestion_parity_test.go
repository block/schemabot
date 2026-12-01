package lint

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A lint finding carries two separate things: a message saying what is wrong,
// and the linter's advice on what to change. An operator reading a finding
// SchemaBot will not fix for them only has something to act on when the advice
// is there, so a rule that offers it on one engine and withholds it on another
// gives the same schema defect a different UX depending on the database behind
// it. These cases run the same defect through both dialects and hold the two
// to the same answer.
func TestSuggestionParityAcrossEngines(t *testing.T) {
	cases := []struct {
		linter string
		mysql  string
		pg     string
	}{
		{
			linter: postgresLinterPrimaryKey,
			mysql:  "CREATE TABLE orders (id INT AUTO_INCREMENT PRIMARY KEY) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;",
			pg:     "CREATE TABLE orders (id integer PRIMARY KEY);",
		},
		{
			linter: postgresLinterHasFloat,
			mysql:  "CREATE TABLE orders (id BIGINT AUTO_INCREMENT PRIMARY KEY, amount FLOAT) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;",
			pg:     "CREATE TABLE orders (id bigint PRIMARY KEY, amount real);",
		},
		{
			linter: postgresLinterNameCase,
			mysql:  "CREATE TABLE Orders (id BIGINT AUTO_INCREMENT PRIMARY KEY) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;",
			pg:     `CREATE TABLE "Orders" (id bigint PRIMARY KEY);`,
		},
		{
			linter: postgresLinterRedundantIndexes,
			mysql: "CREATE TABLE orders (id BIGINT AUTO_INCREMENT PRIMARY KEY, a INT, b INT, " +
				"KEY k_a (a), KEY k_ab (a, b)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;",
			pg: "CREATE TABLE orders (id bigint PRIMARY KEY, a integer, b integer);\n" +
				"CREATE INDEX k_a ON orders (a);\nCREATE INDEX k_ab ON orders (a, b);",
		},
	}

	linter := New()

	for _, tc := range cases {
		t.Run(tc.linter, func(t *testing.T) {
			mysqlResults, err := linter.LintSchema(map[string]string{"orders.sql": tc.mysql})
			require.NoError(t, err)
			pgResults, err := linter.LintPostgresSchema(map[string]string{"orders": tc.pg})
			require.NoError(t, err)

			mysqlFinding, ok := findByLinter(mysqlResults, tc.linter)
			require.True(t, ok, "MySQL did not report %s; the case no longer exercises the rule", tc.linter)
			pgFinding, ok := findByLinter(pgResults, tc.linter)
			require.True(t, ok, "PostgreSQL did not report %s; the case no longer exercises the rule", tc.linter)

			assert.Equal(t, mysqlFinding.Suggestion != "", pgFinding.Suggestion != "",
				"%s offers advice on one engine and not the other: MySQL %q, PostgreSQL %q",
				tc.linter, mysqlFinding.Suggestion, pgFinding.Suggestion)
		})
	}

	// A rule the PostgreSQL audit reports with no case above is a rule whose
	// advice nothing holds to its MySQL counterpart. The rules are read from
	// the audit's own source rather than from a list kept beside it, so a new
	// rule cannot escape this check by being left off that list.
	covered := make(map[string]bool, len(cases))
	for _, tc := range cases {
		covered[tc.linter] = true
	}
	reported := postgresReportedRules(t)
	require.NotEmpty(t, reported, "found no rule the PostgreSQL audit reports; the source scan no longer matches the audit")
	for _, name := range reported {
		assert.True(t, covered[name], "rule %q has no cross-engine suggestion case", name)
	}
}

// postgresReportedRules returns every rule name the PostgreSQL audit can put
// on a finding, read from every non-test file of this package so a rule built
// in a new file is still seen: each postgresLinter string constant, and the
// value of each Linter field set in a composite literal. A Linter value that is
// not a string constant or literal is a rule name only known at run time. In a
// postgres file that fails the test, since this check can no longer see the
// rule; elsewhere it is a finding passed through from another linter, such as
// Spirit's, and carries no rule of the PostgreSQL audit's own.
func postgresReportedRules(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	fset := token.NewFileSet()
	files := map[string]*ast.File{}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)
		files[name] = file
	}
	require.Contains(t, files, "postgres.go", "the source scan did not find the PostgreSQL audit")

	constants := map[string]string{}
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				vs := spec.(*ast.ValueSpec)
				for i, name := range vs.Names {
					if i >= len(vs.Values) {
						continue
					}
					if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						value, err := strconv.Unquote(lit.Value)
						require.NoError(t, err)
						constants[name.Name] = value
					}
				}
			}
		}
	}

	seen := map[string]bool{}
	var rules []string
	add := func(rule string) {
		if !seen[rule] {
			seen[rule] = true
			rules = append(rules, rule)
		}
	}
	for name, value := range constants {
		if strings.HasPrefix(name, "postgresLinter") {
			add(value)
		}
	}
	for name, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			kv, ok := n.(*ast.KeyValueExpr)
			if !ok {
				return true
			}
			if key, ok := kv.Key.(*ast.Ident); !ok || key.Name != "Linter" {
				return true
			}
			switch v := kv.Value.(type) {
			case *ast.Ident:
				if value, ok := constants[v.Name]; ok {
					add(value)
					return true
				}
			case *ast.BasicLit:
				if v.Kind == token.STRING {
					value, err := strconv.Unquote(v.Value)
					require.NoError(t, err)
					add(value)
					return true
				}
			}
			require.Falsef(t, strings.HasPrefix(name, "postgres"),
				"Linter is set from %s in %s, which this check cannot resolve to a rule name",
				types.ExprString(kv.Value), name)
			return true
		})
	}
	sort.Strings(rules)
	return rules
}

func findByLinter(results []Result, linter string) (Result, bool) {
	for _, r := range results {
		if r.Linter == linter {
			return r, true
		}
	}
	return Result{}, false
}

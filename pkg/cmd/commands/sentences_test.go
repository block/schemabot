package commands

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cliSemicolonClause is a semicolon that ends one clause and starts another:
// it follows a word, a closing parenthesis, a quote, or a format verb, and a
// word or a flag follows it. A semicolon followed by a code span or a number
// separates list items, which stays allowed. The trade-off is that a clause
// opening with a code span or a digit is not caught, and neither is one that
// follows a code span.
var cliSemicolonClause = regexp.MustCompile(`[A-Za-z0-9)%"'’]; +(-{1,2}[A-Za-z]|[A-Za-z])`)

// Every message the CLI prints, returns as an error, or shows as flag help
// says one thing per sentence. Log lines are left out: they are read by
// whoever runs the server, through log search, not by the person at the
// terminal. Code that only Go reads, such as an `if x := f(); x != ""`
// header, never sits inside a string literal, so it cannot match.
func TestCLIMessagesUseSentencesNotSemicolonChains(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	var chained []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		require.NoError(t, err, "parse %s", name)
		chained = append(chained, chainedLiterals(fset, file)...)
	}
	assert.Empty(t, chained, "CLI messages that join clauses with a semicolon; write each as its own sentence")
}

// The guard reads returned errors, printed lines, and flag help, catches a
// clause that opens with a flag, and skips the arguments of log calls.
func TestChainedLiteralsSkipsLogCalls(t *testing.T) {
	src := `package p
type cmd struct {
	Repo string ` + "`help:\"Repository to scan; omit it with --all\"`" + `
}
func f() error {
	slog.Warn("could not read the profile; naming it anyway")
	logger.Debug("config lists apps; not looking further")
	fmt.Println("Endpoint changed; the login was cleared.")
	fmt.Println("Only one name is allowed; --all lists the rest.")
	return fmt.Errorf("the lock is held; add -y to take it")
}`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "p.go", src, parser.SkipObjectResolution)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"p.go:3: `help:\"Repository to scan; omit it with --all\"`",
		`p.go:8: "Endpoint changed; the login was cleared."`,
		`p.go:9: "Only one name is allowed; --all lists the rest."`,
		`p.go:10: "the lock is held; add -y to take it"`,
	}, chainedLiterals(fset, file))
}

func chainedLiterals(fset *token.FileSet, file *ast.File) []string {
	var chained []string
	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && isLogCall(call) {
			return false
		}
		lit, ok := node.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		text, err := strconv.Unquote(lit.Value)
		if err != nil {
			text = lit.Value
		}
		if cliSemicolonClause.MatchString(text) {
			pos := fset.Position(lit.Pos())
			chained = append(chained, pos.Filename+":"+strconv.Itoa(pos.Line)+": "+lit.Value)
		}
		return true
	})
	return chained
}

// isLogCall reports whether call writes a log line through slog or a logger
// variable, whose text is for log search rather than the terminal. Only a
// receiver named slog, log, or logger counts, so a line logged through any
// other value is checked like a message.
func isLogCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	recv, ok := sel.X.(*ast.Ident)
	if !ok {
		return false
	}
	return recv.Name == "slog" || recv.Name == "logger" || recv.Name == "log"
}

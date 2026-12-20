// Package sentencecheck finds message text that joins clauses with a
// semicolon. A message states each fact as its own sentence (UX-12), so a
// reader finds the part they can act on without parsing a chain.
package sentencecheck

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// semicolonClause is a semicolon that ends one clause and starts another:
// it follows a word, a closing parenthesis, a quote, or a format verb, and a
// word or a flag follows it. A semicolon followed by a code span or a number
// separates list items, which stays allowed.
var semicolonClause = regexp.MustCompile(`[A-Za-z0-9)%"'’]; +(-{1,2}[A-Za-z]|[A-Za-z])`)

// Finding is a string literal whose text chains clauses with a semicolon.
type Finding struct {
	Pos token.Position
	// Literal is the literal as written in the source, quotes included.
	Literal string
	// Text is the literal's value.
	Text string
}

func (f Finding) String() string {
	return f.Pos.Filename + ":" + strconv.Itoa(f.Pos.Line) + ": " + f.Literal
}

// Chained reports whether text joins two clauses with a semicolon.
func Chained(text string) bool {
	return semicolonClause.MatchString(text)
}

// File returns the chained string literals in file, skipping the arguments of
// log calls: a log line is read through log search by whoever runs the
// server, not by the person the message is for.
func File(fset *token.FileSet, file *ast.File) []Finding {
	var findings []Finding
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
		if Chained(text) {
			findings = append(findings, Finding{Pos: fset.Position(lit.Pos()), Literal: lit.Value, Text: text})
		}
		return true
	})
	return findings
}

// Dir returns the chained string literals in the Go files of dir, leaving
// out its tests.
func Dir(dir string) ([]Finding, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read package directory %s: %w", dir, err)
	}
	fset := token.NewFileSet()
	var findings []Finding
	for _, entry := range entries {
		if !isSourceFile(entry) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		findings = append(findings, File(fset, file)...)
	}
	return findings, nil
}

// isSourceFile reports whether entry is a Go file other than a test.
func isSourceFile(entry os.DirEntry) bool {
	name := entry.Name()
	return !entry.IsDir() && strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")
}

// logMethods are the methods of slog.Logger and the log package that write a
// line.
var logMethods = map[string]bool{
	"Debug": true, "Info": true, "Warn": true, "Error": true,
	"DebugContext": true, "InfoContext": true, "WarnContext": true, "ErrorContext": true,
	"Log": true, "LogAttrs": true, "Print": true, "Printf": true, "Println": true,
}

// isLogCall reports whether call writes a log line through the slog or log
// package, or through a value named like a logger (logger, s.logger,
// cfg.Logger, c.log()).
func isLogCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !logMethods[sel.Sel.Name] {
		return false
	}
	recv := receiverName(sel.X)
	return recv == "slog" || recv == "log" || strings.HasSuffix(strings.ToLower(recv), "logger")
}

// receiverName is the last name in a call's receiver: logger, s.logger and
// c.logger() all name "logger".
func receiverName(expr ast.Expr) string {
	switch x := expr.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return x.Sel.Name
	case *ast.CallExpr:
		return receiverName(x.Fun)
	default:
		return ""
	}
}

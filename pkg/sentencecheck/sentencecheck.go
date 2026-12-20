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
	"slices"
	"strconv"
	"strings"
)

// semicolonClause is a semicolon that ends one clause and starts another:
// it opens the literal or follows a word, a closing parenthesis, a quote, a
// code span, or a format verb, and a word, a flag, or a format verb follows
// it. A semicolon
// followed by a code span or a number separates list items, which stays
// allowed.
var semicolonClause = regexp.MustCompile(`(^|[A-Za-z0-9)%"'’` + "`" + `]); +(-{1,2}[A-Za-z]|[A-Za-z]|%[a-z])`)

// wrappedCause is a wrapped error spliced between sentences with a colon:
// "x: %w. Do y" puts the cause in the middle of the message, and "x. Do y:
// %w" puts it after the next step. Either way the reader has to find where
// the program's text ends and the cause begins. The cause goes in
// parentheses before the next step instead: "x (%w). Do y".
var wrappedCause = regexp.MustCompile(`: %[wv]\. +[A-Z]|\. +[A-Z][^.]*: %[wv]$`)

// splicedText is the same splice with a %s or %q. Those verbs also fill
// labels and lists ("Shards: %s. Apply again"), so the splice is a chain only
// when its argument is an error's text (see splicesErrorText).
var splicedText = regexp.MustCompile(`: %[sq]\. +[A-Z]|\. +[A-Z][^.]*: %[sq]$`)

// formatVerb is one fmt verb: its flags, width and precision, then the verb.
var formatVerb = regexp.MustCompile(`%[-+# 0-9.*\[\]]*[a-zA-Z%]`)

// formatArg is the index of the format argument of the fmt calls that build
// a message.
var formatArg = map[string]int{"Errorf": 0, "Sprintf": 0, "Printf": 0, "Fprintf": 1}

// Finding is a string literal whose text chains clauses with a semicolon, or
// splices a wrapped cause between sentences with a colon.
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

// Chained reports whether text joins two clauses with a semicolon, or puts a
// wrapped cause between sentences with a colon.
func Chained(text string) bool {
	return semicolonClause.MatchString(text) || wrappedCause.MatchString(text)
}

// File returns the chained string literals in file, skipping the arguments of
// log calls: a log line is read through log search by whoever runs the
// server, not by the person the message is for.
func File(fset *token.FileSet, file *ast.File) []Finding {
	var findings []Finding
	ast.Inspect(file, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			if isLogCall(call) {
				return false
			}
			if f, ok := splicesErrorText(fset, call); ok {
				findings = append(findings, f)
			}
			return true
		}
		pieces, ok := message(node)
		if !ok {
			return true
		}
		if f := pieces.finding(fset); Chained(f.Text) {
			findings = append(findings, f)
		}
		return false
	})
	return findings
}

// splicesErrorText reports a format call that splices an error's text in
// with a colon, "x: %s. Do y" where the %s is err.Error() or a field holding
// it. A format that is already chained is left to the literal's own finding.
func splicesErrorText(fset *token.FileSet, call *ast.CallExpr) (Finding, bool) {
	f, args, ok := literalFormat(fset, call)
	if !ok || Chained(f.Text) {
		return Finding{}, false
	}
	for _, match := range splicedText.FindAllStringIndex(f.Text, -1) {
		verb := len(formatVerb.FindAllString(f.Text[:strings.LastIndex(f.Text[:match[1]], "%")], -1))
		if verb < len(args) && namesAnError(args[verb]) {
			return f, true
		}
	}
	return Finding{}, false
}

// literalFormat returns the format of a fmt call that builds a message, and
// the arguments its verbs read. A format with a value in it is left out,
// since its verbs cannot be counted.
func literalFormat(fset *token.FileSet, call *ast.CallExpr) (Finding, []ast.Expr, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return Finding{}, nil, false
	}
	at, ok := formatArg[sel.Sel.Name]
	if !ok || len(call.Args) <= at {
		return Finding{}, nil, false
	}
	pieces := operands(call.Args[at])
	if slices.ContainsFunc(pieces, isNotStringLiteral) {
		return Finding{}, nil, false
	}
	return pieces.finding(fset), call.Args[at+1:], true
}

func isNotStringLiteral(expr ast.Expr) bool { return !isStringLiteral(expr) }

// namesAnError reports whether expr reads an error: a value named err or
// ending in Err, or an Error field or method.
func namesAnError(expr ast.Expr) bool {
	found := false
	ast.Inspect(expr, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.Ident:
			found = found || x.Name == "err" || strings.HasSuffix(x.Name, "Err")
		case *ast.SelectorExpr:
			found = found || x.Sel.Name == "Error"
		}
		return !found
	})
	return found
}

// stringPieces are the operands of one message, in order: a string literal,
// or a concatenation of literals and other values, such as
// "saving failed: %s; " + "generate a new key". Checking the joined text
// catches a chain split across the operands.
type stringPieces []ast.Expr

// message returns the pieces of node when node is a string literal or a
// concatenation with at least one string literal in it.
func message(node ast.Node) (stringPieces, bool) {
	expr, ok := node.(ast.Expr)
	if !ok {
		return nil, false
	}
	pieces := operands(expr)
	return pieces, slices.ContainsFunc(pieces, isStringLiteral)
}

// operands flattens a chain of + into its operands. Any other expression is
// one operand.
func operands(expr ast.Expr) stringPieces {
	if sum, ok := expr.(*ast.BinaryExpr); ok && sum.Op == token.ADD {
		return append(operands(sum.X), operands(sum.Y)...)
	}
	return stringPieces{expr}
}

func isStringLiteral(expr ast.Expr) bool {
	lit, ok := expr.(*ast.BasicLit)
	return ok && lit.Kind == token.STRING
}

// finding joins the pieces into the text a reader would see. A value that is
// not a literal stands in as a word, since it fills a clause at runtime.
func (p stringPieces) finding(fset *token.FileSet) Finding {
	var literals, text []string
	for _, piece := range p {
		lit, ok := piece.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			literals = append(literals, "…")
			text = append(text, "value")
			continue
		}
		literals = append(literals, lit.Value)
		text = append(text, unquote(lit.Value))
	}
	return Finding{Pos: fset.Position(p[0].Pos()), Literal: strings.Join(literals, " + "), Text: strings.Join(text, "")}
}

// unquote returns a literal's value, or the literal as written when it does
// not unquote.
func unquote(literal string) string {
	text, err := strconv.Unquote(literal)
	if err != nil {
		return literal
	}
	return text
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

// logHelpers are the methods a type defines to log with its own attributes,
// such as the comment observer's o.logInfo(apply, msg).
var logHelpers = map[string]bool{
	"logDebug": true, "logInfo": true, "logWarn": true, "logError": true,
}

// isLogCall reports whether call writes a log line through the slog or log
// package, or through a value named like a logger (logger, s.logger,
// cfg.Logger, c.log()), or through a type's own log helper.
func isLogCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	if logHelpers[sel.Sel.Name] {
		return true
	}
	if !logMethods[sel.Sel.Name] {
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

package templates

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// An error message quotes the PR author's input, so an @handle in it must not
// notify anyone. Mentions outside a code span are written as inline code; code
// spans SchemaBot wrote stay as they are; HTML escaping stays as it was.
func TestErrorDetailMarkdown(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "a user mention and a team mention are written as code",
			in:   "ask @octocat or @acme/dba-team",
			want: "ask <code>@octocat</code> or <code>@acme/dba-team</code>",
		},
		{
			name: "a mention inside quotes keeps the escaped quotes",
			in:   `database "@acme/dba-team" is not configured on this server`,
			want: "database &#34;<code>@acme/dba-team</code>&#34; is not configured on this server",
		},
		{
			name: "a span SchemaBot wrote is unchanged",
			in:   "SchemaBot could not reach the remote deployment `pie` for target `orders-staging`.",
			want: "SchemaBot could not reach the remote deployment `pie` for target `orders-staging`.",
		},
		{
			name: "a mention already inside a code span is unchanged",
			in:   "database `@acme/dba-team` is not configured",
			want: "database `@acme/dba-team` is not configured",
		},
		{
			name: "only the mention outside the span is rewritten",
			in:   "`@octocat` and @hubot",
			want: "`@octocat` and <code>@hubot</code>",
		},
		{
			name: "a code span keeps a query's operators and quotes as written",
			in:   "rows duplicate it; list them with `SELECT ref, count(*) FROM ONLY public.orders GROUP BY 1 HAVING count(*) > 1 LIMIT 20` & `WHERE ref <> 'x'`",
			want: "rows duplicate it; list them with `SELECT ref, count(*) FROM ONLY public.orders GROUP BY 1 HAVING count(*) > 1 LIMIT 20` &amp; `WHERE ref <> 'x'`",
		},
		{
			name: "a code span that runs across lines is escaped",
			in:   "see `a\n<b>bold</b>` here",
			want: "see `a\n&lt;b&gt;bold&lt;/b&gt;` here",
		},
		{
			name: "HTML is still escaped",
			in:   `<b>bold</b> & 'single' "double quoted"`,
			want: "&lt;b&gt;bold&lt;/b&gt; &amp; &#39;single&#39; &#34;double quoted&#34;",
		},
		{
			name: "a quoted identifier reads as code",
			in:   "existing rows in \"orders\" hold `NULL` in column \"coupon_code\"",
			want: "existing rows in `orders` hold `NULL` in column `coupon_code`",
		},
		{
			name: "a quoted schema-qualified name reads as code",
			in:   `index "public"."users_email_idx" was not built`,
			want: "index `public`.`users_email_idx` was not built",
		},
		{
			name: "an identifier inside a code span is left as written",
			in:   "list them with `SELECT * FROM \"orders\" LIMIT 20`",
			want: "list them with `SELECT * FROM \"orders\" LIMIT 20`",
		},
		{
			name: "a character reference stays text",
			in:   "&#64;octocat and &#x40;octocat",
			want: "&amp;#64;octocat and &amp;#x40;octocat",
		},
		{
			name: "an address names nobody",
			in:   "write to dba@example.com",
			want: "write to dba@example.com",
		},
		{
			name: "mentions that touch share one element",
			in:   "@octocat@hubot",
			want: "<code>@octocat@hubot</code>",
		},
		{
			name: "a lone backtick before a mention cannot pair with anything",
			in:   "unmatched ` before @octocat",
			want: "unmatched ` before <code>@octocat</code>",
		},
		{
			name: "a backslash before a mention cannot hide the element",
			in:   `\@octocat`,
			want: `\\<code>@octocat</code>`,
		},
		{
			name: "an escaped backslash before a mention is left alone",
			in:   `\\@octocat`,
			want: `\\<code>@octocat</code>`,
		},
		{
			name: "backticks a blank line apart form no span",
			in:   "a `x\n\n@octocat y` b",
			want: "a `x\n\n<code>@octocat</code> y` b",
		},
		{
			name: "escaped backticks open no span, so the mention between them is prose",
			in:   "failed on \\` x @octocat y\\` today",
			want: "failed on \\` x <code>@octocat</code> y\\` today",
		},
		{
			name: "an escaped backslash before a backtick leaves the span open",
			in:   "failed on \\\\` x @octocat y` today",
			want: "failed on \\\\` x @octocat y` today",
		},
		{
			name: "the backtick after an escaped one opens the span",
			in:   "a \\``@octocat` b",
			want: "a \\` `@octocat` b",
		},
		{
			name: "a span across one line break is kept",
			in:   "a `x\n@octocat y` b",
			want: "a `x\n@octocat y` b",
		},
		{
			name: "text with no mention is only escaped",
			in:   "failed to fetch repository contents",
			want: "failed to fetch repository contents",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, errorDetailMarkdown(tc.in))
		})
	}
}

// The generic command-failure comment holds a multi-line detail inside its
// blockquote and writes the mentions in it as code.
func TestRenderGenericErrorWritesMentionsAsCode(t *testing.T) {
	body := RenderGenericError(SchemaErrorData{
		Timestamp:   "2026-07-16 18:56:00",
		CommandName: "plan",
		ErrorDetail: "database \"@acme/dba-team\" is not configured on this server\nnotify @octocat\nSchemaBot could not reach `pie`.",
	})

	assert.Contains(t, body, "> database &#34;<code>@acme/dba-team</code>&#34; is not configured on this server\n"+
		"> notify <code>@octocat</code>\n"+
		"> SchemaBot could not reach `pie`.")
	assert.NotContains(t, body, " @octocat")
	assert.NotContains(t, body, "\"@acme")
}

// Backticks a blank line apart look like a code span around a mention, but
// Markdown never carries a span across a blank line, so the mention is prose
// and the comment writes it as code.
func TestRenderGenericErrorWritesMentionsAsCodeAcrossABlankLine(t *testing.T) {
	body := RenderGenericError(SchemaErrorData{Timestamp: "2026-07-16 18:56:00", CommandName: "plan", ErrorDetail: "statement `a\n\n@octocat b` failed"})

	assert.Contains(t, body, "> statement `a\n> \n> <code>@octocat</code> b` failed")
}

// Every renderer that puts an error message into comment markdown writes the
// mentions in it as code.
func TestErrorRenderersWriteMentionsAsCode(t *testing.T) {
	const detail = `database "@acme/dba-team" is not configured, ask @octocat`
	const want = "database &#34;<code>@acme/dba-team</code>&#34; is not configured, ask <code>@octocat</code>"

	failedShard := ShardStatus{Shard: "-80", State: state.ApplyOperation.Failed, Error: detail}
	renderers := map[string]func() string{
		"generic error": func() string {
			return RenderGenericError(SchemaErrorData{Timestamp: "t", CommandName: "apply", ErrorDetail: detail})
		},
		"apply error block": func() string {
			var sb strings.Builder
			writeErrorBlock(&sb, glyph.Failed, detail)
			return sb.String()
		},
		"table error line": func() string {
			var sb strings.Builder
			writeTableErrorLine(&sb, glyph.Failed, detail)
			return sb.String()
		},
		"control rejection": func() string {
			return RenderControlRejections([]ControlRejectionData{{Operation: "stop", Message: detail}})
		},
		"rollback not accepted": func() string {
			return RenderRollbackNotAccepted("orders", "staging", detail)
		},
		"plan errors": func() string {
			var sb strings.Builder
			writeErrors(&sb, []string{detail})
			return sb.String()
		},
		"aggregate first failure": func() string {
			var sb strings.Builder
			writeAggregateFirstFailure(&sb, &presentation.Deployment{Name: "pie", Error: detail})
			return sb.String()
		},
		"first failed shard": func() string {
			var sb strings.Builder
			writeShardedFailure(&sb, ShardedApplyData{Keyspaces: []ShardedKeyspace{{Keyspace: "ks", Shards: []ShardStatus{failedShard}}}})
			return sb.String()
		},
		"apply-level failure": func() string {
			var sb strings.Builder
			writeShardedFailure(&sb, ShardedApplyData{State: state.Apply.Failed, ErrorMessage: detail})
			return sb.String()
		},
		"one reason for several shards": func() string {
			var sb strings.Builder
			second := failedShard
			second.Shard = "80-"
			writeShardFailureReasons(&sb, []ShardStatus{failedShard, second}, 2)
			return sb.String()
		},
		"several reasons for several shards": func() string {
			var sb strings.Builder
			second := ShardStatus{Shard: "80-", State: state.ApplyOperation.Failed, Error: "other " + detail}
			writeShardFailureReasons(&sb, []ShardStatus{failedShard, second}, 2)
			return sb.String()
		},
		"finalizer failure": func() string {
			var sb strings.Builder
			writeFinalizerFailure(&sb, &FinalizerFailure{Keyspace: "ks", State: state.ApplyOperation.Failed, Error: detail})
			return sb.String()
		},
		"shard status cell": func() string {
			return shardStatusCell(failedShard)
		},
		"engine reason in a folded exempt-table summary": func() string {
			var sb strings.Builder
			tables := []string{"a", "b", "c", "d", "e", "f"}
			writeExemptTables(&sb, []ExemptTablesData{{Namespace: "ks", Tables: tables, Reason: detail}}, "staging")
			return sb.String()
		},
	}
	for name, render := range renderers {
		t.Run(name, func(t *testing.T) {
			out := render()
			assert.Contains(t, out, want)
			assert.NotContains(t, strings.ReplaceAll(out, "<code>@", ""), "@octocat", "the only @octocat is inside a code element")
		})
	}
}

// An engine's reason for leaving tables in place shows in the folded summary
// of a long exempt-table list, which GitHub renders as HTML. A mention there
// at the start of the reason or inside backticks is written as code, and an
// email address is left as text.
func TestExemptTablesSummaryWritesEveryMentionFormAsCode(t *testing.T) {
	var sb strings.Builder
	tables := []string{"a", "b", "c", "d", "e", "f"}
	writeExemptTables(&sb, []ExemptTablesData{{Namespace: "ks", Tables: tables, Reason: "@octocat owns these; mail dba@example.com; see `@hubot`"}}, "staging")

	assert.Contains(t, sb.String(), "(<code>@octocat</code> owns these; mail dba@example.com; see `<code>@hubot</code>`)</summary>")
}

// escapesOfNonErrorText lists the html.EscapeString uses in this package that
// escape text which is not an error message, keyed by enclosing function and
// the escaping expression, with why the text cannot carry an error.
var escapesOfNonErrorText = map[string]string{
	"escapeMultilineCodeSpan: html.EscapeString(span)":                                  "the code-span half of errorDetailMarkdown; a mention inside a code span notifies nobody",
	"writeLastUpdatedFooter: html.EscapeString(timestamp)":                              "a timestamp SchemaBot formats",
	"escapeRelativeTimeDatetime: html.EscapeString(timestamp)":                          "a timestamp SchemaBot formats",
	"writeAggregateFirstFailure: html.EscapeString(failure.Name)":                       "a deployment name from config",
	"writeDeploymentSummaryList: html.EscapeString(d.Label)":                            "a status label SchemaBot writes",
	"writeDeploymentDetailSections: html.EscapeString(flattenIdentifier(g.Deployment))": "a deployment name from config",
	"writeDeploymentDetailSections: html.EscapeString(d.Label)":                         "a status label SchemaBot writes",
	"siblingDerivedStatus: html.EscapeString(ui.CapitalizeFirst(d.Label))":              "a status label SchemaBot writes",
	"deploymentTagHTML: html.EscapeString(flattenIdentifier(d.Name))":                   "a deployment name from config",
	"writeChangedStatements: html.EscapeString(flattenIdentifier(change.Path))":         "a schema file path from the PR",
	"writeShardedFailure: html.EscapeString(s.Shard)":                                   "a shard name",
	"writeFinalizerFailure: html.EscapeString(f.Keyspace)":                              "a keyspace name",
	"writeShardStatuses: html.EscapeString(g.label)":                                    "a status label SchemaBot writes",
	"shardStatusCell: html.EscapeString(s.Label)":                                       "a status label SchemaBot writes",
	"writeExemptTablesGroup: html.EscapeString(capitalizeFirst(env))":                   "an environment name from config",
	"writeExemptTablesGroup: html.EscapeString(flattenIdentifier(group.Namespace))":     "a namespace name from the target's catalog",
	"exemptCauseHTML: html.EscapeString(cause.Text)":                                    "wording SchemaBot writes for a known exemption reason",
	"exemptCauseHTML: html.EscapeString(cause.Setting)":                                 "a configuration key SchemaBot names",
	"summaryCode: html.EscapeString(flattenIdentifier(name))":                           "an identifier set in a code element",
}

// html.EscapeString and escapeInlineMarkdown leave a mention live, so an error
// message escaped with either notifies whoever the message names. Every
// html.EscapeString in this package is either errorDetailMarkdown's own,
// handed straight to codeMentionTags, or listed in escapesOfNonErrorText, and
// escapeInlineMarkdown is called only by escapeProseWords, whose callers write
// mentions as code; a new renderer that escapes an error any other way fails
// here rather than in review. Text written with no escape at all, such as a
// bare %s, is outside what this test can see.
//
// An allowlist entry is keyed by its function and the escaped expression, not
// by the call, so a second escape of the same expression in the same function
// matches the entry. Such a call is reviewed against the reason the entry
// gives: the path and namespace entries are safe because they sit inside a
// code element.
func TestErrorTextIsEscapedOnlyThroughErrorDetailMarkdown(t *testing.T) {
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	fset := token.NewFileSet()
	seen := map[string]bool{}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)
		htmlName := importName(file, "html")
		for _, decl := range file.Decls {
			function := "package scope"
			if fn, ok := decl.(*ast.FuncDecl); ok {
				function = fn.Name.Name
			}
			if function != "escapeInlineMarkdown" && function != "escapeProseWords" {
				for _, call := range callsOf(decl, "escapeInlineMarkdown") {
					assert.Fail(t, "escapeInlineMarkdown outside escapeProseWords",
						"%s: %s escapes text with escapeInlineMarkdown, which leaves a mention in it live. "+
							"Route error text through errorDetailMarkdown, or prose through escapeProse.",
						fset.Position(call.Pos()), function)
				}
			}
			if htmlName == "" {
				continue
			}
			for _, use := range htmlEscapeUses(decl, htmlName) {
				if function == "errorDetailMarkdown" || use.mentionsAsCode {
					continue
				}
				key := function + ": " + types.ExprString(use.expr)
				seen[key] = true
				_, allowed := escapesOfNonErrorText[key]
				assert.True(t, allowed, "%s: %s escapes text with html.EscapeString, which leaves a mention in it live. "+
					"Route error text through errorDetailMarkdown; add %q to escapesOfNonErrorText only if what it escapes is not error text.",
					fset.Position(use.expr.Pos()), key, key)
			}
		}
	}
	for key := range escapesOfNonErrorText {
		assert.True(t, seen[key], "escapesOfNonErrorText lists %q, which no longer appears in the package; remove it", key)
	}
}

// htmlEscapeUse is one reference to html.EscapeString: the call, or the bare
// function value when it is not called in place.
type htmlEscapeUse struct {
	expr ast.Expr
	// mentionsAsCode is set when the escaped text goes straight into
	// codeMentionTags, which writes its mentions as code.
	mentionsAsCode bool
}

// htmlEscapeUses finds every reference to html.EscapeString under node.
func htmlEscapeUses(node ast.Node, htmlName string) []htmlEscapeUse {
	var uses []htmlEscapeUse
	var stack []ast.Node
	ast.Inspect(node, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		if sel, ok := n.(*ast.SelectorExpr); ok && isPackageFunc(sel, htmlName, "EscapeString") {
			use := htmlEscapeUse{expr: sel}
			if call, ok := stack[len(stack)-1].(*ast.CallExpr); ok && call.Fun == sel {
				use.expr = call
				if len(stack) >= 2 {
					if outer, ok := stack[len(stack)-2].(*ast.CallExpr); ok {
						ident, ok := outer.Fun.(*ast.Ident)
						use.mentionsAsCode = ok && ident.Name == "codeMentionTags"
					}
				}
			}
			uses = append(uses, use)
		}
		stack = append(stack, n)
		return true
	})
	return uses
}

// callsOf finds every call of the package function name under node.
func callsOf(node ast.Node, name string) []*ast.CallExpr {
	var calls []*ast.CallExpr
	ast.Inspect(node, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if ident, ok := call.Fun.(*ast.Ident); ok && ident.Name == name {
				calls = append(calls, call)
			}
		}
		return true
	})
	return calls
}

func isPackageFunc(sel *ast.SelectorExpr, pkg, name string) bool {
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == pkg && sel.Sel.Name == name
}

// importName returns the name file refers to the package at path by, or ""
// when file does not import it.
func importName(file *ast.File, path string) string {
	for _, spec := range file.Imports {
		if p, err := strconv.Unquote(spec.Path.Value); err != nil || p != path {
			continue
		}
		if spec.Name != nil {
			return spec.Name.Name
		}
		return path
	}
	return ""
}

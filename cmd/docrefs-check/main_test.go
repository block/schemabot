package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const widgetSource = `package widget

const MaxWidgets = 3

type Widget struct{ Name string }

func (w *Widget) Spin() {}

func NewWidget() *Widget { return &Widget{} }

type Alias = Widget

type Count int
`

// writeTree writes files, keyed by slash path, under a fresh directory.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		full := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
	}
	return root
}

func TestDocRefsReportsOnlyWhatDoesNotResolve(t *testing.T) {
	tests := []struct {
		name string
		doc  string
		want []string // references reported, in order
	}{
		{"existing path", "See `pkg/widget/widget.go`.", nil},
		{"existing directory", "See `pkg/widget/`.", nil},
		{"missing path", "See `pkg/widget/gone.go`.", []string{"pkg/widget/gone.go"}},
		{"path with a line number", "See `pkg/widget/widget.go:12`.", nil},
		{"relative path from the doc", "See `../pkg/widget/gone.go`.", []string{"../pkg/widget/gone.go"}},
		{"path of unknown root is prose", "Use `owner/repo` or `schema/mydb`.", nil},
		{"glob and placeholder paths are skipped", "Run `pkg/...` or `pkg/<name>/x.go`.", nil},
		{"existing link", "[w](../pkg/widget/widget.go#L3)", nil},
		{"missing link", "[w](../pkg/widget/gone.go)", []string{"../pkg/widget/gone.go"}},
		{"link relative to the doc directory", "[w](sibling.md) [x](missing.md)", []string{"missing.md"}},
		{"url and anchor links are skipped", "[a](https://example.com/x) [b](#top) [c](mailto:a@b.c)", nil},
		{"link inside a code span is not a link", "`[x](missing.md)`", nil},
		{"fenced block is skipped", "```\n`pkg/widget/gone.go` widget.Gone\n```", nil},
		{"declared qualified name", "`widget.MaxWidgets` and `widget.NewWidget()`", nil},
		{"missing qualified name", "`widget.Gone`", []string{"widget.Gone"}},
		{"method and field", "`widget.Widget.Spin` and `widget.Widget.Name`", nil},
		{"missing method", "`widget.Widget.Stop`", []string{"widget.Widget.Stop"}},
		{"alias member is not checked", "`widget.Alias.Spin` and `widget.Alias.Anything`", nil},
		{"type over a builtin keeps its members checked", "`widget.Count.Add`", []string{"widget.Count.Add"}},
		{"package outside the module is skipped", "`http.Client` and `time.Duration`", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pkg/widget/widget.go": widgetSource,
				"docs/sibling.md":      "sibling",
				"docs/doc.md":          tt.doc,
			})
			problems, err := run(root, filepath.Join(root, "allowlist.txt"))
			require.NoError(t, err)
			assert.Len(t, problems, len(tt.want), "%v", problems)
			for i, ref := range tt.want {
				assert.Contains(t, problems[i], "`"+ref+"`")
			}
		})
	}
}

// The module's own grpc package must not stand in for google.golang.org/grpc,
// whose names the index cannot see.
func TestDocRefsSkipsAPackageNameSharedWithAnExternalImport(t *testing.T) {
	root := writeTree(t, map[string]string{
		"go.mod":               "module example.com/m\n",
		"e2e/grpc/helpers.go":  "package grpc\n\nfunc Dial() {}\n",
		"pkg/server/server.go": "package server\n\nimport _ \"google.golang.org/grpc\"\n",
		"pkg/widget/widget.go": widgetSource,
		"docs/doc.md":          "`grpc.NewServer` and `*grpc.Server`, but not `widget.Gone`",
	})
	problems, err := run(root, filepath.Join(root, "allowlist.txt"))
	require.NoError(t, err)
	require.Len(t, problems, 1, "%v", problems)
	assert.Contains(t, problems[0], "`widget.Gone`")
}

func TestDocRefsChecksOnlyTheDocsInScope(t *testing.T) {
	root := writeTree(t, map[string]string{
		"README.md":                "`pkg/gone.go`",
		"docs/nested/a.md":         "`pkg/gone.go`",
		"pkg/thing/README.md":      "`pkg/gone.go`",
		"pkg/thing/NOTES.md":       "`pkg/gone.go`",
		"examples/README.md":       "`pkg/gone.go`",
		"docs/nested/not-a-doc.go": "package nested",
	})
	problems, err := run(root, filepath.Join(root, "allowlist.txt"))
	require.NoError(t, err)
	require.Len(t, problems, 3)
	assert.Contains(t, problems[0], "README.md:1:")
	assert.Contains(t, problems[1], "docs/nested/a.md:1:")
	assert.Contains(t, problems[2], "pkg/thing/README.md:1:")
}

func TestAllowlistPermitsAReferenceAndRejectsStaleEntries(t *testing.T) {
	files := map[string]string{
		"pkg/widget/widget.go": widgetSource,
		"docs/a.md":            "`pkg/gone.go`",
		"docs/b.md":            "`pkg/gone.go`",
		"allowlist.txt": "# comment\n" +
			"docs/a.md pkg/gone.go  # only in a\n" +
			"pkg/never-cited.go  # nothing cites this\n",
	}
	root := writeTree(t, files)
	problems, err := run(root, filepath.Join(root, "allowlist.txt"))
	require.NoError(t, err)
	require.Len(t, problems, 2)
	assert.Contains(t, problems[0], "allowlist.txt:3: allowlist entry matches nothing")
	assert.Contains(t, problems[1], "docs/b.md:1:")
}

func TestAllowlistEntryNeedsAReason(t *testing.T) {
	root := writeTree(t, map[string]string{"allowlist.txt": "pkg/gone.go\n"})
	_, err := run(root, filepath.Join(root, "allowlist.txt"))
	assert.ErrorContains(t, err, "want `[doc] reference  # why`")
}

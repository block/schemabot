// Command docrefs-check fails when a doc cites a repo path or Go name that no
// longer exists, so a refactor that renames or moves code cannot leave the
// docs pointing at nothing.
//
// It reads docs/**/*.md, the top-level README.md, and pkg/**/README.md, and
// checks what sits inside backticks and markdown link targets:
//
//   - a repo path (`pkg/tern/grpc_client.go`) or a relative link exists;
//   - a qualified Go name (`storage.MaxWebhookEventAttempts`, or
//     `storage.Apply.State`) is declared in a package of that name in this
//     module.
//
// Fenced code blocks, config keys, flags, environment variables, and SQL and
// shell snippets are not checked. Intentional exceptions go in the allowlist.
//
// Usage, from the repository root:
//
//	go run ./cmd/docrefs-check
package main

import (
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	root := flag.String("root", ".", "repository root")
	allowFile := flag.String("allowlist", "cmd/docrefs-check/allowlist.txt", "allowlist file, relative to the root")
	flag.Parse()

	problems, err := run(*root, filepath.Join(*root, *allowFile))
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
	if len(problems) > 0 {
		for _, p := range problems {
			fmt.Println(p)
		}
		fmt.Fprintln(os.Stderr, "error: a doc cites a path or Go name that does not exist. Fix the doc, or add an allowlist entry with a reason")
		os.Exit(1)
	}
}

// run checks every doc under root and returns one line per problem.
func run(root, allowPath string) ([]string, error) {
	allow, err := loadAllowlist(allowPath, root)
	if err != nil {
		return nil, err
	}
	r, files, err := newRepo(root)
	if err != nil {
		return nil, err
	}
	for _, err := range r.skipped {
		fmt.Fprintln(os.Stderr, "warning: skipped a Go file that does not parse:", err)
	}
	var problems []string
	for _, doc := range filterDocs(files) {
		content, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(doc)))
		if err != nil {
			return nil, err
		}
		for _, f := range (&docChecker{repo: r, doc: doc}).check(string(content)) {
			if !allow.permits(f) {
				problems = append(problems, fmt.Sprintf("%s:%d: %s: `%s`", f.doc, f.line, f.msg, f.ref))
			}
		}
	}
	problems = append(problems, allow.unused()...)
	sort.Strings(problems)
	return problems, nil
}

// newRepo indexes the Go code under root. It also returns every file under
// root, as slash paths, so the caller can pick out the docs.
func newRepo(root string) (*repo, []string, error) {
	files, err := listFiles(root)
	if err != nil {
		return nil, nil, err
	}
	index, skipped := buildGoIndex(root, files)
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, nil, err
	}
	r := &repo{root: root, topLevel: map[string]bool{}, index: index, skipped: skipped}
	for _, e := range entries {
		r.topLevel[e.Name()] = true
	}
	return r, files, nil
}

// listFiles returns every file under root as a slash path, skipping hidden,
// vendored, and test data directories.
func listFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if p != root && skipDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, p)
		files = append(files, filepath.ToSlash(rel))
		return err
	})
	return files, err
}

func skipDir(name string) bool {
	return strings.HasPrefix(name, ".") || name == "node_modules" || name == "vendor" || name == "testdata"
}

// filterDocs picks the docs in scope: docs/**/*.md, the top-level README.md,
// and pkg/**/README.md.
func filterDocs(files []string) []string {
	var docs []string
	for _, f := range files {
		switch {
		case f == "README.md",
			strings.HasPrefix(f, "docs/") && strings.HasSuffix(f, ".md"),
			strings.HasPrefix(f, "pkg/") && filepath.Base(f) == "README.md":
			docs = append(docs, f)
		}
	}
	return docs
}

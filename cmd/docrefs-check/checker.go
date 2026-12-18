package main

import (
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// pathSegment is one path element: a name, ".", or "..", but never "...".
const pathSegment = `(?:\.\.?|\.?[A-Za-z0-9_][A-Za-z0-9_.-]*)`

var (
	fenceRe      = regexp.MustCompile("^(`{3,}|~{3,})(.*)$")
	codeSpanRe   = regexp.MustCompile("`([^`\n]+)`")
	linkTargetRe = regexp.MustCompile(`\]\(([^()\s]*)|^\s{0,3}\[[^\]]+\]:\s*(\S+)|(?:src|href)="([^"]+)"`)
	schemeRe     = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*:`)
	pathRe       = regexp.MustCompile(`^(` + pathSegment + `(?:/` + pathSegment + `)+/?)(?::\d+(?:-\d+)?)?$`)
	relativeRe   = regexp.MustCompile(`^\.{1,2}/`)
	qualifiedRe  = regexp.MustCompile(`^\*?([a-z][a-z0-9]*)\.([A-Z][A-Za-z0-9_]*)(?:\.([A-Za-z_][A-Za-z0-9_]*))?(?:\([^)]*\))?$`)
)

// finding is one reference that does not resolve.
type finding struct {
	doc  string // slash path of the doc, relative to the root
	line int
	ref  string
	msg  string
}

// docText is a piece of a doc, a whole line, a code span, or a link target,
// with the line it came from.
type docText struct {
	line int
	text string
}

// repo is what a reference is checked against.
type repo struct {
	root     string
	topLevel map[string]bool // names in the repository root
	index    goIndex
	skipped  []error // Go files left out of the index because they do not parse
}

func (r *repo) exists(rel string) bool {
	_, err := os.Stat(filepath.Join(r.root, filepath.FromSlash(rel)))
	return err == nil
}

// docChecker checks the references in one doc.
type docChecker struct {
	*repo
	doc string
}

func (c *docChecker) found(t docText, msg string) []finding {
	return []finding{{doc: c.doc, line: t.line, ref: t.text, msg: msg}}
}

// check returns the broken references in the doc's content. Fenced code
// blocks are skipped.
func (c *docChecker) check(content string) []finding {
	var found []finding
	var fence fenceState
	for i, line := range strings.Split(content, "\n") {
		l := docText{i + 1, line}
		if !fence.skips(l) {
			found = append(found, c.checkLine(l)...)
		}
	}
	return found
}

// fenceState tracks a fenced code block. A block opened by a run of backticks
// or tildes closes only at a run of the same character that is at least as
// long and has nothing after it, so a shorter example fence inside the block
// does not end it.
type fenceState struct {
	char byte
	size int // 0 outside a block
}

// skips reports whether a line is a fence or inside a fenced block, and moves
// past it.
func (f *fenceState) skips(l docText) bool {
	m := fenceRe.FindStringSubmatch(strings.TrimSpace(l.text))
	if m == nil {
		return f.size > 0
	}
	marker := fenceState{char: m[1][0], size: len(m[1])}
	switch {
	case f.size == 0:
		*f = marker
	case marker.closes(*f) && strings.TrimSpace(m[2]) == "":
		f.size = 0
	}
	return true
}

// closes reports whether the fence marker m is long enough, and of the right
// character, to close the block that open started.
func (m fenceState) closes(open fenceState) bool {
	return m.char == open.char && m.size >= open.size
}

// checkLine checks the paths, qualified names, and links on one line.
func (c *docChecker) checkLine(l docText) []finding {
	var found []finding
	for _, m := range codeSpanRe.FindAllStringSubmatch(l.text, -1) {
		found = append(found, c.checkSpan(docText{l.line, m[1]})...)
	}
	for _, m := range linkTargetRe.FindAllStringSubmatch(codeSpanRe.ReplaceAllString(l.text, ""), -1) {
		found = append(found, c.checkLink(docText{l.line, m[1] + m[2] + m[3]})...)
	}
	return found
}

// checkLink verifies a markdown link target, relative to the doc's directory.
func (c *docChecker) checkLink(l docText) []finding {
	target := strings.Trim(l.text, "<>")
	if i := strings.IndexAny(target, "#?"); i >= 0 {
		target = target[:i]
	}
	if !isLocalTarget(target) {
		return nil
	}
	resolved := path.Join(path.Dir(c.doc), target)
	if strings.HasPrefix(target, "/") {
		resolved = strings.TrimPrefix(path.Clean(target), "/")
	}
	if c.exists(resolved) {
		return nil
	}
	return c.found(docText{l.line, target}, "link target does not exist")
}

// isLocalTarget reports whether a link target names a file in the repository,
// not a URL, an anchor, or a template.
func isLocalTarget(target string) bool {
	return target != "" && !schemeRe.MatchString(target) && !strings.ContainsAny(target, "*{}$<>")
}

// pathCandidates returns the repo paths a code span may name, or nil when the
// span is not a path this check can judge. A span counts as a path when it has
// a slash and starts with a top-level repo entry or a relative prefix, so a
// shell snippet, URL, glob, or example value is left alone. A span starting
// with ./ may be relative to the doc or, like a command run from the
// repository root, to the root, so it has both candidates.
func (c *docChecker) pathCandidates(span string) []string {
	m := pathRe.FindStringSubmatch(span)
	if m == nil {
		return nil
	}
	switch {
	case strings.HasPrefix(m[1], "./"):
		return []string{path.Join(path.Dir(c.doc), m[1]), path.Clean(m[1])}
	case relativeRe.MatchString(m[1]):
		return []string{path.Join(path.Dir(c.doc), m[1])}
	case c.topLevel[strings.SplitN(m[1], "/", 2)[0]]:
		return []string{path.Clean(m[1])}
	}
	return nil
}

// checkSpan verifies a code span that names a repo path or a qualified Go
// name.
func (c *docChecker) checkSpan(span docText) []finding {
	candidates := c.pathCandidates(span.text)
	if candidates == nil {
		return c.checkQualified(span)
	}
	if slices.ContainsFunc(candidates, c.exists) {
		return nil
	}
	return c.found(span, "path does not exist")
}

// checkQualified verifies a qualified Go name such as
// `storage.MaxWebhookEventAttempts` or `storage.Apply.State`. A name is
// skipped unless its package is one of this module's.
func (c *docChecker) checkQualified(span docText) []finding {
	m := qualifiedRe.FindStringSubmatch(span.text)
	if m == nil || c.index[m[1]] == nil {
		return nil
	}
	pkg, name, member := m[1], m[2], m[3]
	set := c.index[pkg]
	hasMember := set.names[name+"."+member] || set.names[name+".*"]
	switch {
	case !set.names[name]:
		return c.found(span, "package "+pkg+" declares no "+name)
	case member != "" && set.types[name] && !hasMember:
		return c.found(span, "type "+name+" in package "+pkg+" has no member "+member)
	}
	return nil
}

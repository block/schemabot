package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// allowlist holds the intentional exceptions. A line is `reference` or
// `doc reference`, then `# why`. An entry that matches nothing is reported,
// so the list cannot outlive the exception.
type allowlist struct {
	path    string // shown in messages, relative to the root
	entries []*allowEntry
}

type allowEntry struct {
	doc, ref string
	line     int
	used     bool
}

func (e *allowEntry) matches(f finding) bool {
	return e.ref == f.ref && (e.doc == "" || e.doc == f.doc)
}

func loadAllowlist(path, root string) (*allowlist, error) {
	display, err := filepath.Rel(root, path)
	if err != nil {
		display = path
	}
	a := &allowlist{path: filepath.ToSlash(display)}
	content, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return a, nil
	}
	if err != nil {
		return nil, err
	}
	for i, line := range strings.Split(string(content), "\n") {
		entry, err := parseAllowEntry(line, i+1)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", a.path, i+1, err)
		}
		if entry != nil {
			a.entries = append(a.entries, entry)
		}
	}
	return a, nil
}

// parseAllowEntry parses one line. It returns nil for a blank or comment line.
func parseAllowEntry(line string, n int) (*allowEntry, error) {
	text, why, _ := strings.Cut(line, "#")
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return nil, nil
	}
	if len(fields) > 2 || strings.TrimSpace(why) == "" {
		return nil, fmt.Errorf("want `[doc] reference  # why`")
	}
	e := &allowEntry{ref: fields[len(fields)-1], line: n}
	if len(fields) == 2 {
		e.doc = fields[0]
	}
	return e, nil
}

// permits reports whether the finding is allowlisted, and marks the entry used.
func (a *allowlist) permits(f finding) bool {
	permitted := false
	for _, e := range a.entries {
		if e.matches(f) {
			e.used, permitted = true, true
		}
	}
	return permitted
}

func (a *allowlist) unused() []string {
	var out []string
	for _, e := range a.entries {
		if !e.used {
			out = append(out, fmt.Sprintf("%s:%d: allowlist entry matches nothing: %s", a.path, e.line, e.ref))
		}
	}
	return out
}

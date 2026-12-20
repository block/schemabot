package sentencecheck

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// repoRoot is the module root, relative to this package.
const repoRoot = "../.."

// unchecked lists the package directories whose messages still join clauses
// with a semicolon. The guard skips them until they are rewritten.
var unchecked = []string{
	"pkg/api",
	"pkg/apitypes",
	"pkg/tern",
}

// written lists literals whose semicolons are not SchemaBot's to rewrite,
// such as error text another program wrote, keyed by the literal's text.
var written = map[string]string{
	"value; external_id=value":                               "a field list in a status table cell",
	"text/html; charset=utf-8":                               "a MIME type",
	"lock wait timeout exceeded; try restarting transaction": "MySQL's error text, in a preview fixture",
	"Lock wait timeout exceeded; try restarting transaction": "MySQL's error text, in a preview fixture",
	"DROP COLUMN created_by; DROP COLUMN published_by":       "a list of changes, in a preview fixture",
	"; value": "the separator between plan findings, each shown on its own line",
	"CREATE TYPE app.order_status AS ENUM ('new'); CREATE TABLE billing.refunds (id bigint PRIMARY KEY);": "SQL statements, in a test fixture",
	"MODIFY COLUMN price_cents: INT → SMALLINT (potential data loss); DROP INDEX idx_category":            "a list of changes, in a preview fixture",
	"The schema change failed on the target; see the server logs for the reason.":                         "an earlier wording of the generic failure, kept to recognize reasons stored under it",
}

// Every message SchemaBot returns, prints, posts, or shows as flag help says
// one thing per sentence (UX-12). The guard reads every package under pkg/
// and cmd/, apart from the ones still listed in unchecked.
func TestMessagesUseSentencesNotSemicolonChains(t *testing.T) {
	var chained []string
	for _, dir := range packageDirs(t) {
		if slices.Contains(unchecked, dir) {
			continue
		}
		findings, err := Dir(filepath.Join(repoRoot, dir))
		require.NoError(t, err)
		for _, f := range findings {
			if _, ok := written[f.Text]; ok {
				continue
			}
			chained = append(chained, strings.TrimPrefix(f.String(), repoRoot+"/"))
		}
	}
	assert.Empty(t, chained, "messages that join clauses with a semicolon; write each as its own sentence")
}

// An entry in unchecked names a package that still has a chained message, so
// the list only shrinks: once a package is rewritten, its entry has to go.
func TestUncheckedPackagesStillHaveChainedMessages(t *testing.T) {
	for _, dir := range unchecked {
		findings, err := Dir(filepath.Join(repoRoot, dir))
		require.NoError(t, err, "unchecked package %s", dir)
		assert.NotEmpty(t, findings, "%s has no chained messages left; remove it from unchecked", dir)
	}
}

// The guard reads returned errors, printed lines, and flag help, catches a
// clause that opens with a flag, that a concatenation splits across its
// operands, or that a literal appended to a message opens, and skips the
// arguments of log calls.
func TestFileSkipsLogCalls(t *testing.T) {
	src := `package p
type cmd struct {
	Repo string ` + "`help:\"Repository to scan; omit it with --all\"`" + `
}
func f() error {
	slog.Warn("could not read the profile; naming it anyway")
	logger.Debug("config lists apps; not looking further")
	s.logger.Info("plan is stale; planning again")
	c.log().Warn("reload refused; backing off")
	o.logError(apply, "lease check failed; skipping the side effect")
	fmt.Println("Endpoint changed; the login was cleared.")
	fmt.Println("Only one name is allowed; --all lists the rest.")
	fmt.Println("Tables: ` + "`a`; `b`" + `")
	fmt.Println("Run ` + "`stop`; the next" + ` command starts it.")
	err := fmt.Errorf("saving failed: %w; "+
		"generate a new key", err)
	_ = errors.New("App " + slug + "; generate a new key")
	_ = "Tables: " + strings.Join(names, "; ")
	label += "; release or stop the rollout"
	return fmt.Errorf("the lock is held; add -y to take it")
}`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "p.go", src, parser.SkipObjectResolution)
	require.NoError(t, err)
	var got []string
	for _, f := range File(fset, file) {
		got = append(got, f.String())
	}
	assert.Equal(t, []string{
		"p.go:3: `help:\"Repository to scan; omit it with --all\"`",
		`p.go:11: "Endpoint changed; the login was cleared."`,
		`p.go:12: "Only one name is allowed; --all lists the rest."`,
		"p.go:14: \"Run `stop`; the next command starts it.\"",
		`p.go:15: "saving failed: %w; " + "generate a new key"`,
		`p.go:17: "App " + … + "; generate a new key"`,
		`p.go:19: "; release or stop the rollout"`,
		`p.go:20: "the lock is held; add -y to take it"`,
	}, got)
}

// An error's text spliced in with a colon and a %s or %q is a chain, as it is
// with %w. The same splice that fills a label or a list with other values is
// not, and neither is the error's text in parentheses.
func TestFileFindsAnErrorsTextSplicedBetweenSentences(t *testing.T) {
	src := `package p
func f(w io.Writer, err error, unread report, parseErr *syntaxError, names string) {
	_ = fmt.Errorf("exchange the code: %s. Delete the App and run this again", err)
	_ = fmt.Sprintf("Could not read %s: %q. Run it again.", repo, unread.Error)
	fmt.Fprintf(w, "The parser stopped at column %d: %s. Correct it.", col, parseErr.Message)
	_ = fmt.Sprintf("Shards: %s. Apply again without --shard.", names)
	_ = fmt.Sprintf("Requested by %s: %s. It expires at %s.", who, reason, when)
	_ = fmt.Errorf("could not exchange the code (%s). Run this again", err.Error())
}`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "p.go", src, parser.SkipObjectResolution)
	require.NoError(t, err)
	var got []string
	for _, f := range File(fset, file) {
		got = append(got, f.String())
	}
	assert.Equal(t, []string{
		`p.go:3: "exchange the code: %s. Delete the App and run this again"`,
		`p.go:4: "Could not read %s: %q. Run it again."`,
		`p.go:5: "The parser stopped at column %d: %s. Correct it."`,
	}, got)
}

// A wrapped cause spliced between sentences with a colon is a chain too,
// whether the cause sits in the middle of the message or after its next step.
// The cause in parentheses before the next step, and a plain wrap with no
// sentence around it, are not.
func TestChainedFindsAWrappedCauseBetweenSentences(t *testing.T) {
	for text, want := range map[string]bool{
		"start sample %s: %w. Retry setup":                   true,
		"connecting did not finish. Run %s to try again: %w": true,
		"tables differ: %v. Apply the types first":           true,
		"The sample %s could not start (%w). Retry setup":    false,
		"read config %s: %w":                                 false,
		"Tables: %s. Pick one":                               false,
	} {
		assert.Equal(t, want, Chained(text), text)
	}
}

// packageDirs returns every directory under pkg/ and cmd/ that holds Go
// source, relative to the module root.
func packageDirs(t *testing.T) []string {
	t.Helper()
	var dirs []string
	for _, top := range []string{"pkg", "cmd"} {
		matches, err := goSourceDirs(filepath.Join(repoRoot, top))
		require.NoError(t, err)
		dirs = append(dirs, matches...)
	}
	return dirs
}

// goSourceDirs walks root and returns, relative to the module root, each
// directory outside testdata that holds a .go file.
func goSourceDirs(root string) ([]string, error) {
	var dirs []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		if d.Name() == "testdata" {
			return filepath.SkipDir
		}
		goFiles, err := filepath.Glob(filepath.Join(path, "*.go"))
		if err != nil || len(goFiles) == 0 {
			return err
		}
		rel, err := filepath.Rel(repoRoot, path)
		dirs = append(dirs, rel)
		return err
	})
	return dirs, err
}

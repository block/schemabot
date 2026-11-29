package webhook

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/tern"
)

// targetComparisonBudget bounds the time one review gate evaluation spends
// comparing schema files on the database's target, across every file and
// every approval it checks. Each comparison has its own timeout in the API
// service; the budget keeps a slow or unreachable target from multiplying
// that timeout by the number of files and approvals. Once it is spent, each
// remaining file counts as changed.
const targetComparisonBudget = 90 * time.Second

// errTargetComparisonBudgetSpent marks a schema file left uncompared because
// the evaluation spent its target comparison budget.
var errTargetComparisonBudgetSpent = errors.New("target comparison budget spent")

// targetStatementComparer compares schema files on the environment's primary
// target for one review gate evaluation. It runs the comparisons one at a
// time against a single deadline, and remembers each answer by the four
// files' content, so a file two approvals share is compared once.
type targetStatementComparer struct {
	h           *Handler
	repo        string
	pr          int
	database    string
	environment string
	// schemaPath is the database's schema directory, which says what
	// namespace the plan runs each file in.
	schemaPath string
	budget     time.Duration

	mu       sync.Mutex
	deadline time.Time // set by the first comparison
	answers  map[[5]string]targetComparison
}

// targetComparison is the target's answer for one set of four files.
type targetComparison struct {
	same   bool
	reason string
}

func (h *Handler) newTargetStatementComparer(repo string, pr int, database, environment, schemaPath string) *targetStatementComparer {
	return &targetStatementComparer{
		h: h, repo: repo, pr: pr, database: database, environment: environment, schemaPath: schemaPath,
		budget:  targetComparisonBudget,
		answers: make(map[[5]string]targetComparison),
	}
}

// planNamespace returns the namespace a plan runs the schema file at
// filePath in: the directory it sits in under schemaPath, or schemaPath's own
// name for a file at its top. ok is false for a file outside schemaPath, as
// when the comparison followed a symlink to reach it, since only the link's
// name says the namespace then.
func planNamespace(schemaPath, filePath, environment string) (string, bool) {
	root := path.Clean(schemaPath)
	relative, inside := strings.CutPrefix(path.Clean(filePath), root+"/")
	if !inside {
		return "", false
	}
	namespace, _ := schema.NamespaceForRelativePath(relative, path.Base(root), environment)
	return namespace, true
}

// compare is a ghclient.SchemaFileChangeComparer. An error proves nothing,
// so the file counts as changed; when ctx itself was cancelled, the caller
// reports the evaluation as cancelled instead.
func (c *targetStatementComparer) compare(ctx context.Context, filePath, approvedBase, approved, headBase, head string) (bool, string, error) {
	logAttrs := []any{"repo", c.repo, "pr", c.pr, "database", c.database, "environment", c.environment, "path", filePath}
	if path.Ext(filePath) != ".sql" {
		return false, fmt.Sprintf("a PostgreSQL database applies only .sql files, so %s is not compared", path.Base(filePath)), nil
	}
	namespace, ok := planNamespace(c.schemaPath, filePath, c.environment)
	if !ok {
		c.h.logger.Debug("review gate: the schema file is outside the schema path, so the target compares it without its namespace",
			append(logAttrs, "schema_path", c.schemaPath)...)
	}
	key := [5]string{namespace, approvedBase, approved, headBase, head}

	// The gate checks approvals one at a time, so holding the lock across
	// the call costs nothing and keeps the deadline and answers consistent.
	c.mu.Lock()
	defer c.mu.Unlock()
	if answer, ok := c.answers[key]; ok {
		c.h.logger.Debug("review gate: reusing the target's answer for a schema file another approval already compared", logAttrs...)
		return answer.same, answer.reason, nil
	}
	if c.deadline.IsZero() {
		c.deadline = time.Now().Add(c.budget)
	}
	if !time.Now().Before(c.deadline) {
		c.h.logger.Warn("review gate: the target comparison budget is spent, so this schema file counts as changed",
			append(logAttrs, "budget", c.budget)...)
		return false, "", fmt.Errorf("compare schema file for database %q environment %q: %w", c.database, c.environment, errTargetComparisonBudgetSpent)
	}

	compareCtx, cancel := context.WithDeadline(ctx, c.deadline)
	defer cancel()
	same, reason, err := c.h.service.CompareSchemaFileChange(compareCtx, c.database, c.environment, namespace, approvedBase, approved, headBase, head)
	if err != nil {
		switch {
		case ctx.Err() != nil:
			c.h.logger.Info("review gate: target schema file comparison stopped because the evaluation was cancelled",
				append(logAttrs, "error", err)...)
		case errors.Is(err, tern.ErrCompareSchemaFileChangeUnsupported):
			c.h.logger.Info("review gate: the data plane cannot compare schema files, so this schema file counts as changed",
				append(logAttrs, "error", err)...)
		default:
			c.h.logger.Warn("review gate: the target could not compare a schema file, so it counts as changed",
				append(logAttrs, "error", err)...)
		}
		return false, "", err
	}
	c.answers[key] = targetComparison{same: same, reason: reason}
	return same, reason, nil
}

package spirit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/spirit/pkg/checkpoint"
	spiritmigration "github.com/block/spirit/pkg/migration"

	"github.com/block/schemabot/pkg/apitypes"
)

// resumeWindowReadTimeout bounds the read of a stopped schema change's resume
// window. The read runs inside the stop, after it has taken effect, so the
// bound is what a slow or unreachable target adds to the stop's answer. The
// read is a few small queries, and a target that cannot answer them in time
// leaves the stop standing with no window to show.
const resumeWindowReadTimeout = 3 * time.Second

// stoppedResumeWindow reads how long the schema change rm tracks, which has
// just stopped, can wait and still resume from its checkpoint. It returns the
// window as display metadata for the stop's result, or nil when there is none
// to show: no Spirit run started, the run stopped before its first checkpoint,
// or the read failed. Each of those is logged, and none of them fails the stop.
func (e *Engine) stoppedResumeWindow(ctx context.Context, rm *runningSchemaChange, logger *slog.Logger) map[string]string {
	e.mu.Lock()
	host, username, password, database := rm.host, rm.username, rm.password, rm.database
	statement, tables := rm.combinedStatement, rm.tables
	e.mu.Unlock()

	if statement == "" {
		logger.Debug("the stopped schema change ran no Spirit copy, so it has no resume window to show",
			"database", database, "tables", tables)
		return nil
	}
	readCtx, cancel := context.WithTimeout(ctx, resumeWindowReadTimeout)
	defer cancel()
	window, err := spiritmigration.ReadResumeWindow(readCtx, e.newSpiritMigration(host, username, password, database, statement))
	if errors.Is(err, checkpoint.ErrNotFound) {
		logger.Info("the schema change stopped before its first checkpoint; the PR comment and the CLI show no resume window",
			"database", database, "tables", tables)
		return nil
	}
	if err != nil {
		logger.Warn("could not read the stopped schema change's resume window; the PR comment and the CLI show none",
			"database", database, "tables", tables, "error", err)
		return nil
	}
	resumeWindow, err := resumeWindowFromSpirit(window)
	if err != nil {
		logger.Warn("the stopped schema change's resume window is in a state SchemaBot does not know; the PR comment and the CLI show none",
			"database", database, "tables", tables, "error", err)
		return nil
	}
	logger.Info("read the stopped schema change's resume window",
		"database", database, "tables", tables, "resume_window", resumeWindow.State, "resume_by", resumeWindow.ResumeBy)
	return resumeWindow.Metadata()
}

// resumeWindowFromSpirit states Spirit's resume window in engine-agnostic
// terms. A window whose binlog retention Spirit could not read still closes
// by the checkpoint's max age, so it is open at most until then.
func resumeWindowFromSpirit(w spiritmigration.ResumeWindow) (apitypes.ResumeWindow, error) {
	switch w.State {
	case spiritmigration.ResumeWindowOpen:
		return apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: w.ResumeBy}, nil
	case spiritmigration.ResumeWindowRetentionUnknown:
		return apitypes.ResumeWindow{State: apitypes.ResumeWindowOpenAtMost, ResumeBy: w.ResumeBy}, nil
	case spiritmigration.ResumeWindowClosed:
		return apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}, nil
	default:
		return apitypes.ResumeWindow{}, fmt.Errorf("unknown Spirit resume window state %q", w.State)
	}
}

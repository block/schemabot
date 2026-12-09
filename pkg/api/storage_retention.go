package api

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/block/schemabot/pkg/storage"
)

// The storage retention pass deletes old rows from SchemaBot's own tables so
// they do not grow without bound. Like the reaper's sweeps, it runs only on the
// elected instance and only from the operator's maintenance loop, never from a
// request handler. It deletes only rows whose work is finished, and the store
// keeps any row the webhook reconciler still reads as proof that a pull
// request's head was planned. The store likewise keeps the log entries of an
// apply that is stopped, in flight, or still leased by a driver.
//
// The pass covers each table that has a retention window configured: the
// webhook inbox always, and apply logs only when storage_retention.apply_logs is
// set. The tables are independent, so a failure purging one does not skip the
// other.
//
//	every storage_retention.interval
//	     │
//	     ▼
//	elect one instance (advisory lock) ─── held elsewhere ──▶ skip the pass
//	     │ elected
//	     ▼
//	for each configured table: webhook_events, then apply_logs (if a window is set)
//	     │
//	     ▼
//	dry run? ── yes ──▶ count what a purge would delete, delete nothing
//	     │ no
//	     ▼
//	delete one batch of old finished rows ─── fewer than a full batch ──▶ next table
//	     │ a full batch
//	     ▼
//	pause, then delete the next batch, up to the cap on batches per table
//
// The election is an efficiency gate, not a safety one. Each delete repeats its
// own state and age predicate and is idempotent, so two instances running the
// pass at once would be correct, just wasteful.
//
// There is deliberately no metric for the pass: it runs too rarely for a rate
// to mean anything. Each pass logs one line per table
// naming the table, how many rows it deleted or would delete, how many batches
// it took, the retention window, and whether it was a dry run.

const (
	// storageRetentionMaxBatches caps how many batches one pass deletes, so a
	// pass that finds a large backlog cannot hold the election or the database
	// for long. The cap leaves a first backlog to drain over many hourly passes,
	// while a table that is already kept trimmed is emptied by the first batch
	// or two. A pass that stops at the cap says so in its log line, and the next
	// pass continues where it stopped.
	storageRetentionMaxBatches = 100

	// storageRetentionBatchPause is how long a pass waits between batches, so a
	// backlog drains in small steps that leave the database room for the
	// webhook inbox's own claims and writes.
	storageRetentionBatchPause = 200 * time.Millisecond

	// storageRetentionCountTimeout bounds one dry-run count. A count reads every
	// eligible row, so on a large backlog it can run long; the bound keeps one
	// slow count from holding the election, and the other table is still
	// counted.
	storageRetentionCountTimeout = time.Minute

	// storageRetentionApplyLogsUnset is what the startup line reports for the
	// apply logs window when none is configured, which means every apply log is
	// kept.
	storageRetentionApplyLogsUnset = "unset"
)

// storageRetentionSettings is what one pass reads from the config and the
// package's pacing constants. It is resolved once when the pass is built, so
// the pass itself never re-parses config.
type storageRetentionSettings struct {
	dryRun        bool
	batchSize     int
	webhookEvents time.Duration

	// applyLogs is how long the log entries of a settled apply are kept. It
	// applies only when purgeApplyLogs is true; with no window set, apply logs are
	// never purged.
	applyLogs      time.Duration
	purgeApplyLogs bool

	// maxBatches and batchPause pace a pass that deletes, and countTimeout
	// bounds each dry-run count. They are fields so a test can shrink them;
	// storageRetentionPass sets them to the constants.
	maxBatches   int
	batchPause   time.Duration
	countTimeout time.Duration
}

// storageRetentionPass returns the pass to run, how often to run it, and true,
// or false when the pass should not start. Each reason it declines is logged
// separately, because each asks something different of the operator.
func (s *Service) storageRetentionPass() (func(context.Context), time.Duration, bool) {
	if !s.config.StorageRetentionEnabled() {
		s.logger.Debug("storage retention pass not started because it is disabled; old rows are kept until deleted by hand")
		return nil, 0, false
	}
	// Validate() rejects invalid values before the server starts, so these
	// guard direct embedders that skip config validation.
	interval, err := s.config.StorageRetentionInterval()
	if err != nil {
		s.logger.Error("storage retention pass not started because its interval is invalid; old rows are kept until the config is fixed", "error", err)
		return nil, 0, false
	}
	batchSize, err := s.config.StorageRetentionBatchSize()
	if err != nil {
		s.logger.Error("storage retention pass not started because its batch size is invalid; old rows are kept until the config is fixed", "error", err)
		return nil, 0, false
	}
	webhookEvents, err := s.config.StorageRetentionWebhookEvents()
	if err != nil {
		s.logger.Error("storage retention pass not started because its webhook_events window is invalid; old rows are kept until the config is fixed", "error", err)
		return nil, 0, false
	}
	applyLogs, purgeApplyLogs, err := s.config.StorageRetentionApplyLogs()
	if err != nil {
		s.logger.Error("storage retention pass not started because its apply_logs window is invalid; old rows are kept until the config is fixed", "error", err)
		return nil, 0, false
	}
	settings := storageRetentionSettings{
		dryRun:         s.config.StorageRetentionDryRun(),
		batchSize:      batchSize,
		webhookEvents:  webhookEvents,
		applyLogs:      applyLogs,
		purgeApplyLogs: purgeApplyLogs,
		maxBatches:     storageRetentionMaxBatches,
		batchPause:     storageRetentionBatchPause,
		countTimeout:   storageRetentionCountTimeout,
	}
	applyLogsWindow := storageRetentionApplyLogsUnset
	if purgeApplyLogs {
		applyLogsWindow = applyLogs.String()
	}
	s.logger.Info("storage retention pass enabled",
		"dry_run", settings.dryRun, "interval", interval.String(), "batch_size", batchSize,
		"max_batches_per_pass", settings.maxBatches, "webhook_events_window", webhookEvents.String(),
		"apply_logs_window", applyLogsWindow)
	return func(ctx context.Context) {
		s.runStorageRetentionPass(ctx, settings)
	}, interval, true
}

// runStorageRetentionPass purges every table the pass covers on the elected
// instance. Losing the election is the expected outcome on every instance but
// one, and a pass cut short by shutdown is a routine deploy, so neither is
// logged as a failure. A purge that fails has already logged itself with the
// table and window; only a failure to take part in the election, which no purge
// has logged, is logged here. The next interval retries either way.
func (s *Service) runStorageRetentionPass(ctx context.Context, settings storageRetentionSettings) {
	purged := false
	err := s.storage.Applies().WithStorageRetentionElection(ctx, func(ctx context.Context) error {
		purged = true
		return s.purgeTables(ctx, settings)
	})
	switch {
	case err == nil:
	case errors.Is(err, storage.ErrStorageRetentionBusy):
		s.logger.Debug("storage retention: another instance is purging old rows; skipping this pass")
	case ctx.Err() != nil:
		s.logger.Debug("storage retention: pass interrupted by shutdown", "error", err)
	case !purged:
		s.logger.Error("storage retention pass could not take part in the election; old rows are kept until the next pass", "error", err)
	}
}

// purgeWebhookEventBatch deletes one batch of webhook inbox rows, starting
// after the row the previous batch finished with. The cursor carries over from
// batch to batch and from one pass to the next, so a pass reads each row the
// purge keeps, about one per pull request, once rather than on every batch,
// and a pass stopped at its batch cap leaves the next pass to continue from
// there.
//
// The store sends the cursor back to the start when a batch's page selects
// fewer rows than the limit, which means the walk reached the end. A full page
// whose delete came back short, because a redelivery reopened a row or another
// caller deleted one, still ends the pass but keeps the cursor at that page's
// last row, so the next pass continues from there. Starting over is what keeps
// a row from being kept for good. A row received from now on lands after the cursor. A row the
// walk has passed can still become deletable behind it: a kept row whose pull
// request gets a newer covering row, or a failed row whose cool-off ends. The
// next pass starts from the oldest row and deletes it then. The cursor lives
// only in memory, so a restarted process starts from the oldest row, and an
// instance that wins the election again resumes where its own last pass
// stopped; either way the walk reaches the end and starts over. A failed batch
// keeps the cursor where it was. The lock holds the cursor across the call, so
// two batches can never start from the same row.
func (s *Service) purgeWebhookEventBatch(ctx context.Context, age time.Duration, limit int) (int64, error) {
	s.webhookEventPurgeMu.Lock()
	defer s.webhookEventPurgeMu.Unlock()
	deleted, next, err := s.storage.WebhookEvents().DeleteTerminalOlderThan(ctx, age, limit, s.webhookEventPurgeCursor)
	if err != nil {
		return deleted, err
	}
	s.webhookEventPurgeCursor = next
	return deleted, nil
}

// purgeTables purges the webhook inbox, then apply logs when a window is set.
// The tables are independent, so a failure purging one is kept and the other is
// still purged; each failure has already been logged by the purge that hit it.
// Shutdown ends the pass without starting the next table.
func (s *Service) purgeTables(ctx context.Context, settings storageRetentionSettings) error {
	var errs []error
	if err := s.purgeTable(ctx, settings, "webhook_events", settings.webhookEvents,
		s.storage.WebhookEvents().CountTerminalOlderThan, s.purgeWebhookEventBatch); err != nil {
		errs = append(errs, err)
	}
	if ctx.Err() != nil {
		if len(errs) == 0 {
			errs = append(errs, ctx.Err())
		}
		return errors.Join(errs...)
	}

	if !settings.purgeApplyLogs {
		s.logger.Debug("storage retention: apply logs are not purged because storage_retention.apply_logs is not set; every apply log is kept",
			"table", "apply_logs")
		return errors.Join(errs...)
	}
	if err := s.purgeTable(ctx, settings, "apply_logs", settings.applyLogs,
		s.storage.ApplyLogs().CountForSettledAppliesOlderThan, s.purgeApplyLogBatch); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// purgeApplyLogBatch deletes one batch of apply log entries, starting after the
// settled apply the previous batch finished with. The cursor carries over from
// batch to batch and from one pass to the next, so a backlog that takes many
// batches, or several passes when one stops at its batch cap, is walked once
// rather than from the oldest settled apply on every batch.
//
// The cursor goes back to the start whenever a batch comes back short, which is
// the batch that ends the pass. Starting over is what keeps an apply from being
// skipped for good. An apply that settles from now on has a later completed_at
// than any apply the cursor has passed, so it lands after the cursor. An apply
// can still become eligible behind it: one a driver leased when the walk went
// past it, or one whose settled state changed, which moves it in the order the
// walk takes. The next pass starts from the oldest settled apply and takes its
// entries then. The cursor lives only in memory, so a restarted process starts
// from the oldest settled apply, and an instance that wins the election again
// resumes where its own last pass stopped; either way the walk reaches the end
// and starts over. A failed batch keeps the cursor where it was.
//
// An apply that became eligible behind the cursor therefore waits until the
// walk reaches the end. While the backlog is larger than one pass drains, that
// takes about as many passes as the backlog is multiples of one pass's batch
// cap times the batch size. The apply is purged then, and nothing is deleted
// early in the meantime.
//
// The lock holds the cursor across the call, so two batches can never start
// from the same apply.
func (s *Service) purgeApplyLogBatch(ctx context.Context, age time.Duration, limit int) (int64, error) {
	s.applyLogPurgeMu.Lock()
	defer s.applyLogPurgeMu.Unlock()
	if !s.applyLogPurgeCursor.IsStart() {
		s.logger.Debug("storage retention: apply log batch resumes after the last settled apply the walk finished with",
			"table", "apply_logs", "cursor_completed_at", s.applyLogPurgeCursor.CompletedAt, "cursor_state", s.applyLogPurgeCursor.State)
	}
	deleted, next, err := s.storage.ApplyLogs().DeleteForSettledAppliesOlderThan(ctx, age, limit, s.applyLogPurgeCursor)
	if err != nil {
		return deleted, err
	}
	if deleted < int64(limit) {
		s.logger.Debug("storage retention: apply log walk ends on a short batch; the next pass starts from the oldest settled apply",
			"table", "apply_logs", "rows_deleted", deleted, "batch_size", limit)
		next = storage.ApplyLogPurgeCursor{}
	}
	s.applyLogPurgeCursor = next
	return deleted, nil
}

// purgeTable counts or deletes the old finished rows of one table. A dry run
// reads only the count. A real pass deletes batch after batch until one comes
// back short, the cap is reached, or shutdown arrives. It returns the error it
// logged so the election wrapper does not log it again.
func (s *Service) purgeTable(
	ctx context.Context,
	settings storageRetentionSettings,
	table string,
	window time.Duration,
	count func(ctx context.Context, age time.Duration) (int64, error),
	deleteBatch func(ctx context.Context, age time.Duration, limit int) (int64, error),
) error {
	// The window is logged as text because a JSON log handler would otherwise
	// render a duration as a bare nanosecond count.
	logger := s.logger.With("table", table, "window", window.String(), "dry_run", settings.dryRun)

	if settings.dryRun {
		countCtx, cancel := context.WithTimeout(ctx, settings.countTimeout)
		defer cancel()
		wouldDelete, err := count(countCtx, window)
		if err != nil && ctx.Err() == nil && errors.Is(countCtx.Err(), context.DeadlineExceeded) {
			// The count ran out of time, not the server: there is no figure for
			// this pass, which is not the same as nothing to delete, so the line
			// carries no rows_would_delete at all.
			logger.Warn("storage retention dry run could not count the rows a purge would delete before its deadline; the count is unavailable for this pass, which does not mean there is nothing to delete",
				"count_timeout", settings.countTimeout.String(), "error", err)
			return err
		}
		if err != nil {
			return logStorageRetentionFailure(ctx, logger, 0, 0, err)
		}
		// Rows keep aging into the window and leases come and go, so the count
		// holds only as of this pass.
		logger.Info("storage retention dry run complete; rows_would_delete is an estimate as of this pass, and nothing was deleted",
			"rows_would_delete", wouldDelete, "batches", 0)
		return nil
	}

	var deleted int64
	batches := 0
	for {
		n, err := deleteBatch(ctx, window, settings.batchSize)
		if err != nil {
			return logStorageRetentionFailure(ctx, logger, deleted, batches, err)
		}
		deleted += n
		batches++

		if n < int64(settings.batchSize) {
			logger.Info("storage retention pass complete", "rows_deleted", deleted, "batches", batches, "stopped_at_batch_cap", false)
			return nil
		}
		if batches >= settings.maxBatches {
			logger.Info("storage retention pass stopped at its batch cap; the next pass continues",
				"rows_deleted", deleted, "batches", batches, "stopped_at_batch_cap", true)
			return nil
		}
		if !waitBetweenBatches(ctx, settings.batchPause) {
			logger.Info("storage retention pass interrupted by shutdown; the next pass continues",
				"rows_deleted", deleted, "batches", batches)
			return ctx.Err()
		}
	}
}

// logStorageRetentionFailure logs a purge that ended on an error and returns
// that error. A purge cut short because the server is shutting down is a
// routine deploy, so it is logged at debug rather than as a failure.
func logStorageRetentionFailure(ctx context.Context, logger *slog.Logger, deleted int64, batches int, err error) error {
	if ctx.Err() != nil {
		logger.Debug("storage retention pass interrupted by shutdown; the next pass continues",
			"rows_deleted", deleted, "batches", batches, "error", err)
		return err
	}
	logger.Error("storage retention pass failed; the pass ends and the next interval retries",
		"rows_deleted", deleted, "batches", batches, "error", err)
	return err
}

// waitBetweenBatches pauses for d and reports whether the pass should go on.
// It returns false as soon as ctx ends, so shutdown never waits out a pause.
func waitBetweenBatches(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

package webhook

import (
	"bytes"
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// finderCountingApplyStore counts how often each terminal outcome repair asks
// storage for the rows it owes work on. All three finders come back empty, so
// what a pass asks for is the only thing it does.
type finderCountingApplyStore struct {
	emptyApplyStore
	missingSummary atomic.Int64
	inProgress     atomic.Int64
	unpublished    atomic.Int64
}

func (s *finderCountingApplyStore) FindMissingSummaryComment(context.Context, time.Duration, int) ([]*storage.Apply, error) {
	s.missingSummary.Add(1)
	return nil, nil
}

func (s *finderCountingApplyStore) FindTerminalWithInProgressCheck(context.Context, int) ([]*storage.Apply, error) {
	s.inProgress.Add(1)
	return nil, nil
}

func (s *finderCountingApplyStore) FindTerminalWithUnpublishedCheck(context.Context, time.Duration, int64, int) ([]*storage.Apply, error) {
	s.unpublished.Add(1)
	return nil, nil
}

type finderCountingStorage struct {
	emptyStorage
	applies *finderCountingApplyStore
}

func (s *finderCountingStorage) Applies() storage.ApplyStore {
	return s.applies
}

// A rolling deploy starts every replica within seconds of the others. The
// startup pass repairs the half-written state an interrupted process left, the
// missing summary and the in-progress check, and leaves the republish of
// unpublished outcomes to the webhook reconcile pass, whose interval spreads
// the replicas' folds out. The reconcile pass runs all three.
func TestStartupTerminalReconciliationLeavesUnpublishedOutcomesToTheReconcilePass(t *testing.T) {
	newHandler := func() (*Handler, *finderCountingApplyStore) {
		applies := &finderCountingApplyStore{}
		logger := slog.New(slog.DiscardHandler)
		return &Handler{
			service: api.New(&finderCountingStorage{applies: applies}, nonAggregateConfig(), nil, logger),
			logger:  logger,
		}, applies
	}

	t.Run("startup pass repairs summaries and in-progress checks only", func(t *testing.T) {
		h, applies := newHandler()

		h.ReconcileInterruptedTerminalApplyOutcomes(t.Context())

		assert.Equal(t, int64(1), applies.missingSummary.Load(), "the startup pass repairs missing summaries")
		assert.Equal(t, int64(1), applies.inProgress.Load(), "the startup pass completes in-progress checks")
		assert.Zero(t, applies.unpublished.Load(), "the startup pass leaves unpublished outcomes to the reconcile pass")
	})

	t.Run("reconcile pass also publishes unpublished outcomes", func(t *testing.T) {
		applies := &finderCountingApplyStore{}
		logger := slog.New(slog.DiscardHandler)
		st := &durableWebhookTestStorage{applies: applies, webhookEvents: newRecordingWebhookEventStore(), settings: newMemorySettingsStore()}
		h := &Handler{service: api.New(st, nonAggregateConfig(), nil, logger), logger: logger}

		h.reconcileWebhookInbox(t.Context())

		assert.Equal(t, int64(1), applies.missingSummary.Load())
		assert.Equal(t, int64(1), applies.inProgress.Load())
		assert.Equal(t, int64(1), applies.unpublished.Load(), "the reconcile pass publishes unpublished outcomes")
	})

	t.Run("startup pass log states the policy, not owed rows", func(t *testing.T) {
		for _, reconciler := range []bool{true, false} {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			applies := &finderCountingApplyStore{}
			h := &Handler{
				service:           api.New(&finderCountingStorage{applies: applies}, nonAggregateConfig(), nil, logger),
				logger:            logger,
				webhookReconciler: reconciler,
			}

			h.ReconcileInterruptedTerminalApplyOutcomes(t.Context())

			assert.Contains(t, logs.String(), "does not publish stored outcomes whose Check Run write was lost", "reconciler=%t", reconciler)
			assert.NotContains(t, logs.String(), "left stored outcomes", "with nothing owed, the log must not say outcomes were left (reconciler=%t)", reconciler)
		}
	})

	t.Run("startup pass without a service does nothing", func(t *testing.T) {
		h := &Handler{logger: slog.New(slog.DiscardHandler)}

		assert.NotPanics(t, func() { h.ReconcileInterruptedTerminalApplyOutcomes(t.Context()) })
	})
}

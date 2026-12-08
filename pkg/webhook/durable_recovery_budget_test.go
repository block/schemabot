package webhook

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
)

// failingAggregate is the stored aggregate an auto-plan leaves on a head when
// GitHub was unavailable while it inspected the PR: blocking, and telling the
// author to re-run the check.
func failingAggregate(headSHA string) *storage.Check {
	return &storage.Check{
		Repository:     "octocat/hello-world",
		PullRequest:    7,
		HeadSHA:        headSHA,
		Environment:    checkstate.AggregateSentinel,
		DatabaseType:   checkstate.AggregateSentinel,
		DatabaseName:   checkstate.AggregateSentinel,
		Status:         checkStatusCompleted,
		Conclusion:     checkConclusionFailure,
		BlockingReason: githubConfigDiscoveryUnavailableBlock.blockingReason,
		ErrorMessage:   githubConfigDiscoveryUnavailableBlock.message,
	}
}

// synthesizedRecoveryEvent is a reconciler recovery delivery for
// octocat/hello-world#7@head-sha, reopened the given number of times, on its
// final attempt.
func synthesizedRecoveryEvent(t *testing.T, reopens int) *storage.WebhookEvent {
	t.Helper()
	event := durablePullRequestEvent(t)
	event.DeliveryID = storage.SynthesizedWebhookDeliveryIDPrefix + "abc:7@head-sha"
	event.Action = webhookReconcileSynthesizedAction
	event.Attempts = maxDurableWebhookAttempts - 1 // FindNext claim increments to the cap
	event.Reopens = reopens
	return event
}

// A recovery delivery that runs out of attempts after its head has been
// recovered as often as the budget allows is dead-lettered, which ends the
// recoveries of that head, but only while a failing check on the head tells
// the author what to do. Every other exhausted delivery stays failed, as
// before: a recovery with budget left, an organic delivery, and a recovery
// whose head shows no failing check.
func TestDurableWebhookDriverDeadLettersRecoveryWhoseBudgetIsSpent(t *testing.T) {
	for name, tc := range map[string]struct {
		event          func(t *testing.T) *storage.WebhookEvent
		storedChecks   []*storage.Check
		checksErr      error
		config         *api.ServerConfig
		wantDeadLetter bool
	}{
		"recovery budget spent with a failing check on the head": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)
			},
			storedChecks:   []*storage.Check{failingAggregate("head-sha")},
			wantDeadLetter: true,
		},
		"recovery budget spent in a repository that publishes no checks": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)
			},
			config:         checksDisabledRepoConfig(),
			wantDeadLetter: true,
		},
		"recovery with budget left": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens-1)
			},
			storedChecks: []*storage.Check{failingAggregate("head-sha")},
		},
		"organic delivery redelivered many times": {
			event: func(t *testing.T) *storage.WebhookEvent {
				event := durablePullRequestEvent(t)
				event.Attempts = maxDurableWebhookAttempts - 1
				event.Reopens = maxSynthesizedRecoveryReopens
				return event
			},
			storedChecks: []*storage.Check{failingAggregate("head-sha")},
		},
		"recovery budget spent but the failing check is on an older head": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)
			},
			storedChecks: []*storage.Check{failingAggregate("older-head-sha")},
		},
		"recovery budget spent but the head's check passes": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)
			},
			storedChecks: func() []*storage.Check {
				passing := failingAggregate("head-sha")
				passing.Conclusion, passing.BlockingReason, passing.ErrorMessage = checkConclusionSuccess, "", ""
				return []*storage.Check{passing}
			}(),
		},
		"recovery budget spent but the head's aggregate is still in progress": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)
			},
			storedChecks: func() []*storage.Check {
				inProgress := failingAggregate("head-sha")
				inProgress.Status, inProgress.Conclusion = checkStatusInProgress, ""
				inProgress.BlockingReason, inProgress.ErrorMessage = "", ""
				return []*storage.Check{inProgress}
			}(),
		},
		"recovery budget spent but the head's check waits for the GitHub quota and promises a retry": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)
			},
			storedChecks: func() []*storage.Check {
				quotaWait := failingAggregate("head-sha")
				block := githubQuotaReservedBlockFor(time.Now().Add(30*time.Minute), true)
				quotaWait.BlockingReason, quotaWait.ErrorMessage = block.blockingReason, block.message
				return []*storage.Check{quotaWait}
			}(),
		},
		"recovery budget spent but stored check state cannot be read": {
			event: func(t *testing.T) *storage.WebhookEvent {
				return synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)
			},
			checksErr: errors.New("storage unavailable"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			reader := newDispatchMetricsReader(t)
			store := newScriptedWebhookEventStore(tc.event(t))
			checks := &foldCheckStore{byPR: tc.storedChecks, byPRErr: tc.checksErr}
			config := tc.config
			if config == nil {
				config = &api.ServerConfig{}
			}
			service := api.New(&durableWebhookTestStorage{webhookEvents: store, checks: checks}, config, nil, testLogger())
			factory := &fakeClientFactory{forInstallationErr: errors.New("installation token unavailable")}
			h := NewHandler(service, factory, nil, testLogger(), WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())

			h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

			assert.Zero(t, checks.upsertCalls, "ending the recoveries never writes stored check state")
			if tc.wantDeadLetter {
				select {
				case failure := <-store.failedPermanent:
					require.Contains(t, failure.errMsg, "installation token unavailable")
				default:
					require.FailNow(t, "expected the recovery to be dead-lettered")
				}
				require.Empty(t, store.failed)
				var reasons []string
				for _, dp := range collectCounterPoints(t, reader, "schemabot.webhook.events_total") {
					if reason, ok := dp.Attributes.Value("failure_reason"); ok {
						reasons = append(reasons, reason.AsString())
					}
				}
				assert.Equal(t, []string{string(metrics.WebhookFailureRecoveryExhausted)}, reasons)
				return
			}
			select {
			case failure := <-store.failed:
				require.Nil(t, failure.retryAfter, "a delivery at the attempt cap fails terminally")
			default:
				require.FailNow(t, "expected the exhausted delivery to be marked failed")
			}
			require.Empty(t, store.failedPermanent, "the head's recoveries must continue")
		})
	}
}

// A handler without stored check state cannot see a blocking check on the
// head, so it keeps recovering the head.
func TestRecoveryContinuesWithoutStoredCheckState(t *testing.T) {
	h := &Handler{logger: testLogger()}

	assert.False(t, h.headShowsFailingCheck(t.Context(), synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens)))
}

// A merge gate catch-up delivery shares the recovery GUID form, and the merge
// gate reopens it once per retry of its request. It must stay under the
// recovery budget, or the budget would dead-letter a delivery whose job is to
// correct a Check Run that still shows a stale result.
func TestMergeGateCatchUpReopensStayUnderRecoveryBudget(t *testing.T) {
	assert.Less(t, storage.MaxMergeGateAttempts-1, maxSynthesizedRecoveryReopens)
}

// A recovery whose driver died on its final attempt is marked failed by the
// stuck-row sweep, not by the driver, so the recovery budget is also applied
// when the reconciler would reopen it. Once the budget is spent and the head
// shows a blocking check, the row is left failed and the head is not
// re-planned. With budget left, or with no blocking check on the head, the row
// is reopened as before.
func TestRecoverySynthesisAppliesTheBudgetToARecoveryTheSweepEnded(t *testing.T) {
	headSHA := "head-sha"
	for name, tc := range map[string]struct {
		reopens      int
		storedChecks []*storage.Check
		wantReopened bool
	}{
		"budget spent with a blocking check on the head": {
			reopens:      maxSynthesizedRecoveryReopens,
			storedChecks: []*storage.Check{failingAggregate(headSHA)},
		},
		"budget left": {
			reopens:      maxSynthesizedRecoveryReopens - 1,
			storedChecks: []*storage.Check{failingAggregate(headSHA)},
			wantReopened: true,
		},
		"budget spent but no blocking check on the head": {
			reopens:      maxSynthesizedRecoveryReopens,
			wantReopened: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			events := newRecordingWebhookEventStore()
			guid := synthesizedDeliveryGUID("octocat/hello-world", 7, headSHA)
			_, err := events.Create(t.Context(), &storage.WebhookEvent{
				Provider: storage.ProviderGitHub, DeliveryID: guid, Event: "pull_request", Action: webhookReconcileSynthesizedAction,
				Repository: "octocat/hello-world", PullRequest: 7, HeadSHA: headSHA, TenantID: "12345",
			})
			require.NoError(t, err)
			row := events.events[storage.ProviderGitHub+":"+guid]
			row.State = storage.WebhookEventFailed
			row.Attempts = maxDurableWebhookAttempts
			row.Reopens = tc.reopens
			row.LastError = webhookReconcileStuckReason
			service := api.New(&durableWebhookTestStorage{webhookEvents: events, checks: &foldCheckStore{byPR: tc.storedChecks}}, &api.ServerConfig{}, nil, testLogger())
			h := NewHandler(service, &fakeClientFactory{}, nil, testLogger(), WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())

			inserted, resynthesized, err := h.synthesizeMissingHeadDelivery(t.Context(), "octocat/hello-world", 7, headSHA, 12345)

			require.NoError(t, err)
			assert.True(t, resynthesized)
			assert.Equal(t, tc.wantReopened, inserted)
			want := storage.WebhookEventFailed
			if tc.wantReopened {
				want = storage.WebhookEventPending
			}
			assert.Equal(t, want, events.events[storage.ProviderGitHub+":"+guid].State)
		})
	}
}

// A recovery that plans its head at the end of its budget completes like any
// other delivery: the budget bounds only the recoveries that fail.
func TestDurableWebhookDriverCompletesRecoveryThatSucceedsAtItsBudget(t *testing.T) {
	store := newScriptedWebhookEventStore(synthesizedRecoveryEvent(t, maxSynthesizedRecoveryReopens))
	checks := &foldCheckStore{byPR: []*storage.Check{failingAggregate("head-sha")}}
	service := api.New(&durableWebhookTestStorage{webhookEvents: store, checks: checks}, &api.ServerConfig{}, nil, testLogger())
	h := NewHandler(service, &fakeClientFactory{}, nil, testLogger(), WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return false, nil
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	select {
	case <-store.completed:
	default:
		require.FailNow(t, "expected the recovery that planned its head to be completed")
	}
	require.Empty(t, store.failed)
	require.Empty(t, store.failedPermanent)
}

// recoveryLoopWebhookEventStore is a recordingWebhookEventStore whose finish
// writes land on the stored row, so a test can run reconcile passes and driver
// claims against the same inbox, the way the reconciler and the driver share
// one table.
type recoveryLoopWebhookEventStore struct {
	*recordingWebhookEventStore
}

func (s recoveryLoopWebhookEventStore) Heartbeat(context.Context, int64, string, time.Duration) error {
	return nil
}

func (s recoveryLoopWebhookEventStore) HasCoveringSuccessor(context.Context, *storage.WebhookEvent) (bool, error) {
	return false, nil
}

func (s recoveryLoopWebhookEventStore) SupersedeIfCovered(context.Context, *storage.WebhookEvent) (bool, error) {
	return false, nil
}

func (s recoveryLoopWebhookEventStore) MarkCompleted(_ context.Context, id int64, leaseToken string) error {
	return s.finish(id, leaseToken, storage.WebhookEventCompleted, "")
}

func (s recoveryLoopWebhookEventStore) MarkFailed(_ context.Context, id int64, leaseToken, errMsg string, retryAfter *time.Time) error {
	state := storage.WebhookEventFailed
	if retryAfter != nil {
		state = storage.WebhookEventFailedRetryable
	}
	return s.finish(id, leaseToken, state, errMsg)
}

func (s recoveryLoopWebhookEventStore) MarkFailedPermanent(_ context.Context, id int64, leaseToken, errMsg string) error {
	return s.finish(id, leaseToken, storage.WebhookEventFailedPermanent, errMsg)
}

func (s recoveryLoopWebhookEventStore) finish(id int64, leaseToken, state, errMsg string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, event := range s.events {
		if event.ID != id {
			continue
		}
		if event.LeaseToken != leaseToken {
			return storage.ErrWebhookEventLeaseLost
		}
		now := time.Now()
		event.State = state
		event.LastError = errMsg
		event.CompletedAt = &now
		event.UpdatedAt = now
		return nil
	}
	return storage.ErrWebhookEventNotFound
}

// claimPendingForHead claims the head's pending delivery on its final attempt,
// as the driver would once its earlier attempts failed, or returns nil when
// the head has no pending delivery.
func (s recoveryLoopWebhookEventStore) claimPendingForHead(headSHA string) *storage.WebhookEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, event := range s.events {
		if event.HeadSHA != headSHA || event.State != storage.WebhookEventPending {
			continue
		}
		event.State = storage.WebhookEventProcessing
		event.Attempts = maxDurableWebhookAttempts
		event.LeaseToken = fmt.Sprintf("lease-%d-%d", event.ID, event.Reopens)
		claimed := *event
		return &claimed
	}
	return nil
}

// rowForHead returns the one inbox row for headSHA.
func (s recoveryLoopWebhookEventStore) rowForHead(t *testing.T, headSHA string) storage.WebhookEvent {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var rows []storage.WebhookEvent
	for _, event := range s.events {
		if event.HeadSHA == headSHA {
			rows = append(rows, *event)
		}
	}
	require.Len(t, rows, 1, "expected one recovery row for head %s", headSHA)
	return rows[0]
}

// A PR head whose plan keeps failing, for a reason never proven permanent,
// is re-planned by recovery only as often as the recovery budget allows, no
// matter how many reconcile passes reach it. Once the budget is spent, the
// failing check on the head stays as it was: it keeps the merge blocked and
// tells the author to re-run the check, and later passes leave the head
// alone. A push brings a new head, which gets a fresh budget.
func TestWebhookReconcilerStopsReplanningHeadWhoseRecoveriesKeepFailing(t *testing.T) {
	const repo = "octocat/hello-world"
	store := recoveryLoopWebhookEventStore{newRecordingWebhookEventStore()}
	checks := &foldCheckStore{byPR: []*storage.Check{failingAggregate("head-sha"), failingAggregate("pushed-head-sha")}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ghc, mux := setupGitHubServer(t)
	service := api.New(&durableWebhookTestStorage{webhookEvents: store, settings: newMemorySettingsStore(), checks: checks},
		&api.ServerConfig{Repos: map[string]api.RepoConfig{repo: {}}}, nil, logger)
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(ghc, logger)}
	h := NewHandler(service, factory, nil, logger,
		WithDurableWebhookDispatch(), WithWebhookReconciler(), WithWebhookReconcileSynthesis(), WithInsecureSkipSignatureVerification())
	h.webhookReconcileScanClaim = 0

	var mu sync.Mutex
	head := "head-sha"
	mux.HandleFunc("/repos/"+repo+"/pulls", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		writeOpenPRs(t, w, openPR(7, head, time.Now().Add(-time.Hour)))
	})
	replans := map[string]int{}
	h.durableWebhookProcessOverride = func(_ context.Context, event *storage.WebhookEvent) (bool, error) {
		replans[event.HeadSHA]++
		return true, errors.New("GitHub is unavailable")
	}
	// pass runs one reconcile pass and drives the recovery it
	// queued, if any, through its final failing attempt.
	pass := func(headSHA string) {
		h.reconcileRepoWebhookInbox(t.Context(), store, repo)
		if claimed := store.claimPendingForHead(headSHA); claimed != nil {
			h.driveClaimedDurableWebhook(t.Context(), 0, store, claimed)
		}
	}

	for range 3 * (maxSynthesizedRecoveryReopens + 1) {
		pass("head-sha")
	}

	assert.Equal(t, maxSynthesizedRecoveryReopens+1, replans["head-sha"],
		"a failing head is re-planned once per recovery, and only as often as the budget allows")
	row := store.rowForHead(t, "head-sha")
	assert.Equal(t, storage.WebhookEventFailedPermanent, row.State, "the spent recovery is dead-lettered so it covers its head")
	assert.Equal(t, maxSynthesizedRecoveryReopens, row.Reopens)
	assert.Zero(t, checks.upsertCalls, "ending the recoveries leaves the stored check state as it was")
	assert.True(t, failingAggregateAtHead(checks.byPR[0], "head-sha"), "the head's check keeps the merge blocked")
	assert.Contains(t, checks.byPR[0].ErrorMessage, "Retry the check.", "the head's check tells the author what to do")

	mu.Lock()
	head = "pushed-head-sha"
	mu.Unlock()
	pass("pushed-head-sha")

	assert.Equal(t, 1, replans["pushed-head-sha"], "a pushed head is recovered")
	pushed := store.rowForHead(t, "pushed-head-sha")
	assert.Equal(t, storage.WebhookEventFailed, pushed.State, "a pushed head starts with a fresh recovery budget")
	assert.Zero(t, pushed.Reopens)
	assert.Equal(t, maxSynthesizedRecoveryReopens+1, replans["head-sha"], "the earlier head is not re-planned again")
}

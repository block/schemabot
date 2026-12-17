package webhook

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// A discovery the quota reserve refused fails the aggregate closed with its
// own block reason. The check is titled as a wait for the quota rather than a
// failed plan, and names the reset time in UTC and what happens then:
// SchemaBot retries when the delivery that ran the discovery is retried at the
// reset, and otherwise the author re-runs the check. The installation's
// remaining quota and reserve stay out of the check.
func TestConfigDiscoveryRefusedByQuotaReserveNamesTheReset(t *testing.T) {
	resetAt := time.Date(2026, 11, 22, 15, 4, 30, 0, time.FixedZone("AEDT", 11*60*60))
	for _, tc := range []struct {
		name     string
		recovery quotaResetRecovery
		summary  string
	}{
		{
			name:     "retried at the reset",
			recovery: quotaResetRetriedByDelivery,
			summary:  "SchemaBot is holding back its remaining GitHub API quota for check runs, so it did not read this PR's schema files. It will retry after the quota resets at 04:05 UTC.",
		},
		{
			name:     "left to the operator",
			recovery: quotaResetLeftToOperator,
			summary:  "SchemaBot is holding back its remaining GitHub API quota for check runs, so it did not read this PR's schema files. Re-run this check after the quota resets at 04:05 UTC.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &foldCheckStore{}
			h, mux, client := newFoldHandler(t, nonAggregateConfig(), store)
			serveHeadSHA(t, mux, "abc123")
			type checkRun struct {
				Conclusion string `json:"conclusion"`
				Output     struct {
					Title   string `json:"title"`
					Summary string `json:"summary"`
				} `json:"output"`
			}
			checkRuns := make(chan checkRun, 1)
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				var posted checkRun
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&posted))
				checkRuns <- posted
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprint(w, `{"id":39}`)
			})

			h.postConfigDiscoveryFailure(t.Context(), client, "octocat/hello-world", 1, "abc123", quotaReserveRefusalError(resetAt), tc.recovery)

			require.Len(t, checkRuns, 1)
			posted := <-checkRuns
			assert.Equal(t, checkConclusionFailure, posted.Conclusion)
			assert.Equal(t, "Waiting for the GitHub quota to reset", posted.Output.Title)
			assert.Equal(t, tc.summary, posted.Output.Summary)
			assert.NotContains(t, posted.Output.Summary, "requests remain")
			assert.NotContains(t, posted.Output.Summary, "reserve of")
			require.Len(t, store.upserted, 1)
			assert.Equal(t, githubQuotaReservedBlock.blockingReason, store.upserted[0].BlockingReason)
			assert.Equal(t, checkConclusionFailure, store.upserted[0].Conclusion)
			assert.Equal(t, tc.summary, store.upserted[0].ErrorMessage)
		})
	}
}

// Only the quota wait names its own title. A discovery that failed for any
// other reason is titled "Plan failed", and so is a plan failure posted while
// the aggregate still carries a stored quota wait: the failure is what the
// author has to act on, so it names the Check Run even though the stored wait
// is carried forward to keep gating.
func TestFailingAggregateTitleIsPlanFailedUnlessItIsAQuotaWait(t *testing.T) {
	resetAt := time.Date(2026, 11, 22, 4, 4, 30, 0, time.UTC)
	quotaWait := &storage.Check{
		Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123",
		Environment: aggregateSentinel, DatabaseType: aggregateSentinel, DatabaseName: aggregateSentinel,
		Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
		BlockingReason: githubQuotaReservedBlock.blockingReason,
		ErrorMessage:   githubQuotaReservedBlockFor(resetAt, true).message,
	}
	for _, tc := range []struct {
		name   string
		stored *storage.Check
		post   func(h *Handler, client *ghclient.InstallationClient)
		reason string
	}{
		{
			name: "config discovery failure",
			post: func(h *Handler, client *ghclient.InstallationClient) {
				h.postConfigDiscoveryFailure(t.Context(), client, "octocat/hello-world", 1, "abc123", fmt.Errorf("parse schemabot.yaml: unexpected key"), quotaResetRetriedByDelivery)
			},
			reason: configDiscoveryFailedBlock.blockingReason,
		},
		{
			name:   "plan failure over a stored quota wait",
			stored: quotaWait,
			post: func(h *Handler, client *ghclient.InstallationClient) {
				h.postFailingAggregates(t.Context(), client, "octocat/hello-world", 1, "abc123", map[string]string{aggregateSentinel: "plan failed; see the plan comment"})
			},
			reason: githubQuotaReservedBlock.blockingReason,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &foldCheckStore{get: tc.stored}
			h, mux, client := newFoldHandler(t, nonAggregateConfig(), store)
			serveHeadSHA(t, mux, "abc123")
			type checkRun struct {
				Conclusion string `json:"conclusion"`
				Output     struct {
					Title string `json:"title"`
				} `json:"output"`
			}
			checkRuns := make(chan checkRun, 1)
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				var posted checkRun
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&posted))
				checkRuns <- posted
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprint(w, `{"id":39}`)
			})

			tc.post(h, client)

			require.Len(t, checkRuns, 1)
			posted := <-checkRuns
			assert.Equal(t, checkConclusionFailure, posted.Conclusion)
			assert.Equal(t, planFailedCheckText, posted.Output.Title)
			require.Len(t, store.upserted, 1)
			assert.Equal(t, tc.reason, store.upserted[0].BlockingReason)
		})
	}
}

// The reset is named as a UTC minute that is never early: a reset partway
// through a minute names the next one, and a reset on the minute names that
// minute.
func TestQuotaResetTimeNamesAMinuteThatIsNeverEarly(t *testing.T) {
	aedt := time.FixedZone("AEDT", 11*60*60)
	assert.Equal(t, "04:05 UTC", quotaResetTime(time.Date(2026, 11, 22, 15, 4, 30, 0, aedt)))
	assert.Equal(t, "04:04 UTC", quotaResetTime(time.Date(2026, 11, 22, 15, 4, 0, 0, aedt)))
}

// quotaReplanStorage serves stored check state and the durable inbox, so a
// test can see both the block a refused discovery stores and the re-plan it
// queues for the reset.
type quotaReplanStorage struct {
	foldStorage
	events storage.WebhookEventStore
}

func (s *quotaReplanStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

// An auto-plan whose discovery the quota reserve refuses fails the aggregate
// closed, and the stored block converges at the reset without a re-run or a
// push. A durable delivery whose own retry runs the auto-plan again at the
// reset needs nothing more. Every other path queues one durable re-plan of
// the head that no driver claims before the reset: a schema exception
// delivery, whose retry stops early for a PR within the database limit; work
// the driver does not retry, such as a delivery's last attempt past the
// uncharged window; and checks backfill. Either way the check says SchemaBot
// retries. Only a handler without durable dispatch, which has no inbox driver
// to run a re-plan, asks the author to re-run the check.
func TestAutoPlanDiscoveryRefusedByQuotaReserveConvergesAtTheReset(t *testing.T) {
	resetAt := time.Now().Add(40 * time.Minute).Truncate(time.Second)
	dispatch := func(ctx context.Context, opts autoPlanOptions) func(*Handler, *ghclient.InstallationClient) error {
		return func(h *Handler, client *ghclient.InstallationClient) error {
			_, err := h.dispatchAutoPlanForPR(ctx, client, "octocat/hello-world", 1, "abc123", 12345, "pull_request", "opened", "", "delivery-1", opts)
			return err
		}
	}
	for _, tc := range []struct {
		name            string
		durableDispatch bool
		run             func(*Handler, *ghclient.InstallationClient) error
		want            string
		queued          bool
	}{
		{
			name:            "durable delivery retried at the reset",
			durableDispatch: true,
			run:             dispatch(withDurableRetryAtQuotaReset(t.Context()), autoPlanOptions{}),
			want:            "It will retry after the quota resets at ",
		},
		{
			name:            "durable schema exception delivery",
			durableDispatch: true,
			run:             dispatch(withDurableRetryAtQuotaReset(t.Context()), autoPlanOptions{schemaExceptionEvent: true}),
			want:            "It will retry after the quota resets at ",
			queued:          true,
		},
		{
			name:            "work the durable driver does not retry",
			durableDispatch: true,
			run:             dispatch(t.Context(), autoPlanOptions{}),
			want:            "It will retry after the quota resets at ",
			queued:          true,
		},
		{
			name:            "checks backfill",
			durableDispatch: true,
			run: func(h *Handler, _ *ghclient.InstallationClient) error {
				_, err := h.BackfillPRCheckRuns(t.Context(), "octocat/hello-world", 1, 12345, api.CheckRunBackfillOptions{Plan: true})
				return err
			},
			want:   "It will retry after the quota resets at ",
			queued: true,
		},
		{
			name: "handler without durable dispatch",
			run:  dispatch(t.Context(), autoPlanOptions{}),
			want: "Re-run this check after the quota resets at ",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &foldCheckStore{}
			events := newRecordingWebhookEventStore()
			plain, mux := setupGitHubServer(t)
			reserve := &refuseSchemaReadsOutsidePublication{resetAt: resetAt}
			client := gh.NewClient(&http.Client{Transport: reserve})
			client.BaseURL = plain.BaseURL
			installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
			installClient.SetInstallationIDForTest(12345)
			h := &Handler{
				service:                api.New(&quotaReplanStorage{foldStorage: foldStorage{checks: store}, events: events}, nonAggregateConfig(), nil, testLogger()),
				ghClients:              ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
				logger:                 testLogger(),
				durableWebhookDispatch: tc.durableDispatch,
			}
			pinQuotaReserveJitter(h)
			serveHeadSHA(t, mux, "abc123")
			serveAggregateScopeInputs(t, mux, []string{"schemabot.yaml"}, "database: orders\ntype: mysql\n")
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprint(w, `{"id":39}`)
			})

			err := tc.run(h, installClient)

			require.ErrorIs(t, err, ghclient.ErrGitHubQuotaReserved)
			require.NotEmpty(t, store.upserted)
			assert.Equal(t, githubQuotaReservedBlock.blockingReason, store.upserted[0].BlockingReason)
			assert.Contains(t, store.upserted[0].ErrorMessage, tc.want)
			if !tc.queued {
				assert.Empty(t, events.events, "no re-plan is queued")
				return
			}
			require.Len(t, events.events, 1, "one re-plan of the head is queued, however many reads were refused")
			for _, queued := range events.events {
				assert.Equal(t, synthesizedDeliveryGUID("octocat/hello-world", 1, "abc123", quotaResetReplanIdentity(resetAt)), queued.DeliveryID)
				assert.Equal(t, "pull_request", queued.Event)
				assert.Equal(t, webhookReconcileSynthesizedAction, queued.Action)
				assert.Equal(t, "octocat/hello-world", queued.Repository)
				assert.Equal(t, 1, queued.PullRequest)
				assert.Equal(t, "abc123", queued.HeadSHA)
				assert.Equal(t, "12345", queued.TenantID)
				require.NotNil(t, queued.RetryAfter)
				assert.True(t, resetAt.Add(reserveJitter).Equal(*queued.RetryAfter),
					"no driver claims the re-plan before the quota reset %s plus the jitter, got %s", resetAt, queued.RetryAfter)
			}
		})
	}
}

// A refusal until a reset whose re-plan is still waiting in the inbox, or is
// being driven, reuses that row. A refusal until a reset whose re-plan already
// ran, or was left in processing at the attempt cap where no driver claims it
// again, queues nothing: reopening that row would hand it to a driver at once,
// before the quota resets. The check then asks for a re-run.
func TestQuotaResetReplanIsQueuedOncePerReset(t *testing.T) {
	resetAt := time.Now().Add(40 * time.Minute).Truncate(time.Second)
	guid := synthesizedDeliveryGUID("octocat/hello-world", 1, "abc123", quotaResetReplanIdentity(resetAt))
	leaseLive := time.Now().Add(time.Minute)
	leaseExpired := time.Now().Add(-time.Minute)
	for _, tc := range []struct {
		name           string
		state          string
		attempts       int
		leaseExpiresAt *time.Time
		queued         bool
	}{
		{name: "pending", state: storage.WebhookEventPending, queued: true},
		{name: "failed_retryable", state: storage.WebhookEventFailedRetryable, queued: true},
		{name: "processing under a live lease", state: storage.WebhookEventProcessing, attempts: storage.MaxWebhookEventAttempts, leaseExpiresAt: &leaseLive, queued: true},
		{name: "processing past its lease with attempts left", state: storage.WebhookEventProcessing, attempts: storage.MaxWebhookEventAttempts - 1, leaseExpiresAt: &leaseExpired, queued: true},
		{name: "processing past its lease at the attempt cap", state: storage.WebhookEventProcessing, attempts: storage.MaxWebhookEventAttempts, leaseExpiresAt: &leaseExpired, queued: false},
		{name: "completed", state: storage.WebhookEventCompleted, queued: false},
		{name: "failed", state: storage.WebhookEventFailed, queued: false},
		{name: "failed_permanent", state: storage.WebhookEventFailedPermanent, queued: false},
		{name: "superseded", state: storage.WebhookEventSuperseded, queued: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := newRecordingWebhookEventStore()
			notBefore := resetAt.Add(time.Minute)
			_, err := events.Create(t.Context(), &storage.WebhookEvent{
				Provider: storage.ProviderGitHub, DeliveryID: guid, Event: "pull_request", Action: webhookReconcileSynthesizedAction,
				Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123", TenantID: "12345", RetryAfter: &notBefore,
			})
			require.NoError(t, err)
			seeded := events.events[storage.ProviderGitHub+":"+guid]
			seeded.State = tc.state
			seeded.Attempts = tc.attempts
			seeded.LeaseExpiresAt = tc.leaseExpiresAt
			h := &Handler{
				service:                api.New(&quotaReplanStorage{foldStorage: foldStorage{checks: &foldCheckStore{}}, events: events}, nonAggregateConfig(), nil, testLogger()),
				logger:                 testLogger(),
				durableWebhookDispatch: true,
			}

			queued := h.queueQuotaResetReplan(t.Context(), "octocat/hello-world", 1, "abc123", 12345, resetAt)

			assert.Equal(t, tc.queued, queued)
			require.Len(t, events.events, 1)
			row := events.events[storage.ProviderGitHub+":"+guid]
			assert.Equal(t, tc.state, row.State, "the existing row is left as it is")
			require.NotNil(t, row.RetryAfter)
			assert.True(t, notBefore.Equal(*row.RetryAfter))
		})
	}
}

// unreadableWebhookEventStore fails every inbox read, as a database that is
// down does.
type unreadableWebhookEventStore struct {
	*recordingWebhookEventStore
}

func (s *unreadableWebhookEventStore) GetByDeliveryID(context.Context, string, string) (*storage.WebhookEvent, error) {
	return nil, fmt.Errorf("inbox read refused")
}

// Whenever no re-plan can be queued, queueQuotaResetReplan reports that
// nothing is queued, so the check asks for a re-run rather than promising a
// retry nothing will run: for a repository that publishes no checks, an
// unknown installation, no inbox, an inbox that cannot be read, and an inbox
// write that fails.
func TestQuotaResetReplanReportsNothingQueuedWhenItCannotQueue(t *testing.T) {
	resetAt := time.Now().Add(40 * time.Minute).Truncate(time.Second)
	checksOff := false
	checksDisabled := &api.ServerConfig{Repos: map[string]api.RepoConfig{"octocat/hello-world": {EnableChecks: &checksOff}}}
	for _, tc := range []struct {
		name           string
		config         *api.ServerConfig
		events         func(*recordingWebhookEventStore) storage.WebhookEventStore
		installationID int64
	}{
		{name: "repository publishes no checks", config: checksDisabled, installationID: 12345},
		{name: "unknown installation", installationID: 0},
		{
			name:           "no inbox",
			events:         func(*recordingWebhookEventStore) storage.WebhookEventStore { return nil },
			installationID: 12345,
		},
		{
			name: "inbox read fails",
			events: func(r *recordingWebhookEventStore) storage.WebhookEventStore {
				return &unreadableWebhookEventStore{r}
			},
			installationID: 12345,
		},
		{
			name: "inbox write fails",
			events: func(r *recordingWebhookEventStore) storage.WebhookEventStore {
				return &failingWebhookEventStore{r}
			},
			installationID: 12345,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorded := newRecordingWebhookEventStore()
			var events storage.WebhookEventStore = recorded
			if tc.events != nil {
				events = tc.events(recorded)
			}
			cfg := tc.config
			if cfg == nil {
				cfg = nonAggregateConfig()
			}
			h := &Handler{
				service:                api.New(&quotaReplanStorage{foldStorage: foldStorage{checks: &foldCheckStore{}}, events: events}, cfg, nil, testLogger()),
				logger:                 testLogger(),
				durableWebhookDispatch: true,
			}

			assert.False(t, h.queueQuotaResetReplan(t.Context(), "octocat/hello-world", 1, "abc123", tc.installationID, resetAt))
			assert.Empty(t, recorded.events, "no re-plan is queued")
		})
	}
}

// A checks backfill run without planning defers schema plans to the operator
// to keep a fleet sweep cheap. When the quota reserve refuses its discovery,
// it queues no re-plan, which would run the full plan the backfill left out,
// and the check asks for a re-run after the reset.
func TestDeferredPlanBackfillRefusedByQuotaReserveQueuesNoReplan(t *testing.T) {
	resetAt := time.Now().Add(40 * time.Minute).Truncate(time.Second)
	store := &foldCheckStore{}
	events := newRecordingWebhookEventStore()
	plain, mux := setupGitHubServer(t)
	client := gh.NewClient(&http.Client{Transport: &refuseSchemaReadsOutsidePublication{resetAt: resetAt}})
	client.BaseURL = plain.BaseURL
	installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
	installClient.SetInstallationIDForTest(12345)
	h := &Handler{
		service:                api.New(&quotaReplanStorage{foldStorage: foldStorage{checks: store}, events: events}, nonAggregateConfig(), nil, testLogger()),
		ghClients:              ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                 testLogger(),
		durableWebhookDispatch: true,
	}
	serveHeadSHA(t, mux, "abc123")
	serveAggregateScopeInputs(t, mux, []string{"schemabot.yaml"}, "database: orders\ntype: mysql\n")
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprint(w, `{"id":39}`)
	})

	_, err := h.BackfillPRCheckRuns(t.Context(), "octocat/hello-world", 1, 12345, api.CheckRunBackfillOptions{})

	require.ErrorIs(t, err, ghclient.ErrGitHubQuotaReserved)
	require.NotEmpty(t, store.upserted)
	assert.Equal(t, githubQuotaReservedBlock.blockingReason, store.upserted[0].BlockingReason)
	assert.Contains(t, store.upserted[0].ErrorMessage, "Re-run this check after the quota resets at ")
	assert.Empty(t, events.events, "no re-plan is queued")
}

// The durable driver marks a claim whose quota reserve refusal it would
// reschedule for the reset, so the discovery inside it can say SchemaBot
// retries. A claim at its last attempt past the uncharged window ends instead,
// so it is not marked, and neither is work outside the durable driver.
func TestDurableDriverMarksClaimsItRetriesAtTheQuotaReset(t *testing.T) {
	for _, tc := range []struct {
		name     string
		attempts int
		received time.Duration
		want     bool
	}{
		{name: "first claim", attempts: 0, received: 0, want: true},
		{name: "last attempt inside the uncharged window", attempts: maxDurableWebhookAttempts - 1, received: 0, want: true},
		{name: "attempts left past the uncharged window", attempts: 0, received: unchargedRefusalWindow + time.Minute, want: true},
		{name: "last attempt past the uncharged window", attempts: maxDurableWebhookAttempts - 1, received: unchargedRefusalWindow + time.Minute, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := durablePullRequestEvent(t)
			event.Attempts = tc.attempts
			event.ReceivedAt = time.Now().Add(-tc.received)
			store := newScriptedWebhookEventStore(event)
			h := newDurableDriverHandler(t, store, nil, nil)
			var marked atomic.Bool
			h.durableWebhookProcessOverride = func(ctx context.Context, _ *storage.WebhookEvent) (bool, error) {
				marked.Store(durableRetryAtQuotaReset(ctx))
				return false, nil
			}

			require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

			assert.Equal(t, tc.want, marked.Load())
		})
	}
	assert.False(t, durableRetryAtQuotaReset(t.Context()), "work outside the durable driver is never retried at the reset")
}

// A delivery on its last attempt is claimed just inside the uncharged window,
// and the quota reserve refuses it after the window has closed. The check
// already told the author SchemaBot retries at the reset, so the driver keeps
// that promise: the refusal is rescheduled for the reset without spending an
// attempt, rather than ending the delivery.
func TestDurableDriverKeepsTheRetryPromiseWhenARunCrossesTheUnchargedWindow(t *testing.T) {
	event := durablePullRequestEvent(t)
	event.Attempts = maxDurableWebhookAttempts - 1
	event.ReceivedAt = time.Now().Add(-unchargedRefusalWindow + time.Hour)
	store := newScriptedWebhookEventStore(event)
	h := newDurableDriverHandler(t, store, nil, nil)
	pinQuotaReserveJitter(h)
	resetAt := time.Now().Add(40 * time.Minute).Truncate(time.Second)
	var marked atomic.Bool
	h.durableWebhookProcessOverride = func(ctx context.Context, claimed *storage.WebhookEvent) (bool, error) {
		marked.Store(durableRetryAtQuotaReset(ctx))
		// The run outlasts the window: move receipt back so the window has
		// closed by the time the driver records the refusal.
		claimed.ReceivedAt = claimed.ReceivedAt.Add(-2 * time.Hour)
		return true, quotaReserveRefusalError(resetAt)
	}

	require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

	assert.True(t, marked.Load(), "the check says SchemaBot retries at the reset")
	require.Empty(t, store.failed, "the refusal does not end the delivery the check promised to retry")
	require.Len(t, store.failedUncharged, 1)
	failure := <-store.failedUncharged
	require.NotNil(t, failure.retryAfter)
	assert.True(t, resetAt.Add(reserveJitter).Equal(*failure.retryAfter), "retry at the quota reset %s plus the jitter, got %s", resetAt, failure.retryAfter)
}

// A stored aggregate blocked by the quota reserve keeps blocking: a fold over
// per-database rows that would pass on their own publishes nothing over it,
// so only the auto-plan that re-verifies the PR after the reset lifts it.
func TestAggregateFoldKeepsQuotaReserveBlock(t *testing.T) {
	block := githubQuotaReservedBlockFor(time.Now().Add(30*time.Minute), true)
	store := &foldCheckStore{
		get: &storage.Check{
			Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123",
			Environment: aggregateSentinel, DatabaseType: aggregateSentinel, DatabaseName: aggregateSentinel,
			CheckRunID: 200, Status: checkStatusCompleted, Conclusion: checkConclusionFailure,
			BlockingReason: block.blockingReason, ErrorMessage: block.message,
		},
		byPR: []*storage.Check{{
			Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123",
			Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders",
			Status: checkStatusCompleted, Conclusion: checkConclusionSuccess,
		}},
	}
	h, mux, client := newFoldHandler(t, nonAggregateConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	var checkRunWrites atomic.Int64
	mux.HandleFunc("/repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		checkRunWrites.Add(1)
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("/repos/octocat/hello-world/check-runs/{id}", func(w http.ResponseWriter, _ *http.Request) {
		checkRunWrites.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")

	require.NoError(t, err)
	assert.Zero(t, checkRunWrites.Load(), "no Check Run is published over the quota reserve block")
	assert.Empty(t, store.upserted, "the stored block is not replaced")
}

// newQuotaReserveReviewGateHandler is setupReviewGateHandler with GitHub
// reached through a transport that refuses schema file, blob and tree reads
// the way the quota reserve does.
func newQuotaReserveReviewGateHandler(t *testing.T, config *api.ServerConfig) (*Handler, *http.ServeMux, *refuseSchemaReadsOutsidePublication) {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	reserve := &refuseSchemaReadsOutsidePublication{}
	client := gh.NewClient(&http.Client{Transport: reserve})
	var err error
	client.BaseURL, err = url.Parse(server.URL + "/")
	require.NoError(t, err)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	svc := api.New(&emptyStorage{}, config, nil, logger)
	h := NewHandler(svc, &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}, nil, logger)
	return h, mux, reserve
}

// An approval on an earlier commit whose comparison with the head needs reads
// the quota reserve refused is not dropped: the gate returns an evaluation
// error the durable command delivery retries, not a block that asks for an
// approval of the latest commit. After the reset the comparison can still
// prove the approval covers the head.
func TestCheckReviewGateRetriesEarlierApprovalRefusedByQuotaReserve(t *testing.T) {
	h, mux, reserve := newQuotaReserveReviewGateHandler(t, reviewGateTestConfig(func(cfg *api.ServerConfig) {
		db := cfg.Databases["orders"]
		db.OperatorUsers = []string{"bob"}
		cfg.Databases["orders"] = db
	}))
	registerPREndpoint(mux, "alice")
	registerReviewsEndpoint(mux, []*gh.PullRequestReview{
		{User: &gh.User{Login: new("bob")}, State: new(ghclient.ReviewApproved), SubmittedAt: &gh.Timestamp{Time: time.Now()}, CommitID: new(reviewGateApproved)},
	})
	files := map[string]string{"schema/testdb/orders/orders.sql": "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"}
	registerReviewGateBaseBranch(t, mux, map[string]string{reviewGateApproved: reviewGateOldBase, reviewGateTestHeadSHA: reviewGateOldBase})
	registerReviewGateGitObjects(t, mux, map[string]map[string]string{reviewGateOldBase: files, reviewGateApproved: files, reviewGateTestHeadSHA: files})
	client, err := h.clientForRepo("octocat/hello-world", 12345)
	require.NoError(t, err)

	result, err := h.checkReviewGate(t.Context(), client, "octocat/hello-world", 1, "staging", reviewGateSchema("schema/testdb", reviewGateTestHeadSHA))

	require.ErrorIs(t, err, ghclient.ErrGitHubQuotaReserved)
	require.NotErrorIs(t, err, errApprovalNotComparable)
	assert.Nil(t, result, "no block is returned, so no comment asks for an approval of the latest commit")
	assert.Positive(t, reserve.refused.Load(), "the comparison reached a read the quota reserve refused")
}

// A command whose retries run out while the quota reserve refuses its reads
// gets a fixed answer naming the reset time. The refusal's own text, with the
// installation's remaining quota and reserve, stays in the delivery's stored
// error and the server log.
func TestDurableWebhookDriverAnswersQuotaReserveRefusalAtAttemptCapWithFixedLine(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e production")
	event.Attempts = maxDurableWebhookAttempts - 1
	event.ReceivedAt = time.Now().Add(-unchargedRefusalWindow - time.Minute)
	store := newScriptedWebhookEventStore(event)
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", commentRecorder(t, comments))
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())})
	resetAt := time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, quotaReserveRefusalError(resetAt)
	}

	h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0")

	failure := <-store.failed
	require.Nil(t, failure.retryAfter, "the delivery is terminal")
	assert.Contains(t, failure.errMsg, "40 requests remain against a reserve of 100")
	body := requireComment(t, comments, "terminal command answer")
	assert.Contains(t, body, "SchemaBot could not complete this command because it is holding back its remaining GitHub API quota for check runs. Comment the command again after the quota resets at 15:05 UTC.")
	assert.NotContains(t, body, "40 requests")
	assert.NotContains(t, body, "requests remain")
	assert.NotContains(t, body, "reserve of 100")
	assert.NotContains(t, body, "fetch_file_content")
}

// quotaWaitNoteDriver is a durable driver whose every claim of a PR comment
// command is refused by the quota reserve until the reset the test sets
// before each claim, and whose PR comments land on the returned channel.
func quotaWaitNoteDriver(t *testing.T, store *scriptedWebhookEventStore, commentStatus int) (*Handler, chan string, *time.Time) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 16)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(commentStatus)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99}))
	})
	h := newDurableDriverHandler(t, store, nil, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())})
	pinQuotaReserveJitter(h)
	resetAt := new(time.Time)
	h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
		return true, quotaReserveRefusalError(*resetAt)
	}
	return h, comments, resetAt
}

// An apply comment whose reads the quota reserve refuses waits for the reset
// without spending an attempt, and the PR is told so once: one SchemaBot line
// naming the reset and saying there is nothing to do. A second deferral of the
// same delivery, at a later reset, posts nothing more. The note is built from
// the reset time alone, so the installation's remaining quota and reserve in
// the refusal's text stay off the PR.
func TestDurableCommandWaitingForQuotaResetIsNotedOncePerDelivery(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e production")
	event.ID = 41
	store := newScriptedWebhookEventStore(event, event)
	h, comments, resetAt := quotaWaitNoteDriver(t, store, http.StatusCreated)

	*resetAt = time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)
	require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))
	*resetAt = time.Date(2026, 11, 22, 16, 4, 30, 0, time.UTC)
	require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/2/webhook-driver-0"))

	require.Len(t, store.failedUncharged, 2, "both claims wait for the reset without spending an attempt")
	require.Empty(t, store.failed)
	require.Len(t, comments, 1, "the wait is noted once per delivery, not once per deferral")
	body := <-comments
	assert.Equal(t, "ℹ️ `apply` for `production` is waiting: SchemaBot is holding back its remaining GitHub API quota for check runs. "+
		"It will retry after the quota resets at 15:05 UTC, so there is nothing to do.", body)
	for _, raw := range []string{"40 requests", "requests remain", "reserve of 100", "fetch_file_content", "api.github.com", ghclient.ErrGitHubQuotaReserved.Error()} {
		assert.NotContains(t, body, raw, "the note never carries the refusal's own text")
	}
}

// A refusal that spends an attempt, past the uncharged window, still waits for
// the reset, so it is noted too. A refusal that ends the delivery is not: its
// terminal answer already tells the author to comment again.
func TestDurableCommandQuotaWaitNoteFollowsTheRetry(t *testing.T) {
	t.Run("a charged refusal that retries at the reset", func(t *testing.T) {
		event := durableIssueCommentEvent("schemabot apply -e production")
		event.ReceivedAt = time.Now().Add(-unchargedRefusalWindow - time.Minute)
		store := newScriptedWebhookEventStore(event)
		h, comments, resetAt := quotaWaitNoteDriver(t, store, http.StatusCreated)
		*resetAt = time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)

		require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

		failure := <-store.failed
		require.NotNil(t, failure.retryAfter)
		require.Len(t, comments, 1)
		assert.Contains(t, <-comments, "It will retry after the quota resets at 15:05 UTC")
	})

	t.Run("a refusal that ends the delivery", func(t *testing.T) {
		event := durableIssueCommentEvent("schemabot apply -e production")
		event.ReceivedAt = time.Now().Add(-unchargedRefusalWindow - time.Minute)
		event.Attempts = maxDurableWebhookAttempts - 1
		store := newScriptedWebhookEventStore(event)
		h, comments, resetAt := quotaWaitNoteDriver(t, store, http.StatusCreated)
		*resetAt = time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)

		require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

		failure := <-store.failed
		require.Nil(t, failure.retryAfter)
		require.Len(t, comments, 1, "only the terminal answer is posted")
		assert.Contains(t, <-comments, "Comment the command again after the quota resets at 15:05 UTC.")
	})
}

// A note that does not reach the PR is not retried and does not change how
// the delivery waits: it is deferred for the reset either way, and its later
// deferrals post nothing.
func TestDurableCommandQuotaWaitNoteThatFailsKeepsTheDeferral(t *testing.T) {
	event := durableIssueCommentEvent("schemabot apply -e production")
	event.ID = 41
	store := newScriptedWebhookEventStore(event, event)
	h, comments, resetAt := quotaWaitNoteDriver(t, store, http.StatusInternalServerError)
	*resetAt = time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)

	require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))
	attempted := len(comments)
	require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

	require.Len(t, store.failedUncharged, 2, "both claims are deferred for the reset")
	require.Empty(t, store.failed)
	assert.Positive(t, attempted, "the first deferral tried to post the note")
	assert.Len(t, comments, attempted, "the second deferral does not try again")
}

// Only a PR comment command is told about the wait. An auto-plan delivery the
// reserve refuses answers on its Check Run, so the PR gets no comment.
func TestDurableAutoPlanWaitingForQuotaResetPostsNoComment(t *testing.T) {
	store := newScriptedWebhookEventStore(durablePullRequestEvent(t))
	h, comments, resetAt := quotaWaitNoteDriver(t, store, http.StatusCreated)
	*resetAt = time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)

	require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))

	require.Len(t, store.failedUncharged, 1)
	assert.Empty(t, comments)
	assert.Empty(t, store.quotaWaitNoted, "no note is recorded for a delivery that posts none")
}

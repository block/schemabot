// webhook_events.go implements WebhookEventStore for durable webhook ingestion.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/storage"
)

const webhookEventColumns = `id, provider, delivery_id, event, action, repository, pull_request, head_sha, tenant_id,
	payload, state, attempts, lease_owner, lease_token, lease_expires_at, retry_after, last_error,
	received_at, started_at, completed_at, created_at, updated_at, quota_wait_noted_at, reopens,
	command_plan_id, command_lock_owner, command_plan_received_at,
	command_comment_posting_at, command_comment_posted_at, command_comment_id,
	command_comment_kind, command_handed_over_at, command_answer, command_answer_received_at, command_answer_reopens,
	command_comment_kind_plan_id, command_handed_over_plan_id`

type webhookEventStore struct {
	db         *rebindDB
	dialect    Dialect
	identity   identityInserter
	classifier ErrorClassifier
	// hooks lets a test act between two statements that do not run in one
	// transaction, to pin the guard the second one carries. Both are nil
	// outside tests.
	hooks webhookEventHooks
}

type webhookEventHooks struct {
	afterDuplicateInsert func()
	afterPurgeSelect     func()
	afterStuckSelect     func()
}

// maxCreateAttempts bounds how often Create re-inserts a delivery whose row a
// purge deleted between the duplicate-key insert and the reopen.
const maxCreateAttempts = 3

func (s *webhookEventStore) Create(ctx context.Context, event *storage.WebhookEvent) (bool, error) {
	if event.DeliveryID == "" {
		return false, fmt.Errorf("webhook delivery ID is required")
	}
	if event.Event == "" {
		return false, fmt.Errorf("webhook event type is required")
	}
	event.Repository = storage.CanonicalKey(event.Repository)

	provider := event.Provider
	if provider == "" {
		provider = storage.ProviderGitHub
	}
	payload := nullJSON(event.Payload)
	// New deliveries are always pending. Accepting any other state here would
	// let a caller persist a row that no lifecycle path can move — e.g. a
	// "processing" row with NULL lease columns is never claimable and never
	// expires, yet its delivery GUID dedups all future redeliveries into
	// no-ops, silently wedging that delivery forever.
	state := event.State
	if state == "" {
		state = storage.WebhookEventPending
	}
	if state != storage.WebhookEventPending {
		return false, fmt.Errorf("create webhook event (delivery_id=%s): new deliveries must be pending, got %q", event.DeliveryID, state)
	}
	// Timestamp columns store UTC wall clocks, and not every SQL driver
	// converts a zoned time.Time before binding it, so normalize here.
	receivedAt := event.ReceivedAt.UTC()
	if event.ReceivedAt.IsZero() {
		receivedAt = time.Now().UTC()
	}

	// A caller-set RetryAfter is a not-before time: the row is durable
	// immediately but stays invisible to FindNext until the time passes.
	// Producers of deferred work — a redundant convergence signal that should
	// lose the race to the primary delivery — use it to schedule dispatch
	// without holding the delivery outside the inbox.
	//
	// A duplicate GUID means the row exists, and the reopen decides whether to
	// run it again. Retention can delete a terminal row between the failed
	// insert and the reopen, so a reopen that matches nothing checks that the
	// row is still there and inserts again if it is gone: a delivery that is
	// acknowledged always has a row (AV-7).
	for attempt := 1; ; attempt++ {
		id, err := s.identity.InsertID(ctx, s.db, `
			INSERT INTO webhook_events (
				provider, delivery_id, event, action, repository, pull_request, head_sha, tenant_id,
				payload, state, attempts, retry_after, received_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, provider, event.DeliveryID, event.Event, event.Action, event.Repository, event.PullRequest, event.HeadSHA, event.TenantID,
			payload, state, event.Attempts, nullTimePtr(event.RetryAfter), receivedAt)
		if err == nil {
			event.ID = id
			event.Provider = provider
			event.State = state
			event.Payload = []byte(payload)
			event.ReceivedAt = receivedAt
			return true, nil
		}
		if !s.classifier.IsDuplicateKey(err) {
			return false, fmt.Errorf("insert webhook event (provider=%s, delivery_id=%s): %w", provider, event.DeliveryID, err)
		}
		if s.hooks.afterDuplicateInsert != nil {
			s.hooks.afterDuplicateInsert()
		}
		reopened, err := s.reopenTerminalWebhookEvent(ctx, provider, event.DeliveryID, payload, receivedAt)
		if err != nil {
			return false, err
		}
		if reopened {
			return true, nil
		}
		existing, err := s.GetByDeliveryID(ctx, provider, event.DeliveryID)
		if err != nil {
			return false, fmt.Errorf("check webhook delivery after its reopen matched no row (provider=%s, delivery_id=%s): %w", provider, event.DeliveryID, err)
		}
		if existing != nil {
			// The row is in flight, so this delivery is a duplicate.
			return false, nil
		}
		if attempt == maxCreateAttempts {
			return false, fmt.Errorf("create webhook event (provider=%s, delivery_id=%s): its row was deleted between the insert and the reopen %d times", provider, event.DeliveryID, attempt)
		}
	}
}

// reopenTerminalWebhookEvent handles the duplicate-GUID branch of Create.
// GitHub's "Redeliver" reuses the original delivery GUID, so plain dedup would
// make redelivery a permanent no-op for a terminal row — the one case where an
// operator most needs it to work. Re-open:
//   - superseded rows: the row's work was discarded at claim time in favor of
//     a covering successor; an operator redelivering it explicitly asks for it
//     to run, and the reopen's refreshed received_at makes it the PR's newest
//     delivery so a fresh claim cannot immediately supersede it again.
//   - failed and completed rows: a completed row can still have lost its
//     follow-on work if the process died after the delivery was marked completed
//     but before the detached plan goroutines durably recorded their plans.
//     Re-running auto-plan on the same head SHA is idempotent, and re-running a
//     mutating command converges: the command cores re-evaluate the lock,
//     active-apply, and re-plan gates from current state — and unlock bounds
//     its release targets to locks created before the redelivery was received
//     (this reopen refreshes received_at) — so a redelivered succeeded command
//     answers from the state current at redelivery rather than double-driving
//     a live apply or releasing a lock newer than the delivery it processes.
//   - processing rows whose lease has expired: a driver hard-killed on its final
//     attempt leaves the row parked in processing with attempts at the cap,
//     which FindNext never reclaims — so it would otherwise be recoverable only
//     by the reconciler's periodic sweep. Matching it here makes Redeliver an
//     immediate recovery lever. An expired lease means no live owner, so the
//     reopen can't race a real driver, and the lease-token guard on
//     MarkCompleted/MarkFailed still rejects a returning zombie driver.
//   - permanently failed (dead-lettered) rows: Redeliver is the one sanctioned
//     lever that reopens them, and only organic GUIDs have one — a synthesized
//     GUID has no corresponding GitHub delivery, so its dead-lettered row is
//     never reopened and its head advances only through a fresh delivery (a
//     new head push or a check re-run). The reconciler cannot resurrect a
//     dead-lettered head — HasEventForHead reports it covered, so synthesis
//     never re-Creates its GUID — which leaves the reopen reachable only
//     through an operator's explicit redelivery, where a fresh attempt budget
//     is the point.
//
// pending/retryable rows and processing rows with a live (unexpired) lease are
// genuinely in flight, so they dedup (return false). last_error is kept for
// forensics until the next attempt overwrites it. The reopen clears
// retry_after: Redeliver is an operator recovery lever, so the reopened row is
// claimable immediately rather than re-deferred. It also clears
// quota_wait_noted_at, so a reopened delivery that waits for the GitHub quota
// tells the pull request again, and the command progress and answer, so the
// reopened delivery plans afresh rather than resuming the earlier attempt's
// plan or repeating its answer. It
// counts the reopen in reopens, the one record of how many attempt budgets the
// delivery has spent, which the driver reads to bound the recoveries of a head
// whose plan keeps failing.
func (s *webhookEventStore) reopenTerminalWebhookEvent(ctx context.Context, provider, deliveryID, payload string, receivedAt time.Time) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, attempts = 0, reopens = reopens + 1, payload = ?, received_at = ?,
			lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
			retry_after = NULL, completed_at = NULL, started_at = NULL, quota_wait_noted_at = NULL,
			`+clearWebhookCommandProgress+`, command_answer = NULL, command_answer_received_at = NULL, command_answer_reopens = NULL, updated_at = NOW()
		WHERE provider = ? AND delivery_id = ?
			AND (state IN (`+placeholders(len(storage.WebhookEventStatesTerminal))+`) OR (state = ? AND lease_expires_at <= `+s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond)+`))
	`, append(append([]any{storage.WebhookEventPending, payload, receivedAt, provider, deliveryID},
		stringArgs(storage.WebhookEventStatesTerminal)...), storage.WebhookEventProcessing)...)
	if err != nil {
		return false, fmt.Errorf("reopen webhook delivery for redelivery (provider=%s, delivery_id=%s): %w", provider, deliveryID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read reopened webhook delivery rows affected (provider=%s, delivery_id=%s): %w", provider, deliveryID, err)
	}
	return rows > 0, nil
}

func (s *webhookEventStore) GetByDeliveryID(ctx context.Context, provider, deliveryID string) (*storage.WebhookEvent, error) {
	if provider == "" {
		provider = storage.ProviderGitHub
	}
	row := s.db.QueryRowContext(ctx, `
		SELECT `+webhookEventColumns+`
		FROM webhook_events
		WHERE provider = ? AND delivery_id = ?
	`, provider, deliveryID)
	return scanWebhookEvent(row)
}

// webhookClaimablePredicate matches exactly the rows a driver would claim: a
// pending row whose not-before time (retry_after) is unset or has passed, a
// retryable row whose retry window has elapsed and is under the attempt cap,
// or a processing row whose lease has expired and is under the attempt cap.
// FindNext and the InboxStats claimable aggregate derive from this single source
// so the "ready to claim" definition cannot drift between what a driver picks
// up and what the backlog gauge measures. Bind its placeholders with
// webhookClaimableArgs.
func (s *webhookEventStore) webhookClaimablePredicate() string {
	return `(
			(state = ? AND (retry_after IS NULL OR retry_after <= ` + s.dialect.CurrentTimestamp(TimestampPrecisionDefault) + `))
			OR (state = ? AND (retry_after IS NULL OR retry_after <= ` + s.dialect.CurrentTimestamp(TimestampPrecisionDefault) + `) AND attempts < ?)
			OR (state = ? AND lease_expires_at <= ` + s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond) + ` AND attempts < ?)
		)`
}

// webhookClaimableArgs returns the placeholder bindings for
// webhookClaimablePredicate, in order.
func webhookClaimableArgs() []any {
	return []any{
		storage.WebhookEventPending,
		storage.WebhookEventFailedRetryable, storage.MaxWebhookEventAttempts,
		storage.WebhookEventProcessing, storage.MaxWebhookEventAttempts,
	}
}

// failedOrganicRowInCoolOff matches a failed row that still covers its head:
// an organic delivery (not the SynthesizedWebhookDeliveryIDPrefix GUID form)
// that failed less than WebhookEventFailedCoverageCoolOff ago. The cutoff is
// measured on the database clock, the same clock that stamped completed_at.
// Every terminal failure write stamps completed_at; updated_at, which every
// write stamps, stands in if it is ever unset. columnPrefix qualifies each
// column (for example "c."), or is empty for an unaliased table. Bind one
// placeholder: the synthesized-GUID LIKE pattern.
func (s *webhookEventStore) failedOrganicRowInCoolOff(columnPrefix string) string {
	cutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(storage.WebhookEventFailedCoverageCoolOff.Microseconds())), IntervalMicrosecond)
	return `(` + columnPrefix + `delivery_id NOT LIKE ? AND COALESCE(` + columnPrefix + `completed_at, ` + columnPrefix + `updated_at) > ` + cutoff + `)`
}

// webhookCoveringRow matches a row that counts as coverage for its head, the
// rule HasEventForHead applies to the row for a given head and the purge
// applies to decide which rows it must keep. Both derive from this one
// predicate so what the reconciler treats as planned and what retention
// protects cannot drift apart. alias is the table alias to qualify columns
// with, or empty for an unaliased table. Bind the arguments with
// webhookCoveringRowArgs.
//
// Coverage means an auto-plannable pull_request row that is not superseded, and
// that is not a failed row outside its cool-off or a failed synthesized row.
// See HasEventForHead for why each of those cases does or does not count.
func (s *webhookEventStore) webhookCoveringRow(alias string) string {
	columnPrefix := ""
	if alias != "" {
		columnPrefix = alias + "."
	}
	return `(` + columnPrefix + `event = 'pull_request' AND ` + columnPrefix + `action IN (` + placeholders(len(storage.AutoPlanPullRequestActions)) + `)
				AND ` + columnPrefix + `state <> ?
				AND (` + columnPrefix + `state <> ? OR ` + s.failedOrganicRowInCoolOff(columnPrefix) + `))`
}

// webhookCoveringRowArgs returns the placeholder bindings for
// webhookCoveringRow, in order.
func webhookCoveringRowArgs() []any {
	args := stringArgs(storage.AutoPlanPullRequestActions)
	return append(args, storage.WebhookEventSuperseded, storage.WebhookEventFailed, storage.SynthesizedWebhookDeliveryIDPrefix+"%")
}

func (s *webhookEventStore) HasEventForHead(ctx context.Context, provider, repository string, pullRequest int, headSHA string) (bool, error) {
	repository = storage.CanonicalKey(repository)
	if provider == "" {
		provider = storage.ProviderGitHub
	}
	if repository == "" || pullRequest == 0 || headSHA == "" {
		return false, fmt.Errorf("repository, pull request, and head SHA are required")
	}
	// Coverage means "a delivery exists that plans (or planned) this head", so
	// only auto-plannable pull_request rows count. Other event types can carry
	// the same PR + head SHA without planning it — a pull_request.closed row
	// from before a reopen, or a check_run row — and matching them would mask
	// the very loss the reconciler exists to recover. A plain failed row
	// exhausted its transient retries, so a later attempt can still plan the
	// head. An organic one covers its head only for
	// WebhookEventFailedCoverageCoolOff after it failed: the window leaves
	// room for the operator's GitHub Redeliver, and once it passes the
	// reconciler synthesizes a recovery delivery so the PR is planned even
	// when nobody noticed the failure. A failed synthesized row (the
	// SynthesizedWebhookDeliveryIDPrefix GUID form) never covers — there is
	// no Redeliver lever for a synthesized GUID, so the reconciler must be
	// able to synthesize a fresh recovery delivery, which lands in Create's
	// duplicate-GUID branch and reopens the failed row. Either way the
	// reconciler's pass interval paces the retries. A permanently failed
	// (dead-lettered) row covers its head in either GUID form: the driver
	// proved no retry can plan that head, so resurrecting it would replay
	// the same deterministic failure on every reconcile pass. A superseded
	// row never covers: its work was discarded on the promise that a
	// covering successor performs it, so it cannot itself attest coverage —
	// when the successor's coverage lapses (e.g. it targeted a different
	// head and the PR reopened on this one), the reconciler must be free to
	// synthesize.
	args := append([]any{provider, repository, pullRequest, headSHA}, webhookCoveringRowArgs()...)
	var one int
	err := s.db.QueryRowContext(ctx, `
		SELECT 1
		FROM webhook_events
		WHERE provider = ? AND repository = ? AND pull_request = ? AND head_sha = ?
			AND `+s.webhookCoveringRow("")+`
		LIMIT 1
	`, args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// coveringSuccessorQuery builds the covering-successor predicate shared by
// HasCoveringSuccessor and SupersedeIfCovered as a standalone SELECT 1 ...
// LIMIT 1 query with its arguments, so the advisory probe and the guarded
// write can never drift apart on what counts as a covering successor.
func (s *webhookEventStore) coveringSuccessorQuery(provider string, event *storage.WebhookEvent) (string, []any) {
	autoPlanIn := placeholders(len(storage.AutoPlanPullRequestActions))
	args := []any{provider, event.Repository, event.PullRequest, event.ReceivedAt}
	args = append(args, stringArgs(storage.AutoPlanPullRequestActions)...)
	args = append(args,
		storage.PullRequestClosedAction,
		storage.WebhookEventPending, storage.WebhookEventCompleted,
		storage.WebhookEventFailedRetryable, storage.MaxWebhookEventAttempts,
		storage.WebhookEventProcessing, storage.MaxWebhookEventAttempts)
	query := `
		SELECT 1
		FROM webhook_events
		WHERE provider = ? AND repository = ? AND pull_request = ?
			AND received_at > ?
			AND event = 'pull_request'
			AND (action IN (` + autoPlanIn + `) OR action = ?)
			AND (
				state IN (?, ?)
				OR (state = ? AND attempts < ?)
				OR (state = ? AND (lease_expires_at > ` + s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond) + ` OR attempts < ?))
			)
		LIMIT 1`
	return query, args
}

// HasCoveringSuccessor is the read-only advisory probe for the covering
// predicate SupersedeIfCovered enforces: it reports whether a covering
// successor currently exists, without touching the claimed row or its lease.
// The dispatcher uses it to decide whether verifying the claimed head against
// the live PR is worth a GitHub call at all — the common no-successor claim
// stays storage-only.
func (s *webhookEventStore) HasCoveringSuccessor(ctx context.Context, event *storage.WebhookEvent) (bool, error) {
	queryEvent := *event
	queryEvent.Repository = storage.CanonicalKey(queryEvent.Repository)
	if queryEvent.Repository == "" || queryEvent.PullRequest == 0 {
		return false, fmt.Errorf("check covering successor for webhook event %d: repository and pull request are required for coalescing", event.ID)
	}
	provider := event.Provider
	if provider == "" {
		provider = storage.ProviderGitHub
	}
	query, args := s.coveringSuccessorQuery(provider, &queryEvent)
	var one int
	err := s.db.QueryRowContext(ctx, query, args...).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check covering successor for webhook event %d (repo=%s, pr=%d): %w", event.ID, queryEvent.Repository, event.PullRequest, err)
	}
	return true, nil
}

// SupersedeIfCovered marks a claimed auto-plannable pull_request event
// superseded when a strictly newer covering delivery exists for the same
// (provider, repository, pull request). One conditional UPDATE does the whole
// check-and-supersede: the lease-token and processing-state guards make it
// safe against a lost claim, and the auto-plan-only guard on the updated row
// keeps closed deliveries from ever being superseded. The covering-successor
// subquery is wrapped in a derived table because MySQL rejects a direct
// self-reference to the update target in a subquery.
//
// Newness is a strictly greater received_at, not insertion order: a Redeliver
// reopen refreshes received_at on its original row, so the reopened row is
// the PR's newest delivery and pre-existing rows cannot supersede the
// operator's explicit request. Deliveries whose received_at ties at the
// column's timestamp precision never cover each other — they simply both
// process, which is the safe direction for an optimization. received_at is
// arrival order, not push order, so a newer row can still carry an older
// head; the caller confirms against the live PR that the claimed head is no
// longer current before calling (see the interface contract). A successor
// covers only in states whose work will run, is running, or has run —
// pending, completed, retryable under the attempt cap, or processing with a
// live lease or reclaimable under the cap. A processing row at the cap with
// an expired lease is a dead driver's leftover that only terminalizes, and
// terminally failed / superseded rows never run — none of those may justify
// discarding older work.
func (s *webhookEventStore) SupersedeIfCovered(ctx context.Context, event *storage.WebhookEvent) (bool, error) {
	repository := storage.CanonicalKey(event.Repository)
	if event.LeaseToken == "" {
		return false, fmt.Errorf("webhook event lease token is required")
	}
	if repository == "" || event.PullRequest == 0 {
		return false, fmt.Errorf("supersede webhook event %d: repository and pull request are required for coalescing", event.ID)
	}
	provider := event.Provider
	if provider == "" {
		provider = storage.ProviderGitHub
	}
	autoPlanIn := placeholders(len(storage.AutoPlanPullRequestActions))
	queryEvent := *event
	queryEvent.Repository = repository
	successorQuery, successorArgs := s.coveringSuccessorQuery(provider, &queryEvent)
	args := []any{storage.WebhookEventSuperseded, event.ID, event.LeaseToken, storage.WebhookEventProcessing}
	args = append(args, stringArgs(storage.AutoPlanPullRequestActions)...)
	args = append(args, successorArgs...)
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND state = ?
			AND event = 'pull_request' AND action IN (`+autoPlanIn+`)
			AND EXISTS (
				SELECT 1 FROM (`+successorQuery+`) AS covering_successor
			)
	`, args...)
	if err != nil {
		return false, fmt.Errorf("supersede webhook event %d (repo=%s, pr=%d): %w", event.ID, repository, event.PullRequest, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read superseded webhook event %d rows affected: %w", event.ID, err)
	}
	if rows > 0 {
		event.State = storage.WebhookEventSuperseded
		return true, nil
	}
	// No row updated: either no covering successor exists (the claim is still
	// held, keep processing) or the claim was lost. checkWebhookEventLeaseResult
	// distinguishes the two by re-reading the lease token.
	if err := s.checkWebhookEventLeaseResult(ctx, result, event.ID, event.LeaseToken); err != nil {
		return false, err
	}
	return false, nil
}

func (s *webhookEventStore) FindNext(ctx context.Context, owner string, leaseDuration time.Duration) (*storage.WebhookEvent, error) {
	if owner == "" {
		return nil, fmt.Errorf("webhook driver owner is required")
	}
	if leaseDuration <= 0 {
		return nil, fmt.Errorf("webhook lease duration must be positive")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin claim webhook event transaction: %w", err)
	}
	defer rollbackTx(ctx, tx, "claim webhook event")

	// The ORDER BY must be able to walk an index on (created_at, id) rather
	// than sort. The claimable predicate ORs across several states, so no
	// state-prefixed index serves the ordering; without one on the ordering
	// pair the planner collects every claimable row and sorts it. On InnoDB
	// that sort runs under FOR UPDATE and locks the whole candidate set before
	// LIMIT 1 applies, turning SKIP LOCKED into a serializer — each driver
	// skips everything a peer locked instead of taking the next free row.
	// PostgreSQL locks rows only after the sort, so a single row is ever
	// locked; there the index spares the sort itself. Each dialect's schema
	// file names that index by its own convention.
	//
	// The index bounds locking, not reads. The walk starts at the oldest row
	// and evaluates the claimable predicate per row, and in a healthy inbox
	// the oldest rows are terminal ones — so a claim reads across all retained
	// terminal history before reaching the first claimable row. Leading the
	// index with state instead would bound those reads but lose the ordering
	// (the predicate ORs across states), reinstating the sort. Bounding the
	// reads is a retention job: only purging terminal rows keeps the history
	// the walk crosses finite.
	//
	// Claiming stays two-step — id here, then a primary-key load — so a plan
	// that does sort (the planner may prefer another index, and an
	// already-bootstrapped PostgreSQL database gains this index only by hand)
	// handles narrow sort records. Packing the payload JSON into each sort
	// record would let a single oversized delivery exceed sort_buffer_size
	// and fail every claim attempt (MySQL error 1038), wedging the whole
	// inbox behind one wide row.
	var id int64
	err = tx.QueryRowContext(ctx, `
		SELECT id
		FROM webhook_events
		WHERE `+s.webhookClaimablePredicate()+`
		ORDER BY created_at, id
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, webhookClaimableArgs()...).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query next claimable webhook event: %w", err)
	}

	// The claim above holds the row's exclusive lock for the rest of the
	// transaction, so this primary-key load sees a stable row. A missing row
	// here is an invariant violation, not an empty inbox.
	row := tx.QueryRowContext(ctx, `
		SELECT `+webhookEventColumns+`
		FROM webhook_events
		WHERE id = ?
	`, id)
	event, err := scanWebhookEventInto(row)
	if err != nil {
		return nil, fmt.Errorf("load claimed webhook event %d: %w", id, err)
	}

	leaseToken := uuid.NewString()
	now := time.Now()
	leaseExpiresAt := now.Add(leaseDuration)
	_, err = tx.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, attempts = attempts + 1, lease_owner = ?, lease_token = ?,
			lease_expires_at = `+s.dialect.RelativeTime(TimestampPrecisionMicrosecond, AfterCurrentTime, ParameterIntervalAmount(), IntervalMicrosecond)+`,
			retry_after = NULL, started_at = COALESCE(started_at, NOW()), updated_at = NOW()
		WHERE id = ?
	`, storage.WebhookEventProcessing, owner, leaseToken, leaseDuration.Microseconds(), event.ID)
	if err != nil {
		return nil, fmt.Errorf("claim webhook event %d: %w", event.ID, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim webhook event %d: %w", event.ID, err)
	}

	// Reflect the committed claim on the scanned row instead of reloading it,
	// avoiding a second round trip that would re-transfer the full payload. The
	// row was held under FOR UPDATE for the whole transaction, so no other writer
	// could have changed it. lease_expires_at is the application-clock estimate of
	// the database's NOW(6)+leaseDuration; callers schedule heartbeats from
	// leaseDuration, not from this absolute value.
	event.State = storage.WebhookEventProcessing
	event.Attempts++
	event.LeaseOwner = owner
	event.LeaseToken = leaseToken
	event.LeaseExpiresAt = &leaseExpiresAt
	event.ClaimableSince = event.ReceivedAt
	if event.RetryAfter != nil && event.RetryAfter.After(event.ClaimableSince) {
		event.ClaimableSince = *event.RetryAfter
	}
	event.RetryAfter = nil
	if event.StartedAt == nil {
		event.StartedAt = &now
	}
	event.UpdatedAt = now

	return event, nil
}

func (s *webhookEventStore) Heartbeat(ctx context.Context, id int64, leaseToken string, leaseDuration time.Duration) error {
	if leaseToken == "" {
		return fmt.Errorf("webhook event lease token is required")
	}
	if leaseDuration <= 0 {
		return fmt.Errorf("webhook lease duration must be positive")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET lease_expires_at = `+s.dialect.RelativeTime(TimestampPrecisionMicrosecond, AfterCurrentTime, ParameterIntervalAmount(), IntervalMicrosecond)+`, updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, leaseDuration.Microseconds(), id, leaseToken)
	if err != nil {
		return fmt.Errorf("heartbeat webhook event %d: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// MarkCompleted marks a claimed event terminal-successful.
//
// Idempotent: the lease token is retained (not cleared) and completed_at is
// COALESCE-preserved, so a retry after a committed-but-unacknowledged first
// attempt still matches the row and is a no-op that returns nil, rather than
// misreporting the completion as a lost lease. A genuine reclaim rotates the
// token, so a write with a stale token still returns ErrWebhookEventLeaseLost.
func (s *webhookEventStore) MarkCompleted(ctx context.Context, id int64, leaseToken string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, storage.WebhookEventCompleted, id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark webhook event %d completed: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// MarkSuperseded marks a claimed auto-plannable pull_request event superseded
// after the driver found the pull request's head had moved past it. Like
// MarkCompleted it keeps the lease token and COALESCE-preserves completed_at,
// so repeating the call with the same token is a no-op.
func (s *webhookEventStore) MarkSuperseded(ctx context.Context, id int64, leaseToken string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, completed_at = COALESCE(completed_at, NOW()), updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, storage.WebhookEventSuperseded, id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark webhook event %d superseded: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// MarkFailed marks a claimed event failed. A non-nil retryAfter keeps it
// retryable after that time; nil makes the failure terminal.
//
// Idempotent for the same lease token, on the same rationale as MarkCompleted:
// the token is retained and completed_at is COALESCE-preserved for terminal
// failures. A retryable failure keeps completed_at NULL; the row becomes
// claimable again via retry_after, and FindNext rotates a fresh token on the
// next claim so the retained token cannot be reused to claim.
func (s *webhookEventStore) MarkFailed(ctx context.Context, id int64, leaseToken string, errMsg string, retryAfter *time.Time) error {
	state := storage.WebhookEventFailed
	if retryAfter != nil {
		state = storage.WebhookEventFailedRetryable
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, last_error = ?, retry_after = ?,
			completed_at = CASE WHEN ? THEN COALESCE(completed_at, NOW()) ELSE completed_at END,
			updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, state, nullString(errMsg), nullTimePtr(retryAfter), retryAfter == nil, id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark webhook event %d failed: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// MarkFailedUncharged marks a claimed event retryable after retryAfter and
// refunds the attempt the claim consumed. The write is limited to a row still
// in processing, so a repeat with the same lease token matches nothing, and
// checkWebhookEventLeaseResult reports it as success because the token is
// retained: the attempt is refunded once. started_at is kept, since
// processing did begin.
func (s *webhookEventStore) MarkFailedUncharged(ctx context.Context, id int64, leaseToken string, errMsg string, retryAfter time.Time) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, last_error = ?, retry_after = ?,
			attempts = GREATEST(attempts - 1, 0), updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND state = ?
	`, storage.WebhookEventFailedRetryable, nullString(errMsg), retryAfter, id, leaseToken, storage.WebhookEventProcessing)
	if err != nil {
		return fmt.Errorf("mark webhook event %d failed without charging an attempt: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// RecordQuotaWaitNote sets quota_wait_noted_at while it is unset and the
// lease token still matches. The conditional write is what makes the note
// once per delivery across pods: only one write can move the column from NULL,
// and only the claimant can make it. A write that matched nothing is told
// apart by checkWebhookEventLeaseResult: a matching token means the note was
// already recorded. The column records an attempted note; the caller writes it
// before posting, so a crash or failed post leaves it set with no comment.
func (s *webhookEventStore) RecordQuotaWaitNote(ctx context.Context, id int64, leaseToken string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET quota_wait_noted_at = NOW(), updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND quota_wait_noted_at IS NULL
	`, id, leaseToken)
	if err != nil {
		return false, fmt.Errorf("record quota wait note for webhook event %d: %w", id, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read webhook event %d quota wait note rows affected: %w", id, err)
	}
	if rows > 0 {
		return true, nil
	}
	return false, s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// clearWebhookCommandAfterPlan is the SET list that clears what a delivery's
// command recorded after its plan: the plan comment's progress and kind, and
// the hand-over to an apply, with the plan each mark was written for.
const clearWebhookCommandAfterPlan = `command_comment_posting_at = NULL, command_comment_posted_at = NULL, command_comment_id = NULL, ` +
	`command_comment_kind = NULL, command_comment_kind_plan_id = NULL, ` +
	`command_handed_over_at = NULL, command_handed_over_plan_id = NULL`

// clearWebhookCommandProgress is the SET list that clears everything a
// delivery's command recorded: its plan and what it recorded after it.
const clearWebhookCommandProgress = `command_plan_id = NULL, command_lock_owner = NULL, ` +
	`command_plan_received_at = NULL, ` + clearWebhookCommandAfterPlan

// commandPlanIsCurrent is the predicate that a delivery's recorded plan
// belongs to its current receipt. RecordCommandPlan copies received_at into
// command_plan_received_at, and every reopen refreshes received_at, so a plan
// recorded before a reopen stops matching even when the reopen ran on a
// binary that does not know the command columns and left them set.
const commandPlanIsCurrent = `command_plan_id IS NOT NULL AND command_plan_received_at = received_at`

// RecordCommandPlan writes the command's plan, stamped with the delivery's
// received_at, and clears the comment progress and hand-over mark in one
// statement guarded by the lease token, so a displaced attempt changes
// nothing. Like MarkCompleted, a repeat with the same token that changes no
// value is told apart from a lost lease by checkWebhookEventLeaseResult.
func (s *webhookEventStore) RecordCommandPlan(ctx context.Context, id int64, leaseToken string, plan storage.WebhookCommandPlan) error {
	if plan.PlanID == "" {
		return fmt.Errorf("record command plan for webhook event %d: plan ID is required", id)
	}
	if plan.LockOwner == "" {
		return fmt.Errorf("record command plan %s for webhook event %d: lock owner is required", plan.PlanID, id)
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET command_plan_id = ?, command_lock_owner = ?,
			command_plan_received_at = received_at, `+clearWebhookCommandAfterPlan+`, updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, plan.PlanID, plan.LockOwner, id, leaseToken)
	if err != nil {
		return fmt.Errorf("record command plan %s for webhook event %d: %w", plan.PlanID, id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// ClearCommandPlan clears the command's plan, comment progress, and hand-over
// mark in one statement guarded by the lease token, so a displaced attempt
// changes nothing. A repeat with the same token that changes no value is told
// apart from a lost lease by checkWebhookEventLeaseResult.
func (s *webhookEventStore) ClearCommandPlan(ctx context.Context, id int64, leaseToken string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET `+clearWebhookCommandProgress+`, updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, id, leaseToken)
	if err != nil {
		return fmt.Errorf("clear command plan for webhook event %d: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// RecordCommandAnswer writes the command's answer, stamped with the
// delivery's received_at and reopens, so an answer recorded before a reopen
// stops matching even when the reopen ran on a binary that does not know the
// answer columns. received_at alone misses a reopen inside the same stored
// second, since MySQL keeps whole seconds; every release since reopens was
// added also counts the reopen, which the second stamp catches. The write is
// guarded by the lease token, and a repeat that changes no value is told apart
// from a lost lease by checkWebhookEventLeaseResult.
func (s *webhookEventStore) RecordCommandAnswer(ctx context.Context, id int64, leaseToken string, answer string) error {
	if answer == "" {
		return fmt.Errorf("record command answer for webhook event %d: answer is required", id)
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET command_answer = ?, command_answer_received_at = received_at, command_answer_reopens = reopens, updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, answer, id, leaseToken)
	if err != nil {
		return fmt.Errorf("record command answer for webhook event %d: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// MarkCommandCommentPosting sets command_comment_posting_at and
// command_comment_kind while the lease token still matches and the delivery
// has a current plan recorded. Each attempt overwrites both, so they date and
// name the latest attempt to post, and clears command_comment_posted_at and
// command_comment_id, which describe a comment an earlier attempt posted. The
// same statement binds the kind to the recorded plan, so the kind reads as
// unset once another plan replaces it (webhookCommandRecord.progress).
func (s *webhookEventStore) MarkCommandCommentPosting(ctx context.Context, id int64, leaseToken string, kind storage.WebhookCommandCommentKind) error {
	if !kind.Valid() {
		return fmt.Errorf("mark command comment posting for webhook event %d: unknown comment kind %q", id, kind)
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET command_comment_posting_at = NOW(), command_comment_kind = ?, command_comment_kind_plan_id = command_plan_id,
			command_comment_posted_at = NULL, command_comment_id = NULL, updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND `+commandPlanIsCurrent+`
	`, string(kind), id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark command %s comment posting for webhook event %d: %w", kind, id, err)
	}
	return s.checkCommandCommentMarkResult(ctx, result, id, leaseToken)
}

// MarkCommandHandedOver sets command_handed_over_at while the lease token
// still matches and the delivery has a current plan recorded. Each attempt
// overwrites it, so it dates the latest hand-over. The same statement binds
// the hand-over to the recorded plan, as MarkCommandCommentPosting binds the
// kind.
func (s *webhookEventStore) MarkCommandHandedOver(ctx context.Context, id int64, leaseToken string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET command_handed_over_at = NOW(), command_handed_over_plan_id = command_plan_id, updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND `+commandPlanIsCurrent+`
	`, id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark command handed over for webhook event %d: %w", id, err)
	}
	return s.checkCommandCommentMarkResult(ctx, result, id, leaseToken)
}

// MarkCommandCommentPosted sets command_comment_posted_at and
// command_comment_id while the lease token still matches and the delivery has
// a current plan recorded.
func (s *webhookEventStore) MarkCommandCommentPosted(ctx context.Context, id int64, leaseToken string, commentID int64) error {
	if commentID <= 0 {
		return fmt.Errorf("mark command comment posted for webhook event %d: comment ID must be positive, got %d", id, commentID)
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET command_comment_posted_at = NOW(), command_comment_id = ?, updated_at = NOW()
		WHERE id = ? AND lease_token = ? AND `+commandPlanIsCurrent+`
	`, commentID, id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark command comment %d posted for webhook event %d: %w", commentID, id, err)
	}
	return s.checkCommandCommentMarkResult(ctx, result, id, leaseToken)
}

// checkCommandCommentMarkResult tells apart why a comment or hand-over mark
// changed no row: the row is gone, the lease token is stale, the delivery has
// no current plan recorded, or the write repeated values already stored.
func (s *webhookEventStore) checkCommandCommentMarkResult(ctx context.Context, result sql.Result, id int64, leaseToken string) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read webhook event %d command comment mark rows affected: %w", id, err)
	}
	if rows > 0 {
		return nil
	}
	var currentToken sql.NullString
	var planIsCurrent bool
	err = s.db.QueryRowContext(ctx, `
		SELECT lease_token, CASE WHEN `+commandPlanIsCurrent+` THEN 1 ELSE 0 END = 1
		FROM webhook_events WHERE id = ?
	`, id).Scan(&currentToken, &planIsCurrent)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrWebhookEventNotFound
	}
	if err != nil {
		return fmt.Errorf("verify webhook event %d lease token and command plan: %w", id, err)
	}
	if !currentToken.Valid || currentToken.String != leaseToken {
		return storage.ErrWebhookEventLeaseLost
	}
	if !planIsCurrent {
		return fmt.Errorf("mark command progress for webhook event %d: %w", id, storage.ErrWebhookCommandPlanNotRecorded)
	}
	return nil
}

// MarkFailedPermanent dead-letters a claimed event whose failure the driver
// proved deterministic for its head: the row leaves every retry and
// reconciler-synthesis path (HasEventForHead reports the head covered) and is
// revived only by an explicit GitHub Redeliver through Create's
// duplicate-GUID reopen.
//
// Idempotent for the same lease token, on the same rationale as MarkCompleted:
// the token is retained and completed_at is COALESCE-preserved.
func (s *webhookEventStore) MarkFailedPermanent(ctx context.Context, id int64, leaseToken string, errMsg string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, last_error = ?, retry_after = NULL,
			completed_at = COALESCE(completed_at, NOW()),
			updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, storage.WebhookEventFailedPermanent, nullString(errMsg), id, leaseToken)
	if err != nil {
		return fmt.Errorf("mark webhook event %d permanently failed: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// Release re-queues a claimed event as pending and refunds the attempt the
// claim consumed. When this undoes the first claim (attempts == 1), started_at
// is cleared so a later claim re-derives it via COALESCE(started_at, NOW()) —
// otherwise an interrupted first claim would permanently pin started_at to the
// cancelled attempt's time and misreport when processing actually began. The
// started_at reset is ordered before the attempts decrement so the CASE reads
// the pre-decrement value.
func (s *webhookEventStore) Release(ctx context.Context, id int64, leaseToken string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?,
			started_at = CASE WHEN attempts <= 1 THEN NULL ELSE started_at END,
			attempts = GREATEST(attempts - 1, 0), lease_owner = NULL,
			lease_token = NULL, lease_expires_at = NULL, retry_after = NULL, updated_at = NOW()
		WHERE id = ? AND lease_token = ?
	`, storage.WebhookEventPending, id, leaseToken)
	if err != nil {
		return fmt.Errorf("release webhook event %d: %w", id, err)
	}
	return s.checkWebhookEventLeaseResult(ctx, result, id, leaseToken)
}

// webhookStuckProcessingPredicate matches a processing row whose lease has
// expired and whose attempts have reached the cap, the rows FindNext never
// reclaims. TerminateStuckProcessing and the InboxStats stuck-processing count
// share it, so the gauge counts exactly the rows the sweep terminates. Bind its
// placeholders with webhookStuckProcessingArgs.
func (s *webhookEventStore) webhookStuckProcessingPredicate() string {
	return `state = ? AND lease_expires_at <= ` + s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond) + ` AND attempts >= ?`
}

// webhookStuckProcessingArgs returns the placeholder bindings for
// webhookStuckProcessingPredicate, in order.
func webhookStuckProcessingArgs() []any {
	return []any{storage.WebhookEventProcessing, storage.MaxWebhookEventAttempts}
}

// TerminateStuckProcessing marks failed every processing row whose lease has
// expired and whose attempts have reached the cap. FindNext stops reclaiming a
// processing row once attempts == MaxWebhookEventAttempts, so a driver
// hard-killed on its final attempt leaves the row stuck in processing until it
// is either terminalized here or reopened by a GitHub Redeliver (see
// reopenTerminalWebhookEvent). This sweep is the automatic complement to
// redelivery: it clears the lease (preserving completed_at) and emits the row
// as a durable failure so it surfaces in metrics/alerting and drains the
// stuck-processing gauge without operator action. Unlike MarkFailed it is
// lease-token-agnostic: the owning driver is gone, so there is no token to
// present.
//
// It lists the candidate rows, then terminates each in its own transaction:
// it reads the row under its exclusive lock with the predicate repeated, and
// updates it under that same lock. A row another pod swept first, or that a
// redelivery reopened after the list, no longer matches and is left out of the
// result. The row returned is the one read under the lock, so its command
// progress is the last a driver recorded: a driver whose lease expired cannot
// record more between the read and the update, and once the update clears the
// lease token it cannot record more at all. When a row fails, the rows already
// terminated are returned alongside the error so the caller can still answer
// them.
func (s *webhookEventStore) TerminateStuckProcessing(ctx context.Context, reason string) ([]*storage.WebhookEvent, error) {
	ids, err := s.selectStuckProcessingIDs(ctx)
	if err != nil {
		return nil, err
	}
	if s.hooks.afterStuckSelect != nil {
		s.hooks.afterStuckSelect()
	}
	var terminated []*storage.WebhookEvent
	for _, id := range ids {
		event, err := s.terminateStuckProcessingRow(ctx, id, reason)
		if err != nil {
			return terminated, err
		}
		if event == nil {
			slog.DebugContext(ctx, "stuck processing webhook event moved before the sweep locked it; whoever moved it owns the answer",
				"webhook_event_id", id)
			continue
		}
		terminated = append(terminated, event)
	}
	return terminated, nil
}

// terminateStuckProcessingRow marks one stuck row failed and returns it as read
// under its lock, or nil when it no longer matches the stuck predicate.
func (s *webhookEventStore) terminateStuckProcessingRow(ctx context.Context, id int64, reason string) (*storage.WebhookEvent, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin terminate stuck processing webhook event %d transaction: %w", id, err)
	}
	defer rollbackTx(ctx, tx, "terminate stuck processing webhook event")

	row := tx.QueryRowContext(ctx, `
		SELECT `+webhookEventColumns+`
		FROM webhook_events
		WHERE `+s.webhookStuckProcessingPredicate()+` AND id = ?
		FOR UPDATE
	`, append(webhookStuckProcessingArgs(), id)...)
	event, err := scanWebhookEventInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock stuck processing webhook event %d: %w", id, err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE webhook_events
		SET state = ?, last_error = ?, completed_at = COALESCE(completed_at, NOW()),
			lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
			retry_after = NULL, updated_at = NOW()
		WHERE id = ?
	`, storage.WebhookEventFailed, nullString(reason), id); err != nil {
		return nil, fmt.Errorf("terminate stuck processing webhook event %d: %w", id, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit terminate stuck processing webhook event %d: %w", id, err)
	}
	return event, nil
}

// selectStuckProcessingIDs lists the rows webhookStuckProcessingPredicate
// matches, oldest first.
func (s *webhookEventStore) selectStuckProcessingIDs(ctx context.Context) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id
		FROM webhook_events
		WHERE `+s.webhookStuckProcessingPredicate()+`
		ORDER BY id
	`, webhookStuckProcessingArgs()...)
	if err != nil {
		return nil, fmt.Errorf("select stuck processing webhook events: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan stuck processing webhook event id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read stuck processing webhook events: %w", err)
	}
	return ids, nil
}

// webhookPurgeCandidate matches the rows a purge may delete, for the
// webhook_events table reached through alias: a terminal row received before
// the cutoff that the purge is not required to keep. DeleteTerminalOlderThan
// (page select and delete re-check) and CountTerminalOlderThan all use it, so
// the count equals what a purge may remove.
//
// A row that counts as coverage for its head (webhookCoveringRow, the rule
// HasEventForHead applies) is kept unless a newer row that covers permanently
// exists for the same provider, repository, and pull request. Deleting the
// only covering row of a pull request that is still active would make the
// reconciler plan its head again, and replay a dead-lettered head's failure.
// Only a completed or permanently failed row covers permanently. A pending,
// processing, or retryable row, or a failed row inside its cool-off, covers
// now but can lose that coverage (it can fail, or be superseded), so it never
// justifies deleting an older row; it is itself never deleted while it covers.
// "Newer" means a higher id: ids follow insertion order and a Redeliver reopen
// keeps a row's id while it resets received_at, so ordering by received_at
// would let a redelivery of an old head make that old head's row the newest
// and expose the current head's row. A row with no pull request or repository
// can never cover a head, so it is not protected. A row that does not count as
// coverage (failed outside its cool-off, failed synthesized, superseded) is
// purgeable on age alone, and so is a row of an action that never covers a
// head, such as an edited delivery that retargeted the pull request. When that
// row is the delivery the pull request's target observation names, the
// reconciler plans the pull request's head once more after it is deleted, and
// the recovery it queues becomes the observed delivery. The guard probes
// idx_provider_repo_pr (MySQL) and idx_webhook_events_provider_repo_pr_id
// (PostgreSQL). Both hold the id after
// the pull request, InnoDB's because it ends every secondary index with the
// primary key, so the probe tests newer.id inside the index and reads only the
// newer rows of the pull request rather than every row of it.
//
// Bind the arguments with webhookPurgeCandidateArgs.
func (s *webhookEventStore) webhookPurgeCandidate(alias string, cutoff string) string {
	return `(` + alias + `.received_at < ` + cutoff + `
				AND ` + alias + `.state IN (` + placeholders(len(storage.WebhookEventStatesTerminal)) + `)
				AND (NOT ` + s.webhookCoveringRow(alias) + `
					OR ` + alias + `.pull_request = 0 OR ` + alias + `.repository = ''
					OR EXISTS (
						SELECT 1 FROM webhook_events newer
						WHERE newer.provider = ` + alias + `.provider
							AND newer.repository = ` + alias + `.repository
							AND newer.pull_request = ` + alias + `.pull_request
							AND newer.id > ` + alias + `.id
							AND ` + webhookPermanentCoveringRow("newer") + `)))`
}

// webhookPermanentCoveringRow matches a row whose coverage no later write
// takes away: an auto-plannable pull_request row in a completed or permanently
// failed state, in either GUID form. It is webhookCoveringRow restricted to
// the two states that cover with no time limit. Bind the arguments with
// webhookPermanentCoveringRowArgs.
func webhookPermanentCoveringRow(alias string) string {
	return `(` + alias + `.event = 'pull_request' AND ` + alias + `.action IN (` + placeholders(len(storage.AutoPlanPullRequestActions)) + `)
				AND ` + alias + `.state IN (?, ?))`
}

// webhookPermanentCoveringRowArgs returns the placeholder bindings for
// webhookPermanentCoveringRow, in order.
func webhookPermanentCoveringRowArgs() []any {
	args := stringArgs(storage.AutoPlanPullRequestActions)
	return append(args, storage.WebhookEventCompleted, storage.WebhookEventFailedPermanent)
}

// webhookPurgeCandidateArgs returns the placeholder bindings for
// webhookPurgeCandidate, in order.
func webhookPurgeCandidateArgs() []any {
	args := stringArgs(storage.WebhookEventStatesTerminal)
	args = append(args, webhookCoveringRowArgs()...)
	return append(args, webhookPermanentCoveringRowArgs()...)
}

// DeleteTerminalOlderThan deletes at most limit terminal rows received more
// than age ago, oldest first, and returns how many it deleted. It never
// deletes a pending, processing, or retryable row, however old, because those
// are work a driver still owns. It also keeps the newest covering row of each
// pull request; see webhookPurgeCandidate.
//
// The cutoff is rendered as database-clock SQL rather than computed from the
// caller's time.Now(), so the same age cuts at the same instant on every pod.
// received_at, not completed_at, dates a row: every row has it, and it is what
// the received_at index serves. The state test and the coverage guard are
// residual filters on the rows that index returns.
//
// A batch is two statements because MySQL rejects LIMIT inside an IN subquery
// and PostgreSQL has no DELETE ... LIMIT: select a page of primary keys, then
// delete by primary key. The DELETE repeats the whole candidate predicate, so
// a row that Redeliver reopened, or that a newer covering row no longer
// justifies deleting, between the two statements is not deleted. The
// predicate sits in a derived table because MySQL rejects a DELETE whose
// subquery reads the table it deletes from. The row's own age and state are
// also tested on the DELETE's target: when a Redeliver that reopened the row
// commits while the DELETE waits for its lock, PostgreSQL re-reads only the
// target row against the DELETE's own conditions, not the subquery's.
//
// The page starts after the cursor after, and the returned cursor names the
// last row the page selected. Every kept row the page read on its way lies
// between the two cursors, so a run of calls reads each kept row once instead
// of reading every kept row older than the next deletable one on every call.
// A page that selects fewer than limit rows has reached the end of the walk,
// and the returned cursor is the zero value. The page size decides this, not
// the delete count: a full page whose delete came back short, because a
// redelivery reopened a row or another caller deleted one in the meantime,
// still returns its last row, so the next call does not walk again from the
// oldest row. On an error the cursor comes back unchanged.
func (s *webhookEventStore) DeleteTerminalOlderThan(ctx context.Context, age time.Duration, limit int, after storage.WebhookEventPurgeCursor) (int64, storage.WebhookEventPurgeCursor, error) {
	if age.Microseconds() <= 0 {
		return 0, after, fmt.Errorf("delete terminal webhook events: age must be positive, got %s", age)
	}
	if limit <= 0 {
		return 0, after, fmt.Errorf("delete terminal webhook events: limit must be positive, got %d", limit)
	}
	if limit > storage.MaxWebhookEventPurgeBatch {
		return 0, after, fmt.Errorf("delete terminal webhook events: limit %d is above the largest batch, %d", limit, storage.MaxWebhookEventPurgeBatch)
	}

	cutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(age.Microseconds())), IntervalMicrosecond)

	selectArgs := webhookPurgeCandidateArgs()
	if !after.IsStart() {
		selectArgs = append(selectArgs, after.ReceivedAt, after.ReceivedAt, after.ReceivedAt, after.ID)
	}
	selectArgs = append(selectArgs, limit)
	rows, err := s.db.QueryContext(ctx, s.webhookPurgePageQuery(cutoff, !after.IsStart()), selectArgs...)
	if err != nil {
		return 0, after, fmt.Errorf("select terminal webhook events older than %s: %w", age, err)
	}
	defer utils.CloseAndLog(rows)
	ids := make([]any, 0, limit)
	next := after
	for rows.Next() {
		if err := rows.Scan(&next.ID, &next.ReceivedAt); err != nil {
			return 0, after, fmt.Errorf("scan terminal webhook event id: %w", err)
		}
		ids = append(ids, next.ID)
	}
	if err := rows.Err(); err != nil {
		return 0, after, fmt.Errorf("iterate terminal webhook event ids: %w", err)
	}
	if len(ids) < limit {
		// The page ran out of candidates before it filled, so the walk has
		// reached the end and the next call starts from the oldest row.
		next = storage.WebhookEventPurgeCursor{}
	}
	if len(ids) == 0 {
		return 0, next, nil
	}
	if s.hooks.afterPurgeSelect != nil {
		s.hooks.afterPurgeSelect()
	}

	deleteArgs := make([]any, 0, len(storage.WebhookEventStatesTerminal)+len(ids)+len(webhookPurgeCandidateArgs()))
	deleteArgs = append(deleteArgs, stringArgs(storage.WebhookEventStatesTerminal)...)
	deleteArgs = append(deleteArgs, ids...)
	deleteArgs = append(deleteArgs, webhookPurgeCandidateArgs()...)
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM webhook_events
		WHERE received_at < `+cutoff+`
			AND state IN (`+placeholders(len(storage.WebhookEventStatesTerminal))+`)
			AND id IN (
			SELECT purgeable.id FROM (
				SELECT c.id AS id
				FROM webhook_events c
				WHERE c.id IN (`+placeholders(len(ids))+`)
					AND `+s.webhookPurgeCandidate("c", cutoff)+`
			) AS purgeable
		)
	`, deleteArgs...)
	if err != nil {
		return 0, after, fmt.Errorf("delete %d terminal webhook events older than %s: %w", len(ids), age, err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, after, fmt.Errorf("read deleted terminal webhook events rows affected: %w", err)
	}
	return deleted, next, nil
}

// webhookPurgePageQuery renders the statement that selects one page of purge
// candidates, each with its received_at, in (received_at, id) order. When
// startAfterCursor is set, it keeps only rows after a cursor. It binds the
// candidate arguments, then, when startAfterCursor is set, the cursor's
// received_at three times and its id, then the page limit.
//
// The order is that of the received_at index: MySQL's InnoDB index carries the
// primary key after received_at, and PostgreSQL's hands the rows over sorted by
// received_at, leaving only rows received in the same instant to sort by id. So
// both databases read the page through that index and stop once the page is
// full. The id makes the order total, so rows received in the same second come
// in the same order on every call.
//
// The cursor test keeps a row received after the cursor's row, or in the same
// instant with a higher id. It leads with received_at >= the cursor's so both
// databases start the index range at the cursor, and a call skips the rows
// before it instead of evaluating the keep guard on them again. The test is
// spelled out column by column rather than as a row comparison because MySQL
// builds an index range from this form that starts at the cursor, and does not
// from a row comparison.
func (s *webhookEventStore) webhookPurgePageQuery(cutoff string, startAfterCursor bool) string {
	afterCursor := ""
	if startAfterCursor {
		afterCursor = `
			AND c.received_at >= ?
			AND (c.received_at > ? OR (c.received_at = ? AND c.id > ?))`
	}
	return `
		SELECT c.id, c.received_at
		FROM webhook_events c
		WHERE ` + s.webhookPurgeCandidate("c", cutoff) + afterCursor + `
		ORDER BY c.received_at, c.id
		LIMIT ?
	`
}

// CountTerminalOlderThan counts the rows DeleteTerminalOlderThan may delete for
// the same age, using the same candidate predicate (cutoff, states, and the
// newest-covering-row guard) so a dry run reports what a real purge would
// remove.
func (s *webhookEventStore) CountTerminalOlderThan(ctx context.Context, age time.Duration) (int64, error) {
	if age.Microseconds() <= 0 {
		return 0, fmt.Errorf("count terminal webhook events: age must be positive, got %s", age)
	}

	cutoff := s.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime,
		LiteralIntervalAmount(uint64(age.Microseconds())), IntervalMicrosecond)
	var count int64
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM webhook_events c
		WHERE `+s.webhookPurgeCandidate("c", cutoff)+`
	`, webhookPurgeCandidateArgs()...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count terminal webhook events older than %s: %w", age, err)
	}
	return count, nil
}

func scanWebhookEvent(row *sql.Row) (*storage.WebhookEvent, error) {
	event, err := scanWebhookEventInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return event, err
}

func scanWebhookEventInto(row scanner) (*storage.WebhookEvent, error) {
	var event storage.WebhookEvent
	var leaseOwner, leaseToken, lastError sql.NullString
	var leaseExpiresAt, retryAfter, startedAt, completedAt, quotaWaitNotedAt sql.NullTime
	var command webhookCommandRecord
	var commandAnswer sql.NullString
	var commandAnswerReceivedAt sql.NullTime
	var commandAnswerReopens sql.NullInt64
	err := row.Scan(
		&event.ID, &event.Provider, &event.DeliveryID, &event.Event, &event.Action, &event.Repository, &event.PullRequest,
		&event.HeadSHA, &event.TenantID, &event.Payload, &event.State, &event.Attempts,
		&leaseOwner, &leaseToken, &leaseExpiresAt, &retryAfter, &lastError,
		&event.ReceivedAt, &startedAt, &completedAt, &event.CreatedAt, &event.UpdatedAt, &quotaWaitNotedAt, &event.Reopens,
		&command.planID, &command.lockOwner, &command.planReceivedAt,
		&command.commentPostingAt, &command.commentPostedAt, &command.commentID,
		&command.commentKind, &command.handedOverAt, &commandAnswer, &commandAnswerReceivedAt, &commandAnswerReopens,
		&command.commentKindPlanID, &command.handedOverPlanID,
	)
	if err != nil {
		return nil, err
	}
	event.LeaseOwner = leaseOwner.String
	event.LeaseToken = leaseToken.String
	event.LastError = lastError.String
	if leaseExpiresAt.Valid {
		event.LeaseExpiresAt = &leaseExpiresAt.Time
	}
	if retryAfter.Valid {
		event.RetryAfter = &retryAfter.Time
	}
	if startedAt.Valid {
		event.StartedAt = &startedAt.Time
	}
	if completedAt.Valid {
		event.CompletedAt = &completedAt.Time
	}
	if quotaWaitNotedAt.Valid {
		event.QuotaWaitNotedAt = &quotaWaitNotedAt.Time
	}
	event.CommandProgress = command.progress(event.ReceivedAt)
	event.CommandAnswer = currentCommandAnswer(commandAnswer, commandAnswerReceivedAt, commandAnswerReopens, &event)
	return &event, nil
}

// webhookCommandRecord is a delivery's command record as stored, before
// progress decides which of it describes the delivery's current plan.
type webhookCommandRecord struct {
	planID, lockOwner, commentKind                    sql.NullString
	commentKindPlanID, handedOverPlanID               sql.NullString
	planReceivedAt, commentPostingAt, commentPostedAt sql.NullTime
	handedOverAt                                      sql.NullTime
	commentID                                         sql.NullInt64
}

// progress returns the record's plan and what was recorded for it, or nil
// when no plan is recorded for the delivery's current receipt. It is the one
// place every reader of the comment kind and the hand-over gets them from.
func (r *webhookCommandRecord) progress(receivedAt time.Time) *storage.WebhookCommandProgress {
	// A plan recorded before the delivery was last received belongs to an
	// earlier run, left behind by a reopen that did not clear it, so it is not
	// returned. This is the same test as commandPlanIsCurrent.
	if !r.planID.Valid || !r.planReceivedAt.Valid || !r.planReceivedAt.Time.Equal(receivedAt) {
		return nil
	}
	progress := &storage.WebhookCommandProgress{
		WebhookCommandPlan: storage.WebhookCommandPlan{
			PlanID:    r.planID.String,
			LockOwner: r.lockOwner.String,
		},
		CommentID:        r.commentID.Int64,
		CommentPostingAt: timeOrNil(r.commentPostingAt),
		CommentPostedAt:  timeOrNil(r.commentPostedAt),
	}
	if r.markedForCurrentPlan(r.commentKindPlanID) {
		progress.CommentKind = storage.WebhookCommandCommentKind(r.commentKind.String)
	}
	if r.markedForCurrentPlan(r.handedOverPlanID) {
		progress.HandedOverAt = timeOrNil(r.handedOverAt)
	}
	return progress
}

// timeOrNil returns the time t holds, or nil when it is NULL.
func timeOrNil(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	return &t.Time
}

// markedForCurrentPlan reports whether a comment kind or hand-over mark was
// written for the recorded plan, given the plan ID stored beside the mark. A
// release that does not know that column rewrites the plan without clearing
// the mark, so a mark bound to another plan is read as unset. So is a mark
// with no bound plan, which a release that recorded the mark but not its plan
// leaves: reading it as set could describe a plan it was never written for,
// while a re-drive that finds no kind or hand-over never runs an apply from
// it.
func (r *webhookCommandRecord) markedForCurrentPlan(markPlanID sql.NullString) bool {
	return markPlanID.Valid && markPlanID.String == r.planID.String
}

// currentCommandAnswer returns the recorded command answer when it belongs to
// the delivery's current receipt. An answer recorded before the delivery was
// last received or last reopened is left behind by a reopen that did not
// clear it, so it is not returned.
func currentCommandAnswer(answer sql.NullString, answerReceivedAt sql.NullTime, answerReopens sql.NullInt64, event *storage.WebhookEvent) string {
	if answer.Valid && answerReceivedAt.Valid && answerReceivedAt.Time.Equal(event.ReceivedAt) &&
		answerReopens.Valid && answerReopens.Int64 == int64(event.Reopens) {
		return answer.String
	}
	return ""
}

// InboxStats returns a read-only snapshot of the inbox for observability. It
// runs three cheap aggregates rather than one query: heterogeneous aggregates
// (grouped counts, claimable count/age, and stuck-processing count) do not combine into a single index-friendly statement, and each is served by an
// existing index.
func (s *webhookEventStore) InboxStats(ctx context.Context) (*storage.WebhookInboxStats, error) {
	stats := &storage.WebhookInboxStats{CountsByState: make(map[string]int64, len(storage.WebhookEventStatesAll))}
	for _, state := range storage.WebhookEventStatesAll {
		stats.CountsByState[state] = 0
	}

	rows, err := s.db.QueryContext(ctx, `SELECT state, COUNT(*) FROM webhook_events GROUP BY state`)
	if err != nil {
		return nil, fmt.Errorf("count webhook inbox rows by state: %w", err)
	}
	defer utils.CloseAndLog(rows)
	for rows.Next() {
		var state string
		var count int64
		if err := rows.Scan(&state, &count); err != nil {
			return nil, fmt.Errorf("scan webhook inbox state count: %w", err)
		}
		stats.CountsByState[state] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate webhook inbox state counts: %w", err)
	}

	// Count and oldest age share the exact predicate a driver claims by
	// (webhookClaimablePredicate) so the backlog gauge and dispatch agree on
	// what is claimable: a cap-exhausted retryable row is not counted (a driver
	// won't take it, so it isn't backlog), and an expired-lease processing row a
	// driver would reclaim is counted (real backlog when its driver crashed).
	// Age is measured from when the row became claimable — the later of
	// receipt and its retry_after — so a row that spent time deliberately
	// deferred (or waiting out a retry window) counts only its time spent
	// claimable, not its grace period, as backlog. The COALESCE keeps GREATEST
	// dialect-safe: MySQL's GREATEST returns NULL when any argument is NULL
	// while PostgreSQL's ignores NULLs. NULL (nothing waiting) scans into a
	// zero age.
	var oldestClaimableAt, databaseNow sql.NullTime
	err = s.db.QueryRowContext(ctx, `
		SELECT COUNT(*), MIN(GREATEST(received_at, COALESCE(retry_after, received_at))), `+s.dialect.CurrentTimestamp(TimestampPrecisionMicrosecond)+`
		FROM webhook_events
		WHERE `+s.webhookClaimablePredicate()+`
	`, webhookClaimableArgs()...).Scan(&stats.ClaimableDepth, &oldestClaimableAt, &databaseNow)
	if err != nil {
		return nil, fmt.Errorf("measure claimable webhook inbox rows: %w", err)
	}
	if oldestClaimableAt.Valid && databaseNow.Valid && databaseNow.Time.After(oldestClaimableAt.Time) {
		stats.OldestClaimableAge = databaseNow.Time.Sub(oldestClaimableAt.Time)
	}

	err = s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM webhook_events
		WHERE `+s.webhookStuckProcessingPredicate()+`
	`, webhookStuckProcessingArgs()...).Scan(&stats.StuckProcessing)
	if err != nil {
		return nil, fmt.Errorf("count stuck processing webhook inbox rows: %w", err)
	}

	return stats, nil
}

func (s *webhookEventStore) checkWebhookEventLeaseResult(ctx context.Context, result sql.Result, id int64, leaseToken string) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read webhook event %d lease write rows affected: %w", id, err)
	}
	if rows > 0 {
		return nil
	}
	var currentToken sql.NullString
	err = s.db.QueryRowContext(ctx, `SELECT lease_token FROM webhook_events WHERE id = ?`, id).Scan(&currentToken)
	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrWebhookEventNotFound
	}
	if err != nil {
		return fmt.Errorf("verify webhook event %d lease token: %w", id, err)
	}
	if currentToken.Valid && currentToken.String == leaseToken {
		return nil
	}
	return storage.ErrWebhookEventLeaseLost
}

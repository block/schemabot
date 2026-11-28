package webhook

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
)

type checkRunPayload struct {
	Action   string `json:"action"`
	CheckRun struct {
		ID           int64  `json:"id"`
		Name         string `json:"name"`
		Status       string `json:"status"`
		Conclusion   string `json:"conclusion"`
		HeadSHA      string `json:"head_sha"`
		PullRequests []struct {
			Number int `json:"number"`
		} `json:"pull_requests"`
	} `json:"check_run"`
	Repository struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
	Installation struct {
		ID int64 `json:"id"`
	} `json:"installation"`
}

func (h *Handler) handleCheckRun(ctx context.Context, metricApp string, w http.ResponseWriter, body []byte, deliveryID string) {
	var payload checkRunPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid check_run payload")
		return
	}
	payload.Repository.FullName = storage.CanonicalKey(payload.Repository.FullName)

	switch payload.Action {
	case "rerequested":
		h.handleCheckRunRerequest(ctx, metricApp, w, payload, body, deliveryID)
	case "completed":
		h.handleParticipantCheckCompleted(ctx, metricApp, w, payload, body, deliveryID)
	default:
		h.logger.Debug("check_run action ignored",
			"action", payload.Action,
			"repo", payload.Repository.FullName,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run action ignored"})
	}
}

// handleParticipantCheckCompleted re-folds the aggregate leader's check when a
// participant deployment's Check Run completes on a repo this deployment leads.
// The completed payload only triggers the re-fold; updateAggregateCheck re-reads
// every participant's state via the trusted FindCheckRunByName path, so reacting
// to any completed check on a led repo is safe. The leader's own aggregate check
// is skipped so its own writes do not trigger a self-loop.
func (h *Handler) handleParticipantCheckCompleted(ctx context.Context, metricApp string, w http.ResponseWriter, payload checkRunPayload, body []byte, deliveryID string) {
	repo := payload.Repository.FullName

	if h.service == nil || !h.service.Config().IsAggregateLeaderForRepo(repo) {
		h.logger.Debug("check_run completion ignored because deployment is not the aggregate leader",
			"repo", repo, "check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run completion ignored for non-leader repo"})
		return
	}

	if h.isSchemaBotAggregateCheckName(repo, payload.CheckRun.Name) {
		h.logger.Debug("check_run completion ignored because it is the leader's own aggregate check",
			"repo", repo, "check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run completion ignored for own aggregate check"})
		return
	}

	if !h.service.Config().IsRepoAllowed(repo) {
		h.logger.Warn("webhook from unregistered repository",
			"event", "check_run", "action", payload.Action, "repo", repo,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "repository not registered"})
		return
	}

	installationID := h.effectiveInstallationID(ctx, payload.Installation.ID)
	if installationID == 0 {
		h.writeError(w, http.StatusBadRequest, "missing installation ID in webhook payload")
		return
	}

	pr, ok := checkRunPullRequestNumber(payload)
	if !ok {
		h.logger.Info("participant check completion ignored without pull request",
			"repo", repo, "check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name, "head_sha", payload.CheckRun.HeadSHA)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run completion ignored without pull request"})
		return
	}

	if payload.CheckRun.HeadSHA == "" {
		h.writeError(w, http.StatusBadRequest, "missing check_run head SHA")
		return
	}

	if h.durableWebhookDispatch {
		// Enqueue the re-fold as a durable row and ack fast: a deploy mid-fold
		// would otherwise drop the leader's aggregate re-fold, leaving the
		// aggregate stale until an unrelated event re-folds it. Enqueue failure
		// is a deliberate 500 (metric below + a red delivery in GitHub's webhook
		// UI); GitHub does not auto-retry, so the delivery stays lost until an
		// operator redelivers or another participant completion re-triggers it.
		inserted, err := h.enqueueDurableCheckRun(ctx, payload, body, deliveryID, pr, installationID)
		if err != nil {
			h.logger.Error("failed to enqueue durable check_run completion",
				"repo", repo, "pr", pr, "head_sha", payload.CheckRun.HeadSHA,
				"installation_id", installationID, "check_run_id", payload.CheckRun.ID,
				"check_name", payload.CheckRun.Name, "delivery_id", deliveryID, "error", err)
			metrics.RecordWebhookEvent(ctx, metricApp, "check_run", payload.Action, repo, "durable_enqueue_failed")
			h.writeError(w, http.StatusInternalServerError, "failed to enqueue webhook delivery")
			return
		}
		if !inserted {
			h.logger.Info("durable check_run completion already queued",
				"repo", repo, "pr", pr, "head_sha", payload.CheckRun.HeadSHA,
				"installation_id", installationID, "check_run_id", payload.CheckRun.ID,
				"check_name", payload.CheckRun.Name, "delivery_id", deliveryID)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run completion already queued"})
			return
		}
		h.logger.Info("durable check_run completion queued",
			"repo", repo, "pr", pr, "head_sha", payload.CheckRun.HeadSHA,
			"installation_id", installationID, "check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name, "delivery_id", deliveryID)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run completion queued"})
		return
	}

	ctx, cancel, client, err := h.autoPlanBootstrap(context.Background(), repo, installationID)
	if err != nil {
		h.logger.Error("failed to bootstrap participant check completion re-fold",
			"repo", repo, "pr", pr, "head_sha", payload.CheckRun.HeadSHA,
			"installation_id", installationID, "check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name, "error", err)
		h.writeError(w, http.StatusInternalServerError, "failed to initialize GitHub client")
		return
	}
	defer cancel()

	h.logger.Info("participant check completion triggered aggregate re-fold",
		"repo", repo, "pr", pr, "head_sha", payload.CheckRun.HeadSHA,
		"installation_id", installationID, "check_run_id", payload.CheckRun.ID,
		"check_name", payload.CheckRun.Name,
		"check_status", payload.CheckRun.Status, "check_conclusion", payload.CheckRun.Conclusion)

	h.updateAggregateCheck(ctx, client, repo, pr, payload.CheckRun.HeadSHA)

	h.writeJSON(w, http.StatusOK, map[string]string{"message": "aggregate re-folded on participant check completion"})
}

func (h *Handler) handleCheckRunRerequest(ctx context.Context, metricApp string, w http.ResponseWriter, payload checkRunPayload, body []byte, deliveryID string) {
	installationID := h.effectiveInstallationID(ctx, payload.Installation.ID)
	if installationID == 0 {
		h.writeError(w, http.StatusBadRequest, "missing installation ID in webhook payload")
		return
	}

	repo := payload.Repository.FullName
	pr, ok := checkRunPullRequestNumber(payload)
	if !ok {
		h.logger.Info("check_run rerequest ignored without pull request",
			"repo", repo,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name,
			"head_sha", payload.CheckRun.HeadSHA,
			"delivery_id", deliveryID)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run rerequest ignored without pull request"})
		return
	}

	if h.service != nil && !h.service.Config().IsRepoAllowed(repo) {
		h.logger.Warn("webhook from unregistered repository",
			"event", "check_run",
			"action", payload.Action,
			"repo", repo,
			"pr", pr,
			"installation_id", installationID,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name,
			"delivery_id", deliveryID)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "repository not registered"})
		return
	}

	if !h.isSchemaBotAggregateCheckName(repo, payload.CheckRun.Name) {
		h.logger.Info("check_run rerequest ignored for non-SchemaBot check",
			"repo", repo,
			"pr", pr,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name,
			"head_sha", payload.CheckRun.HeadSHA,
			"delivery_id", deliveryID)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run rerequest ignored for non-SchemaBot check"})
		return
	}

	if payload.CheckRun.HeadSHA == "" {
		h.writeError(w, http.StatusBadRequest, "missing check_run head SHA")
		return
	}

	if h.durableWebhookDispatch {
		// Enqueue failure is a deliberate 500 with no in-process fallback: it
		// fails loudly (metric below + a red delivery in GitHub's webhook UI)
		// rather than silently, but GitHub never auto-retries a check_run
		// rerequest, so the delivery stays lost until an operator hits
		// "Redeliver" (which re-creates the row, or reopens it if a terminal
		// row exists) or re-triggers the check.
		inserted, err := h.enqueueDurableCheckRun(ctx, payload, body, deliveryID, pr, installationID)
		if err != nil {
			h.logger.Error("failed to enqueue durable check_run rerequest",
				"repo", repo,
				"pr", pr,
				"head_sha", payload.CheckRun.HeadSHA,
				"installation_id", installationID,
				"check_run_id", payload.CheckRun.ID,
				"check_name", payload.CheckRun.Name,
				"delivery_id", deliveryID,
				"error", err)
			metrics.RecordWebhookEvent(ctx, metricApp, "check_run", payload.Action, repo, "durable_enqueue_failed")
			h.writeError(w, http.StatusInternalServerError, "failed to enqueue webhook delivery")
			return
		}
		if !inserted {
			h.logger.Info("durable check_run rerequest already queued",
				"repo", repo,
				"pr", pr,
				"head_sha", payload.CheckRun.HeadSHA,
				"installation_id", installationID,
				"check_run_id", payload.CheckRun.ID,
				"check_name", payload.CheckRun.Name,
				"delivery_id", deliveryID)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run rerequest already queued"})
			return
		}
		h.logger.Info("durable check_run rerequest queued",
			"repo", repo,
			"pr", pr,
			"head_sha", payload.CheckRun.HeadSHA,
			"installation_id", installationID,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name,
			"delivery_id", deliveryID)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run rerequest queued"})
		return
	}

	ctx, cancel, client, err := h.autoPlanBootstrap(context.Background(), repo, installationID)
	if err != nil {
		h.logger.Error("failed to bootstrap check_run rerequest",
			"repo", repo,
			"pr", pr,
			"head_sha", payload.CheckRun.HeadSHA,
			"installation_id", installationID,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name,
			"error", err)
		h.writeError(w, http.StatusInternalServerError, "failed to initialize GitHub client")
		return
	}
	defer cancel()

	// One uncached read answers both questions below: is the PR open, and is
	// the re-run head still its head.
	prInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to read pull request for check_run rerequest",
			"repo", repo,
			"pr", pr,
			"head_sha", payload.CheckRun.HeadSHA,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name,
			"error", err)
		h.writeError(w, http.StatusInternalServerError, "failed to read pull request")
		return
	}
	if !prInfo.IsOpen() {
		// Only an open PR is planned again; see replanRerunRequest.
		h.logger.Info("check_run rerequest ignored because the PR is not open; only an open PR is planned again",
			"repo", repo,
			"pr", pr,
			"head_sha", payload.CheckRun.HeadSHA,
			"pr_state", prInfo.State,
			"check_run_id", payload.CheckRun.ID,
			"check_name", payload.CheckRun.Name)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run rerequest ignored for closed PR"})
		return
	}
	if current, _ := h.verifyPublicationPRInfo(ctx, client, repo, pr, payload.CheckRun.HeadSHA, "check_run_rerequest", prInfo); !current {
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "check_run rerequest ignored for stale head SHA"})
		return
	}

	h.logger.Info("check_run rerequest triggered auto-plan",
		"repo", repo,
		"pr", pr,
		"head_sha", payload.CheckRun.HeadSHA,
		"installation_id", installationID,
		"check_run_id", payload.CheckRun.ID,
		"check_name", payload.CheckRun.Name)

	// Discovery failures are already logged and posted as a failing check
	// inside runAutoPlanForPR; the rerequest path has no retry mechanism.
	message, _ := h.runAutoPlanForPR(ctx, client, repo, pr, payload.CheckRun.HeadSHA, installationID, "check_run.rerequested", "check_run.rerequested", "", "")

	h.writeJSON(w, http.StatusOK, map[string]string{"message": message})
}

func checkRunPullRequestNumber(payload checkRunPayload) (int, bool) {
	if len(payload.CheckRun.PullRequests) == 0 {
		return 0, false
	}
	pr := payload.CheckRun.PullRequests[0].Number
	return pr, pr != 0
}

func (h *Handler) isSchemaBotAggregateCheckName(repo string, checkName string) bool {
	baseName := h.aggregateCheckNameForRepo(repo)
	if checkName == baseName {
		return true
	}
	config, ok := h.serverConfig()
	if !ok {
		return false
	}
	for _, env := range config.AllowedEnvironments {
		if checkName == aggregateCheckNameForEnv(baseName, env) {
			return true
		}
	}
	return false
}

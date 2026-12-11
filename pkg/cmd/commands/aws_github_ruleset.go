package commands

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/block/schemabot/pkg/api"
)

// demoRulesetName names the ruleset create adds to the test repository.
const demoRulesetName = "SchemaBot"

// demoCheckName is the check SchemaBot posts on every pull request in the
// test repository: the shop sample has one environment, staging.
var demoCheckName = api.DefaultGitHubCheckName + " (staging)"

// errRulesetsUnavailable is GitHub refusing rulesets on the repository,
// which it does for a private repository on a free plan.
var errRulesetsUnavailable = fmt.Errorf("GitHub does not offer rulesets on this repository")

// requireSchemaBotCheck adds a ruleset to the test repository's default
// branch: every change goes through a pull request, and SchemaBot's check
// must pass before one merges. SchemaBot posts the check on every pull
// request, a passing one when it changes no schema, so the rule holds back
// only pull requests whose schema change SchemaBot has not cleared. The
// check is pinned to the App, so no other App or status can satisfy it. A
// ruleset create added before is updated in place, which keeps the rule
// pointing at the App the setup runs as now.
func requireSchemaBotCheck(ctx context.Context, gh ghCLI, repo string, appID int64) error {
	var existing []struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
	}
	status, err := ghAPI(ctx, gh, http.MethodGet, "repos/"+repo+"/rulesets", nil, &existing)
	if err != nil {
		return rulesetError(status, repo, err)
	}
	ruleset := map[string]any{
		"name":        demoRulesetName,
		"target":      "branch",
		"enforcement": "active",
		"conditions": map[string]any{
			"ref_name": map[string]any{"include": []string{"~DEFAULT_BRANCH"}, "exclude": []string{}},
		},
		"rules": []map[string]any{
			{"type": "pull_request", "parameters": map[string]any{
				"required_approving_review_count":   0,
				"dismiss_stale_reviews_on_push":     false,
				"require_code_owner_review":         false,
				"require_last_push_approval":        false,
				"required_review_thread_resolution": false,
			}},
			{"type": "required_status_checks", "parameters": map[string]any{
				"strict_required_status_checks_policy": false,
				"required_status_checks": []map[string]any{
					{"context": demoCheckName, "integration_id": appID},
				},
			}},
		},
	}
	method, path := http.MethodPost, "repos/"+repo+"/rulesets"
	for _, r := range existing {
		if r.Name == demoRulesetName {
			method, path = http.MethodPut, fmt.Sprintf("repos/%s/rulesets/%d", repo, r.ID)
			break
		}
	}
	status, err = ghAPI(ctx, gh, method, path, ruleset, nil)
	if err != nil {
		return rulesetError(status, repo, err)
	}
	slog.Info("the test repository requires SchemaBot's check to merge", "repository", repo, "check", demoCheckName, "app_id", appID, "method", method)
	return nil
}

// rulesetError says GitHub does not offer rulesets on the repository when
// it answered 403, and wraps anything else.
func rulesetError(status int, repo string, err error) error {
	if status == http.StatusForbidden {
		slog.Warn("GitHub refused a ruleset on the test repository", "repository", repo, "error", err)
		return fmt.Errorf("%w: %w", errRulesetsUnavailable, err)
	}
	return fmt.Errorf("add a ruleset to %s: %w", repo, err)
}

// ghAPI calls a GitHub API path through gh and returns the HTTP status it
// answered with, which gh reports only in its response headers. A body, when
// given, is sent as JSON, and v, when given, receives the decoded answer.
func ghAPI(ctx context.Context, gh ghCLI, method, path string, body, v any) (int, error) {
	args := []string{"api", "--include", "--method", method, path}
	var input []byte
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("encode the request to %s: %w", path, err)
		}
		input = encoded
		args = append(args, "--input", "-")
	}
	stdout, runErr := gh(ctx, input, args...)
	status, payload, err := splitGHResponse(stdout)
	if err != nil {
		if runErr != nil {
			return 0, runErr
		}
		return 0, fmt.Errorf("read gh %s %s: %w", method, path, err)
	}
	if runErr != nil {
		return status, runErr
	}
	if v != nil {
		if err := json.Unmarshal(payload, v); err != nil {
			return status, fmt.Errorf("decode gh %s %s: %w", method, path, err)
		}
	}
	return status, nil
}

// splitGHResponse splits the output of gh api --include into the HTTP
// status and the body after the headers.
func splitGHResponse(out []byte) (int, []byte, error) {
	status, err := httpStatus(out)
	if err != nil {
		return 0, nil, err
	}
	reader := bufio.NewReader(bytes.NewReader(out))
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			// Headers with no body after them.
			return status, nil, nil
		}
		if line != "" && strings.TrimSpace(line) == "" {
			break
		}
	}
	rest := new(bytes.Buffer)
	if _, err := rest.ReadFrom(reader); err != nil {
		return status, nil, fmt.Errorf("read the response body: %w", err)
	}
	return status, rest.Bytes(), nil
}

package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

func testLogger() *slog.Logger {
	return slog.Default()
}

func TestVerifyHMAC(t *testing.T) {
	secret := []byte("test-secret")

	body := []byte(`{"test": "payload"}`)

	// Generate valid signature
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	validSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	t.Run("valid signature", func(t *testing.T) {
		assert.True(t, verifyHMAC(validSig, body, secret))
	})

	t.Run("invalid signature", func(t *testing.T) {
		assert.False(t, verifyHMAC("sha256=deadbeef", body, secret))
	})

	t.Run("empty signature", func(t *testing.T) {
		assert.False(t, verifyHMAC("", body, secret))
	})

	t.Run("wrong prefix", func(t *testing.T) {
		assert.False(t, verifyHMAC("sha1=abc", body, secret))
	})

	t.Run("invalid hex", func(t *testing.T) {
		assert.False(t, verifyHMAC("sha256=not-hex!", body, secret))
	})
}

func TestWebhookRejectsInvalidSignature(t *testing.T) {
	h := &Handler{
		webhookSecretsByApp: map[string][]byte{defaultAppName: []byte("secret")},
		logger:              testLogger(),
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(`{}`))
	req.Header.Set("X-Hub-Signature-256", "sha256=invalid")
	req.Header.Set("X-GitHub-Event", "issue_comment")

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusUnauthorized, rr.Code)
}

func TestWebhookRejectsOversizedBody(t *testing.T) {
	h := &Handler{
		webhookSecretsByApp: map[string][]byte{defaultAppName: []byte("secret")},
		logger:              testLogger(),
	}

	body := strings.NewReader(strings.Repeat("a", maxWebhookBodyBytes+1))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", body)
	req.Header.Set("X-Hub-Signature-256", "sha256=invalid")
	req.Header.Set("X-GitHub-Event", "issue_comment")

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusRequestEntityTooLarge, rr.Code)
	assert.Contains(t, rr.Body.String(), "request body too large")
}

func TestWebhookIgnoresUnknownEvents(t *testing.T) {
	h := &Handler{logger: testLogger(), insecureSkipSignatureVerification: true} // No secret, so the test opts in to unsigned deliveries

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(`{}`))
	req.Header.Set("X-GitHub-Event", "deployment")

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "ignored")
}

// A body larger than GitHub accepts is posted as the oversized-comment notice,
// which keeps the comment's heading and, like any error comment, carries the
// support footer.
func TestRenderPRCommentReplacesAnOversizedBody(t *testing.T) {
	cfg := &api.ServerConfig{
		SupportChannel: api.SupportChannelConfig{
			Name: "#schema-help",
			URL:  "https://example.com/schema-help",
		},
	}
	h := &Handler{service: api.New(nil, cfg, nil, testLogger()), logger: testLogger()}
	body := "## Schema Change Apply — Production\n\n" + strings.Repeat("x", 2*templates.GitHubIssueCommentMaxChars)

	posted := h.renderPRComment("octo/repo", 7, "", body)

	assert.LessOrEqual(t, len(posted), templates.GitHubIssueCommentMaxChars)
	assert.True(t, strings.HasPrefix(posted, "## Schema Change Apply — Production\n"), posted)
	assert.Contains(t, posted, "too large to post")
	assert.Contains(t, posted, "> 💬 Support: [#schema-help](https://example.com/schema-help).")
}

func TestRenderPRCommentSupportChannelFooter(t *testing.T) {
	t.Run("disabled without service config", func(t *testing.T) {
		h := &Handler{}
		assert.Equal(t, "hello", h.renderPRComment("octo/repo", 7, "", "hello"))
	})

	t.Run("does not append to normal comments", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", "hello\n")

		assert.Equal(t, "hello\n", body)
	})

	t.Run("appends to help comments", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.RenderHelpComment())

		assert.Contains(t, body, "> 💬 Support: [#schema-help](https://example.com/schema-help).")
	})

	t.Run("appends to error comments", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.RenderInvalidCommand())

		assert.Contains(t, body, "> 💬 Support: [#schema-help](https://example.com/schema-help).")
	})

	t.Run("appends to apply failure comments", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.PreviewCommentApplyFailed())

		assert.Contains(t, body, "> 💬 Support: [#schema-help](https://example.com/schema-help).")
	})

	t.Run("appends to reconciliation required comments", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.RenderSchemaChangeReconciliationRequired(templates.SchemaChangeReconciliationData{
			RequestedBy: "alice",
			Timestamp:   "2026-06-14 12:34:56",
			Items: []templates.SchemaChangeReconciliationItem{{
				Database:    "orders",
				Environment: "staging",
				ApplyID:     "apply-1234",
				State:       "completed",
			}},
		}))

		assert.Contains(t, body, "> 💬 Support: [#schema-help](https://example.com/schema-help).")
	})

	t.Run("escapes markdown link text", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: `team]ops\help`,
				URL:  "https://example.com/support",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.RenderHelpComment())

		assert.Contains(t, body, `[team\]ops\\help](https://example.com/support)`)
	})

	t.Run("does not duplicate footer", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		once := h.renderPRComment("octo/repo", 7, "", templates.RenderHelpComment())
		twice := h.renderPRComment("octo/repo", 7, "", once)

		assert.Equal(t, once, twice)
	})

	t.Run("does not append to plan comments", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", "## MySQL Schema Change Plan\n\nplan summary\n\n---\n\n▶️ **To apply**, comment:\n```\nschemabot apply -e staging\n```")

		assert.NotContains(t, body, "Support:")
	})

	t.Run("appends to unsafe-changes apply refusals", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.PreviewCommentUnsafeBlocked())

		assert.Contains(t, body, "> 💬 Support: [#schema-help](https://example.com/schema-help).")
	})

	t.Run("appends to unmanaged schema change notices", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.RenderUnmanagedSchemaConfigsNotice(nil, []templates.UnmanagedSchemaConfigNoticeData{
			{SchemaPath: "services/orders/schema", Database: "orders"},
		}))

		assert.Contains(t, body, "> 💬 Support: [#schema-help](https://example.com/schema-help).")
	})

	t.Run("does not append to plan comments with unsafe-change advisories", func(t *testing.T) {
		cfg := &api.ServerConfig{
			SupportChannel: api.SupportChannelConfig{
				Name: "#schema-help",
				URL:  "https://example.com/schema-help",
			},
		}
		h := &Handler{service: api.New(nil, cfg, nil, testLogger())}

		body := h.renderPRComment("octo/repo", 7, "", templates.RenderPlanComment(templates.PlanCommentData{
			Database:    "orders",
			SchemaName:  "orders",
			Environment: "staging",
			IsMySQL:     true,
			Changes: []templates.KeyspaceChangeData{{
				Keyspace:   "orders",
				Statements: []string{"ALTER TABLE `users` DROP INDEX `idx_email`;"},
			}},
			HasUnsafeChanges: true,
			UnsafeChanges: []templates.UnsafeChangeData{
				{Table: "users", Reason: "DROP INDEX idx_email"},
			},
		}))

		assert.NotContains(t, body, "Support:")
	})
}

// The agent hint reaches a plan comment on the plan data the handler builds,
// the same way the deployment's tenant does, so a deployment that configures
// none renders the comment it always rendered.
func TestBuildPlanCommentDataCarriesTheAgentHint(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql"}
	planResp := &apitypes.PlanResponse{}

	t.Run("no hint configured", func(t *testing.T) {
		h := &Handler{service: api.New(nil, &api.ServerConfig{}, nil, testLogger())}

		data := buildPlanCommentData(schema, planResp, "staging", "", "octocat", h.agentHint(), h.cliName())

		assert.Empty(t, data.AgentHint)
		assert.NotContains(t, templates.RenderPlanComment(data), "<!-- 💡 ")
	})

	t.Run("hint configured", func(t *testing.T) {
		hint := "Agents: comment `schemabot help` for the command reference."
		h := &Handler{service: api.New(nil, &api.ServerConfig{AgentHint: hint}, nil, testLogger())}

		data := buildPlanCommentData(schema, planResp, "staging", "", "octocat", h.agentHint(), h.cliName())

		assert.Equal(t, hint, data.AgentHint)
		assert.Contains(t, templates.RenderPlanComment(data), "<!-- 💡 "+hint+" -->")
	})
}

// A deployment's cli_name reaches the CLI hints in the comments the handler
// posts: the plan data it builds carries it for the stored-plan pointer, and
// the oversized-comment notice starts its status hint with it. A deployment
// that configures none renders the CLI's own name.
func TestHandlerRendersCLIHintsWithTheConfiguredCLIName(t *testing.T) {
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql"}
	oversized := "## Schema Change Plan\n\n" + strings.Repeat("x", 2*templates.GitHubIssueCommentMaxChars)
	for _, tc := range []struct{ name, configured, want string }{
		{"no cli_name configured", "", "schemabot"},
		{"cli_name configured", "acme schemabot", "acme schemabot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Handler{logger: testLogger(), service: api.New(nil, &api.ServerConfig{CLIName: tc.configured}, nil, testLogger())}

			data := buildPlanCommentData(schema, &apitypes.PlanResponse{PlanID: "plan_7c41f9"}, "staging", "", "octocat", h.agentHint(), h.cliName())
			assert.Equal(t, tc.want, data.CLIName)
			assert.Contains(t, h.renderPRComment("octo/repo", 7, "staging", oversized), "`"+tc.want+" status -e staging`")
		})
	}
}

// Every comment observer the handler builds starts from
// commentObserverConfig, so the deployment's cli_name reaches the comments the
// observer posts for an apply: an apply comment too large for GitHub is
// replaced by the oversized notice, whose status hint starts with the
// configured name and is scoped to the apply's environment, runnable as
// printed. Both observer kinds, the per-driver one and the one-shot aggregate
// terminal-summary publisher, render the same hint.
func TestCommentObserverRendersOversizedNoticeWithTheConfiguredCLIName(t *testing.T) {
	h := &Handler{logger: testLogger(), service: api.New(nil, &api.ServerConfig{CLIName: "acme schemabot"}, nil, testLogger()), shardedPlans: newShardedPlanCache()}
	cfg := h.commentObserverConfig(nil, "octo/repo", 7, 42)
	assert.Equal(t, "acme schemabot", cfg.CLIName)
	assert.Same(t, h.shardedPlans, cfg.shardedPlans, "every observer shares the handler's sharded plan cache")

	oversized := "## Schema Change Apply — Staging\n\n" + strings.Repeat("x", 2*templates.GitHubIssueCommentMaxChars)
	apply := &storage.Apply{ApplyIdentifier: "apply-7c41f9", Database: "orders", Environment: "staging"}
	for name, observer := range map[string]*CommentObserver{
		"driver observer":             NewCommentObserver(cfg),
		"aggregate terminal observer": NewAggregateTerminalCommentObserver(cfg),
	} {
		t.Run(name, func(t *testing.T) {
			body := observer.renderPRComment(apply, oversized)
			assert.Contains(t, body, "too large to post")
			assert.Contains(t, body, "available from the CLI with `acme schemabot status -e staging`.")
		})
	}
}

// A command answered with Configuration Not Authorized names the deployment
// making the claim, since a deployment serving another environment may manage
// the directory: by its environment when it serves one, and by the
// environments it serves, in promotion order, when it serves several but not
// every one. A deployment serving every environment speaks for itself without
// a name.
func TestHandleSchemaRequestErrorRendersConfigNotAuthorized(t *testing.T) {
	cases := []struct {
		name    string
		config  *api.ServerConfig
		subject string
	}{
		{name: "deployment serving every environment", config: &api.ServerConfig{}, subject: "this SchemaBot deployment is not configured to manage its schema directory"},
		{name: "staging-scoped deployment", config: &api.ServerConfig{AllowedEnvironments: []string{"staging"}}, subject: "the staging SchemaBot deployment is not configured to manage its schema directory"},
		{
			name: "deployment serving two of three environments",
			config: &api.ServerConfig{
				EnvironmentOrder:    []string{"sandbox", "staging", "production"},
				AllowedEnvironments: []string{"production", "staging"},
			},
			subject: "the SchemaBot deployment serving `staging` and `production` is not configured to manage its schema directory",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := make(chan string, 1)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

			installClient := ghclient.NewInstallationClient(client, testLogger())
			h := &Handler{
				insecureSkipSignatureVerification: true,
				service:                           api.New(nil, tc.config, nil, testLogger()),
				ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
				logger:                            testLogger(),
			}

			assert.True(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "", "hubot", "apply", &schemaConfigOutsideAllowedDirsError{
				Database:     "orders",
				DatabaseType: "mysql",
				SchemaPath:   "services/orders/schema",
			}, false)))

			body := requireComment(t, comments, "config-not-authorized comment")
			assert.Contains(t, body, "SchemaBot Configuration Not Authorized")
			assert.Contains(t, body, "SchemaBot found a `schemabot.yaml` configuration, but "+tc.subject+".")
			assert.Contains(t, body, "`services/orders/schema`")
			assert.Contains(t, body, "`databases.orders.allowed_dirs`")
			assert.NotContains(t, body, "No `schemabot.yaml` configuration file was found")
		})
	}
}

// A command without -d that matches several configs is answered with the
// choices the user can name. The choices come from the typed error's fields,
// so a wrapping prefix, or a database name or path holding ": " or ", ", still
// renders one safe line per config. The same comment carries no raw error text
// when the typed error is missing; the raw error stays in the server log.
func TestHandleSchemaRequestErrorRendersMultipleConfigs(t *testing.T) {
	newHandler := func(t *testing.T) (*Handler, chan string, *bytes.Buffer) {
		t.Helper()
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 1)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
		var logBuf bytes.Buffer
		return &Handler{
			service:   api.New(nil, &api.ServerConfig{}, nil, testLogger()),
			ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
			logger:    slog.New(slog.NewTextHandler(&logBuf, nil)),
		}, comments, &logBuf
	}

	t.Run("lists every candidate from the typed error", func(t *testing.T) {
		h, comments, logBuf := newHandler(t)
		requestErr := fmt.Errorf("resolve config: %w", &ghclient.MultipleConfigsError{Candidates: []ghclient.ConfigCandidate{
			{Database: "orders", SchemaDir: "services/orders/schema"},
			{Database: "payments: v2, legacy", SchemaDir: "services/a: b/@acme/team"},
		}})

		assert.True(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "multiple configs comment")
		assert.Contains(t, body, "Multiple Databases Detected")
		assert.Contains(t, body, "### Available Databases\n\n- `orders` (`services/orders/schema`)\n- `payments: v2, legacy` (`services/a: b/@acme/team`)\n\n")
		assert.Contains(t, logBuf.String(), "databases=\"[orders payments: v2, legacy]\"")
	})

	t.Run("renders a fixed line and never the raw error without the typed error", func(t *testing.T) {
		h, comments, logBuf := newHandler(t)
		requestErr := fmt.Errorf("%w: dial tcp 10.1.2.3:3306: refused", ghclient.ErrMultipleConfigs)

		assert.True(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "multiple configs comment")
		assert.Contains(t, body, "### Available Databases\n\n- SchemaBot could not list them here. Each `schemabot.yaml` in this PR names its database under `database`.\n\n")
		assert.NotContains(t, body, "10.1.2.3")
		assert.NotContains(t, body, "dial tcp")
		assert.Contains(t, logBuf.String(), "dial tcp 10.1.2.3:3306: refused")
		assert.Contains(t, logBuf.String(), "repo=octocat/hello-world")
	})
}

// An unexpected failure is answered with the same written lines as every other
// PR error comment. A remote data plane that did not answer is named by
// deployment and target, the transport error behind it stays in the server
// log, and the failure stays retryable for a durable driver.
func TestHandleSchemaRequestErrorFallbackUsesTheSharedErrorLines(t *testing.T) {
	const dialFailure = "dial tcp 10.1.2.3:3306: connect: connection refused"

	newHandler := func(t *testing.T) (*Handler, chan string, *bytes.Buffer) {
		t.Helper()
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 1)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
		var logBuf bytes.Buffer
		return &Handler{
			service:   api.New(nil, &api.ServerConfig{}, nil, testLogger()),
			ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
			logger:    slog.New(slog.NewTextHandler(&logBuf, nil)),
		}, comments, &logBuf
	}

	t.Run("an unreachable remote deployment names the deployment and not the transport error", func(t *testing.T) {
		h, comments, logBuf := newHandler(t)
		requestErr := fmt.Errorf("plan orders/staging: %w", &api.RemoteDeploymentUnavailableError{
			Deployment: "pie",
			Target:     "orders-staging",
			Err:        status.Error(codes.Unavailable, dialFailure),
		})

		assert.False(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "orders", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "remote unavailable comment")
		assert.Contains(t, body, userFacingRemoteUnavailableError("pie", "orders-staging"))
		assert.NotContains(t, body, "10.1.2.3")
		assert.NotContains(t, body, "dial tcp")
		assert.Contains(t, logBuf.String(), "10.1.2.3:3306")
		assert.Contains(t, logBuf.String(), "repo=octocat/hello-world")
	})

	t.Run("a gRPC unavailable status gets the generic unreachable line", func(t *testing.T) {
		h, comments, logBuf := newHandler(t)
		requestErr := fmt.Errorf("plan orders/staging: %w", status.Error(codes.Unavailable, dialFailure))

		assert.False(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "orders", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "gRPC unavailable comment")
		assert.Contains(t, body, userFacingRemoteUnavailableError("", ""))
		assert.NotContains(t, body, "10.1.2.3")
		assert.Contains(t, logBuf.String(), "10.1.2.3:3306")
	})

	t.Run("a gRPC unavailable error passed along as text gets the fixed line", func(t *testing.T) {
		h, comments, logBuf := newHandler(t)
		requestErr := errors.New("plan orders/staging: " + status.Error(codes.Unavailable, dialFailure).Error())

		assert.False(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "orders", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "flattened gRPC unavailable comment")
		assert.Contains(t, body, unexpectedFailureMessage)
		assert.NotContains(t, body, "rpc error")
		assert.Contains(t, logBuf.String(), "10.1.2.3:3306")
	})

	t.Run("a drop_tables check that could not read the applies says to run the command again", func(t *testing.T) {
		h, comments, logBuf := newHandler(t)
		requestErr := fmt.Errorf("plan orders/staging: %w", &api.DropTablesCheckError{Database: "orders", Environment: "staging", Err: errors.New("storage read: " + dialFailure)})

		assert.False(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "orders", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "drop_tables check comment")
		assert.Contains(t, body, "SchemaBot could not check whether an apply that may still resume needs a table listed under")
		assert.NotContains(t, body, "storage read")
		assert.Contains(t, logBuf.String(), "storage read: dial tcp 10.1.2.3:3306")
	})

	t.Run("a namespace resolution failure names the target and not the data plane error", func(t *testing.T) {
		h, comments, logBuf := newHandler(t)
		requestErr := fmt.Errorf("plan shop/staging: %w", &api.NamespaceResolutionError{Database: "shop", Environment: "staging", Deployment: "east", Target: "shop-001", Namespaces: []string{"shop"}, Cause: errors.New("resolve: " + dialFailure)})

		assert.False(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "shop", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "namespace resolution comment")
		assert.Contains(t, body, "shares with other databases on target")
		assert.Contains(t, body, "shop-001")
		assert.NotContains(t, body, "resolve: ")
		assert.Contains(t, logBuf.String(), "resolve: dial tcp 10.1.2.3:3306")
	})

	t.Run("an environment that is not configured keeps its text and is the command's answer", func(t *testing.T) {
		h, comments, _ := newHandler(t)
		requestErr := &environmentNotConfiguredError{Database: "orders", Environment: "staging"}

		assert.True(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "orders", "hubot", "plan", requestErr, false)))

		body := requireComment(t, comments, "environment not configured comment")
		assert.Contains(t, body, "is not configured on this server")
		assert.Contains(t, body, "orders")
		assert.Contains(t, body, "staging")
	})

	t.Run("a durable attempt posts nothing for the unexpected failure", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		var posts atomic.Int32
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			posts.Add(1)
			w.WriteHeader(http.StatusCreated)
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99}))
		})
		h := &Handler{
			service:   api.New(nil, &api.ServerConfig{}, nil, testLogger()),
			ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
			logger:    testLogger(),
		}
		requestErr := &api.RemoteDeploymentUnavailableError{
			Deployment: "pie",
			Target:     "orders-staging",
			Err:        status.Error(codes.Unavailable, dialFailure),
		}

		assert.False(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "orders", "hubot", "plan", requestErr, true)))

		assert.Zero(t, posts.Load())
	})
}

func TestCheckRunRerequestIgnoresNonSchemaBotCheck(t *testing.T) {
	h, _, _ := newTestHandler(t)

	req := buildCheckRunWebhookRequest(t, checkRunWebhookPayloadOpts{
		checkName: "CI / tests",
		headSHA:   "abc123",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "non-SchemaBot check")
}

func TestCheckRunRerequestIgnoresStaleHeadSHA(t *testing.T) {
	client, mux := setupGitHubServer(t)

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"state": "open",
			"head":  map[string]any{"sha": "newsha222", "ref": "feature-branch"},
			"base":  map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user":  map[string]any{"login": "testuser"},
		}))
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	factory := &fakeClientFactory{client: installClient}
	service := api.New(&emptyStorage{}, &api.ServerConfig{
		AllowedEnvironments: []string{"staging"},
	}, nil, testLogger())

	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
		logger:                            testLogger(),
	}

	req := buildCheckRunWebhookRequest(t, checkRunWebhookPayloadOpts{
		checkName: "SchemaBot (staging)",
		headSHA:   "oldsha111",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "stale head SHA")
}

// Re-run on a SchemaBot check of a closed PR is acknowledged without a plan:
// a closed PR is read-only history, and close cleanup already removed its
// stored check state.
func TestCheckRunRerequestIgnoresClosedPR(t *testing.T) {
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"state": "closed",
			"head":  map[string]any{"sha": "abc123", "ref": "feature-branch"},
			"base":  map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user":  map[string]any{"login": "testuser"},
		}))
	})
	var fileListCalls atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		fileListCalls.Add(1)
		require.NoError(t, json.NewEncoder(w).Encode([]map[string]any{}))
	})
	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           api.New(&emptyStorage{}, &api.ServerConfig{AllowedEnvironments: []string{"staging"}}, nil, testLogger()),
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                            testLogger(),
	}

	req := buildCheckRunWebhookRequest(t, checkRunWebhookPayloadOpts{
		checkName: "SchemaBot (staging)",
		headSHA:   "abc123",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.JSONEq(t, `{"message":"check_run rerequest ignored for closed PR"}`, rr.Body.String())
	assert.Zero(t, fileListCalls.Load(), "a closed PR is not planned again")
}

// newTestHandler creates a Handler wired to a fake GitHub API server.
// Returns the handler and a channel that receives posted comment bodies.
func newTestHandler(t *testing.T) (*Handler, chan string, chan string) {
	t.Helper()
	return newTestHandlerWithStorage(t, &emptyStorage{})
}

// newTestHandlerWithStorage is newTestHandler backed by the given storage.
func newTestHandlerWithStorage(t *testing.T, st storage.Storage) (*Handler, chan string, chan string) {
	t.Helper()
	client, mux := setupGitHubServer(t)

	comments := make(chan string, 10)
	reactions := make(chan string, 10)

	// Capture comment POST requests
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	// Capture reaction POST requests
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Content string `json:"content"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		reactions <- body.Content
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	factory := &fakeClientFactory{client: installClient}
	service := api.New(st, &api.ServerConfig{
		Repos: map[string]api.RepoConfig{},
	}, nil, testLogger())

	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
		logger:                            testLogger(),
	}
	drainWebhookWorkOnCleanup(t, h)
	return h, comments, reactions
}

// A test that dispatches a rollback and returns as soon as the handler responds
// still has that rollback's comment delivered to its own fake GitHub server.
// The subtest stands in for such a test: its handler is built and torn down
// inside it, and the parent then reads the comment its server captured, which
// is only there if the dispatched work finished before the server closed.
func TestNewTestHandlerDeliversDispatchedWorkBeforeTheServerCloses(t *testing.T) {
	var comments chan string
	t.Run("dispatch", func(t *testing.T) {
		h, c, _ := newTestHandler(t)
		comments = c
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot rollback apply_abc123 -e staging", isPR: true}, nil))
		require.Equal(t, http.StatusOK, rr.Code)
	})
	select {
	case body := <-comments:
		assert.Contains(t, body, "apply_abc123")
	default:
		require.FailNow(t, "the dispatched rollback's comment never reached the dispatching test's server")
	}
}

// A help command is answered like any other command: the help comment is
// posted and the comment carries the eyes acknowledgment.
func TestWebhookHelpCommand(t *testing.T) {
	h, comments, reactions := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot help",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "help posted")

	select {
	case body := <-comments:
		assert.Contains(t, body, "SchemaBot Help")
		assert.Contains(t, body, "schemabot plan")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}

	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the acknowledgment reaction")
	}
}

func TestWebhookInvalidCommand(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot foobar",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "invalid command")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Invalid Command")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

func TestWebhookMissingEnvForApply(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "missing environment flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Missing Argument")
		assert.Contains(t, body, "-e")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

// A malformed -e value — typically a flag glued onto the environment by a
// missing space — can never match any instance's allowed environments, so the
// command is rejected with a usage comment and an eyes acknowledgment rather
// than left unanswered.
func TestWebhookInvalidEnvValue(t *testing.T) {
	h, comments, reactions := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production--allow-unsafe",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "invalid environment value")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Invalid Environment")
		assert.Contains(t, body, "**Available environments**: `production`, `staging`")
		assert.Contains(t, body, "schemabot apply -e <environment>")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the invalid environment comment")
	}

	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the acknowledgment reaction")
	}
}

// A `schemabot` mention that names no known command is answered with the
// Invalid Command usage comment, and the answer carries the eyes
// acknowledgment like every other reply: a reaction-less comment would leave
// the user unsure which deployment spoke, and a comment-less reaction would
// promise work nobody does.
func TestWebhookInvalidCommandAcknowledged(t *testing.T) {
	h, comments, reactions := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "invalid command")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Invalid Command")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the invalid command comment")
	}

	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the acknowledgment reaction")
	}
}

// In an environment-isolated deployment, an environment no instance handles
// is rejected with an eyes acknowledgment and an invalid-environment comment
// listing the configured environments, instead of every instance silently
// deferring to a peer that does not exist.
func TestWebhookUnknownEnvironmentRejected(t *testing.T) {
	h, comments, reactions := newTestHandler(t)
	h.service.Config().AllowedEnvironments = []string{"staging"}

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e prodction",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unknown environment")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Invalid Environment")
		assert.Contains(t, body, "`staging`")
		assert.Contains(t, body, "`production`")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the invalid environment comment")
	}

	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the acknowledgment reaction")
	}
}

// An environment owned by a peer instance stays silent here: the peer
// processes the command from its own webhook delivery, and a reaction or
// comment from this instance would be noise next to the peer's real response.
func TestWebhookPeerEnvironmentStaysSilent(t *testing.T) {
	h, comments, reactions := newTestHandler(t)
	h.service.Config().AllowedEnvironments = []string{"staging"}

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e production",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "environment handled by another instance")

	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("unexpected comment posted for a peer-owned environment: %s", body))
	case reaction := <-reactions:
		require.FailNow(t, fmt.Sprintf("unexpected reaction for a peer-owned environment: %s", reaction))
	default:
	}
}

func TestWebhookYesFlagRejectedOnNonApply(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	for _, cmd := range []string{
		"schemabot plan -e staging -y",
		"schemabot apply-confirm -e staging -y",
	} {
		t.Run(cmd, func(t *testing.T) {
			req := buildWebhookRequest(t, webhookPayloadOpts{
				comment: cmd,
				isPR:    true,
			}, nil)

			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)
			assert.Contains(t, rr.Body.String(), "unsupported flag")

			select {
			case body := <-comments:
				assert.Contains(t, body, "-y")
				assert.Contains(t, body, "not supported for")
			case <-time.After(2 * time.Second):
				require.FailNow(t, "timed out waiting for error comment")
			}
		})
	}
}

// A control command that names no apply gets the usage reply before SchemaBot
// looks for any apply, so it never acts on one it inferred (CO-11). The PR has
// exactly one active apply, the one a guess would pick, and the command still
// neither reads it nor records a control request against it.
// The command list comes from the storage registry, so a new control operation
// is held to the rule without anyone extending this test. Rollback is checked
// beside them: it acts on the apply it reverses, and has its own usage reply.
func TestWebhookControlCommandMissingApplyID(t *testing.T) {
	type missingIDCase struct {
		action string
		usage  string
	}
	var tests []missingIDCase
	for _, op := range storage.ControlOperations() {
		tests = append(tests, missingIDCase{
			action: op.Command(),
			usage:  "schemabot " + op.Command() + " <apply-id> -e <environment>",
		})
	}
	tests = append(tests, missingIDCase{action: action.Rollback, usage: "schemabot rollback <apply-id>"})

	for _, tt := range tests {
		t.Run(tt.action, func(t *testing.T) {
			spec, ok := specByName[tt.action]
			require.True(t, ok, "control operation %q has no PR comment command", tt.action)
			require.True(t, spec.HasApplyID, "PR comment command %q must take the apply ID it acts on", tt.action)

			st := newActiveApplyStorage(&storage.Apply{
				ID:              7,
				ApplyIdentifier: "apply-the-only-active-one",
				Repository:      "octocat/hello-world",
				PullRequest:     1,
				Environment:     "staging",
				State:           state.Apply.Running,
			})
			h, comments, _ := newTestHandlerWithStorage(t, st)

			req := buildWebhookRequest(t, webhookPayloadOpts{
				comment: "schemabot " + tt.action + " -e staging",
				isPR:    true,
			}, nil)

			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)

			select {
			case body := <-comments:
				assert.Contains(t, body, "Missing Apply ID")
				assert.Contains(t, body, tt.usage)
			case <-time.After(2 * time.Second):
				require.FailNow(t, "timed out waiting for missing apply ID comment")
			}
			drainCtx, cancel := context.WithTimeout(t.Context(), durableWebhookTestDeadline)
			defer cancel()
			h.DrainInProcessWebhookWork(drainCtx)
			require.NoError(t, drainCtx.Err(), "the command's webhook work was still running")
			assert.Zero(t, st.applyReads(), "the command looked up an apply it was not given")
			assert.Empty(t, st.recordedControlRequests(), "the command recorded a control request against an apply it inferred")
		})
	}
}

func TestWebhookBotCommentIgnored(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment:  "schemabot help",
		userType: "Bot",
		isPR:     true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "event ignored")

	// Bot path returns before launching any goroutines, so channel is guaranteed empty.
	select {
	case <-comments:
		require.FailNow(t, "should not post a comment for bot users")
	default:
	}
}

func TestWebhookNotAPRComment(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot help",
		isPR:    false, // regular issue, not a PR
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "event ignored")

	// Non-PR path returns before launching any goroutines, so channel is guaranteed empty.
	select {
	case <-comments:
		require.FailNow(t, "should not post a comment for non-PR issues")
	default:
	}
}

func TestWebhookNoMention(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "just a regular comment with no trigger word",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "no SchemaBot command")

	// No-mention path returns before launching any goroutines, so channel is guaranteed empty.
	select {
	case <-comments:
		require.FailNow(t, "should not post a comment when not mentioned")
	default:
	}
}

// A status update that reports an apply in command words ("SchemaBot apply -e
// staging succeeded") is a sentence, not a request: SchemaBot starts nothing
// and posts nothing.
func TestWebhookSentenceReportingAnApplyDoesNotApply(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "SchemaBot apply -e staging succeeded, and the check passes.",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "no SchemaBot command")

	// The no-command path returns before launching any goroutines, so the channel is guaranteed empty.
	select {
	case body := <-comments:
		require.Failf(t, "unexpected comment posted", "%s", body)
	default:
	}
}

// A comment that explains itself in a sentence opening with the product name
// and then issues a command on its own line runs that command.
func TestWebhookSentenceThenCommandRunsTheCommand(t *testing.T) {
	h, _, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "SchemaBot planned this earlier and the plan looks right.\n\nschemabot rollback-confirm -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "rollback-confirm started")
}

// A CLI-only flag named in a sentence does not trip the usage gate for the
// command on the next line, and the same flag on the command line does.
func TestWebhookFlagInSentenceDoesNotReachTheCommand(t *testing.T) {
	t.Run("flag in the sentence", func(t *testing.T) {
		h, _, _ := newTestHandler(t)
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "SchemaBot apply -e staging --yes is a CLI habit.\n\nschemabot rollback-confirm -e staging",
			isPR:    true,
		}, nil)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "rollback-confirm started")
	})
	t.Run("flag on the command line", func(t *testing.T) {
		h, comments, _ := newTestHandler(t)
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "SchemaBot apply is a PR comment.\n\nschemabot rollback-confirm -e staging --yes",
			isPR:    true,
		}, nil)
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "unsupported flag")
		select {
		case body := <-comments:
			assert.Contains(t, body, "is not supported for `rollback-confirm`")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for comment")
		}
	})
}

// A quote-reply to an apply command is a response to it, not a new request:
// SchemaBot runs nothing and posts nothing.
func TestWebhookQuoteReplyToCommandIsNotRun(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "> schemabot apply -e production\n\nShould this go to staging first?",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "no SchemaBot command")

	// The no-command path returns before launching any goroutines, so the channel is guaranteed empty.
	select {
	case body := <-comments:
		require.Failf(t, "unexpected comment posted", "%s", body)
	default:
	}
}

// A command line with a token SchemaBot does not accept exactly, here an
// unsafe flag with a full stop typed after it, is a botched command rather
// than a sentence. SchemaBot runs nothing and answers with the invalid-command
// help, so the commenter learns the apply did not start.
func TestWebhookMalformedCommandIsRejected(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging --allow-unsafe.",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "invalid command")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Invalid Command")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for comment")
	}
}

// An agent's status update that opens a paragraph with the product name is a
// sentence about SchemaBot, not a command. SchemaBot leaves it unanswered
// rather than replying with the invalid-command help.
func TestWebhookProseMentionIsNotAnswered(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "Rebased onto main.\n\nSchemaBot applied the `orders` table in staging from commit `abc1234`; the staging check passes.",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "no SchemaBot command")

	// The no-command path returns before launching any goroutines, so the channel is guaranteed empty.
	select {
	case body := <-comments:
		require.Failf(t, "unexpected comment posted", "%s", body)
	default:
	}
}

// An agent's explanation of how to land a schema change closes with a line
// that opens with the product name, in any case, and mentions apply commands
// only inline. SchemaBot leaves it unanswered rather than replying with the
// invalid-command help.
func TestWebhookExplanationOpeningWithTheProductNameIsNotAnswered(t *testing.T) {
	const onThisPR = " will then comment the exact DDL it plans for staging and production on this PR."
	tests := []struct {
		name     string
		lastLine string
	}{
		{
			name: "inline apply commands",
			lastLine: "SchemaBot will then comment the exact DDL it plans for staging and production, " +
				"and you apply it with `schemabot apply -e staging`, then `schemabot apply -e production`.",
		},
		{name: "mixed case", lastLine: "SchemaBot" + onThisPR},
		{name: "title case", lastLine: "Schemabot" + onThisPR},
		{name: "upper case", lastLine: "SCHEMABOT" + onThisPR},
		{name: "lower case", lastLine: "schemabot" + onThisPR},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, comments, _ := newTestHandler(t)

			req := buildWebhookRequest(t, webhookPayloadOpts{
				comment: agentExplanationBody(tt.lastLine),
				isPR:    true,
			}, nil)

			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)
			assert.Contains(t, rr.Body.String(), "no SchemaBot command")

			// The no-command path returns before launching any goroutines, so the channel is guaranteed empty.
			select {
			case body := <-comments:
				require.Failf(t, "unexpected comment posted", "%s", body)
			default:
			}
		})
	}
}

func TestWebhookIgnoresSchemaBotProse(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	for _, comment := range []string{
		"With `schemabot.yaml` at `files/migrations/`, the app uses declarative schema changes.",
		"```sh\nschemabot plan -e staging\n```",
	} {
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: comment,
			isPR:    true,
		}, nil)

		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)

		require.Equal(t, http.StatusOK, rr.Code)
		assert.Contains(t, rr.Body.String(), "no SchemaBot command")

		select {
		case <-comments:
			require.FailNow(t, "should not post a comment for prose or examples that mention SchemaBot")
		default:
		}
	}
}

// On a repo with no aggregate role this deployment is the only SchemaBot, so
// the acknowledgment fires at dispatch — the user sees the eyes reaction
// immediately, before schema discovery runs.
func TestWebhookEyesReactionAtDispatchForSingleDeploymentRepo(t *testing.T) {
	h, _, reactions := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot plan -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the dispatch acknowledgment reaction")
	}
}

// A bare "schemabot plan" (no -e) fans out to every configured environment,
// but the acknowledgment contract is the same as its scoped siblings: on a
// repo with no aggregate role this deployment is the only SchemaBot, so the
// eyes reaction fires at dispatch, before any discovery runs.
func TestWebhookEyesReactionAtDispatchForBareMultiEnvPlan(t *testing.T) {
	h, _, reactions := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot plan",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the bare-plan dispatch acknowledgment")
	}
}

// A -t-scoped command names its actor, so the addressed tenant acknowledges
// at dispatch — instantly, before any schema discovery — even on an
// aggregate-role repo.
func TestWebhookEyesReactionAtDispatchForTenantScopedCommand(t *testing.T) {
	h, _, reactions := newTestHandler(t)
	cfg := h.service.Config()
	cfg.Tenant = "tenant-b"
	repoCfg := cfg.Repos["octocat/hello-world"]
	repoCfg.Aggregate = &api.AggregateConfig{Role: api.AggregateRoleParticipant}
	if cfg.Repos == nil {
		cfg.Repos = map[string]api.RepoConfig{}
	}
	cfg.Repos["octocat/hello-world"] = repoCfg

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging -t tenant-b",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case reaction := <-reactions:
		assert.Equal(t, "eyes", reaction)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for the scoped-command dispatch acknowledgment")
	}
}

func TestWebhookSignatureValidation(t *testing.T) {
	h, comments, _ := newTestHandler(t)
	secret := []byte("webhook-secret")
	h.webhookSecretsByApp = map[string][]byte{defaultAppName: secret}

	t.Run("valid signature accepted", func(t *testing.T) {
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help",
			isPR:    true,
		}, secret)

		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		require.Equal(t, http.StatusOK, rr.Code)

		select {
		case body := <-comments:
			assert.Contains(t, body, "SchemaBot Help")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for comment")
		}
	})

	t.Run("invalid signature rejected", func(t *testing.T) {
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: "schemabot help",
			isPR:    true,
		}, []byte("wrong-secret"))

		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		require.Equal(t, http.StatusUnauthorized, rr.Code)
	})
}

func TestWebhookMultipleCommandsSequential(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	// Send help, then invalid — both should produce correct responses
	commands := []struct {
		comment  string
		contains string
	}{
		{"schemabot help", "SchemaBot Help"},
		{"schemabot foobar", "Invalid Command"},
	}

	for _, cmd := range commands {
		req := buildWebhookRequest(t, webhookPayloadOpts{
			comment: cmd.comment,
			isPR:    true,
		}, nil)

		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		require.Equal(t, http.StatusOK, rr.Code)

		select {
		case body := <-comments:
			assert.Contains(t, body, cmd.contains)
		case <-time.After(2 * time.Second):
			require.FailNow(t, fmt.Sprintf("timed out waiting for comment for %q", cmd.comment))
		}
	}
}

// PR close cleanup is tested in the integration suite (TestE2EPRCloseCleanup)
// which has real storage via testcontainers.

func TestWebhookPREditIgnored(t *testing.T) {
	h, _, _ := newTestHandler(t)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "edited"}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "action ignored")
}

func TestWebhookPlanWithLintViolations(t *testing.T) {
	// Verify that lint violations from LintSchema are rendered in the plan comment.
	// This tests the template rendering path that the handler uses when posting
	// plan comments — both single-env and multi-env.
	t.Run("single env plan with lint violations", func(t *testing.T) {
		data := templates.PlanCommentData{
			Database:    "testapp",
			Environment: "staging",
			RequestedBy: "testuser",
			IsMySQL:     true,
			Changes: []templates.KeyspaceChangeData{
				{
					Keyspace: "testapp",
					Statements: []string{
						"CREATE TABLE `bad_table` (\n  `id` int NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
					},
				},
			},
			LintViolations: []templates.LintViolationData{
				{Message: "Primary key uses signed integer type", Table: "bad_table", LinterName: "primary_key"},
				{Message: "Column uses utf8 charset", Table: "users", LinterName: "allow_charset"},
			},
		}

		rendered := templates.RenderPlanComment(data)
		assert.Contains(t, rendered, "Lint Warnings")
		assert.Contains(t, rendered, "1. `bad_table`: Primary key uses signed integer type")
		assert.Contains(t, rendered, "2. `users`: Column uses utf8 charset")
		assert.Contains(t, rendered, "CREATE TABLE")
	})

	t.Run("multi env plan with lint violations", func(t *testing.T) {
		changes := []templates.KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"CREATE TABLE `bad_table` (\n  `id` int NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
				},
			},
		}
		lintViolations := []templates.LintViolationData{
			{Message: "Primary key uses signed integer type", Table: "bad_table", LinterName: "primary_key"},
		}

		data := templates.MultiEnvPlanCommentData{
			Database:     "testapp",
			IsMySQL:      true,
			RequestedBy:  "testuser",
			Environments: []string{"staging", "production"},
			Plans: map[string]*templates.PlanCommentData{
				"staging":    {Database: "testapp", Environment: "staging", IsMySQL: true, Changes: changes, LintViolations: lintViolations},
				"production": {Database: "testapp", Environment: "production", IsMySQL: true, Changes: changes, LintViolations: lintViolations},
			},
			Errors: map[string]string{},
		}

		rendered := templates.RenderMultiEnvPlanComment(data)
		assert.Contains(t, rendered, "Lint Warnings")
		assert.Contains(t, rendered, "1. `bad_table`: Primary key uses signed integer type")
		assert.Contains(t, rendered, "CREATE TABLE")
		// Identical plans get deduplicated — combined header
		assert.Contains(t, rendered, "Staging & Production")
	})
}

func TestWebhookConcurrentRequests(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	var wg sync.WaitGroup
	n := 5

	for range n {
		wg.Go(func() {
			req := buildWebhookRequest(t, webhookPayloadOpts{
				comment: "schemabot help",
				isPR:    true,
			}, nil)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			assert.Equal(t, http.StatusOK, rr.Code)
		})
	}

	wg.Wait()

	// All 5 should produce comments
	received := 0
	for {
		select {
		case body := <-comments:
			assert.Contains(t, body, "SchemaBot Help")
			received++
			if received == n {
				return
			}
		case <-time.After(5 * time.Second):
			require.FailNow(t, fmt.Sprintf("only received %d/%d comments", received, n))
		}
	}
}

func TestWebhookRepoAllowlistRejectsUnregisteredRepo(t *testing.T) {
	reader := newDispatchMetricsReader(t)
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	factory := &fakeClientFactory{client: installClient}

	service := api.New(nil, &api.ServerConfig{
		Repos: map[string]api.RepoConfig{
			"org/allowed-repo": {},
		},
	}, nil, testLogger())

	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
		logger:                            testLogger(),
	}

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot plan",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "repository not registered")

	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("unexpected rejection comment: %s", body))
	case <-time.After(100 * time.Millisecond):
	}
	requireUnregisteredRepositoryCounted(t, reader, "issue_comment", "created")
}

func TestWebhookRepoAllowlistAllowsRegisteredRepo(t *testing.T) {
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	factory := &fakeClientFactory{client: installClient}

	service := api.New(nil, &api.ServerConfig{
		Repos: map[string]api.RepoConfig{
			"octocat/hello-world": {},
		},
	}, nil, testLogger())

	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
		logger:                            testLogger(),
	}

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot help",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "help posted")
}

func TestWebhookRepoAllowlistEmptyAllowsAll(t *testing.T) {
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	factory := &fakeClientFactory{client: installClient}

	service := api.New(nil, &api.ServerConfig{
		Repos: map[string]api.RepoConfig{},
	}, nil, testLogger())

	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		ghClients:                         ghclient.NewSingleClientSet(defaultAppName, factory),
		logger:                            testLogger(),
	}

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot help",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "help posted")
}

func TestWebhookRepoAllowlistPullRequestRejectsUnregistered(t *testing.T) {
	reader := newDispatchMetricsReader(t)
	service := api.New(nil, &api.ServerConfig{
		Repos: map[string]api.RepoConfig{
			"org/allowed-repo": {},
		},
	}, nil, testLogger())

	h := &Handler{
		insecureSkipSignatureVerification: true,
		service:                           service,
		logger:                            testLogger(),
	}

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "opened"}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "repository not registered")
	requireUnregisteredRepositoryCounted(t, reader, "pull_request", "opened")
}

// PR close bypass of the allowlist is tested in the integration suite
// (TestE2EPRCloseCleanup) which has real storage via testcontainers.

// A panic inside a webhook-spawned goroutine must not crash the server:
// goSafe recovers it, logs the stack, and posts an error comment on the PR
// so the user gets feedback instead of silence. This is the recovery wrapper
// every async command dispatch (apply, plan, rollback, reactions) runs under.
// The comment is a fixed user-safe line — the panic value can carry internal
// detail (DSN fragments, hostnames, driver internals) and the PR is a public
// surface, so the raw value and stack stay server-side in the log.
func TestGoSafeRecoversPanicAndPostsErrorComment(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	h := &Handler{
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:    logger,
	}

	h.goSafe("octocat/hello-world", 1, 12345, "delivery-panic-1", func() {
		panic("boom: mysql://user:secret@internal-host/db")
	})

	body := requireComment(t, comments, "panic recovery comment")
	assert.Contains(t, body, "Internal error while processing this request")
	assert.NotContains(t, body, "boom", "the raw panic value must never reach the public PR comment")

	logged := logBuf.String()
	assert.Contains(t, logged, "goroutine panic")
	assert.Contains(t, logged, "boom: mysql://user:secret@internal-host/db",
		"the raw panic value must stay triageable in the server log")
	assert.Contains(t, logged, "delivery_id=delivery-panic-1",
		"the webhook delivery must stay traceable in the server log")
	assert.Contains(t, logged, "recoverPanic", "the stack trace must be logged")
}

func TestGoSafeOmitsEmptyDeliveryIDFromPanicLog(t *testing.T) {
	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
	installClient := ghclient.NewInstallationClient(client, testLogger())

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	h := &Handler{
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:    logger,
	}

	h.goSafe("octocat/hello-world", 1, 12345, "", func() {
		panic("boom")
	})

	requireComment(t, comments, "panic recovery comment")
	logged := logBuf.String()
	assert.Contains(t, logged, "goroutine panic")
	assert.NotContains(t, logged, "delivery_id=")
}

// Setup comments offer experimental types only when the server opts in.
func TestSchemaErrorGuidanceUsesServerStrataSetting(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := make(chan string, 1)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))
			installClient := ghclient.NewInstallationClient(client, testLogger())
			h := &Handler{
				insecureSkipSignatureVerification: true,
				service:                           api.New(nil, &api.ServerConfig{ExperimentalStrataEnabled: enabled}, nil, testLogger()),
				ghClients:                         ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
				logger:                            testLogger(),
			}
			for _, requestErr := range []error{ghclient.ErrNoConfig, ghclient.ErrInvalidConfig} {
				assert.True(t, answeredCleanly(h.handleSchemaRequestError("octocat/hello-world", 1, 12345, "staging", "", "hubot", "plan", requestErr, false)))
				body := requireComment(t, comments, "setup guidance")
				assert.Contains(t, body, "`mysql`")
				assert.Contains(t, body, "`postgres`")
				assert.Contains(t, body, "`vitess`")
				assert.Equal(t, enabled, strings.Contains(body, "`strata` (experimental)"))
			}
		})
	}
}

// Only plan and apply can be narrowed to one target. apply-confirm confirms
// the target its apply already named, so a --target on it is answered with a
// usage comment instead of being ignored or applied to the whole rollout.
func TestWebhookTargetFlagRejectedOnApplyConfirm(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply-confirm -e staging --target payments-002",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "unsupported flag")

	select {
	case body := <-comments:
		assert.Equal(t, "The `--target` flag is not supported for `apply-confirm`. Only `plan` and `apply` take it.", body)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for error comment")
	}
}

// A target is a member of one environment's rollout, so a narrowed plan
// without -e is a usage error that keeps the target the caller typed. It
// never falls back to planning every environment.
func TestWebhookNarrowedPlanWithoutEnvironmentAsksForIt(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot plan --target payments-002",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "missing environment flag")

	select {
	case body := <-comments:
		assert.Contains(t, body, "needs `-e` too")
		assert.Contains(t, body, "`schemabot plan -e <environment> --target payments-002`")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for error comment")
	}
}

// activeApplyStorage holds one active apply for the PR and counts every read
// of it and every control request written against it.
type activeApplyStorage struct {
	emptyStorage
	apply *storage.Apply

	mu       sync.Mutex
	reads    int
	requests []*storage.ApplyControlRequest
}

func newActiveApplyStorage(apply *storage.Apply) *activeApplyStorage {
	return &activeApplyStorage{apply: apply}
}

func (s *activeApplyStorage) Applies() storage.ApplyStore {
	return &seededApplyStore{owner: s}
}

func (s *activeApplyStorage) ControlRequests() storage.ControlRequestStore {
	return &recordingControlRequestStore{owner: s}
}

func (s *activeApplyStorage) applyReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

func (s *activeApplyStorage) recordedControlRequests() []*storage.ApplyControlRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*storage.ApplyControlRequest(nil), s.requests...)
}

func (s *activeApplyStorage) read() *storage.Apply {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	return s.apply
}

func (s *activeApplyStorage) record(req *storage.ApplyControlRequest) *storage.ApplyControlRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req)
	return req
}

type seededApplyStore struct {
	emptyApplyStore
	owner *activeApplyStorage
}

func (s *seededApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	return s.owner.read(), nil
}

func (s *seededApplyStore) GetByPR(context.Context, string, int) ([]*storage.Apply, error) {
	return []*storage.Apply{s.owner.read()}, nil
}

func (s *seededApplyStore) GetByApplyIdentifier(context.Context, string) (*storage.Apply, error) {
	return s.owner.read(), nil
}

type recordingControlRequestStore struct {
	storage.ControlRequestStore
	owner *activeApplyStorage
}

func (s *recordingControlRequestStore) RequestPending(_ context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	return s.owner.record(req), false, nil
}

func (s *recordingControlRequestStore) RequestPendingCommand(_ context.Context, req *storage.ApplyControlRequest) (*storage.ApplyControlRequest, bool, error) {
	return s.owner.record(req), false, nil
}

func (s *recordingControlRequestStore) RequestPendingSuperseding(_ context.Context, req *storage.ApplyControlRequest, _ storage.ControlOperation) (*storage.ApplyControlRequest, bool, error) {
	return s.owner.record(req), false, nil
}

func (s *recordingControlRequestStore) StopQueuedStart(_ context.Context, stop *storage.ApplyControlRequest, _ bool) (*storage.ApplyControlRequest, storage.QueuedStartStop, error) {
	return s.owner.record(stop), "", nil
}

// answeredCleanly reports whether handleSchemaRequestError recognized the
// error as the command's answer and had no post failure to report.
func answeredCleanly(handled bool, answerErr error) bool {
	return handled && answerErr == nil
}

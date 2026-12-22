package api

import (
	"fmt"
	"iter"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const retiredKeysBaseConfig = `
databases:
  orders:
    type: mysql
    environments:
      staging:
        dsn: root:pass@tcp(localhost:3306)/orders
`

// checkRetiredKeysLogs runs WarnRetiredKeys on cfg and returns what it logged.
func checkRetiredKeysLogs(t *testing.T, cfg *ServerConfig) string {
	t.Helper()
	var logs strings.Builder
	cfg.WarnRetiredKeys(slog.New(slog.NewTextHandler(&logs, nil)))
	return logs.String()
}

// A server config written for an earlier release still sets a key this release
// no longer acts on, and ignoring it changes nothing the operator chose. The
// config loads, and the startup warning names the key, says it is ignored, and
// says to delete it.
func TestRetiredKeysLoadAndWarnAtStartup(t *testing.T) {
	tests := map[string]struct {
		yaml    string
		wantLog []string
	}{
		"operator_claim_operations from the release that introduced it": {
			yaml:    "operator_claim_operations: true\n",
			wantLog: []string{"operator_claim_operations is retired and ignored", "Delete the key from the config", "value=true"},
		},
		"operator_claim_operations set to false": {
			yaml:    "operator_claim_operations: false\n",
			wantLog: []string{"operator_claim_operations is retired and ignored", "value=false"},
		},
		"operator_workers": {
			yaml:    "operator_workers: 8\n",
			wantLog: []string{"operator_workers is retired and ignored", "Set drivers to choose how many drivers run", "value=8"},
		},
		"scheduler_workers": {
			yaml:    "scheduler_workers: 2\n",
			wantLog: []string{"scheduler_workers is retired and ignored", "Set drivers to choose how many drivers run", "value=2"},
		},
		"require_up_to_date_with_base on a repository": {
			yaml:    "repos:\n  acme/store:\n    require_up_to_date_with_base: true\n",
			wantLog: []string{"repos.acme/store.require_up_to_date_with_base is retired and ignored", "always rejects an apply", "value=true"},
		},
		"require_up_to_date_with_base set to false": {
			yaml:    "repos:\n  acme/store:\n    require_up_to_date_with_base: false\n",
			wantLog: []string{"repos.acme/store.require_up_to_date_with_base is retired and ignored", "value=false"},
		},
		"an environment's tls block": {
			yaml: "        tls:\n          ca_bundle: /etc/ssl/ca.pem\n          client_cert: /etc/ssl/tls.crt\n          client_key: /etc/ssl/tls.key\n",
			wantLog: []string{"databases.orders.environments.staging.tls is retired and ignored",
				"Client certificates for PlanetScale come from planetscale.mtls", "now fails to connect"},
		},
		"an empty tls block": {
			yaml:    "        tls: {}\n",
			wantLog: []string{"databases.orders.environments.staging.tls is retired and ignored"},
		},
		"halt_on_failure set to the default": {
			yaml:    "        halt_on_failure: true\n",
			wantLog: []string{"databases.orders.environments.staging.halt_on_failure is retired and ignored", "halts the rollout by default", "value=true"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cfg, err := ParseServerConfig([]byte(retiredKeysBaseConfig + tt.yaml))
			require.NoError(t, err)

			logs := checkRetiredKeysLogs(t, cfg)
			for _, want := range tt.wantLog {
				assert.Contains(t, logs, want)
			}
		})
	}
}

// A retired key whose removal would replace a choice the operator made fails
// startup, naming the key and what to set instead. A credential key's value
// never appears in the error.
func TestRetiredKeysFailStartupWhereIgnoringReplacesAChoice(t *testing.T) {
	tests := map[string]struct {
		yaml string
		want []string
	}{
		"halt_on_failure chose to keep rolling out": {
			yaml: "        halt_on_failure: false\n",
			want: []string{"databases.orders.environments.staging.halt_on_failure was removed", "Set on_failure: continue, then delete halt_on_failure"},
		},
		"default_tern_deployment routed a repository": {
			yaml: "repos:\n  acme/store:\n    default_tern_deployment: production\n",
			want: []string{"repos.acme/store.default_tern_deployment was removed", "Set deployment on each database environment instead"},
		},
		"github.app_id": {
			yaml: "github:\n  app_id: \"123456\"\n",
			want: []string{"github.app_id was renamed github.app-id", "Rename the key"},
		},
		"github.private_key": {
			yaml: "github:\n  private_key: secret-private-key-value\n",
			want: []string{"github.private_key was renamed github.private-key", "Rename the key"},
		},
		"github.webhook_secret": {
			yaml: "github:\n  webhook_secret: secret-webhook-value\n",
			want: []string{"github.webhook_secret was renamed github.webhook-secret", "Rename the key"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParseServerConfig([]byte(retiredKeysBaseConfig + tt.yaml))
			require.Error(t, err)
			for _, want := range tt.want {
				assert.Contains(t, err.Error(), want)
			}
			assert.NotContains(t, err.Error(), "secret-", "the error never repeats a credential")
		})
	}
}

// The deprecated driver count aliases were honored as drivers until they were
// removed. They are now ignored, so a config that sets one runs the default
// driver count.
func TestRetiredDriverCountAliasesDoNotSetDrivers(t *testing.T) {
	cfg, err := ParseServerConfig([]byte(retiredKeysBaseConfig + "operator_workers: 8\nscheduler_workers: 2\n"))
	require.NoError(t, err)
	assert.Zero(t, cfg.Drivers)
}

// A config that sets no retired key logs no warning.
func TestRetiredKeysWarnNothingWhenUnset(t *testing.T) {
	cfg, err := ParseServerConfig([]byte(retiredKeysBaseConfig + "repos:\n  acme/store:\n    enable_checks: true\n"))
	require.NoError(t, err)
	assert.Empty(t, checkRetiredKeysLogs(t, cfg))
}

// Retired keys spread over many repositories, databases and environments are
// each warned about, in name order, so an operator can delete them all from one
// startup log and two startups log them the same way.
func TestRetiredKeysAreAllWarnedInStableOrder(t *testing.T) {
	// Enough repositories that a map iterated without sorting comes out of
	// name order on every run.
	var repos []string
	for i := range 40 {
		repos = append(repos, fmt.Sprintf("acme/repo-%02d", i))
	}
	cfg, err := ParseServerConfig([]byte(configWithRetiredKeysEverywhere(slices.Backward(repos),
		[]string{"orders", "billing", "users"}, []string{"staging", "production", "canary"})))
	require.NoError(t, err)

	want := []string{"operator_claim_operations"}
	for _, repo := range repos {
		want = append(want, "repos."+repo+".require_up_to_date_with_base")
	}
	for _, database := range []string{"billing", "orders", "users"} {
		for _, environment := range []string{"canary", "production", "staging"} {
			want = append(want, "databases."+database+".environments."+environment+".tls")
		}
	}
	var paths []string
	for _, key := range cfg.retiredKeysSet() {
		paths = append(paths, key.path)
	}
	assert.Equal(t, want, paths)
}

// configWithRetiredKeysEverywhere returns a config that sets
// operator_claim_operations, require_up_to_date_with_base on each repository,
// and an empty tls block on every environment of every database, written in
// the order given.
func configWithRetiredKeysEverywhere(repos iter.Seq2[int, string], databases, environments []string) string {
	var yaml strings.Builder
	yaml.WriteString("operator_claim_operations: true\nrepos:\n")
	for _, repo := range repos {
		fmt.Fprintf(&yaml, "  %s:\n    require_up_to_date_with_base: true\n", repo)
	}
	yaml.WriteString("databases:\n")
	for _, database := range databases {
		fmt.Fprintf(&yaml, "  %s:\n    type: mysql\n    environments:\n", database)
		for _, environment := range environments {
			fmt.Fprintf(&yaml, "      %s:\n        dsn: root:pass@tcp(localhost:3306)/%s\n        tls: {}\n", environment, database)
		}
	}
	return yaml.String()
}

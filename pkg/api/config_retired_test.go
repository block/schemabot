package api

import (
	"log/slog"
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

// A server config written for an earlier release still sets a top-level or
// per-repository key this release no longer acts on. The config loads, and the
// startup warning names the key, says it is ignored, and says to delete it.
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
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			cfg, err := ParseServerConfig([]byte(retiredKeysBaseConfig + tt.yaml))
			require.NoError(t, err)

			var logs strings.Builder
			cfg.WarnRetiredKeys(slog.New(slog.NewTextHandler(&logs, nil)))
			for _, want := range tt.wantLog {
				assert.Contains(t, logs.String(), want)
			}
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

	var logs strings.Builder
	cfg.WarnRetiredKeys(slog.New(slog.NewTextHandler(&logs, nil)))
	assert.Empty(t, logs.String())
}

// Several retired keys in one config are each warned about, repositories in name
// order, so an operator can delete them all from one startup log.
func TestRetiredKeysAreAllWarnedInStableOrder(t *testing.T) {
	cfg, err := ParseServerConfig([]byte(retiredKeysBaseConfig +
		"operator_claim_operations: true\n" +
		"repos:\n  acme/zeta:\n    require_up_to_date_with_base: true\n  acme/alpha:\n    require_up_to_date_with_base: true\n"))
	require.NoError(t, err)

	var paths []string
	for _, key := range cfg.retiredKeysSet() {
		paths = append(paths, key.path)
	}
	assert.Equal(t, []string{
		"operator_claim_operations",
		"repos.acme/alpha.require_up_to_date_with_base",
		"repos.acme/zeta.require_up_to_date_with_base",
	}, paths)
}

// The per-environment tls block held the client certificate the operator chose
// for PlanetScale connections. Ignoring it would connect without that
// certificate, so a config that still sets it fails startup, naming the block
// and planetscale.mtls as the place to move it.
func TestRetiredEnvironmentTLSFailsStartup(t *testing.T) {
	_, err := ParseServerConfig([]byte(`
databases:
  orders:
    type: vitess
    environments:
      production:
        dsn: root:pass@tcp(localhost:3306)/orders
        tls:
          ca_bundle: /etc/ssl/ca.pem
          client_cert: /etc/ssl/tls.crt
          client_key: /etc/ssl/tls.key
`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "databases.orders.environments.production.tls was removed")
	assert.Contains(t, err.Error(), "Move ca_bundle, client_cert and client_key to planetscale.mtls")
	assert.Contains(t, err.Error(), "then delete the tls block")
}

// A tls block with only a CA bundle still carried a choice about how the engine
// verifies the endpoint, so it fails too. An empty block names nothing and loads.
func TestRetiredEnvironmentTLSFailsOnlyWhereItNamesSomething(t *testing.T) {
	config := func(tls string) string {
		return "databases:\n  orders:\n    type: mysql\n    environments:\n      staging:\n        dsn: root:pass@tcp(localhost:3306)/orders\n" + tls
	}

	_, err := ParseServerConfig([]byte(config("        tls:\n          ca_bundle: /etc/ssl/ca.pem\n")))
	require.ErrorContains(t, err, "databases.orders.environments.staging.tls was removed")

	_, err = ParseServerConfig([]byte(config("        tls: {}\n")))
	require.NoError(t, err)
}

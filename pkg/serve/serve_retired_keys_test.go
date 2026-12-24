package serve

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
)

// A server whose config still sets a retired key that is safe to ignore logs
// one startup warning that names it, before Build reaches storage.
func TestBuildWarnsAboutRetiredKeys(t *testing.T) {
	cfg, err := api.ParseServerConfig([]byte(`
operator_workers: 8
databases:
  orders:
    type: mysql
    environments:
      staging:
        dsn: root:pass@tcp(localhost:3306)/orders
`))
	require.NoError(t, err)

	var warned []string
	for _, line := range buildConfigAndCaptureLogs(t, cfg, nil) {
		var record struct {
			Level string `json:"level"`
			Key   string `json:"key"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		if record.Level == "WARN" && record.Key != "" {
			warned = append(warned, record.Key)
		}
	}
	assert.Equal(t, []string{"operator_workers"}, warned)
}

// A config built without the YAML loader skips Validate, so Build itself
// refuses a retired key whose removal would replace the operator's choice:
// here halt_on_failure: false, which chose to keep rolling out after a failed
// deployment.
func TestBuildRefusesARetiredKeyThatChoseHowARolloutProceeds(t *testing.T) {
	keepRollingOut := false
	cfg := &api.ServerConfig{Databases: map[string]api.DatabaseConfig{
		"orders": {Type: "mysql", Environments: map[string]api.EnvironmentConfig{
			"staging": {DSN: "root:pass@tcp(localhost:3306)/orders", HaltOnFailure: &keepRollingOut},
		}},
	}}
	server, err := Build(t.Context(), cfg)
	require.Nil(t, server)
	require.ErrorContains(t, err, "databases.orders.environments.staging.halt_on_failure was removed")
}

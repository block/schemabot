package schema

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

// decodeAgents reads an agents section the way schemabot.yaml's strict parse
// does, so a misspelled key inside it fails here as it would in the file.
func decodeAgents(t *testing.T, content string) *Agents {
	t.Helper()
	var file struct {
		Agents *Agents `yaml:"agents"`
	}
	decoder := yaml.NewDecoder(strings.NewReader(content))
	decoder.KnownFields(true)
	require.NoError(t, decoder.Decode(&file))
	return file.Agents
}

// A team that lets its agent apply in staging once the pull request is
// approved and its checks pass writes exactly this, and it reads back as
// written.
func TestValidateAgentsAcceptsAnApplyPolicy(t *testing.T) {
	agents := decodeAgents(t, "agents:\n  apply:\n    environments:\n      - staging\n    when:\n      - approved\n      - checks_passed\n")

	require.NoError(t, ValidateAgents(agents))
	require.NotNil(t, agents.Apply)
	assert.Equal(t, []string{"staging"}, agents.Apply.Environments)
	assert.Equal(t, []string{"approved", "checks_passed"}, agents.Apply.When)
}

// Without when, the policy only says where an agent may apply when its user
// asks, which is a complete policy.
func TestValidateAgentsAcceptsApplyWithoutWhen(t *testing.T) {
	agents := decodeAgents(t, "agents:\n  apply:\n    environments:\n      - staging\n      - sandbox\n")

	require.NoError(t, ValidateAgents(agents))
	assert.Nil(t, agents.Apply.When)
}

// Production is the team's to opt in to: a policy that lists it is valid, and
// the agent skill, not SchemaBot, decides how to treat it.
func TestValidateAgentsAcceptsProduction(t *testing.T) {
	agents := decodeAgents(t, "agents:\n  apply:\n    environments:\n      - staging\n      - production\n    when:\n      - approved\n      - checks_passed\n")

	require.NoError(t, ValidateAgents(agents))
	assert.Equal(t, []string{"staging", "production"}, agents.Apply.Environments)
}

func TestValidateAgentsAcceptsNoPolicy(t *testing.T) {
	assert.NoError(t, ValidateAgents(nil))
}

// Every mistake that would leave an agent guessing fails where the file is
// read, with a message that names the key and says what to do.
func TestValidateAgentsRejectsAPolicyAnAgentCouldMisread(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml string
		want string
	}{
		"agents without apply": {
			yaml: "agents: {}\n",
			want: "agents has no apply section",
		},
		"no environments": {
			yaml: "agents:\n  apply:\n    when:\n      - approved\n",
			want: "agents.apply.environments is empty",
		},
		"empty environments": {
			yaml: "agents:\n  apply:\n    environments: []\n",
			want: "agents.apply.environments is empty",
		},
		"blank environment": {
			yaml: "agents:\n  apply:\n    environments:\n      - \"\"\n",
			want: "agents.apply.environments has a blank entry",
		},
		"padded environment": {
			yaml: "agents:\n  apply:\n    environments:\n      - \" staging\"\n",
			want: `agents.apply.environments entry " staging" has spaces around it`,
		},
		"repeated environment": {
			yaml: "agents:\n  apply:\n    environments:\n      - staging\n      - staging\n",
			want: `agents.apply.environments lists "staging" twice`,
		},
		"empty when": {
			yaml: "agents:\n  apply:\n    environments:\n      - staging\n    when: []\n",
			want: "agents.apply.when is empty. List at least one condition, or remove when so an agent applies only when asked",
		},
		"unknown condition": {
			yaml: "agents:\n  apply:\n    environments:\n      - staging\n    when:\n      - reviewed\n",
			want: `agents.apply.when has unknown condition "reviewed". Use approved or checks_passed`,
		},
		"condition in another case": {
			yaml: "agents:\n  apply:\n    environments:\n      - staging\n    when:\n      - Approved\n",
			want: `agents.apply.when has unknown condition "Approved"`,
		},
		"repeated condition": {
			yaml: "agents:\n  apply:\n    environments:\n      - staging\n    when:\n      - approved\n      - approved\n",
			want: `agents.apply.when lists "approved" twice`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := ValidateAgents(decodeAgents(t, tc.yaml))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

// A misspelled key inside the policy is refused by the strict parse rather
// than read as an empty policy.
func TestAgentsRejectsUnknownKeys(t *testing.T) {
	var file struct {
		Agents *Agents `yaml:"agents"`
	}
	decoder := yaml.NewDecoder(strings.NewReader("agents:\n  apply:\n    environment:\n      - staging\n"))
	decoder.KnownFields(true)
	err := decoder.Decode(&file)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "field environment not found")
}

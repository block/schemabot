package schema

import (
	"fmt"
	"slices"
	"strings"
)

// Agents is the agent policy a schemabot.yaml declares for its database: what
// a coding agent may do on its own through SchemaBot. SchemaBot does not act
// on it. A command an agent posts from its user's GitHub account reaches
// SchemaBot as that user's, so no server can tell the two apart, and the
// policy is the agent's to follow. The agent skill reads it from the
// repository's default branch, never from the pull request, so a pull request
// cannot widen its own agent's permissions. The server and the CLI declare it
// so their strict parse accepts a file that carries it, and validate it so a
// mistake fails where the file is read instead of being misread by the agent.
type Agents struct {
	// Apply says where and when an agent may post an apply. A file without it
	// leaves the agent on its default command policy.
	Apply *AgentApply `yaml:"apply"`
}

// AgentApply is the apply policy: the environments an agent may post an
// apply in, and the conditions under which it may do so without being asked.
type AgentApply struct {
	// Environments lists the environments an agent may post an apply in.
	// Production is never one of them.
	Environments []string `yaml:"environments"`
	// When lists the conditions that must all hold before an agent posts an
	// apply nobody asked for. Without it, an agent posts an apply in a listed
	// environment only when its user asks.
	When []string `yaml:"when,omitempty"`
}

// Agent apply conditions a schemabot.yaml can list under agents.apply.when.
const (
	// AgentApplyWhenApproved holds when a reviewer approved the pull
	// request's latest commit and no reviewer's latest review requests
	// changes. An approval of an earlier commit does not count.
	AgentApplyWhenApproved = "approved"
	// AgentApplyWhenChecksPassed holds when the pull request's latest commit
	// has at least one required check besides SchemaBot's own, and all of
	// them passed. With none left, it does not hold.
	AgentApplyWhenChecksPassed = "checks_passed"
)

// AgentApplyConditions returns every condition agents.apply.when accepts.
func AgentApplyConditions() []string {
	return []string{AgentApplyWhenApproved, AgentApplyWhenChecksPassed}
}

// productionEnvironment is the environment name a schemabot.yaml may not
// list. A server can name its production environment something else; the
// agent skill never applies to production whatever it is called.
const productionEnvironment = "production"

// ValidateAgents rejects an agents section an agent could misread: one
// without an apply section, an apply section with no environments, an
// environment entry that is blank, padded, repeated, or production, a when
// list that is present but empty, and a condition that is unknown or
// repeated. A nil section is valid: the file declares no agent policy.
func ValidateAgents(agents *Agents) error {
	if agents == nil {
		return nil
	}
	apply := agents.Apply
	if apply == nil {
		return fmt.Errorf("agents has no apply section. Add agents.apply with the environments where an agent may post apply, or remove agents")
	}
	if err := validateAgentApplyEnvironments(apply.Environments); err != nil {
		return err
	}
	return validateAgentApplyWhen(apply.When)
}

func validateAgentApplyEnvironments(environments []string) error {
	if len(environments) == 0 {
		return fmt.Errorf("agents.apply.environments is empty. List at least one environment where an agent may post apply")
	}
	seen := make(map[string]bool, len(environments))
	for _, environment := range environments {
		if strings.TrimSpace(environment) == "" {
			return fmt.Errorf("agents.apply.environments has a blank entry")
		}
		if strings.TrimSpace(environment) != environment {
			return fmt.Errorf("agents.apply.environments entry %q has spaces around it", environment)
		}
		if strings.EqualFold(environment, productionEnvironment) {
			return fmt.Errorf("agents.apply.environments lists %q. An agent never posts a production apply, so remove it", environment)
		}
		if seen[environment] {
			return fmt.Errorf("agents.apply.environments lists %q twice", environment)
		}
		seen[environment] = true
	}
	return nil
}

func validateAgentApplyWhen(conditions []string) error {
	if conditions == nil {
		return nil
	}
	if len(conditions) == 0 {
		return fmt.Errorf("agents.apply.when is empty. List at least one condition, or remove when so an agent applies only when asked")
	}
	known := AgentApplyConditions()
	seen := make(map[string]bool, len(conditions))
	for _, condition := range conditions {
		if !isAgentApplyCondition(condition) {
			return fmt.Errorf("agents.apply.when has unknown condition %q. Use %s", condition, strings.Join(known, " or "))
		}
		if seen[condition] {
			return fmt.Errorf("agents.apply.when lists %q twice", condition)
		}
		seen[condition] = true
	}
	return nil
}

func isAgentApplyCondition(condition string) bool {
	return slices.Contains(AgentApplyConditions(), condition)
}

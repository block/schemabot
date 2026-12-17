package commands

import "github.com/block/schemabot/pkg/apitypes"

// WritePlanResults prints plans the way `schemabot plan` does, from the plan
// responses `schemabot plan --json` reports, one per environment. It reads no
// config and calls no server, so a saved plan can be rendered by the current
// code before a release.
func WritePlanResults(results map[string]*apitypes.PlanResponse, database, schemaDir string) {
	outputMultiEnvPlanResult(results, database, schemaDir)
}

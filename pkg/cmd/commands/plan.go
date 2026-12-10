package commands

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"golang.org/x/text/cases"
	"golang.org/x/text/language"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// PlanCmd creates a schema change plan from schema files.
type PlanCmd struct {
	SchemaDir   string   `short:"s" help:"Schema directory with schemabot.yaml and .sql files" default:"." name:"schema_dir"`
	Environment string   `short:"e" help:"Target environment (omit to show all environments)"`
	Target      string   `help:"Plan only this rollout member of the environment: its target, or deployment/target when the name is ambiguous. Requires -e" name:"target"`
	Shards      []string `help:"Plan the schema change for these shards of a sharded target first, so an apply of the plan runs on them alone. Pass a comma-separated list or repeat the flag, written --shard=-80,80-c0 since a name can start with -. Requires -e" name:"shard"`
	Repository  string   `help:"Repository name (optional, for tracking)"`
	PullRequest int      `help:"Pull request number (optional, for tracking)" name:"pull-request"`
	JSON        bool     `help:"Output as JSON"`

	DropHiddenTables hiddenTableDropList `name:"drop-hidden-tables" help:"Drop these exact hidden MySQL tables once (comma-separated names beginning with _)"`
}

// Run executes the plan command.
func (cmd *PlanCmd) Run(g *Globals) error {
	if cmd.Target != "" && cmd.Environment == "" {
		errMsg := "--target names a rollout member of one environment. Pass -e with it"
		if cmd.JSON {
			return client.ExitWithJSON("invalid_request", errMsg)
		}
		return fmt.Errorf("%s", errMsg)
	}
	if len(cmd.Shards) > 0 && cmd.Environment == "" {
		errMsg := "--shard names shards of one environment's target. Pass -e with it"
		if cmd.JSON {
			return client.ExitWithJSON("invalid_request", errMsg)
		}
		return fmt.Errorf("%s", errMsg)
	}
	shards, err := normalizeShardNames(cmd.Shards)
	if err != nil {
		if cmd.JSON {
			return client.ExitWithJSON("invalid_request", err.Error())
		}
		return err
	}
	cmd.Shards = shards
	if err := refuseShardsOfPullRequest("plan", cmd.Environment, cmd.Shards, cmd.Repository, cmd.PullRequest); err != nil {
		if cmd.JSON {
			return client.ExitWithJSON("invalid_request", err.Error())
		}
		return err
	}

	// Load config from schema directory
	cfg, err := LoadCLIConfig(cmd.SchemaDir)
	if err != nil {
		if cmd.JSON {
			return client.ExitWithJSON("config_error", err.Error())
		}
		return err
	}

	fromProject, err := g.applyProjectProfile(cfg)
	if err != nil {
		if cmd.JSON {
			return client.ExitWithJSON("config_error", err.Error())
		}
		return err
	}
	if fromProject && !cmd.JSON {
		writeProjectProfile(os.Stdout, g.Profile)
	}

	ep, err := client.ResolveEndpointWithProfile(g.Endpoint, g.Profile)
	if err != nil {
		if cmd.JSON {
			return client.ExitWithJSON("config_error", err.Error())
		}
		return fmt.Errorf("resolve endpoint: %w", err)
	}
	if ep == "" {
		errMsg := fmt.Sprintf("no endpoint configured (run '%s configure' to set up a profile)", cliname.Name())
		if cmd.JSON {
			return client.ExitWithJSON("invalid_request", errMsg)
		}
		return fmt.Errorf("%s", errMsg)
	}

	// If environment is not specified, get all environments and plan for each
	var environments []string
	if cmd.Environment == "" {
		var envs []string
		err := withLoading("Loading environments...", !cmd.JSON, func() error {
			var loadErr error
			envs, loadErr = client.GetEnvironments(ep, cfg.Database)
			return loadErr
		})
		if err != nil {
			if cmd.JSON {
				return client.ExitWithPlanRefusalJSON(planErrorCode(err), err)
			}
			if outputPlanRequestError(cfg.Database, "", err) {
				return ErrSilent
			}
			return err
		}
		environments = envs
	} else {
		environments = []string{cmd.Environment}
	}

	// Collect results for all environments
	allResults := make(map[string]*apitypes.PlanResponse)
	ignoredByEnv := make(map[string][]string)
	for _, env := range environments {
		var result *apitypes.PlanResponse
		err := withLoading("Generating schema change plan...", !cmd.JSON, func() error {
			var planErr error
			result, ignoredByEnv[env], planErr = client.CallPlanAPIForTarget(ep, cfg.Database, cfg.Type, env, cfg.SchemaDir, cmd.Repository, cmd.PullRequest, cfg.PlanExclusions(), false, client.PlanNarrowing{Target: cmd.Target, Shards: cmd.Shards, DropHiddenTables: cmd.DropHiddenTables}, true)
			return planErr
		})
		if err != nil {
			if cmd.JSON {
				return client.ExitWithPlanRefusalJSON(planErrorCode(err), err)
			}
			if outputPlanRequestError(cfg.Database, env, err) {
				return ErrSilent
			}
			return err
		}
		allResults[env] = result
	}

	if cmd.JSON {
		if err := writeJSON(allResults); err != nil {
			return err
		}
		return reportedInJSONResponse(firstPlanRefusal(allResults))
	}

	// Disclose ignore_namespaces once per distinct resolution: entries resolve
	// from config alone and differ between environments only when they use
	// {env} or $ENV, so several environments usually share one notice.
	disclosed := make(map[string]bool)
	for _, env := range environments {
		excluded, unmatched := ignoreNamespacesDisclosure(cfg.IgnoreNamespaces, env, ignoredByEnv[env], allResults[env])
		key := strings.Join(excluded, ",") + "|" + strings.Join(unmatched, ",")
		if disclosed[key] {
			continue
		}
		disclosed[key] = true
		templates.WriteIgnoredNamespaces(excluded, unmatched)
	}

	// Human-readable output for all environments
	outputMultiEnvPlanResult(allResults, cfg.Database, cfg.SchemaDir)
	if cmd.Target != "" || len(cmd.Shards) > 0 {
		writeNarrowedTo(allResults[cmd.Environment])
	}
	return planRefusalExit(allResults)
}

// planRefusalExit returns the error that fails the command when any
// environment's plan is one apply refuses whatever its flags, and nil
// otherwise. Those are the plans apply rejects before it prompts or locks:
// a plan that reported errors, a rollout with members that need attention,
// and a plan carrying a blocked change. Refusals an operator can lift with a
// flag or a narrowed apply, such as unsafe changes or members apply runs
// under their own plans, leave the exit status alone. The plan output has
// already said what the refusal is, so the error is silent: only the exit
// status is left to report, and stdout stays the plan alone.
func planRefusalExit(results map[string]*apitypes.PlanResponse) error {
	if err := firstPlanRefusal(results); err != nil {
		return fmt.Errorf("%w: %w", err, ErrSilent)
	}
	return nil
}

// firstPlanRefusal names the first environment, in name order, whose plan apply
// refuses whatever its flags, and nil when there is none. A --json plan
// returns it as already reported in the response, so main still writes its
// sentence on stderr for the person at the terminal.
func firstPlanRefusal(results map[string]*apitypes.PlanResponse) error {
	for _, env := range slices.Sorted(maps.Keys(results)) {
		if refusal := planRefusal(results[env]); refusal != "" {
			return fmt.Errorf("plan for environment %s %s", env, refusal)
		}
	}
	return nil
}

// planRefusal names why apply would refuse the plan, or returns "" when it
// would not. The order follows apply's own checks, so the reason named is the
// one apply would give first.
func planRefusal(plan *apitypes.PlanResponse) string {
	if plan == nil {
		return ""
	}
	if len(plan.Errors) > 0 {
		return "has errors"
	}
	if rollout := plan.WholeRollout(); rollout != nil && len(rollout.Attention) > 0 {
		return "has rollout members that need attention"
	}
	if plan.HasBlockedChanges() {
		return "has a blocked change"
	}
	return ""
}

// planErrorCode is the code `plan --json` reports for a failed plan request:
// the API's own error code when it sent one, so a script can tell a refusal
// of the schema files from a server fault, and "api_error" otherwise.
func planErrorCode(err error) string {
	var apiErr *client.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode != "" {
		return apiErr.ErrorCode
	}
	return "api_error"
}

func outputPlanRequestError(database, environment string, err error) bool {
	var apiErr *client.APIError
	var connectionErr *client.ConnectionError
	if !errors.As(err, &apiErr) && !errors.As(err, &connectionErr) {
		return false
	}

	fmt.Printf("%sPlan failed%s\n", templates.ANSIRed(), templates.ANSIReset())
	fmt.Printf("  Database: %s\n", database)
	if environment != "" {
		fmt.Printf("  Environment: %s\n", ui.TerminalSafeLine(environment))
	}
	if apiErr != nil {
		// A refusal of the schema files is answered by the remedy its text
		// names, so the HTTP status, which reads as a server fault to retry,
		// is left out.
		if apiErr.ErrorCode != apitypes.ErrCodeSchemaRefused {
			fmt.Printf("  API status: HTTP %d\n", apiErr.Status)
		}
		if apiErr.ErrorCode != "" {
			fmt.Printf("  Error code: %s\n", ui.TerminalSafeLine(apiErr.ErrorCode))
		}
	}
	fmt.Printf("  Error: %s\n", err.Error())
	return true
}

// ignoreNamespacesDisclosure returns, in name order, the namespaces
// ignore_namespaces kept out of env's plan, and the configured entries that
// excluded nothing. A namespace is excluded when the entry removed its schema
// directory, or when the plan names it as managed on a target and still
// holding a table there. An entry for a retired namespace whose directory is
// gone removes no directory, yet it is what keeps that namespace's live tables
// out of the unmanaged namespace notice, so the namespace is listed as
// excluded and the entry is not reported as excluding nothing.
func ignoreNamespacesDisclosure(configured []string, env string, ignored []string, plan *apitypes.PlanResponse) (excluded, unmatched []string) {
	excluded = presentation.ExcludedNamespaces(ignored, plan.ExcludedManagedNamespaces())
	return excluded, schema.UnmatchedIgnoreEntries(configured, env, excluded)
}

// outputMultiEnvPlanResult prints plan results for multiple environments.
// If all environments have the same plan, it deduplicates and shows once.
func outputMultiEnvPlanResult(results map[string]*apitypes.PlanResponse, database, schemaDir string) {
	// Sort environments: staging first, production second, then alphabetically
	envOrder := make([]string, 0, len(results))
	for env := range results {
		envOrder = append(envOrder, env)
	}
	sortEnvironments(envOrder)
	results = withUnmatchedDropTablesInEveryPlan(results, envOrder)

	// The first configured environment, in that order, names the engine.
	var engine string
	for _, env := range envOrder {
		if result := results[env]; result != nil {
			engine = result.Engine
			break
		}
	}

	isMySQL := !state.IsPlanetScaleEngine(engine)

	// Check which environments have changes
	stagingResult := results["staging"]
	productionResult := results["production"]
	stagingHasChanges := hasResultChanges(stagingResult)
	productionHasChanges := hasResultChanges(productionResult)

	// Check if every environment's section would render the same as staging's,
	// so the combined section below never stands in for one that reads
	// differently.
	bothConfigured := stagingResult != nil && productionResult != nil
	plansIdentical := bothConfigured && stagingHasChanges && productionHasChanges &&
		len(stagingResult.HiddenTableDrops) == 0 && everyPlanMatches(results, stagingResult)

	// Header box (title + database only, environment shown below)
	templates.WritePlanHeader(templates.PlanHeaderData{
		Engine:     engine,
		Database:   database,
		SchemaName: filepath.Base(schemaDir),
		IsMySQL:    isMySQL,
	})

	switch {
	case len(envOrder) == 1:
		// Single environment
		templates.WriteEnvironmentHeader(envOrder[0])
		writeEnvPlan(results[envOrder[0]], envOrder[0])
		writePlanRunningApply(envOrder[0], results[envOrder[0]], false)
		writePlanFreezes(envOrder[0], results[envOrder[0]])
	case plansIdentical:
		// Same plan across all environments. The freezes differ by
		// environment, so each one's are written under the combined plan.
		var titled []string
		for _, env := range envOrder {
			titled = append(titled, cases.Title(language.English).String(ui.TerminalSafeLine(env)))
		}
		fmt.Printf("  %s%s%s\n\n", templates.ANSIBold(), strings.Join(titled, " & "), templates.ANSIReset())
		// The combined plan belongs to no one environment, so it names none,
		// as the PR comment's combined plan does: a namespace resolved from a
		// templated directory differs per environment and would not leave the
		// plans identical.
		writeEnvPlan(stagingResult, "")
		for _, env := range envOrder {
			writePlanRunningApply(env, results[env], true)
			writePlanFreezes(env, results[env])
		}
	default:
		// Different plans — per-env sections
		for _, env := range envOrder {
			templates.WriteEnvironmentHeader(env)
			writeEnvPlan(results[env], env)
			writePlanRunningApply(env, results[env], true)
			writePlanFreezes(env, results[env])
		}
	}
}

// writePlanRunningApply writes, below the plan, the apply that holds
// environment's database. A plan with no changes offers no apply, so it names
// none, as the PR plan comment does. A plan that shows several environments
// names the environment, as that comment does.
func writePlanRunningApply(environment string, result *apitypes.PlanResponse, namesEnvironment bool) {
	if result == nil || !hasResultChanges(result) {
		return
	}
	templates.WriteRunningApplyNotice(result.RunningApply, environment, namesEnvironment)
}

// writePlanFreezes writes the freezes that cover environment's change, so the
// operator learns before applying that a freeze refuses the apply now, or will
// once it starts. A plan with no changes, or one apply refuses whatever its
// flags (planRefusal), offers no apply, so it names none: an override would
// not get it through. The PR plan comment withholds its notice by the same
// rule.
func writePlanFreezes(environment string, result *apitypes.PlanResponse) {
	if result == nil || !hasResultChanges(result) || planRefusal(result) != "" {
		return
	}
	templates.WritePlanFreezes(environment, result.Freezes)
}

// withUnmatchedDropTablesInEveryPlan copies results with each one's unmatched
// drop_tables entries narrowed to those every configured environment's plan
// reports, so no section tells the reader to remove an entry another
// environment still drops a table for, the same narrowing the PR comment
// applies (see presentation.UnmatchedDropTablesInEveryPlan).
func withUnmatchedDropTablesInEveryPlan(results map[string]*apitypes.PlanResponse, envOrder []string) map[string]*apitypes.PlanResponse {
	var lists [][]string
	for _, env := range envOrder {
		if result := results[env]; result != nil {
			lists = append(lists, shownUnmatchedDropTables(result))
		}
	}
	common := presentation.UnmatchedDropTablesInEveryPlan(lists)
	narrowed := make(map[string]*apitypes.PlanResponse, len(results))
	for env, result := range results {
		if result == nil {
			narrowed[env] = nil
			continue
		}
		copied := *result
		copied.UnmatchedDropTables = common
		// A rollout's section reads its own list, so it is narrowed too, on
		// a copy that leaves the caller's response untouched.
		if rollout := result.WholeRollout(); rollout != nil {
			rolloutCopy := *rollout
			rolloutCopy.UnmatchedDropTables = common
			copied.Rollout = &rolloutCopy
		}
		narrowed[env] = &copied
	}
	return narrowed
}

// writeEnvPlan writes the plan for a single environment result.
func writeEnvPlan(result *apitypes.PlanResponse, environment string) {
	if result == nil {
		fmt.Println("(not configured)")
		fmt.Println()
		return
	}
	writePlanBody(result, environment, false)
}

// writePlanBody writes the plan body (errors, changes, unsafe warnings, lint, summary).
// Used by both writeEnvPlan (plan command) and OutputPlanResult (apply command).
// When isApply is true, the ⚠️ unsafe warning is skipped (apply shows its own 🚨 warning).
func writePlanBody(result *apitypes.PlanResponse, environment string, isApply bool) {
	// Check for errors
	if len(result.Errors) > 0 {
		templates.WriteErrors(result.Errors)
		// Beside a primary plan that reported errors no other rollout member is
		// planned, and the rollout says so, so the errors are not read as the
		// whole rollout's verdict.
		if rollout := result.WholeRollout(); rollout != nil {
			templates.WriteRolloutAttention(templates.RolloutNoun(rollout), rollout.Attention)
		}
		return
	}
	if result.WholeRollout() != nil {
		writeRolloutPlanBody(result, environment, isApply)
		return
	}
	writeChangesBody(result, environment, isApply)
}

// writeRolloutPlanBody writes the plan of every member of a rollout the way
// the PR comment does: the members that need attention first, then one
// heading per distinct plan naming the members that run it, with that plan's
// changes under it. Groups with work lead; a group already at the desired
// schema says so in one line in place of DDL. Lint results, table sizes, the
// plan summary, and exempt tables are written once, after every group: lint
// and exempt tables describe the schema files and the primary's live schema,
// the sizes say how big each table the rollout copies, rebuilds, or scans is
// across every member that changes it, which no one group can, and the
// summary counts what the whole rollout runs and on how many members, so the
// output closes on one summary as a single plan's does. Sizes sit directly
// above the summary, where the PR comment places them.
func writeRolloutPlanBody(result *apitypes.PlanResponse, environment string, isApply bool) {
	rollout := result.WholeRollout()
	noun := templates.RolloutNoun(rollout)
	templates.WriteRolloutAttention(noun, rollout.Attention)
	// plans, work, and rollout.Groups are index-parallel. A rollout with no
	// groups has no plan of its own to render, so the response's own changes,
	// which are the primary's, are never read as the rollout's.
	var plans []*apitypes.PlanResponse
	if len(rollout.Groups) > 0 {
		plans = result.MemberPlans()
	}
	work := make([]planWork, len(plans))
	for i, plan := range plans {
		work[i] = collectPlanWork(plan)
	}
	order := make([]int, len(rollout.Groups))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return compareWorkFirst(!work[a].empty(), !work[b].empty())
	})
	// A rollout known to have no work anywhere closes on the one no-changes
	// line a single plan does, so its groups carry no line of their own. A
	// member that needs attention has unknown work, never none (MG-12), so
	// while one does the rollout gets no such verdict and each settled group
	// says so under its own heading instead.
	settled := len(work) > 0 && !slices.ContainsFunc(work, func(w planWork) bool { return !w.empty() }) && len(rollout.Attention) == 0
	rolloutWork, sectioned := writeRolloutSections(rollout, plans, work, isApply)
	order = groupsToList(order, work, sectioned)
	for _, i := range order {
		group := rollout.Groups[i]
		members := group.Members
		if len(group.MemberNamespaces) > 0 {
			plans[i] = planUnderEachMembersSchema(plans[i])
			members = membersWithSchemas(group.Members, group.MemberNamespaces)
		}
		opensOnHeader := !work[i].empty() && opensOnNamespaceHeader(plans[i], work[i])
		fmt.Print(templates.FormatRolloutGroupHeading(noun, members, rollout.Members, opensOnHeader))
		if work[i].empty() {
			if !settled {
				templates.WriteRolloutGroupNoChanges()
			}
			continue
		}
		writeChangeDetail(plans[i], work[i], isApply, disclosureTargets{})
		// Under its group's heading, a blocked change names the members it
		// is refused on.
		templates.WriteBlockedChanges(templates.BlockedChangeNotices(plans[i]), presentation.BlockedChangesHeading, "")
		rolloutWork = append(rolloutWork, work[i])
	}
	if lint := rolloutLint(result); len(lint) > 0 {
		templates.WriteRolloutLintViolations(lint, noun, rollout.Members, lintNamespaceScope(result, lint))
	}
	writePlanGuidance(result, isApply)
	// The summary counts what the rollout runs the way the PR comment does,
	// each table once however many groups change it. The group headings
	// already say which members run what.
	switch {
	case len(rolloutWork) > 0:
		total := combinePlanWork(rolloutWork)
		fmt.Print(templates.FormatRolloutTableSizes(noun, rollout.TableSizes))
		templates.WritePlanSummaryWithKeyspaceUpdates(total.changes, total.vschemaChanges, total.finalizes, total.withoutStatement)
	case settled:
		templates.WriteNoChanges()
	}
	templates.WriteExemptTables(result.ExemptTables, environment)
	writeUnmatchedDropTables(result)
	// A rollout reports no rollback blockers: rollback is refused for an
	// environment with more than one target whatever each member saved, so
	// naming tables as the reason would point the reader at the wrong cause.
}

// planUnderEachMembersSchema is a group's plan as it reads when its members
// each run it under a schema of their own. The plan names its first member's
// schema, which is not every member's, so it renders without a schema header,
// as a plan of the one schema named for its database does: the heading names
// each member's own, which is the database that member holds.
func planUnderEachMembersSchema(plan *apitypes.PlanResponse) *apitypes.PlanResponse {
	if len(plan.Changes) != 1 {
		return plan
	}
	under := *plan
	under.Database = plan.Changes[0].Namespace
	return &under
}

// membersWithSchemas names each member beside the schema it runs its group's
// plan under.
func membersWithSchemas(members, namespaces []string) []string {
	named := make([]string, len(members))
	for i, member := range members {
		named[i] = fmt.Sprintf("%s (%s)", member, namespaces[i])
	}
	return named
}

// rolloutLint is the advisory lint a rollout's plan lists. Members planned
// against their own live schemas each raise their own findings, so the
// rollout's merged findings are listed, naming the members that raised a
// finding only some did, as the PR comment lists them. A mirrored rollout runs
// the primary's plan everywhere, so its findings are the primary's.
func rolloutLint(result *apitypes.PlanResponse) []apitypes.LintViolationResponse {
	rollout := result.WholeRollout()
	if !rollout.Independent || len(rollout.LintResults) == 0 {
		return result.LintNonErrors()
	}
	lint := make([]apitypes.LintViolationResponse, 0, len(rollout.LintResults))
	for _, v := range rollout.LintResults {
		lint = append(lint, *v)
	}
	return lint
}

// lintNamespaceScope is how a plan's lint findings name the namespaces they
// hold in: the plan's word for its namespaces and how many they can be raised
// in, when each finding's line should name the namespaces it holds in,
// by the PR comment's rule: when the plan, or one rollout group's plan, has
// work in more than one namespace, or one target raised findings in more than
// one. It counts every namespace with work, every namespace a rollout group's
// members hold the database under, and every namespace a finding names. A
// zero scope otherwise: a plan whose targets each run it in a namespace of
// their own names the targets a finding holds on instead.
func lintNamespaceScope(result *apitypes.PlanResponse, lint []apitypes.LintViolationResponse) presentation.NamespaceScope {
	namespaces := make(map[string]bool)
	several := presentation.CountNamespacesWithWork(namespaceWork(result.Changes, result.Shards), namespaces)
	if rollout := result.WholeRollout(); rollout != nil && rollout.Independent {
		for _, g := range rollout.Groups {
			several = presentation.CountNamespacesWithWork(namespaceWork(g.Changes, g.Shards), namespaces) || several
			addNamespaces(namespaces, g.MemberNamespaces)
		}
		// The server pairs each finding with the member that raised it, which
		// the merged findings below no longer do. An older server leaves the
		// flag unset, and the findings still show a member that raised one
		// finding in several namespaces.
		several = rollout.LintInSeveralNamespaces || several
		several = countLintNamespaces(lint, rollout.Members, namespaces) || several
	} else {
		several = countLintNamespaces(lint, 1, namespaces) || several || lintNamespaces(lint) > 1
	}
	if !several {
		return presentation.NamespaceScope{}
	}
	return presentation.NamespaceScope{Noun: presentation.NamespaceNounFor(result.DatabaseType), Total: len(namespaces)}
}

// countLintNamespaces adds to namespaces each namespace a finding holds in,
// and reports whether one finding holds in more namespaces than targets
// raised it, so some target raised it in more than one. members is how many
// targets raised a finding that names none.
func countLintNamespaces(lint []apitypes.LintViolationResponse, members int, namespaces map[string]bool) bool {
	several := false
	for _, w := range lint {
		held := lintHeldIn(w)
		several = several || len(held) > lintRaiserCount(w, members)
		for _, ns := range held {
			namespaces[ns] = true
		}
	}
	return several
}

// namespaceWork is what a plan runs in each namespace: its table changes,
// those on its shards, a VSchema change it shows, and a finalize, as the PR
// comment reads them.
func namespaceWork(changes []*apitypes.SchemaChangeResponse, shards []*apitypes.ShardPlanResponse) []presentation.NamespaceWork {
	var work []presentation.NamespaceWork
	for _, sc := range changes {
		if sc == nil {
			continue
		}
		work = append(work, presentation.NamespaceWork{
			Namespace:     sc.Namespace,
			DDL:           len(sc.TableChanges) > 0,
			VSchemaChange: sc.ShowsVSchemaChange(),
			Finalize:      sc.NeedsFinalizer(),
		})
	}
	for _, sp := range shards {
		if sp != nil {
			work = append(work, presentation.NamespaceWork{Namespace: sp.Namespace, DDL: len(sp.Changes) > 0})
		}
	}
	return work
}

// addNamespaces adds each named namespace to the set.
func addNamespaces(set map[string]bool, namespaces []string) {
	for _, ns := range namespaces {
		if ns != "" {
			set[ns] = true
		}
	}
}

// lintHeldIn is the namespaces a finding holds in: those the server folded
// into it, or the one it was raised in.
func lintHeldIn(w apitypes.LintViolationResponse) []string {
	if len(w.Namespaces) == 0 && w.Namespace != "" {
		return []string{w.Namespace}
	}
	return w.Namespaces
}

// lintRaiserCount is how many targets raised a finding: those it names, or
// every member when it names none.
func lintRaiserCount(w apitypes.LintViolationResponse, members int) int {
	if len(w.Targets) > 0 {
		return len(w.Targets)
	}
	return members
}

// lintNamespaces counts the namespaces findings were raised in.
func lintNamespaces(lint []apitypes.LintViolationResponse) int {
	seen := make(map[string]bool)
	for _, w := range lint {
		if w.Namespace != "" {
			seen[w.Namespace] = true
		}
	}
	return len(seen)
}

// shownUnmatchedDropTables is the unmatched drop_tables entries the plan
// reports. A rollout plan reports the entries no member matched, as the PR
// comment does: the top-level list describes the primary target alone, while
// every other member is planned with the same list and can drop a table it
// still has, so a line saying the entry drops nothing could sit beside that
// member's DROP and tell the reader to remove the entry the drop depends on.
func shownUnmatchedDropTables(result *apitypes.PlanResponse) []string {
	if rollout := result.WholeRollout(); rollout != nil {
		return rollout.UnmatchedDropTables
	}
	return result.UnmatchedDropTables
}

// writeUnmatchedDropTables writes the plan's unmatched drop_tables lines. A
// rollout plan's lines say no target has the table, since its entries are the
// ones no member matched.
func writeUnmatchedDropTables(result *apitypes.PlanResponse) {
	templates.WriteUnmatchedDropTables(shownUnmatchedDropTables(result), result.WholeRollout() != nil)
	for _, line := range presentation.HiddenTableDropLines(result.HiddenTableDrops, func(value string) string {
		return fmt.Sprintf("%q", value)
	}) {
		fmt.Println(line)
	}
}

// rendersNamespaceChanges reports whether the plan has DDL, a VSchema change,
// or a finalize to write under its namespaces.
func (w planWork) rendersNamespaceChanges() bool {
	return len(w.allChanges) > 0 || len(w.vschemaChanges) > 0 || len(w.finalizeOnly) > 0
}

// namespaces returns every namespace the plan writes changes under: its DDL,
// its VSchema changes, and its finalizes, sorted.
func (w planWork) namespaces() []string {
	set := make(map[string]bool)
	for ns := range w.namespaceMap {
		set[ns] = true
	}
	for _, vc := range w.vschemaChanges {
		set[vc.Keyspace] = true
	}
	for ns := range w.finalizeOnly {
		set[ns] = true
	}
	return slices.Sorted(maps.Keys(set))
}

// opensOnNamespaceHeader reports whether writeChangeDetail opens the plan on a
// namespace header, which writes its own blank line above itself.
func opensOnNamespaceHeader(result *apitypes.PlanResponse, w planWork) bool {
	if !w.rendersNamespaceChanges() {
		return false
	}
	isMySQL := !state.IsPlanetScaleEngine(result.Engine)
	return !templates.OmitsNamespaceHeader(w.namespaces(), isMySQL, result.Database)
}

// compareWorkFirst orders a plan with work ahead of one without.
func compareWorkFirst(aHasWork, bHasWork bool) int {
	switch {
	case aHasWork == bHasWork:
		return 0
	case aHasWork:
		return -1
	default:
		return 1
	}
}

// planWork is what one plan runs, gathered once so its DDL block and its
// summary are built from the same set.
type planWork struct {
	// renderedTables counts the plan's rendered table changes, internal
	// Spirit tables included, so a plan made only of those still has work.
	renderedTables int
	// namespaceMap holds the DDL changes shown, grouped by namespace.
	namespaceMap map[string][]templates.DDLChange
	// allChanges flattens namespaceMap for the summary.
	allChanges []templates.DDLChange
	// vschemaChanges holds the VSchema diffs, one per keyspace.
	vschemaChanges []templates.VSchemaChange
	// finalize holds the namespaces the engine asked to finalize, and
	// finalizeOnly those of them with no VSchema change to show: a finalize
	// is work the apply runs, so a plan made only of finalizes must not read
	// as "no changes".
	finalize     map[string]bool
	finalizeOnly map[string]bool
	// refused counts the plan's blocked changes. A schema file the engine
	// could not plan as written is a blocked change with no statement, so a
	// plan made only of those runs nothing yet must not read as "no changes".
	refused int
	// withoutStatement counts the blocked changes that carry no statement,
	// keyed by namespace and table, so the summary counts each as a refused
	// change, as Cannot apply does.
	withoutStatement map[[2]string]int
}

// collectPlanWork gathers what result runs. For a sharded plan the tables are
// every distinct per-shard statement, the same set the PR comment counts.
func collectPlanWork(result *apitypes.PlanResponse) planWork {
	w := planWork{
		namespaceMap: make(map[string][]templates.DDLChange),
		finalize:     map[string]bool{},
		finalizeOnly: map[string]bool{},
	}
	for _, sc := range result.Changes {
		if sc.NeedsFinalizer() {
			w.finalize[renderedNamespace(sc.Namespace, result.Database)] = true
		}
		if sc.ShowsVSchemaChange() {
			w.vschemaChanges = append(w.vschemaChanges, templates.VSchemaChange{
				Keyspace: sc.Namespace,
				Diff:     sc.Metadata[apitypes.VSchemaDiffMetadataKey],
			})
		} else if sc.NeedsFinalizer() {
			w.finalizeOnly[renderedNamespace(sc.Namespace, result.Database)] = true
		}
	}
	tables := result.RenderedTables()
	w.renderedTables = len(tables)
	refused := refusedStatements(result)
	blocked := result.BlockedChanges()
	w.refused = len(blocked)
	for _, bc := range blocked {
		if bc.WithoutStatement > 0 {
			if w.withoutStatement == nil {
				w.withoutStatement = make(map[[2]string]int)
			}
			w.withoutStatement[[2]string{bc.Namespace, bc.TableName}] += bc.WithoutStatement
		}
	}
	// Collect DDL changes, grouped by namespace
	dialect := schema.DialectForDatabaseType(result.DatabaseType)
	for _, tbl := range tables {
		ns := renderedNamespace(tbl.Namespace, result.Database)
		w.namespaceMap[ns] = append(w.namespaceMap[ns], templates.DDLChange{
			ChangeType:  tbl.ChangeType,
			Namespace:   ns,
			TableName:   tbl.TableName,
			DDL:         tbl.DDL,
			CatalogOnly: tbl.LabeledCatalogOnly(),
			Notes:       tbl.Notes,
			Refused:     refused[[2]string{ns, tbl.DDL}],
			Dialect:     dialect,
		})
	}
	for _, c := range w.namespaceMap {
		w.allChanges = append(w.allChanges, c...)
	}
	return w
}

// refusedWithoutStatement is how many refused changes carry no statement.
func (w planWork) refusedWithoutStatement() int {
	n := 0
	for _, count := range w.withoutStatement {
		n += count
	}
	return n
}

// refusedStatements keys each statement an engine refuses by its rendered
// namespace and DDL, from the namespace view and from every shard. A
// statement one shard refuses keeps the apply from running, so the summary
// counts it as refused even where another shard's copy of it was the one
// rendered, as the PR comment does.
func refusedStatements(result *apitypes.PlanResponse) map[[2]string]bool {
	refused := make(map[[2]string]bool)
	mark := func(t *apitypes.TableChangeResponse, namespace string) {
		if t.EngineBlocked() && t.DDL != "" {
			refused[[2]string{renderedNamespace(namespace, result.Database), t.DDL}] = true
		}
	}
	for _, sc := range result.Changes {
		if sc == nil {
			continue
		}
		for _, t := range sc.TableChanges {
			if t != nil {
				mark(t, t.Namespace)
			}
		}
	}
	for _, sp := range result.Shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			if t == nil {
				continue
			}
			namespace := t.Namespace
			if namespace == "" {
				namespace = sp.Namespace
			}
			mark(t, namespace)
		}
	}
	return refused
}

// empty reports whether the plan has nothing to show: no DDL, no VSchema
// change, no finalize, and no change the engine refuses.
func (w planWork) empty() bool {
	return w.renderedTables == 0 && len(w.vschemaChanges) == 0 && len(w.finalizeOnly) == 0 && w.refused == 0
}

// finalizes counts the namespaces whose only work is a finalize. A namespace
// with DDL finalizes as part of that work, so it is not counted.
func (w planWork) finalizes() int {
	n := 0
	for ns := range w.finalizeOnly {
		if len(w.namespaceMap[ns]) == 0 {
			n++
		}
	}
	return n
}

// planSummary is what a rollout's one plan summary counts across its groups.
type planSummary struct {
	changes        []templates.DDLChange
	vschemaChanges []templates.VSchemaChange
	// finalizes counts the namespaces whose only work, on some group, is a
	// finalize.
	finalizes int
	// withoutStatement counts the refused changes that carry no statement,
	// each table at the most any one group refuses of it.
	withoutStatement int
}

// combinePlanWork merges the work of a rollout's groups into what the summary
// counts, as the PR comment summarizes target plans together: a statement run
// by several groups is counted once, as is a keyspace's VSchema change, and a
// namespace whose only work is a finalize on some members is counted as a
// finalize even where another group also runs DDL in it.
func combinePlanWork(groups []planWork) planSummary {
	var combined planSummary
	seenStatements := make(map[[2]string]int)
	seenVSchema := make(map[string]bool)
	finalizeOnly := make(map[string]bool)
	withoutStatement := make(map[[2]string]int)
	for _, g := range groups {
		for key, n := range g.withoutStatement {
			withoutStatement[key] = max(withoutStatement[key], n)
		}
		for _, c := range g.allChanges {
			key := [2]string{c.Namespace, c.DDL}
			// A statement one group refuses keeps the rollout from applying,
			// whichever group's copy of it the summary counts.
			if at, seen := seenStatements[key]; seen {
				combined.changes[at].Refused = combined.changes[at].Refused || c.Refused
				continue
			}
			seenStatements[key] = len(combined.changes)
			combined.changes = append(combined.changes, c)
		}
		for _, vc := range g.vschemaChanges {
			if seenVSchema[vc.Keyspace] {
				continue
			}
			seenVSchema[vc.Keyspace] = true
			combined.vschemaChanges = append(combined.vschemaChanges, vc)
		}
		for ns := range g.finalizeOnly {
			if len(g.namespaceMap[ns]) == 0 {
				finalizeOnly[ns] = true
			}
		}
	}
	combined.finalizes = len(finalizeOnly)
	for _, n := range withoutStatement {
		combined.withoutStatement += n
	}
	return combined
}

// writeChangesBody writes one plan's changes, unsafe warnings, lint, and
// summary.
func writeChangesBody(result *apitypes.PlanResponse, environment string, isApply bool) {
	// The lint findings and the exempt-table disclosure render on both
	// branches: a clean result is exactly where a reader needs to tell an
	// exempted live table from one the plan simply found declared.
	w := collectPlanWork(result)
	if w.empty() {
		templates.WriteNoChanges()
		// A plan with nothing to run can still carry a finding, such as an
		// enum label the file dropped that stays on the type.
		if lint := result.LintNonErrors(); len(lint) > 0 {
			templates.WriteLintViolations(lint, lintNamespaceScope(result, lint))
		}
		templates.WriteExemptTables(result.ExemptTables, environment)
		writeUnmatchedDropTables(result)
		return
	}
	writeChangeDetail(result, w, isApply, disclosureTargets{})

	// Show advisory (non-error) lint violations
	lintViolations := result.LintNonErrors()
	if len(lintViolations) > 0 {
		templates.WriteLintViolations(lintViolations, lintNamespaceScope(result, lintViolations))
	}
	writePlanGuidance(result, isApply)

	// The summary counts what the DDL block above shows.
	finalizes := w.finalizes()
	switch {
	case len(w.vschemaChanges) > 0 || finalizes > 0:
		templates.WritePlanSummaryWithKeyspaceUpdates(w.allChanges, w.vschemaChanges, finalizes, w.refusedWithoutStatement())
	default:
		templates.WritePlanSummaryRefusing(w.allChanges, w.refusedWithoutStatement())
	}
	templates.WriteExemptTables(result.ExemptTables, environment)
	writeUnmatchedDropTables(result)
	blocked := templates.BlockedChangeNotices(result)
	templates.WriteRollbackBlockers(result.Changes, len(blocked) == 0)
	// The plan closes on its verdict: a blocked change is refused whatever
	// the apply's flags, so the last thing read is that it cannot apply and
	// why, in plan and in apply's preview before its refusal.
	templates.WriteBlockedChanges(blocked, presentation.BlockedChangesHeading, "")
}

// writePlanGuidance links the guides for the lint findings the output shows.
// Apply prints unsafe findings separately; link only findings shown here.
func writePlanGuidance(result *apitypes.PlanResponse, isApply bool) {
	var guidanceRules []string
	for _, finding := range result.LintResults {
		if finding != nil && (!isApply || finding.Severity != "error") {
			guidanceRules = append(guidanceRules, finding.Linter)
		}
	}
	templates.WriteRelatedGuidance(guidanceRules, result.DatabaseType == "mysql")
}

// writeChangeDetail writes one plan's DDL and VSchema changes grouped by
// namespace, then its direct-execution and unsafe-change disclosures. It
// writes no summary, so a rollout can close every group's detail with one.
func writeChangeDetail(result *apitypes.PlanResponse, w planWork, isApply bool, on disclosureTargets) {
	// Build VSchema diff map by keyspace for merging into namespace changes
	vsDiffByKS := make(map[string]string)
	for _, vc := range w.vschemaChanges {
		vsDiffByKS[vc.Keyspace] = vc.Diff
	}

	// Render DDL + VSchema changes grouped by namespace/keyspace
	isVitess := state.IsPlanetScaleEngine(result.Engine)
	if w.rendersNamespaceChanges() {
		var nsChanges []templates.NamespaceChange
		for _, ns := range w.namespaces() {
			nc := templates.NamespaceChange{
				Namespace: ns,
				Changes:   w.namespaceMap[ns],
				Finalize:  w.finalize[ns],
			}
			if diff, ok := vsDiffByKS[ns]; ok {
				nc.VSchemaChanged = true
				nc.VSchemaDiff = diff
			}
			nsChanges = append(nsChanges, nc)
		}
		templates.WriteNamespaceChanges(nsChanges, !isVitess, result.Database, schema.DialectForDatabaseType(result.DatabaseType))
	}

	// A direct-execution change runs as native DDL rather than an online copy,
	// so it is disclosed under the plan that runs it, with the reason the policy
	// routed it there and the docs that say what it does to the table.
	templates.WriteDirectChangeNotice(on.name(directChangeNotices(result), on.direct))

	// Check for unsafe changes and show with ⚠️ (attention — the changes await consent)
	// Skip in apply context — apply shows its own 🚨 warning via WriteUnsafeWarningAllowed.
	// A refused change is listed once, as refused, so it is left out here.
	unsafeChanges := on.name(result.DisclosedUnsafeChanges(), on.unsafe)
	if len(unsafeChanges) > 0 && !isApply {
		templates.WriteUnsafeChangesWarning(unsafeChanges)
	}
}

// writeRolloutSections lists the statements of a rollout whose groups share
// them once each, under the members that run them, as the PR comment does,
// and reports whether it did, with the work it listed. A rollout the
// sections cannot list keeps every group.
func writeRolloutSections(rollout *apitypes.PlanRolloutResponse, plans []*apitypes.PlanResponse, work []planWork, isApply bool) ([]planWork, bool) {
	noun := templates.RolloutNoun(rollout)
	sections, sectioned := rolloutStatementSections(noun, rollout, plans, work)
	if !sectioned {
		return nil, false
	}
	for _, sec := range sections {
		fmt.Print(templates.FormatRolloutGroupHeading(noun, sec.members, rollout.Members, opensOnNamespaceHeader(sec.plan, sec.work)))
		writeChangeDetail(sec.plan, sec.work, isApply, sec.on)
	}
	var listed []planWork
	for _, w := range work {
		if !w.empty() {
			listed = append(listed, w)
		}
	}
	return listed, true
}

// groupsToList is the groups, from order, still to list under their own
// headings: every group, or once the sections listed the changes, those with
// none, which still say so under their own headings.
func groupsToList(order []int, work []planWork, sectioned bool) []int {
	if !sectioned {
		return order
	}
	return slices.DeleteFunc(order, func(i int) bool { return !work[i].empty() })
}

// directChangeNotices lists the plan's direct-execution changes one per
// namespace, table and reason, so a statement that runs the same way on every
// shard of a namespace is named once, and the same table run directly in two
// namespaces is named in each. When the notices span more than one namespace,
// each table is qualified with its namespace so the two entries read apart.
//
// A notice carries the DDL of the first statement that runs directly on its
// table. The engine plans one statement per table, and the direct execution
// policy decides it by the table's size, so a table's notice in one namespace
// stands for its only statement there.
func directChangeNotices(result *apitypes.PlanResponse) []templates.UnsafeChange {
	type notice struct {
		namespace string
		change    *apitypes.TableChangeResponse
	}
	var found []notice
	seen := make(map[[3]string]bool)
	namespaces := make(map[string]bool)
	// A plan that changes several namespaces names each notice's namespace,
	// even when only one of them runs anything directly, so the notice says
	// which namespace's table blocks writes.
	add := func(namespace string, tc *apitypes.TableChangeResponse) {
		ns := renderedNamespace(cmp.Or(namespace, tc.Namespace), result.Database)
		namespaces[ns] = true
		if !tc.DirectExecution() {
			return
		}
		key := [3]string{ns, tc.TableName, tc.ModeReason}
		if seen[key] {
			return
		}
		seen[key] = true
		found = append(found, notice{namespace: ns, change: tc})
	}
	for _, sc := range result.Changes {
		if sc == nil {
			continue
		}
		for _, tc := range sc.TableChanges {
			add(sc.Namespace, tc)
		}
	}
	for _, sp := range result.Shards {
		if sp == nil {
			continue
		}
		for _, tc := range sp.Changes {
			add(sp.Namespace, tc)
		}
	}
	notices := make([]templates.UnsafeChange, 0, len(found))
	for _, n := range found {
		table := n.change.TableName
		if len(namespaces) > 1 {
			table = n.namespace + "." + table
		}
		notices = append(notices, templates.UnsafeChange{Table: table, Reason: n.change.ModeReason, DDL: n.change.DDL, ChangeType: n.change.ChangeType})
	}
	return notices
}

// hasResultChanges returns true if the result has schema changes (DDL or
// VSchema) on any member of its rollout.
func hasResultChanges(result *apitypes.PlanResponse) bool {
	return result != nil && result.RolloutHasChanges()
}

// everyPlanMatches reports whether every environment's plan fingerprints the
// same as reference, which is what lets them render as one combined section.
// An environment with no plan is not a match: it renders as not configured.
// Nor is a rollout's plan, which names its members, so it never reads as
// another environment's plan.
func everyPlanMatches(results map[string]*apitypes.PlanResponse, reference *apitypes.PlanResponse) bool {
	want := planFingerprint(reference)
	for _, result := range results {
		if result == nil || result.WholeRollout() != nil || planFingerprint(result) != want {
			return false
		}
	}
	return true
}

// sortEnvironments sorts environments with staging first, production second, then alphabetically.
func sortEnvironments(envs []string) {
	priority := map[string]int{
		"staging":    0,
		"production": 1,
	}
	sort.Slice(envs, func(i, j int) bool {
		pi, oki := priority[envs[i]]
		pj, okj := priority[envs[j]]
		if !oki {
			pi = 100
		}
		if !okj {
			pj = 100
		}
		if pi != pj {
			return pi < pj
		}
		return envs[i] < envs[j]
	})
}

// planFingerprint creates a string fingerprint of a plan result for deduplication.
// Two plans fingerprint the same when their sections would read the same: the
// same statements under the same namespaces, the same VSchema updates and
// finalizes, the same unsafe findings, the same advisory lint, and the same
// exempt-table and unmatched drop_tables disclosures. The unsafe and lint
// verdicts are part of it because they come from each environment's live
// pre-state, not from the statement: an
// index made invisible in staging but not yet in production gives both the
// same DROP INDEX and only production a finding, and folding production under
// staging's clean section would hide it. Whatever writePlanBody renders has to
// be in here, or an environment that differs only in that detail folds away.
func planFingerprint(result *apitypes.PlanResponse) string {
	// Check for errors first
	if len(result.Errors) > 0 {
		return fmt.Sprintf("errors:%q", result.Errors)
	}

	var ddls []string
	for _, tbl := range result.RenderedTables() {
		// The catalog-only label and the notes render above the DDL, so two
		// environments that run the same DDL with different proofs or notes
		// render apart.
		ddls = append(ddls, fmt.Sprintf("%s:%s:%s:%t:%q:%s", renderedNamespace(tbl.Namespace, result.Database), tbl.ChangeType, tbl.TableName, tbl.LabeledCatalogOnly(), tbl.Notes, tbl.DDL))
	}
	namespacesWithDDL := map[string]bool{}
	for _, tbl := range result.RenderedTables() {
		namespacesWithDDL[renderedNamespace(tbl.Namespace, result.Database)] = true
	}
	// A finalize beside DDL or a VSchema change renders as that work alone, so
	// only a finalize that is its namespace's only work distinguishes one
	// plan's output from another.
	var vschemas, finalizes []string
	for _, sc := range result.Changes {
		if sc.ShowsVSchemaChange() {
			vschemas = append(vschemas, sc.Namespace+":"+sc.Metadata[apitypes.VSchemaDiffMetadataKey])
		}
		if sc.NeedsFinalizer() && !sc.ShowsVSchemaChange() && !namespacesWithDDL[renderedNamespace(sc.Namespace, result.Database)] {
			finalizes = append(finalizes, sc.Namespace)
		}
	}
	if len(ddls) == 0 && len(vschemas) == 0 && len(finalizes) == 0 && !result.HasBlockedChanges() {
		return "no-changes"
	}

	// An unsafe finding's line names the namespace it holds in, so two
	// environments whose findings hold in different namespaces render apart
	// even when the DDL and the findings read the same.
	var unsafeFindings []string
	for _, change := range result.UnsafeChanges() {
		unsafeFindings = append(unsafeFindings, fmt.Sprintf("%s:%d:%s:%s:%s", renderedNamespace(change.Namespace, result.Database), change.PlanNamespaces, change.Table, change.ChangeType, change.Reason))
	}
	// A refusal is part of what the plan's output says, so two plans that run
	// the same DDL but are refused differently render apart.
	var blocked []string
	for _, bc := range result.BlockedChanges() {
		blocked = append(blocked, fmt.Sprintf("%s:%s:%d:%s:%s:%d", bc.Table, bc.Reason, bc.Steps, strings.Join(bc.Shards, ","), strings.Join(bc.Statements, ";"), bc.Unrefused))
	}
	// A finding's line names the namespaces it holds in, counted against the
	// plan's scope, so two environments whose findings hold in different
	// namespaces render apart even when the findings read the same.
	lintFindings := result.LintNonErrors()
	lint := []string{fmt.Sprintf("scope:%+v", lintNamespaceScope(result, lintFindings))}
	for _, violation := range lintFindings {
		lint = append(lint, fmt.Sprintf("%s:%s:%s:%q", violation.Table, violation.Column, violation.Message, lintHeldIn(violation)))
	}

	var exempt []string
	for _, group := range result.ExemptTables {
		if group == nil || len(group.Tables) == 0 {
			continue
		}
		exempt = append(exempt, group.Namespace+":"+group.Reason+":"+strings.Join(group.Tables, ","))
	}

	// Sort to make the fingerprint order-independent
	sort.Strings(ddls)
	sort.Strings(vschemas)
	finalizes = slices.Compact(slices.Sorted(slices.Values(finalizes)))
	sort.Strings(unsafeFindings)
	sort.Strings(blocked)
	sort.Strings(lint)
	sort.Strings(exempt)
	unmatchedDrops := slices.Sorted(slices.Values(result.UnmatchedDropTables))

	// %q quotes every element, so no value can run into the next one and two
	// different plans can never format to the same string.
	return fmt.Sprintf("ddls=%q vschemas=%q finalizes=%q unsafe=%q blocked=%q lint=%q exempt=%q unmatched_drop_tables=%q",
		ddls, vschemas, finalizes, unsafeFindings, blocked, lint, exempt, unmatchedDrops)
}

// renderedNamespace is the namespace a plan's output lists a change under: a
// change with no namespace belongs to the database itself.
func renderedNamespace(namespace, database string) string {
	if namespace == "" {
		return database
	}
	return namespace
}

// OutputPlanResult prints the plan result in a format similar to PR comments.
func OutputPlanResult(result *apitypes.PlanResponse, database, environment, schemaDir string, isApply bool) {
	// Determine engine type for header
	isMySQL := !state.IsPlanetScaleEngine(result.Engine)

	// Header box + environment
	templates.WritePlanHeader(templates.PlanHeaderData{
		Engine:     result.Engine,
		Database:   database,
		SchemaName: filepath.Base(schemaDir),
		IsMySQL:    isMySQL,
		IsApply:    isApply,
	})
	templates.WriteEnvironmentHeader(environment)

	// Body (shared with writeEnvPlan)
	writePlanBody(result, environment, isApply)
}

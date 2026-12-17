// Command planreplay renders the PR comment and the CLI output SchemaBot
// would show for saved plans, through the current code, without a server, a
// database or GitHub. Save the plans with `schemabot plan -s <dir> --json`,
// which reports one plan per environment, then render them before a merge or
// a release:
//
//	go run ./pkg/cmd/planreplay -plans plans.json            # the PR comment
//	go run ./pkg/cmd/planreplay -plans plans.json -surface cli
//
// Capture the plans with a CLI at least as new as the server. An older CLI
// drops the fields it does not know, such as the schema each rollout member
// runs under, and the replay then renders a comment the server never posts.
//
// The PR comment leaves out what the webhook reads from storage or GitHub
// when it posts: see webhook.ReplayMultiEnvPlanComment.
package main

import (
	"cmp"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/commands"
	"github.com/block/schemabot/pkg/webhook"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "planreplay:", err)
		os.Exit(1)
	}
}

// replayFlags is what the command line asks for.
type replayFlags struct {
	plansPath string
	surface   string
	schemaDir string
	opts      webhook.PlanReplayOptions
}

func parseFlags() (replayFlags, error) {
	var f replayFlags
	flag.StringVar(&f.plansPath, "plans", "", "file holding the output of `schemabot plan --json`")
	flag.StringVar(&f.surface, "surface", "comment", "what to render: comment (the PR comment markdown) or cli")
	envList := flag.String("environments", "", "comma-separated environments to render, in the order schemabot.yaml names them; one renders the comment `schemabot plan -e <environment>` posts")
	opts := &f.opts
	flag.StringVar(&opts.Database, "database", "", "database the plans are for, when they leave it out")
	flag.StringVar(&opts.DatabaseType, "database-type", "mysql", "database type, when the plans leave it out")
	flag.StringVar(&opts.Repository, "repository", "example/app", "repository the comment names")
	flag.IntVar(&opts.PullRequest, "pr", 1, "pull request number the comment names")
	flag.StringVar(&opts.HeadSHA, "sha", "0000000000000000000000000000000000000000", "head commit the comment names")
	flag.StringVar(&opts.RequestedBy, "requested-by", "", "user the comment names as having asked for the plan")
	flag.StringVar(&opts.CLIName, "cli-name", "", "CLI name the comment's hints use")
	atOnce := flag.String("operations-at-once", "", "operations the server runs at once for an apply, per environment: production=64,sandbox=8")
	flag.IntVar(&opts.CommandScopeDatabases, "pr-databases", 1, "databases the PR's schema changes touch; above one, the comment's commands name the database")
	flag.StringVar(&opts.AgentHint, "agent-hint", "", "agent hint the comment ends with")
	flag.StringVar(&f.schemaDir, "schema-dir", "schema", "schema directory the CLI output names")
	flag.Parse()
	if f.plansPath == "" {
		return f, fmt.Errorf("-plans is required")
	}
	var err error
	opts.OperationsAtOnce, err = parseOperationsAtOnce(*atOnce)
	if err != nil {
		return f, err
	}
	if *envList != "" {
		opts.Environments = strings.Split(*envList, ",")
	}
	return f, nil
}

func run() error {
	f, err := parseFlags()
	if err != nil {
		return err
	}
	plans, err := readPlans(f.plansPath, f.opts.Environments)
	if err != nil {
		return err
	}
	switch f.surface {
	case "comment":
		return printComment(plans, f.opts)
	case "cli":
		commands.WritePlanResults(plans, cmp.Or(databaseOf(plans), f.opts.Database), f.schemaDir)
		return nil
	default:
		return fmt.Errorf("-surface must be comment or cli, not %q", f.surface)
	}
}

// printComment prints the PR comment for the plans: the one `schemabot plan
// -e <environment>` posts when one environment is named, else the comment a
// PR's auto-plan posts.
func printComment(plans map[string]*apitypes.PlanResponse, opts webhook.PlanReplayOptions) error {
	var body string
	var err error
	if len(opts.Environments) == 1 {
		env := opts.Environments[0]
		body, err = webhook.ReplayPlanComment(plans[env], env, opts)
	} else {
		body, err = webhook.ReplayMultiEnvPlanComment(plans, opts)
	}
	if err != nil {
		return fmt.Errorf("render the PR comment: %w", err)
	}
	fmt.Println(body)
	return nil
}

// parseOperationsAtOnce reads env=count pairs, comma-separated.
func parseOperationsAtOnce(value string) (map[string]int, error) {
	if value == "" {
		return nil, nil
	}
	counts := make(map[string]int)
	for pair := range strings.SplitSeq(value, ",") {
		env, count, ok := strings.Cut(pair, "=")
		if !ok {
			return nil, fmt.Errorf("-operations-at-once takes env=count pairs, not %q", pair)
		}
		n, err := strconv.Atoi(count)
		if err != nil {
			return nil, fmt.Errorf("-operations-at-once count for %s: %w", env, err)
		}
		counts[env] = n
	}
	return counts, nil
}

// readPlans reads the plans `schemabot plan --json` saved, keyed by
// environment, keeping only envs when any are named.
func readPlans(path string, envs []string) (map[string]*apitypes.PlanResponse, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read plans: %w", err)
	}
	var plans map[string]*apitypes.PlanResponse
	if err := json.Unmarshal(raw, &plans); err != nil {
		return nil, fmt.Errorf("decode plans in %s: %w", path, err)
	}
	if len(plans) == 0 {
		return nil, fmt.Errorf("%s holds no plans", path)
	}
	return selectEnvironments(plans, envs, path)
}

// selectEnvironments keeps the plans of the named environments, or every plan
// when none is named.
func selectEnvironments(plans map[string]*apitypes.PlanResponse, envs []string, path string) (map[string]*apitypes.PlanResponse, error) {
	if len(envs) == 0 {
		return plans, nil
	}
	kept := make(map[string]*apitypes.PlanResponse, len(envs))
	for _, env := range envs {
		plan, ok := plans[env]
		if !ok {
			return nil, fmt.Errorf("%s holds no %s plan", path, env)
		}
		kept[env] = plan
	}
	return kept, nil
}

// databaseOf names the database the plans are for.
func databaseOf(plans map[string]*apitypes.PlanResponse) string {
	for _, env := range slices.Sorted(maps.Keys(plans)) {
		if plans[env] != nil && plans[env].Database != "" {
			return plans[env].Database
		}
	}
	return ""
}

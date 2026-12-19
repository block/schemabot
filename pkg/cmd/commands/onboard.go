package commands

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"gopkg.in/yaml.v3"
)

// OnboardCmd pulls live schema into a new declarative schema directory.
type OnboardCmd struct {
	Database          string   `short:"d" required:"" help:"Database name from SchemaBot server config"`
	Environment       string   `short:"e" required:"" help:"Source environment to pull from"`
	SchemaDir         string   `short:"s" required:"" help:"Directory to write schemabot.yaml to; namespace directories go in its <environment> schema root when it has one" name:"schema_dir"`
	Type              string   `help:"Database type override; resolved from the server's registered config when omitted"`
	Namespaces        []string `name:"namespace" help:"Concrete live namespace to onboard. Repeat for multiple namespaces. Omit to discover all non-reserved namespaces."`
	TemplateEnvSuffix bool     `help:"Write namespaces ending in _<environment> as _{env} directories" name:"template-env-suffix"`
	DryRun            bool     `help:"Preview files without writing them" name:"dry-run"`
	Force             bool     `help:"Overwrite existing generated files"`
	SkipVerify        bool     `help:"Skip plan verification after writing files" name:"skip-verify"`
}

// Run executes the onboard command.
func (cmd *OnboardCmd) Run(g *Globals) error {
	ep, err := resolveEndpoint(g.Endpoint, g.Profile)
	if err != nil {
		return err
	}

	pullNamespaces, err := onboardPullNamespaces(cmd.Namespaces)
	if err != nil {
		return err
	}
	var resp *apitypes.PullSchemaResponse
	err = withLoading("Pulling live schema...", true, func() error {
		var pullErr error
		resp, pullErr = client.CallPullSchemaAPIWithOptions(ep, cmd.Database, cmd.Type, cmd.Environment, client.PullSchemaOptions{
			Namespaces:                pullNamespaces,
			SkipUnrepresentableTables: true,
		})
		return pullErr
	})
	if err != nil {
		if outputSchemaPullRequestError("Onboard", cmd.Database, cmd.Environment, err) {
			return ErrSilent
		}
		return fmt.Errorf("pull schema for database %s environment %s: %w", cmd.Database, cmd.Environment, err)
	}
	if err := rewriteOnboardNamespaces(resp, cmd.Environment, cmd.TemplateEnvSuffix); err != nil {
		return err
	}
	preservedIgnores, preserved, err := preservedConfig(cmd.SchemaDir)
	if err != nil {
		return err
	}
	plan, err := buildOnboardWritePlan(cmd.SchemaDir, resp, preservedIgnores, preserved)
	if err != nil {
		return err
	}
	if !cmd.DryRun {
		if err := plan.checkConflicts(cmd.Force); err != nil {
			return err
		}
	}

	fmt.Printf("Pulled %d tables from %s/%s.\n", resp.TableCount, resp.Database, resp.Environment)
	if cmd.DryRun {
		fmt.Println("Dry run: would write files:")
		for _, path := range plan.paths() {
			exists, statErr := fileStatusForDryRun(path)
			if statErr != nil {
				fmt.Printf("  %s (exists or inaccessible: %v)\n", path, statErr)
				continue
			}
			if exists {
				fmt.Printf("  %s (exists)\n", path)
				continue
			}
			fmt.Printf("  %s\n", path)
		}
		strays, withheldStrays, strayErr := plan.strayFiles()
		if strayErr != nil {
			return strayErr
		}
		plan.printExclusionDisclosure()
		printStrayFileWarning(strays)
		printWithheldStrayFileWarning(withheldStrays)
		return nil
	}

	if err := plan.write(); err != nil {
		return err
	}
	fmt.Println("Wrote declarative schema files:")
	for _, path := range plan.paths() {
		fmt.Printf("  %s\n", path)
	}
	strays, withheldStrays, strayErr := plan.strayFiles()
	if strayErr != nil {
		return strayErr
	}
	plan.printExclusionDisclosure()
	printStrayFileWarning(strays)
	printWithheldStrayFileWarning(withheldStrays)
	if !cmd.SkipVerify {
		fmt.Println()
		fmt.Println("Verifying pulled schema against the source environment...")
		if err := verifyOnboardPlan(ep, cmd.Database, cmd.Environment, plan); err != nil {
			return err
		}
		fmt.Println("Verified: pulled schema produces no schema changes in the source environment.")
	}
	fmt.Println()
	fmt.Printf("Onboarding complete for %s from %s.\n", resp.Database, resp.Environment)
	fmt.Println("Next: open a normal PR with these files. SchemaBot will reconcile other configured environments.")
	return nil
}

type onboardWritePlan struct {
	root string
	// namespacePrefix is the environment schema root's path relative to
	// root, "." when root is the schema root itself.
	namespacePrefix string
	databaseType    string
	files           map[string]string
	// exclusions carries an existing config's ignore_namespaces,
	// ignore_tables and drop_tables through a rewrite, so re-onboarding does
	// not lose what an operator configured, and plan verification excludes the
	// same namespaces and withholds the same tables a real plan would.
	exclusions client.PlanExclusions
	// withheld names the live tables ignore_tables kept out of the written
	// files, by namespace. Onboard discloses them the way plan and apply
	// disclose a plan's exemptions, and tells a stray file describing an
	// absent table from one describing a table the config withholds.
	withheld []*apitypes.ExemptTablesResponse
	// skipped names the live tables the pull skipped because schema files
	// cannot describe them. Each is also in exclusions' ignore_tables.
	skipped []skippedTableGroup
	// leftOut names the live indexes the files leave out because the table
	// does not deliver them, each with its fix.
	leftOut []initLeftOutIndex
	// unmanaged names the live objects the files do not declare, such as
	// views, functions and partitions.
	unmanaged []initUnmanagedObject
}

// preservedSettings are the keys of an existing schemabot.yaml that onboarding
// writes back unchanged, besides the exclusions the plan also reads.
type preservedSettings struct {
	// Profile is the CLI profile init --sample recorded for the directory.
	Profile string
	// Agents is the database's agent policy.
	Agents *schema.Agents
}

// preservedConfig returns the exclusions and the other settings of an existing
// schemabot.yaml under schemaRoot, so a rewrite keeps every key the file had.
// A missing config is a fresh onboarding with nothing to preserve; an
// unreadable one is an error — rewriting it would silently drop whatever it
// configured. Losing the agent policy would also loosen it: without one, an
// agent falls back to the default rules rather than the conditions the team
// set.
func preservedConfig(schemaRoot string) (client.PlanExclusions, preservedSettings, error) {
	if _, err := os.Stat(filepath.Join(schemaRoot, "schemabot.yaml")); os.IsNotExist(err) {
		return client.PlanExclusions{}, preservedSettings{}, nil
	}
	cfg, err := LoadCLIConfig(schemaRoot)
	if err != nil {
		return client.PlanExclusions{}, preservedSettings{}, fmt.Errorf("read existing schemabot.yaml to preserve its settings: %w", err)
	}
	return cfg.PlanExclusions(), preservedSettings{Profile: cfg.Profile, Agents: cfg.Agents}, nil
}

func onboardPullNamespaces(namespaces []string) ([]string, error) {
	if len(namespaces) == 0 {
		return nil, nil
	}
	pullNamespaces := make([]string, 0, len(namespaces))
	seen := make(map[string]struct{}, len(namespaces))
	for _, outputNamespace := range namespaces {
		if strings.TrimSpace(outputNamespace) != outputNamespace || outputNamespace == "" {
			return nil, fmt.Errorf("namespace %q must be non-empty and contain no leading or trailing whitespace", outputNamespace)
		}
		if err := validateRelativePathPart("namespace", outputNamespace); err != nil {
			return nil, err
		}
		if schema.HasNamespaceEnvironmentPlaceholder(outputNamespace) {
			return nil, fmt.Errorf("namespace %q must be a concrete live namespace; use --template-env-suffix to write _{env} directories when a live namespace ends with _<environment>", outputNamespace)
		}
		if _, ok := seen[outputNamespace]; ok {
			return nil, fmt.Errorf("duplicate namespace %q", outputNamespace)
		}
		seen[outputNamespace] = struct{}{}
		pullNamespaces = append(pullNamespaces, outputNamespace)
	}
	return pullNamespaces, nil
}

func rewriteOnboardNamespaces(resp *apitypes.PullSchemaResponse, environment string, templateEnvSuffix bool) error {
	if resp == nil || len(resp.Namespaces) == 0 {
		return nil
	}
	rewritten := make(map[string]*apitypes.PulledNamespace, len(resp.Namespaces))
	for pullNamespace, pulled := range resp.Namespaces {
		if schema.HasNamespaceEnvironmentPlaceholder(pullNamespace) {
			return fmt.Errorf("pulled namespace %q must be a concrete live namespace; {env} and $ENV are reserved for schema directory names", pullNamespace)
		}
		outputNamespace := onboardOutputNamespace(pullNamespace, environment, templateEnvSuffix)
		if _, ok := rewritten[outputNamespace]; ok {
			return fmt.Errorf("multiple pulled namespaces resolve to output namespace %q", outputNamespace)
		}
		rewritten[outputNamespace] = pulled
	}
	resp.Namespaces = rewritten
	return nil
}

func onboardOutputNamespace(namespace, environment string, templateEnvSuffix bool) string {
	if !templateEnvSuffix {
		return namespace
	}
	environmentSuffix := "_" + environment
	if environment != "" && strings.HasSuffix(namespace, environmentSuffix) {
		return strings.TrimSuffix(namespace, environmentSuffix) + "_{env}"
	}
	return namespace
}

func buildOnboardWritePlan(schemaRoot string, resp *apitypes.PullSchemaResponse, exclusions client.PlanExclusions, preserved preservedSettings) (*onboardWritePlan, error) {
	if strings.TrimSpace(schemaRoot) == "" {
		return nil, fmt.Errorf("schema root is required")
	}
	if resp == nil {
		return nil, fmt.Errorf("pull schema response is empty")
	}
	if strings.TrimSpace(resp.Database) == "" {
		return nil, fmt.Errorf("pull schema response database is empty")
	}
	switch resp.Type {
	case storage.DatabaseTypeMySQL, storage.DatabaseTypeVitess, storage.DatabaseTypePostgres:
	default:
		return nil, fmt.Errorf("onboard currently supports %s, %s, and %s databases; got %s", storage.DatabaseTypeMySQL, storage.DatabaseTypeVitess, storage.DatabaseTypePostgres, resp.Type)
	}
	if len(resp.Namespaces) == 0 {
		return nil, fmt.Errorf("pull schema returned no tables for database %s environment %s", resp.Database, resp.Environment)
	}
	root := filepath.Clean(schemaRoot)
	// Namespace files go where the source environment's schema lives: the
	// environment's own schema root when the config directory has one, so the
	// files written are the files a plan of that environment reads. The config
	// stays in the config directory either way.
	environmentRoot, err := client.ResolveEnvironmentSchemaRoot(root, resp.Environment)
	if err != nil {
		return nil, fmt.Errorf("resolve the schema root for environment %s under %s: %w", resp.Environment, root, err)
	}
	namespacePrefix, err := filepath.Rel(root, environmentRoot)
	if err != nil {
		return nil, fmt.Errorf("locate environment schema root %s under %s: %w", environmentRoot, root, err)
	}

	namespaces := sortedPulledNamespaces(resp)
	if err := rejectCaseCollisions("namespace", namespaces); err != nil {
		return nil, err
	}
	if namespacePrefix == "." {
		if err := rejectEnvironmentNamedNamespace(root, resp.Environment, namespaces); err != nil {
			return nil, err
		}
	}
	// A pull answers with the target's whole catalog: the request carries no
	// exclusions, so a table the config withholds from the planner comes back
	// like any other. Declaring it would state the contradiction the engines
	// refuse — a table both withheld from the planner and declared to it — and
	// re-onboarding an already-configured repository is where that happens,
	// because the entries it preserves name tables the pull just returned.
	// A table the pull skipped has no schema file, and a live table with no
	// file plans as DROP TABLE unless ignore_tables withholds it. So every
	// skipped table goes into the config's ignore_tables with the files.
	skipped, err := pulledSkippedTables(namespaces, resp.Namespaces)
	if err != nil {
		return nil, err
	}
	exclusions.Tables = ignoreSkippedTables(exclusions.Tables, skipped)
	configYAML, err := onboardConfigYAML(resp.Database, string(resp.Type), exclusions, preserved)
	if err != nil {
		return nil, err
	}
	files := map[string]string{
		"schemabot.yaml": configYAML,
	}
	ignored, err := engine.NewIgnoredTables(exclusions.Tables)
	if err != nil {
		return nil, fmt.Errorf("read the existing schemabot.yaml's ignore_tables: %w", err)
	}
	var withheldGroups []*apitypes.ExemptTablesResponse
	var formatErrors []error

	for _, namespace := range namespaces {
		if err := validateRelativePathPart("namespace", namespace); err != nil {
			return nil, err
		}
		pulled := resp.Namespaces[namespace]
		if pulled == nil {
			return nil, fmt.Errorf("pulled namespace %s is empty", namespace)
		}
		tableNames := make([]string, 0, len(pulled.Tables))
		var withheld []string
		for tableName := range pulled.Tables {
			if ignored.Withholds(tableName) {
				withheld = append(withheld, tableName)
				continue
			}
			tableNames = append(tableNames, tableName)
		}
		sort.Strings(tableNames)
		if err := rejectCaseCollisions("table in "+namespace, tableNames); err != nil {
			return nil, err
		}
		// An enum type's file sits beside the table files, so its name must
		// not collide with a table's on a case-insensitive filesystem either.
		enumTypeNames := slices.Sorted(maps.Keys(pulled.EnumTypes))
		if err := rejectCaseCollisions("table or enum type in "+namespace, slices.Concat(tableNames, enumTypeNames)); err != nil {
			return nil, err
		}
		// The filter above matches as written, because an entry must never
		// withhold a table it does not name, while the engines refuse a
		// declared-and-ignored table with case folded. A live DATABASECHANGELOG under an
		// entry spelling it databasechangelog therefore survives the filter
		// and lands in a file that every later plan refuses. Refusing here,
		// against the tables about to be declared and with the engines' own
		// predicate, leaves the operator with no repository rather than one
		// no plan accepts.
		if err := ignored.RefuseDeclared(namespace, tableNames); err != nil {
			return nil, err
		}
		if err := refuseDeclaringADroppedTable(namespace, tableNames, exclusions.DropTables); err != nil {
			return nil, err
		}
		if group := ignored.Exemption(namespace, withheld); group != nil {
			withheldGroups = append(withheldGroups, &apitypes.ExemptTablesResponse{
				Namespace: group.Namespace,
				Tables:    group.Tables,
				Reason:    group.Reason,
			})
		}
		if len(tableNames) == 0 && len(enumTypeNames) == 0 && len(pulled.Artifacts) == 0 {
			// Keep empty scope explicit: a comment-only SQL file declares no tables
			// while preserving the namespace for future plans and version control.
			// A namespace whose every table is withheld lands here too — the
			// namespace is still the plan's, it simply declares nothing.
			files[filepath.Join(namespacePrefix, namespace, "schema.sql")] = schema.EmptyNamespaceDeclaration
		}
		for _, tableName := range tableNames {
			if err := validateRelativePathPart("table", tableName); err != nil {
				return nil, err
			}
			content, err := ddl.FormatSchemaFileForDialect(schema.DialectForDatabaseType(resp.Type), pulled.Tables[tableName])
			if err != nil {
				formatErrors = append(formatErrors, fmt.Errorf("format pulled schema for namespace %s table %s: %w", namespace, tableName, err))
			} else {
				files[filepath.Join(namespacePrefix, namespace, tableName+".sql")] = content
			}
		}
		for _, enumTypeName := range enumTypeNames {
			if err := validateRelativePathPart("enum type", enumTypeName); err != nil {
				return nil, err
			}
			files[filepath.Join(namespacePrefix, namespace, enumTypeName+".sql")] = pulled.EnumTypes[enumTypeName]
		}
		if vschema := pulled.Artifacts["vschema.json"]; vschema != "" {
			files[filepath.Join(namespacePrefix, namespace, "vschema.json")] = vschema
		}
	}

	if len(formatErrors) > 0 {
		return nil, fmt.Errorf("onboarding refused; no files were written:\n%w\n\n"+
			"To recover, use pull with --json and the same database, environment, connection, and namespace flags to retrieve the original SQL. "+
			"Create the schema root manually, preserving every managed table, schema option, comment, and namespace artifact; format the SQL across multiple lines. "+
			"Then run plan against the source environment and require no schema changes. "+
			"See docs/cli.md#recovering-from-onboarding-formatting-errors. "+
			"Editing local files and rerunning onboard will not help: onboard pulls the source again", errors.Join(formatErrors...))
	}

	if err := rejectAliasedNamespaceDirectories(root, files); err != nil {
		return nil, err
	}

	return &onboardWritePlan{
		root:            root,
		namespacePrefix: namespacePrefix,
		databaseType:    resp.Type,
		files:           files,
		exclusions:      exclusions,
		withheld:        withheldGroups,
		skipped:         skipped,
		leftOut:         initLeftOutIndexes(resp),
		unmanaged:       initUnmanagedObjects(resp),
	}, nil
}

// rejectEnvironmentNamedNamespace refuses a namespace named for the source
// environment when the config directory is the schema root. Writing it would
// create <root>/<environment>, which every later plan of that environment
// reads as its schema root, so the other namespaces written beside it would
// drop out of verification and out of every plan after it. The name is
// compared ignoring case because a case-insensitive filesystem finds the
// directory either way.
func rejectEnvironmentNamedNamespace(root, environment string, namespaces []string) error {
	if environment == "" {
		return nil
	}
	for _, namespace := range namespaces {
		if strings.EqualFold(namespace, environment) {
			return fmt.Errorf("namespace %q has the name of environment %q: written to %s it would become the environment's schema root and hide every other namespace from its plans. Create %s as the environment's schema root (a directory, or a symlink to one inside %s), then onboard again to write every namespace inside it",
				namespace, environment, filepath.Join(root, namespace), filepath.Join(root, environment), root)
		}
	}
	return nil
}

// rejectAliasedNamespaceDirectories refuses namespaces whose directories are
// one directory on disk, reached through symlinks, unless the pull returned
// the same files for each. An environment root of namespace symlinks into a
// shared tree has exactly this shape. Namespaces that differ would write
// into one directory: a table file one of them declares would be overwritten
// by the other's, or declared for a namespace that does not hold it.
func rejectAliasedNamespaceDirectories(root string, files map[string]string) error {
	byDirectory := make(map[string]map[string]string)
	for relativePath, content := range files {
		dir := filepath.Dir(relativePath)
		if dir == "." {
			continue
		}
		if byDirectory[dir] == nil {
			byDirectory[dir] = make(map[string]string)
		}
		byDirectory[dir][filepath.Base(relativePath)] = content
	}
	dirs := make([]string, 0, len(byDirectory))
	for dir := range byDirectory {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)

	firstByPhysical := make(map[string]string, len(dirs))
	for _, dir := range dirs {
		physical, err := physicalPath(filepath.Join(root, dir))
		if err != nil {
			return fmt.Errorf("resolve where namespace directory %s is written: %w", filepath.Join(root, dir), err)
		}
		first, aliased := firstByPhysical[physical]
		if !aliased {
			firstByPhysical[physical] = dir
			continue
		}
		if !maps.Equal(byDirectory[first], byDirectory[dir]) {
			return fmt.Errorf("namespace directories %s and %s are the same directory %s through symlinks, and the pulled schemas of their namespaces differ, so writing both would leave one namespace declaring the other's tables. Point each at its own directory and onboard again",
				filepath.Join(root, first), filepath.Join(root, dir), physical)
		}
	}
	return nil
}

// physicalPath returns where p is on disk with every symlink resolved,
// including for a path whose tail does not exist yet: the existing prefix is
// resolved and the missing components are appended to it.
func physicalPath(p string) (string, error) {
	var missing []string
	current := p
	for {
		resolved, err := filepath.EvalSymlinks(current)
		if err == nil {
			return filepath.Join(append([]string{resolved}, missing...)...), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("resolve symlinks in %s: %w", current, err)
		}
		parent := filepath.Dir(current)
		if parent == current {
			return p, nil
		}
		missing = append([]string{filepath.Base(current)}, missing...)
		current = parent
	}
}

// Generated paths must remain distinct on case-insensitive filesystems too.
func rejectCaseCollisions(kind string, names []string) error {
	seen := make(map[string]string, len(names))
	for _, name := range names {
		folded := strings.ToLower(name)
		if previous, exists := seen[folded]; exists {
			return fmt.Errorf("%s names %q and %q would collide on a case-insensitive filesystem; schema files must be portable across checkouts, so choose names that differ beyond letter case before onboarding", kind, previous, name)
		}
		seen[folded] = name
	}
	return nil
}

// onboardConfig is the schemabot.yaml onboarding writes. An empty exclusion
// list is omitted rather than written as a bare key, which would read as a
// configured exclusion of nothing.
type onboardConfig struct {
	Database         string         `yaml:"database"`
	Type             string         `yaml:"type"`
	Profile          string         `yaml:"profile,omitempty"`
	IgnoreNamespaces []string       `yaml:"ignore_namespaces,omitempty"`
	IgnoreTables     []string       `yaml:"ignore_tables,omitempty"`
	DropTables       []string       `yaml:"drop_tables,omitempty"`
	Agents           *schema.Agents `yaml:"agents,omitempty"`
}

// onboardConfigYAML renders the config for a freshly onboarded database. The
// document is encoded rather than formatted because the names in it come from
// the target's catalog: a name that needs YAML quoting to survive a load —
// one opening with a comment marker, say — would otherwise be written bare and
// read back as something else, silently dropping the exclusion it states and
// leaving the next plan to propose dropping its table.
func onboardConfigYAML(database, databaseType string, exclusions client.PlanExclusions, preserved preservedSettings) (string, error) {
	var b strings.Builder
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := enc.Encode(onboardConfig{
		Database:         database,
		Type:             databaseType,
		Profile:          preserved.Profile,
		IgnoreNamespaces: exclusions.Namespaces,
		IgnoreTables:     exclusions.Tables,
		DropTables:       exclusions.DropTables,
		Agents:           preserved.Agents,
	}); err != nil {
		return "", fmt.Errorf("encode schemabot.yaml for database %s: %w", database, err)
	}
	if err := enc.Close(); err != nil {
		return "", fmt.Errorf("encode schemabot.yaml for database %s: %w", database, err)
	}
	return b.String(), nil
}

// refuseDeclaringADroppedTable refuses to write a schema file for a pulled
// table that a preserved drop_tables entry names. The pull returns every live
// table, so re-onboarding before a listed table's drop has landed would declare
// it, and every later plan refuses a table that is both declared and listed.
// The verification plan runs without drop_tables and would not notice.
// Entries are compared ignoring case, as the planner compares them.
func refuseDeclaringADroppedTable(namespace string, tableNames, dropTables []string) error {
	pulledByKey := make(map[string]string, len(tableNames))
	for _, table := range tableNames {
		pulledByKey[schema.CaseFoldKey(table)] = table
	}
	for _, entry := range dropTables {
		table, ok := pulledByKey[schema.CaseFoldKey(entry)]
		if !ok {
			continue
		}
		spelling := ""
		if table != entry {
			spelling = fmt.Sprintf(" (the target spells it %q)", table)
		}
		return fmt.Errorf("onboarding refused; no files were written. drop_tables entry %s%s names a table the target still has in namespace %q, so onboarding would write a schema file for it, and every later plan would refuse the repository. Apply the drop first, or remove the entry from drop_tables",
			schema.QuoteIgnoreTablesEntry(entry), spelling, namespace)
	}
	return nil
}

func validateRelativePathPart(kind, value string) error {
	if value == "" {
		return fmt.Errorf("%s is empty", kind)
	}
	if filepath.IsAbs(value) || strings.Contains(value, "..") || strings.ContainsAny(value, `/\`) {
		return fmt.Errorf("%s %q must be a single relative path component", kind, value)
	}
	return nil
}

func (p *onboardWritePlan) paths() []string {
	paths := make([]string, 0, len(p.relativePaths()))
	for _, relativePath := range p.relativePaths() {
		paths = append(paths, filepath.Join(p.root, relativePath))
	}
	return paths
}

func (p *onboardWritePlan) relativePaths() []string {
	paths := make([]string, 0, len(p.files))
	for relativePath := range p.files {
		paths = append(paths, relativePath)
	}
	sort.Strings(paths)
	return paths
}

func (p *onboardWritePlan) checkConflicts(force bool) error {
	if force {
		return nil
	}
	var existing []string
	for _, path := range p.paths() {
		if _, err := os.Stat(path); err == nil {
			existing = append(existing, path)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("check output file %s: %w", path, err)
		}
	}
	if len(existing) > 0 {
		return fmt.Errorf("refusing to overwrite existing files (use --force to overwrite):\n  %s", strings.Join(existing, "\n  "))
	}
	return nil
}

// strayFiles returns schema files in the pulled namespace directories that
// this pull did not write, split by why. The pull covers every table in each
// pulled namespace, so a leftover table file there describes a table absent in
// the target, and a leftover vschema.json (Vitess) proposes a VSchema the
// target doesn't have: verification will fail on either as a spurious change,
// and an onboard PR would propose applying it. The second list is the leftover
// files for tables ignore_tables withholds, whose table is present on the
// target and whose remedy is the opposite one.
func (p *onboardWritePlan) strayFiles() (strays, withheldStrays []string, err error) {
	withheldTableFiles := p.withheldTableFilePaths()
	planned := make(map[string]struct{}, len(p.files))
	namespaceDirs := make(map[string]struct{})
	for relativePath := range p.files {
		planned[relativePath] = struct{}{}
		if dir := filepath.Dir(relativePath); dir != "." {
			namespaceDirs[dir] = struct{}{}
		}
	}
	for dir := range namespaceDirs {
		path := filepath.Join(p.root, dir)
		entries, readErr := os.ReadDir(path)
		if readErr != nil {
			// A namespace directory that doesn't exist yet (dry run before any
			// write) has nothing to scan.
			if os.IsNotExist(readErr) {
				continue
			}
			return nil, nil, fmt.Errorf("scan namespace directory %s for stray files: %w", path, readErr)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			// Only files the engine reads as schema inputs can go stray; other
			// files (docs, tooling) are ignored by plans and applies alike.
			// vschema.json is a schema input for Vitess only — MySQL planning
			// never reads it.
			isSchemaInput := strings.HasSuffix(name, ".sql") ||
				(name == "vschema.json" && p.databaseType == storage.DatabaseTypeVitess)
			if !isSchemaInput {
				continue
			}
			relativePath := filepath.Join(dir, name)
			if _, ok := planned[relativePath]; !ok {
				if withheldTableFiles[relativePath] {
					withheldStrays = append(withheldStrays, filepath.Join(p.root, relativePath))
					continue
				}
				strays = append(strays, filepath.Join(p.root, relativePath))
			}
		}
	}
	sort.Strings(strays)
	sort.Strings(withheldStrays)
	return strays, withheldStrays, nil
}

// printExclusionDisclosure reports what ignore_tables kept out of the written
// files. Onboard prints the server's own unfiltered table count, so without
// this an operator diffing the output against the catalog sees tables missing
// with no stated reason.
func (p *onboardWritePlan) printExclusionDisclosure() {
	templates.WriteExemptTables(p.withheld, "")
	for _, group := range p.skipped {
		templates.WriteOnboardSkippedTables(group.Namespace, group.Tables)
	}
	if summary := initLeftOutSummary(p.leftOut); summary != "" {
		fmt.Print("\n" + summary)
	}
	if summary := initUnmanagedSummary(p.unmanaged); summary != "" {
		fmt.Print("\n" + summary)
	}
}

// sortedPulledNamespaces returns the namespaces a pull answered, in order.
func sortedPulledNamespaces(resp *apitypes.PullSchemaResponse) []string {
	namespaces := make([]string, 0, len(resp.Namespaces))
	for namespace := range resp.Namespaces {
		namespaces = append(namespaces, namespace)
	}
	sort.Strings(namespaces)
	return namespaces
}

// skippedTableGroup is the tables a pull skipped in one namespace.
type skippedTableGroup struct {
	Namespace string
	Tables    []apitypes.SkippedTable
}

// pulledSkippedTables collects the tables the pull skipped, by namespace in
// order. Each goes into ignore_tables under its own name, so a name that
// reads as an ignore_tables pattern is refused, since the entry would
// withhold every table the pattern matches, not the one table. So is a name
// ignore_tables does not accept as an entry, which would leave a config no
// plan can read. Both refusals come before any file is written.
func pulledSkippedTables(namespaces []string, pulled map[string]*apitypes.PulledNamespace) ([]skippedTableGroup, error) {
	var groups []skippedTableGroup
	for _, namespace := range namespaces {
		ns := pulled[namespace]
		if ns == nil || len(ns.SkippedTables) == 0 {
			continue
		}
		for _, table := range ns.SkippedTables {
			if schema.IsIgnoreTablePattern(table.Table) {
				return nil, fmt.Errorf("onboarding refused; no files were written. Schema files cannot describe table %s in namespace %q (%s), and ignore_tables would read its name as a pattern. Rename the table, then onboard again",
					schema.QuoteIgnoreTablesEntry(table.Table), namespace, table.Reason)
			}
			if err := schema.ValidateIgnoreTables([]string{table.Table}); err != nil {
				return nil, fmt.Errorf("onboarding refused; no files were written. Schema files cannot describe table %s in namespace %q (%s), and ignore_tables cannot name it: %w. Rename the table, then onboard again",
					schema.QuoteIgnoreTablesEntry(table.Table), namespace, table.Reason, err)
			}
		}
		groups = append(groups, skippedTableGroup{Namespace: namespace, Tables: ns.SkippedTables})
	}
	return groups, nil
}

// ignoreSkippedTables returns entries with every skipped table appended that
// entries do not already name.
func ignoreSkippedTables(entries []string, groups []skippedTableGroup) []string {
	out := slices.Clone(entries)
	for _, group := range groups {
		for _, table := range group.Tables {
			if !slices.Contains(out, table.Table) {
				out = append(out, table.Table)
			}
		}
	}
	return out
}

// withheldTableFilePaths returns the file each withheld or skipped table
// would have been written to. A repository onboarded before an entry was
// added, or before a table gained something schema files cannot describe,
// still carries those files, and they are strays this pull deliberately did
// not write.
func (p *onboardWritePlan) withheldTableFilePaths() map[string]bool {
	paths := make(map[string]bool)
	for _, group := range p.withheld {
		for _, table := range group.Tables {
			paths[filepath.Join(p.namespacePrefix, group.Namespace, table+".sql")] = true
		}
	}
	for _, group := range p.skipped {
		for _, table := range group.Tables {
			paths[filepath.Join(p.namespacePrefix, group.Namespace, table.Table+".sql")] = true
		}
	}
	return paths
}

func printStrayFileWarning(strays []string) {
	if len(strays) == 0 {
		return
	}
	fmt.Println()
	fmt.Printf("%sWarning:%s the schema root contains schema files this pull did not write. Verification will fail on them, and an onboard PR would propose the spurious changes they describe (recreating absent tables, or an unexpected VSchema change):\n", templates.ANSIYellow(), templates.ANSIReset())
	for _, path := range strays {
		fmt.Printf("  %s\n", path)
	}
	fmt.Println("Delete the stray files, or restore the missing tables or VSchema in the target before onboarding.")
}

// printWithheldStrayFileWarning reports leftover files for tables ignore_tables
// now withholds. The table is on the target and deliberately unmanaged, so the
// generic stray remedy, restore it in the target, is the wrong instruction:
// the file states the contradiction the engines refuse, and deleting it is the
// only fix.
func printWithheldStrayFileWarning(strays []string) {
	if len(strays) == 0 {
		return
	}
	fmt.Println()
	fmt.Printf("%sWarning:%s the schema root declares tables that ignore_tables withholds. A table cannot be both withheld from the planner and declared to it, so every plan will refuse this repository until these files are gone:\n", templates.ANSIYellow(), templates.ANSIReset())
	for _, path := range strays {
		fmt.Printf("  %s\n", path)
	}
	fmt.Println("Delete these files, or remove the ignore_tables entries that withhold them.")
}

func fileStatusForDryRun(path string) (exists bool, statErr error) {
	_, err := os.Stat(path)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return true, err
}

func (p *onboardWritePlan) write() error {
	written := make([]string, 0, len(p.files))
	for _, relativePath := range p.relativePaths() {
		path := filepath.Join(p.root, relativePath)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return formatOnboardWriteError("create directory for", path, written, err)
		}
		if err := os.WriteFile(path, []byte(p.files[relativePath]), 0o644); err != nil {
			return formatOnboardWriteError("write", path, written, err)
		}
		written = append(written, path)
	}
	return nil
}

func formatOnboardWriteError(operation, path string, written []string, err error) error {
	if len(written) == 0 {
		return fmt.Errorf("%s %s: %w", operation, path, err)
	}
	return fmt.Errorf("%s %s after writing files:\n  %s\nerror: %w", operation, path, strings.Join(written, "\n  "), err)
}

func verifyOnboardPlan(endpoint, database, environment string, plan *onboardWritePlan) error {
	var planResult *apitypes.PlanResponse
	err := withLoading("Verifying pulled schema...", true, func() error {
		var planErr error
		// The verification reads every rollout member's plan: it fails on a
		// member listed for attention and on work on any member. It checks
		// that the written files mirror the target, so it plans without the
		// preserved drop_tables: a listed table still on the target is a drop
		// the repository has asked for, not a file the pull got wrong.
		planResult, _, planErr = client.CallPlanAPIForTarget(endpoint, database, plan.databaseType, environment, plan.root, "", 0, plan.exclusions.WithoutDropTables(), false, client.PlanNarrowing{}, true)
		return planErr
	})
	if err != nil {
		if outputPlanRequestError(database, environment, err) {
			return ErrSilent
		}
		return fmt.Errorf("verify pulled schema for database %s environment %s: %w", database, environment, err)
	}
	if validateErr := validateOnboardPlanResult(planResult, database, environment); validateErr != nil {
		strays, withheldStrays, strayErr := plan.strayFiles()
		if strayErr != nil {
			return errors.Join(validateErr, strayErr)
		}
		if len(withheldStrays) > 0 {
			return fmt.Errorf("%w\nschema files declaring tables that ignore_tables withholds (delete them, or remove the entries that withhold them):\n  %s", validateErr, strings.Join(withheldStrays, "\n  "))
		}
		if len(strays) > 0 {
			return fmt.Errorf("%w\nstray schema files not written by this pull (delete them, or restore the missing tables or VSchema in the target):\n  %s", validateErr, strings.Join(strays, "\n  "))
		}
		return validateErr
	}
	return nil
}

func validateOnboardPlanResult(result *apitypes.PlanResponse, database, environment string) error {
	if result == nil {
		return fmt.Errorf("verify pulled schema for database %s environment %s: plan response is empty", database, environment)
	}
	if len(result.Errors) > 0 {
		return fmt.Errorf("verify pulled schema for database %s environment %s: plan returned errors:\n  %s", database, environment, strings.Join(result.Errors, "\n  "))
	}
	if rollout := result.WholeRollout(); rollout != nil && len(rollout.Attention) > 0 {
		lines := make([]string, 0, len(rollout.Attention))
		for _, a := range rollout.Attention {
			lines = append(lines, fmt.Sprintf("%s: %s", a.Member, a.Detail))
		}
		return fmt.Errorf("verify pulled schema for database %s environment %s: %d of %d rollout members could not be verified:\n  %s", database, environment, len(rollout.Attention), rollout.Members, strings.Join(lines, "\n  "))
	}
	if hasResultChanges(result) {
		return fmt.Errorf("verify pulled schema for database %s environment %s: pulled files still produce schema changes:\n  %s", database, environment, strings.Join(describeOnboardPlanChanges(result), "\n  "))
	}
	return nil
}

// onboardVerifyDDLPreviewLimit bounds the single-line DDL preview in a failed
// verification's change listing so a full CREATE TABLE body doesn't drown the
// table-by-table summary.
const onboardVerifyDDLPreviewLimit = 120

// describeOnboardPlanChanges renders one line per planned change so a failed
// verification names the offending tables and DDL without a separate plan run.
// When a rollout's members run different plans, each line names the members
// that run it, since the primary can be converged while another member is not.
func describeOnboardPlanChanges(result *apitypes.PlanResponse) []string {
	rollout := result.WholeRollout()
	var lines []string
	for i, plan := range result.MemberPlans() {
		prefix := ""
		if rollout != nil && len(rollout.Groups) > 1 {
			prefix = onboardGroupLabel(rollout.Groups[i].Members) + ": "
		}
		for _, line := range describeOnboardChanges(plan) {
			lines = append(lines, prefix+line)
		}
	}
	return lines
}

// onboardGroupLabel names the members of a rollout plan group, folding a wide
// group so a verification line stays one line.
func onboardGroupLabel(members []string) string {
	if len(members) <= 2 {
		return strings.Join(members, ", ")
	}
	return fmt.Sprintf("%s and %d more", members[0], len(members)-1)
}

// describeOnboardChanges is one line per change a plan makes, per namespace:
// each table's DDL, whether the namespace carries it itself or on its shards,
// then its VSchema change, or the finalize when that is its only work.
func describeOnboardChanges(plan *apitypes.PlanResponse) []string {
	var lines []string
	for _, change := range plan.Changes {
		if change == nil {
			continue
		}
		// The namespace's rendered tables, read from its shards when they
		// carry its DDL, as the plan shows them.
		namespacePlan := &apitypes.PlanResponse{Changes: []*apitypes.SchemaChangeResponse{change}, Shards: plan.Shards}
		for _, tableChange := range namespacePlan.RenderedTables() {
			lines = append(lines, fmt.Sprintf("%s/%s (%s): %s", change.Namespace, tableChange.TableName, strings.ToLower(tableChange.ChangeType), onboardDDLPreview(schema.DialectForDatabaseType(plan.DatabaseType), tableChange.DDL)))
		}
		switch {
		case change.ShowsVSchemaChange():
			lines = append(lines, fmt.Sprintf("%s: vschema change", change.Namespace))
		case plan.FinalizesOnly(change):
			lines = append(lines, fmt.Sprintf("%s: engine finalize requested", change.Namespace))
		}
	}
	return lines
}

func onboardDDLPreview(dialect schema.Dialect, stmt string) string {
	runes := []rune(collapseDDL(dialect, stmt))
	if len(runes) > onboardVerifyDDLPreviewLimit {
		return string(runes[:onboardVerifyDDLPreviewLimit]) + "…"
	}
	return string(runes)
}

func outputSchemaPullRequestError(operation, database, environment string, err error) bool {
	var apiErr *client.APIError
	var connectionErr *client.ConnectionError
	if !errors.As(err, &apiErr) && !errors.As(err, &connectionErr) {
		return false
	}

	failure := templates.SchemaPullFailure{
		Operation:   operation,
		Database:    database,
		Environment: environment,
		Message:     err.Error(),
	}
	if apiErr != nil {
		failure.Status = apiErr.Status
		failure.ErrorCode = apiErr.ErrorCode
	}
	templates.WriteSchemaPullFailure(failure)
	return true
}

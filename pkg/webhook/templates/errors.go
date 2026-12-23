package templates

import (
	"fmt"
	"strings"
	"text/template"

	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/ui"
)

// SchemaErrorData contains data for rendering schema request error comments.
type SchemaErrorData struct {
	// ExperimentalStrataEnabled is set only from the server configuration.
	ExperimentalStrataEnabled bool

	// RequestedBy is the GitHub login that issued the command. Empty means the
	// command was system-triggered (an auto-plan from a pull request update).
	RequestedBy string
	Timestamp   string
	// Environment is the single environment the command targeted. Empty means
	// the command was not scoped to one environment: multi-environment plans
	// (including auto-plans) target every configured environment.
	Environment string
	// Environments is the set of environments this SchemaBot deployment
	// handles, rendered when Environment is empty. In a multi-deployment
	// topology each deployment is scoped to its own environments, so this
	// names the concrete environments the failed command covered. Empty means
	// the deployment is unscoped and the header omits the environment segment
	// rather than rendering filler.
	Environments []string
	DatabaseName string
	SchemaPath   string
	CommandName  string // "plan" or "apply"
	ErrorDetail  string
	// AvailableConfigs lists the configs a command without -d could have
	// targeted, rendered as the choices in the multiple databases comment.
	AvailableConfigs []AvailableConfigData
	// SearchedDirs lists the schema directories a database-scoped search was
	// limited to when GitHub truncated the repository tree. Empty when the
	// whole repository was searched.
	SearchedDirs []string
	// UnregisteredConfigs lists the schema configs whose database this
	// deployment has not registered and whose schema directory is under no
	// path it expects another deployment to report on.
	UnregisteredConfigs []UnregisteredSchemaConfigData
	// Deployment names the SchemaBot deployment making a claim about its own
	// registry: the one environment it serves. Empty when it serves several
	// or every environment, and the comment then renders the environment
	// header instead.
	Deployment string
	// DeploymentEnvironments names, in promotion order, the environments a
	// deployment serving several but not every environment speaks for, so a
	// claim about its registry says which environments it covers. Empty for a
	// deployment serving one environment (Deployment names it) or every one.
	DeploymentEnvironments []string
	// PlanProblems lists the statements in the schema files a refused plan
	// names. When set, the comment lists them with where each one is in
	// place of the error text.
	PlanProblems RefusedStatements
	// DatabaseType is the type of the database a refused plan was for, which
	// picks the guide section the PlanProblems list links. Empty links none.
	DatabaseType string
}

// UnregisteredSchemaConfigData identifies one schema config whose database the
// deployment posting the comment has not registered.
type UnregisteredSchemaConfigData struct {
	Database   string
	SchemaPath string
}

// AvailableConfigData identifies one config a command without -d could have
// targeted.
type AvailableConfigData struct {
	Database   string
	SchemaPath string
}

// unlistedAvailableConfigsLine is the line shown when no candidate configs are
// known. It points at where the database names live instead of repeating any
// error text.
const unlistedAvailableConfigsLine = "SchemaBot could not list them here. Each `schemabot.yaml` in this PR names its database under `database`."

// AvailableConfigLines renders each available config as its database and the
// directory holding it, as code spans the PR-supplied values cannot break out
// of. With no known configs it returns one fixed line.
func (d SchemaErrorData) AvailableConfigLines() []string {
	if len(d.AvailableConfigs) == 0 {
		return []string{unlistedAvailableConfigsLine}
	}
	lines := make([]string, 0, len(d.AvailableConfigs))
	for _, cfg := range d.AvailableConfigs {
		lines = append(lines, ui.CodeSpan(cfg.Database)+" ("+ui.CodeSpan(cfg.SchemaPath)+")")
	}
	return lines
}

// MultipleUnregisteredConfigs reports whether the error names more than one
// unregistered schema config, which renders them as a list.
func (d SchemaErrorData) MultipleUnregisteredConfigs() bool {
	return len(d.UnregisteredConfigs) > 1
}

// UnregisteredConfigLines renders each unregistered schema config as its
// schema directory and the database it declares, as code spans the
// PR-supplied values cannot break out of.
func (d SchemaErrorData) UnregisteredConfigLines() []string {
	lines := make([]string, 0, len(d.UnregisteredConfigs))
	for _, cfg := range d.UnregisteredConfigs {
		lines = append(lines, ui.CodeSpan(cfg.SchemaPath)+" declares database "+ui.CodeSpan(cfg.Database))
	}
	return lines
}

// DeploymentHeader renders the header segment naming the deployment that
// makes the claim, falling back to the environment header when the
// deployment serves more than one environment.
func (d SchemaErrorData) DeploymentHeader() string {
	if d.Deployment != "" {
		return "**Deployment**: " + ui.CodeSpan(d.Deployment)
	}
	return d.EnvironmentHeader()
}

// DeploymentSubject names the deployment making the claim as the subject of a
// sentence.
func (d SchemaErrorData) DeploymentSubject() string {
	switch {
	case d.Deployment != "":
		return "The " + flattenIdentifier(d.Deployment) + " SchemaBot deployment"
	case len(d.DeploymentEnvironments) > 0:
		return "The SchemaBot deployment serving " + ui.JoinWithAnd(inlineCodeList(d.DeploymentEnvironments))
	default:
		return "This SchemaBot deployment"
	}
}

// DeploymentSubjectLower is DeploymentSubject for use mid-sentence.
func (d SchemaErrorData) DeploymentSubjectLower() string {
	switch {
	case d.Deployment != "":
		return "the " + flattenIdentifier(d.Deployment) + " SchemaBot deployment"
	case len(d.DeploymentEnvironments) > 0:
		return "the SchemaBot deployment serving " + ui.JoinWithAnd(inlineCodeList(d.DeploymentEnvironments))
	default:
		return "this SchemaBot deployment"
	}
}

// SearchedDirsCode renders the directories a scoped search probed as code
// spans the paths cannot break out of.
func (d SchemaErrorData) SearchedDirsCode() []string {
	return inlineCodeList(d.SearchedDirs)
}

// DatabaseTypeOptions lists supported setup types, with Strata behind server opt-in.
func (d SchemaErrorData) DatabaseTypeOptions() string {
	if d.ExperimentalStrataEnabled {
		return "`mysql`, `postgres`, `vitess`, or `strata` (experimental)"
	}
	return "`mysql`, `postgres`, or `vitess`"
}

// DatabaseNameCode renders the database the command or the PR's config named
// as a code span the name cannot break out of.
func (d SchemaErrorData) DatabaseNameCode() string {
	return ui.CodeSpan(d.DatabaseName)
}

// DatabaseDeclarationCode renders the schemabot.yaml line that would declare
// the database the command named, as a code span the name cannot break out of.
func (d SchemaErrorData) DatabaseDeclarationCode() string {
	return ui.CodeSpan("database: " + d.DatabaseName)
}

// SetupConfigBlock renders a starter schemabot.yaml for the database the
// command named, inside a fence the name cannot close early; the name is kept
// to one line so the starter stays one declaration per line.
func (d SchemaErrorData) SetupConfigBlock() string {
	var sb strings.Builder
	writeFencedBlock(&sb, "yaml", "database: "+flattenIdentifier(d.DatabaseName)+"\ntype: mysql")
	return sb.String()
}

// SchemaPathCode renders the schema directory the PR's config declared as a
// code span the path cannot break out of.
func (d SchemaErrorData) SchemaPathCode() string {
	return ui.CodeSpan(d.SchemaPath)
}

// AllowedDirsKey renders the server config key that would authorize the
// database's schema directory, as one code span the database name cannot
// break out of.
func (d SchemaErrorData) AllowedDirsKey() string {
	return allowedDirsKey(d.DatabaseName)
}

func allowedDirsKey(database string) string {
	return ui.CodeSpan("databases." + database + ".allowed_dirs")
}

// EnvironmentHeader renders the environment header segment: the single
// environment the command targeted, or the deployment's environment scope
// when the command spanned environments (multi-environment plans, including
// auto-plans). Returns "" when neither is known so templates drop the
// segment — never an empty code span or a vague placeholder.
func (d SchemaErrorData) EnvironmentHeader() string {
	if d.Environment != "" {
		return "**Environment**: " + ui.CodeSpan(d.Environment)
	}
	switch len(d.Environments) {
	case 0:
		return ""
	case 1:
		return "**Environment**: " + ui.CodeSpan(d.Environments[0])
	default:
		return "**Environments**: " + strings.Join(inlineCodeList(d.Environments), ", ")
	}
}

// ExampleEnvironment is the -e value rendered inside pasteable usage
// examples: the requested environment when one was given, the deployment's
// sole environment when it is scoped to exactly one, otherwise a placeholder
// for the reader to fill in.
func (d SchemaErrorData) ExampleEnvironment() string {
	if d.Environment != "" {
		return d.Environment
	}
	if len(d.Environments) == 1 {
		return d.Environments[0]
	}
	return "<environment>"
}

// Attribution renders the footer attribution line: the requesting user for
// user-issued commands, or the automatic trigger for system-issued ones —
// never a bare @ mention.
func (d SchemaErrorData) Attribution() string {
	if d.RequestedBy == "" {
		return "*Triggered automatically by a pull request update at " + d.Timestamp + " UTC*"
	}
	return "*Requested by @" + d.RequestedBy + " at " + d.Timestamp + " UTC*"
}

// SchemaConfigDocs renders the documentation link for the repository-side
// schemabot.yaml. Every comment a first-time user can reach before they have a
// working config carries it: without one the comment states a requirement and
// leaves the reader to guess the rest of the file (UX-4).
func (d SchemaErrorData) SchemaConfigDocs() string {
	return glyph.Docs + " **Docs:** [Setting up `schemabot.yaml`](" + ui.SchemaConfigDocURL + ")"
}

const databaseNotFoundTemplate = "## " + glyph.Attention + ` Database Not Found

**Database**: {{.DatabaseNameCode}}{{with .EnvironmentHeader}} | {{.}}{{end}}

{{.Attribution}}

{{if .SearchedDirsCode}}No ` + "`schemabot.yaml`" + ` configuration with {{.DatabaseDeclarationCode}} was found in the schema directories configured for this database on the SchemaBot server:

{{range .SearchedDirsCode}}- {{.}}
{{end}}
This repository is too large for GitHub to return its full tree, so SchemaBot searched only those directories. Check that the ` + "`schemabot.yaml`" + ` for this database lives under one of them and that its ` + "`database`" + ` field matches the ` + "`-d`" + ` flag value.{{else}}No ` + "`schemabot.yaml`" + ` configuration with {{.DatabaseDeclarationCode}} was found in this repository.

Check that your ` + "`schemabot.yaml`" + ` file has the correct ` + "`database`" + ` field matching the ` + "`-d`" + ` flag value.{{end}}

{{.SchemaConfigDocs}}`

const databaseNotConfiguredTemplate = "## " + glyph.Attention + ` Database Not Configured

**Database**: {{.DatabaseNameCode}}{{with .EnvironmentHeader}} | {{.}}{{end}}

{{.Attribution}}

This SchemaBot instance has no {{.DatabaseNameCode}} entry under ` + "`databases`" + ` in its server configuration, so it cannot plan or apply schema changes for it. A ` + "`schemabot.yaml`" + ` declaring {{.DatabaseDeclarationCode}} is not enough on its own: the database also has to be configured on the SchemaBot server.

Check that the database name, from ` + "`-d`" + ` or from ` + "`schemabot.yaml`" + `, matches one this instance serves, or add the database to the server config.`

const databaseNotRegisteredTemplate = "## " + glyph.Attention + ` {{if .MultipleUnregisteredConfigs}}Databases Not Registered{{else}}Database Not Registered{{end}}

{{if .MultipleUnregisteredConfigs}}{{with .DeploymentHeader}}{{.}}

{{end}}{{else}}**Database**: {{.DatabaseNameCode}} | **Schema directory**: {{.SchemaPathCode}}{{with .DeploymentHeader}} | {{.}}{{end}}

{{end}}{{.Attribution}}

{{if .MultipleUnregisteredConfigs}}{{.DeploymentSubject}} has none of these databases under ` + "`databases`" + `, and none of these schema directories is under a path it expects another deployment to report on:

{{range .UnregisteredConfigLines}}- {{.}}
{{end}}
For each database that is new to SchemaBot, register it with its schema directory in the server config. For each one already registered, move its ` + "`schemabot.yaml`" + ` and schema files under the schema directory registered for it.{{else}}{{.DeploymentSubject}} has no {{.DatabaseNameCode}} entry under ` + "`databases`" + `, and this schema directory is not under any path it expects another deployment to report on.

If {{.DatabaseNameCode}} is new to SchemaBot, register it with this schema directory in the server config. If it is already registered, move the ` + "`schemabot.yaml`" + ` and its schema files under the schema directory registered for it.{{end}}`

const databaseRepoNotAllowedTemplate = "## " + glyph.Attention + ` Database Not Available to This Repository

**Database**: {{.DatabaseNameCode}}{{with .EnvironmentHeader}} | {{.}}{{end}}

{{.Attribution}}

The SchemaBot server configures {{.DatabaseNameCode}} to accept schema changes from other repositories only: this repository is not in the database's ` + "`allowed_repos`" + `, so no ` + "`schemabot.yaml`" + ` in it can manage the database and none was searched.

Add this repository to the database's ` + "`allowed_repos`" + ` in the server config if it should manage the database, or check that the database name, from ` + "`-d`" + ` or from ` + "`schemabot.yaml`" + `, names the right database.`

const repositoryTreeTruncatedTemplate = "## " + glyph.Attention + ` Repository Too Large to Search

{{if .DatabaseName}}**Database**: {{.DatabaseNameCode}}{{with .EnvironmentHeader}} | {{.}}{{end}}

{{else}}{{with .EnvironmentHeader}}{{.}}

{{end}}{{end}}{{.Attribution}}

GitHub returned a truncated repository tree, so SchemaBot could not search this repository for ` + "`schemabot.yaml`" + ` configurations. On a repository this large, SchemaBot searches only the schema directories configured on the SchemaBot server{{if .DatabaseName}}. For {{.DatabaseNameCode}}, those directories don't pin down where its config lives, either because the database is not configured on this instance or because its ` + "`allowed_dirs`" + ` leave the location open{{else}} for this repository's databases, and those do not bound where every config may live{{end}}.

{{if .DatabaseName}}Give the database an ` + "`allowed_dirs`" + ` entry naming its schema directory in the server config, or check that the database name, from ` + "`-d`" + ` or from ` + "`schemabot.yaml`" + `, matches one this instance serves.{{else}}Give each of this repository's databases an ` + "`allowed_dirs`" + ` entry naming its schema directory in the server config.{{end}}`

const invalidConfigTemplate = "## " + glyph.Attention + ` No Valid SchemaBot Configuration Found

{{with .EnvironmentHeader}}{{.}}

{{end}}{{.Attribution}}

The ` + "`schemabot.yaml`" + ` file must include ` + "`database`" + ` and ` + "`type`" + ` fields:

` + "```yaml" + `
database: your-database-name
type: mysql
` + "```" + `

- **database** (required): The database name
- **type** (required): {{.DatabaseTypeOptions}}

{{.SchemaConfigDocs}}`

const noConfigNoDatabaseTemplate = "## " + glyph.Info + ` No SchemaBot Configuration Found

{{with .EnvironmentHeader}}{{.}}

{{end}}{{.Attribution}}

No ` + "`schemabot.yaml`" + ` configuration file was found in this repository.

### Setup Instructions
Create a ` + "`schemabot.yaml`" + ` file in the directory holding the ` + "`.sql`" + ` files that declare your tables:

` + "```yaml" + `
database: your-database-name
type: mysql
` + "```" + `

` + "`type`" + `: {{.DatabaseTypeOptions}}

{{.SchemaConfigDocs}}

### If you already have a config
Use the ` + "`-d`" + ` flag to specify which database to {{.CommandName}}:

` + "```" + `
schemabot {{.CommandName}} -e {{.ExampleEnvironment}} -d <database-name>
` + "```" + ``

const noConfigWithDatabaseTemplate = "## " + glyph.Info + ` No SchemaBot Configuration Found

**Database**: {{.DatabaseNameCode}}{{with .EnvironmentHeader}} | {{.}}{{end}}

{{.Attribution}}

No ` + "`schemabot.yaml`" + ` configuration file exists in this repository.

### Setup Instructions
Create a ` + "`schemabot.yaml`" + ` file in the directory holding the ` + "`.sql`" + ` files that declare your tables:

{{.SetupConfigBlock}}
` + "`type`" + `: {{.DatabaseTypeOptions}}

{{.SchemaConfigDocs}}`

const configOutsideAllowedDirsTemplate = "## " + glyph.Attention + ` SchemaBot Configuration Not Authorized

**Database**: {{.DatabaseNameCode}}{{with .EnvironmentHeader}} | {{.}}{{end}}

{{.Attribution}}

SchemaBot found a ` + "`schemabot.yaml`" + ` configuration, but {{.DeploymentSubjectLower}} is not configured to manage its schema directory.

**Schema directory**: {{.SchemaPathCode}}

Add this directory to {{.AllowedDirsKey}} in the server config, or move the schema config and files under an allowed directory.`

const unmanagedSchemaConfigsNoticeTemplate = "## " + glyph.Attention + ` Schema Changes Not Managed by SchemaBot
{{with .Environments}}
**Environments**: {{.}}
{{end}}
This PR changes schema under the following path(s), which SchemaBot is not configured to manage in any environment:

{{range .Configs}}- {{.SchemaPath}} — declares database {{.Database}}
{{end}}{{.OmittedLine}}
These schema changes will **not** be planned or applied in any environment, and the SchemaBot checks on this PR do not cover them.

If SchemaBot should manage them, add the directory to the database's ` + "`allowed_dirs`" + ` in the server config. Otherwise, remove these schema changes from this PR.`

const multipleConfigsTemplate = "## " + glyph.Attention + ` Multiple Databases Detected

{{with .EnvironmentHeader}}{{.}}

{{end}}{{.Attribution}}

This repository has multiple ` + "`schemabot.yaml`" + ` configurations.

### Available Databases

{{range .AvailableConfigLines}}- {{.}}
{{end}}

### How to specify a database

Use the ` + "`-d`" + ` flag:

` + "```" + `
schemabot {{.CommandName}} -e {{.ExampleEnvironment}} -d <database-name>
` + "```" + ``

const commandFailedHeaderTemplate = "## " + glyph.Failed + ` {{.CommandName}} Failed

{{with .EnvironmentHeader}}{{.}}

{{end}}{{.Attribution}}`

// nothingToControlTemplate answers a control command that found nothing to
// act on. The command did not fail, so the heading names the outcome.
const nothingToControlTemplate = "## " + glyph.Info + ` Nothing to {{.CommandName}}

{{with .EnvironmentHeader}}{{.}}

{{end}}{{.Attribution}}

{{.ErrorDetail}}`

// commandOutcomeUnknownTemplate answers a command whose driver stopped before
// it recorded what the command did. The command may have finished, so the
// heading claims no failure.
const commandOutcomeUnknownTemplate = "## " + glyph.Attention + ` {{.CommandName}} Outcome Unknown

{{with .EnvironmentHeader}}{{.}}

{{end}}{{.Attribution}}

{{.ErrorDetail}}`

const genericErrorTemplate = commandFailedHeaderTemplate + `

### Error

> {{.ErrorDetail}}`

// Compiled templates.
var (
	tmplDatabaseNotFound      = template.Must(template.New("databaseNotFound").Parse(databaseNotFoundTemplate))
	tmplDatabaseNotConfig     = template.Must(template.New("databaseNotConfigured").Parse(databaseNotConfiguredTemplate))
	tmplDatabaseNotRegistered = template.Must(template.New("databaseNotRegistered").Parse(databaseNotRegisteredTemplate))
	tmplRepoTreeTruncated     = template.Must(template.New("repositoryTreeTruncated").Parse(repositoryTreeTruncatedTemplate))
	tmplDatabaseRepoDenied    = template.Must(template.New("databaseRepoNotAllowed").Parse(databaseRepoNotAllowedTemplate))
	tmplInvalidConfig         = template.Must(template.New("invalidConfig").Parse(invalidConfigTemplate))
	tmplNoConfigNoDatabase    = template.Must(template.New("noConfigNoDatabase").Parse(noConfigNoDatabaseTemplate))
	tmplNoConfigWithDatabase  = template.Must(template.New("noConfigWithDatabase").Parse(noConfigWithDatabaseTemplate))
	tmplConfigNotAuthorized   = template.Must(template.New("configOutsideAllowedDirs").Parse(configOutsideAllowedDirsTemplate))
	tmplUnmanagedNotice       = template.Must(template.New("unmanagedSchemaConfigsNotice").Parse(unmanagedSchemaConfigsNoticeTemplate))
	tmplMultipleConfigs       = template.Must(template.New("multipleConfigs").Parse(multipleConfigsTemplate))
	tmplGenericError          = template.Must(template.New("genericError").Parse(genericErrorTemplate))
	tmplCommandFailedHeader   = template.Must(template.New("commandFailedHeader").Parse(commandFailedHeaderTemplate))
	tmplNothingToControl      = template.Must(template.New("nothingToControl").Parse(nothingToControlTemplate))
	tmplCommandOutcomeUnknown = template.Must(template.New("commandOutcomeUnknown").Parse(commandOutcomeUnknownTemplate))
)

// RenderDatabaseNotFound renders the "database not found" error comment. When
// SearchedDirs is set, the search was limited to those directories because the
// repository tree was truncated, and the comment says so instead of claiming
// the whole repository was searched.
func RenderDatabaseNotFound(data SchemaErrorData) string {
	return offerSupportChannel(renderTemplate(tmplDatabaseNotFound, data))
}

// RenderDatabaseNotConfigured renders the error shown when a command names a
// database this SchemaBot instance has no server-side configuration for. It is
// distinct from Database Not Found: the repository may well hold a correct
// schemabot.yaml, and the remedy is server-side.
func RenderDatabaseNotConfigured(data SchemaErrorData) string {
	return offerSupportChannel(renderTemplate(tmplDatabaseNotConfig, data))
}

// RenderDatabaseNotRegistered renders the error the aggregate leader posts
// when the PR's schema config declares a database its own registry lacks and
// sits under no path it expects another deployment to report on. The claim is
// scoped to the deployment posting it: another deployment on the repository
// may still register the database. data.UnregisteredConfigs names every such
// config; one config renders in the header, several as a list.
func RenderDatabaseNotRegistered(data SchemaErrorData) string {
	if len(data.UnregisteredConfigs) == 1 {
		data.DatabaseName = data.UnregisteredConfigs[0].Database
		data.SchemaPath = data.UnregisteredConfigs[0].SchemaPath
	}
	return offerSupportChannel(renderTemplate(tmplDatabaseNotRegistered, data))
}

// RenderRepositoryTreeTruncated renders the error shown when GitHub truncated
// the repository tree and the server-side schema directories could not bound
// the search, so config discovery failed closed.
func RenderRepositoryTreeTruncated(data SchemaErrorData) string {
	return offerSupportChannel(renderTemplate(tmplRepoTreeTruncated, data))
}

// RenderDatabaseRepoNotAllowed renders the error comment for a database-scoped
// command naming a database the SchemaBot server configures, but whose
// allowed_repos exclude this repository.
func RenderDatabaseRepoNotAllowed(data SchemaErrorData) string {
	return offerSupportChannel(renderTemplate(tmplDatabaseRepoDenied, data))
}

// RenderInvalidConfig renders the "invalid config" error comment.
func RenderInvalidConfig(data SchemaErrorData) string {
	return offerSupportChannel(renderTemplate(tmplInvalidConfig, data))
}

// RenderNoConfig renders the "no config found" error comment.
func RenderNoConfig(data SchemaErrorData) string {
	if data.DatabaseName == "" {
		return renderTemplate(tmplNoConfigNoDatabase, data)
	}
	return renderTemplate(tmplNoConfigWithDatabase, data)
}

// RenderConfigNotAuthorizedLine renders the same explanation as
// RenderConfigNotAuthorized on one line, for surfaces that carry a command's
// failure as an error string rather than a comment of its own. The schema
// directory and database name come from the PR's own config, so both render
// as code spans they cannot break out of.
func RenderConfigNotAuthorizedLine(database, schemaPath string) string {
	return strings.Join([]string{
		"SchemaBot found a `schemabot.yaml` configuration, but this SchemaBot deployment is not configured to manage its schema directory.",
		"Schema directory: " + ui.CodeSpan(schemaPath) + ".",
		"Add this directory to " + allowedDirsKey(database) + " in the server config, or move the schema config and files under an allowed directory.",
	}, " ")
}

// RenderConfigNotAuthorized renders the error shown when schemabot.yaml exists
// but its schema directory is outside the server-side allowed_dirs boundary.
func RenderConfigNotAuthorized(data SchemaErrorData) string {
	return offerSupportChannel(renderTemplate(tmplConfigNotAuthorized, data))
}

// UnmanagedSchemaConfigNoticeData identifies one schema config discovered in
// a PR that this deployment is not configured to manage.
type UnmanagedSchemaConfigNoticeData struct {
	Database   string
	SchemaPath string
}

// RenderUnmanagedSchemaConfigsNotice renders the notice posted when a PR
// changes schema under configs this deployment is not authorized to manage
// and no other deployment is expected to handle them. Only a deployment
// serving every environment posts it, so the claim covers every environment,
// and environments names them in promotion order; the header is omitted when
// none are known. The database names and paths come from the PR's own
// schemabot.yaml files — untrusted input — so each is normalized into a safe
// inline code span before rendering. A PR can declare any number of configs,
// with names of any length, so the notice names those boundUnmanagedConfigs
// fits and counts the rest.
func RenderUnmanagedSchemaConfigsNotice(environments []string, configs []UnmanagedSchemaConfigNoticeData) string {
	configs, omitted := boundUnmanagedConfigs(configs, maxUnmanagedConfigsListBytes)
	normalized := make([]UnmanagedSchemaConfigNoticeData, len(configs))
	for i, cfg := range configs {
		normalized[i] = UnmanagedSchemaConfigNoticeData{
			Database:   ui.CodeSpan(cfg.Database),
			SchemaPath: ui.CodeSpan(cfg.SchemaPath),
		}
	}
	var sb strings.Builder
	data := struct {
		Environments string
		Configs      []UnmanagedSchemaConfigNoticeData
		OmittedLine  string
	}{Environments: strings.Join(inlineCodeList(environments), ", "), Configs: normalized, OmittedLine: unmanagedConfigsOmitted(omitted)}
	if err := tmplUnmanagedNotice.Execute(&sb, data); err != nil {
		return fmt.Sprintf("Error rendering template: %v", err)
	}
	return offerSupportChannel(sb.String())
}

// maxUnmanagedConfigsListed is how many unmanaged schema configs the notice,
// the plan note and the passing check summary each name. They are
// informational, so a reader needs a sample and a count, not every config.
const maxUnmanagedConfigsListed = 20

// maxUnmanagedConfigsListBytes bounds the length of each of those lists, well
// under the comment and Check Run text limits GitHub rejects a post over. The
// database names and paths come from the PR and have no length limit, so a
// config whose line would pass the bound is counted rather than named.
const maxUnmanagedConfigsListBytes = 16 << 10

// unmanagedConfigsOmittedLine counts the configs a list leaves out and tells
// the reader how to find them, since no other comment on the PR names them.
const unmanagedConfigsOmittedLine = "- and %d more. Each is a directory with a `schemabot.yaml` file and a schema file this PR changes.\n"

// unmanagedConfigLine is the line a list gives one config. The notice words
// its line slightly differently, a few bytes longer, which the margin under
// GitHub's limits absorbs.
func unmanagedConfigLine(cfg UnmanagedSchemaConfigNoticeData) string {
	return fmt.Sprintf("- %s declares database %s\n", ui.CodeSpan(cfg.SchemaPath), ui.CodeSpan(cfg.Database))
}

// boundUnmanagedConfigs returns the configs a list names and how many it
// leaves out. It names at most maxUnmanagedConfigsListed, and stops before the
// first config whose line would take the list past budget bytes.
func boundUnmanagedConfigs(configs []UnmanagedSchemaConfigNoticeData, budget int) (listed []UnmanagedSchemaConfigNoticeData, omitted int) {
	n := 0
	for _, cfg := range configs[:min(len(configs), maxUnmanagedConfigsListed)] {
		budget -= len(unmanagedConfigLine(cfg))
		if budget < 0 {
			break
		}
		n++
	}
	return configs[:n], len(configs) - n
}

// unmanagedConfigsOmitted renders the omitted line, or nothing when a list
// names every config.
func unmanagedConfigsOmitted(omitted int) string {
	if omitted == 0 {
		return ""
	}
	return fmt.Sprintf(unmanagedConfigsOmittedLine, omitted)
}

// RenderUnmanagedSchemaPassingCheck renders the title and summary of the
// passing aggregate Check Run for a PR whose schema changes all sit under
// configs this deployment does not manage. "No schema files changed" would be
// false there: the PR does change schema, just none this deployment plans.
// environment names the environment the Check Run covers, empty for a
// deployment serving every environment. The database names and paths come
// from the PR's own schemabot.yaml files, so each renders as a code span it
// cannot break out of. A PR can declare any number of configs, with names of
// any length, so the summary names those boundUnmanagedConfigs fits within
// maxUnmanagedConfigsListBytes, counting its header, and counts the rest. That
// keeps it inside the Check Run text limit GitHub rejects a post over.
func RenderUnmanagedSchemaPassingCheck(environment string, configs []UnmanagedSchemaConfigNoticeData) (title, summary string) {
	scope := "in any environment"
	title = "No schema changes managed by SchemaBot"
	if environment != "" {
		scope = "in " + ui.CodeSpan(environment)
		title = "No schema changes managed in " + flattenIdentifier(environment)
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "This PR changes schema only under paths SchemaBot does not manage %s, so there is nothing to plan or apply %s:\n\n", scope, scope)
	listed, omitted := boundUnmanagedConfigs(configs, maxUnmanagedConfigsListBytes-sb.Len())
	for _, cfg := range listed {
		sb.WriteString(unmanagedConfigLine(cfg))
	}
	sb.WriteString(unmanagedConfigsOmitted(omitted))
	return title, sb.String()
}

// RenderUnmanagedSchemaPlanNote renders the note a plan comment carries when
// the PR also changes schema under configs this deployment does not manage.
// An environment-scoped deployment posts no separate notice, since a sibling
// serving another environment may manage those configs, so the plan comment
// is where the PR shows that this deployment left them out. environments
// names the environments this deployment serves, and the note makes no claim
// about any other. It renders nothing when configs is empty. The database
// names and paths come from the PR's own schemabot.yaml files, so each renders
// as a code span it cannot break out of. The note is sized into the plan
// comment's reserve, so it names those boundUnmanagedConfigs fits and counts
// the rest, which keeps it from using up the room the plan's DDL needs.
func RenderUnmanagedSchemaPlanNote(environments []string, configs []UnmanagedSchemaConfigNoticeData) string {
	if len(configs) == 0 {
		return ""
	}
	listed, omitted := boundUnmanagedConfigs(configs, maxUnmanagedConfigsListBytes)
	var sb strings.Builder
	fmt.Fprintf(&sb, "%s This PR also changes schema under paths SchemaBot does not manage in %s, so this plan does not cover them:\n\n",
		glyph.Info, ui.JoinWithAnd(inlineCodeList(environments)))
	for _, cfg := range listed {
		sb.WriteString(unmanagedConfigLine(cfg))
	}
	sb.WriteString(unmanagedConfigsOmitted(omitted))
	return sb.String()
}

// PreviewCommentUnmanagedSchemaConfigsNotice renders a sample notice for
// schema changes under configs this deployment does not manage, with the
// support-channel footer a configured deployment appends to it.
func PreviewCommentUnmanagedSchemaConfigsNotice() string {
	return RenderSupportChannelFooter(RenderUnmanagedSchemaConfigsNotice([]string{"staging", "production"}, []UnmanagedSchemaConfigNoticeData{
		{Database: "inventory", SchemaPath: "services/inventory/schema"},
	}), previewSupportChannel())
}

// RenderMultipleConfigs renders the "multiple configs" error comment.
func RenderMultipleConfigs(data SchemaErrorData) string {
	return offerSupportChannel(renderTemplate(tmplMultipleConfigs, data))
}

// RenderGenericError renders a generic error comment.
func RenderGenericError(data SchemaErrorData) string {
	// Capitalize command name for header
	data.CommandName = capitalizeFirst(data.CommandName)
	if refusal, ok := renderPlanRefusal(data); ok {
		return offerSupportChannel(refusal)
	}
	// The error detail is untrusted engine or infrastructure error text:
	// sanitize it, escape HTML, write mentions as code, and keep a multi-line
	// message inside the blockquote so it cannot leak endpoints, inject markup,
	// notify anyone, or escape into the surrounding comment structure.
	data.ErrorDetail = quoteBlockLines(errorDetailMarkdown(sanitizeCommentError(data.ErrorDetail)))
	return offerSupportChannel(renderTemplate(tmplGenericError, data))
}

// RenderNothingToControl answers a control command that has nothing left to
// act on, such as a stop of a schema change that already finished, or a start
// that a stop sent after it keeps from running.
// ErrorDetail is the line that says why. It is sanitized like any error
// detail, but shown as a sentence rather than quoted as an error.
func RenderNothingToControl(data SchemaErrorData) string {
	data.CommandName = capitalizeFirst(data.CommandName)
	data.ErrorDetail = errorDetailMarkdown(sanitizeCommentError(data.ErrorDetail))
	return renderTemplate(tmplNothingToControl, data)
}

// RenderCommandOutcomeUnknown answers a command SchemaBot stopped driving
// before it recorded an outcome, so it cannot say whether the command ran.
// ErrorDetail is the line that says what to check before running it again.
func RenderCommandOutcomeUnknown(data SchemaErrorData) string {
	data.CommandName = capitalizeFirst(data.CommandName)
	data.ErrorDetail = errorDetailMarkdown(sanitizeCommentError(data.ErrorDetail))
	return renderTemplate(tmplCommandOutcomeUnknown, data)
}

// renderPlanRefusal lists the statements a refused plan names, with where each
// one is, and offers a push rather than a re-run: the plan is refused again
// until the files change.
func renderPlanRefusal(data SchemaErrorData) (string, bool) {
	if len(data.PlanProblems.Problems) == 0 {
		return "", false
	}
	var sb strings.Builder
	sb.WriteString(renderTemplate(tmplCommandFailedHeader, data))
	sb.WriteString("\n\n")
	if !writePlanProblems(&sb, data.PlanProblems, newPlanProblemBudget()) {
		return "", false
	}
	sb.WriteString(glyph.Attention + " The plan runs once these statements change. Fix them in the schema files and push a commit.\n")
	writeSchemaFileGuide(&sb, data.DatabaseType)
	return sb.String(), true
}

// RenderInvalidCommand generates an error message for unrecognized commands.
func RenderInvalidCommand() string {
	return offerSupportChannel("## " + glyph.Failed + " Invalid Command\n\nThat command wasn't recognized. Available commands:\n\n" + commandReference())
}

// RenderInvalidEnv generates an error message when the -e value does not name
// a configured environment — whether malformed (e.g. a flag glued onto the
// value by a missing space) or simply not an environment any instance
// handles. The configured environment names are normalized for markdown
// display so an unexpected character cannot break the comment.
func RenderInvalidEnv(action string, available []string) string {
	quoted := inlineCodeList(available)
	availableLine := ""
	if len(quoted) > 0 {
		availableLine = "\n**Available environments**: " + strings.Join(quoted, ", ") + "\n"
	}
	return offerSupportChannel(fmt.Sprintf("## "+glyph.Failed+` Invalid Environment

`+"`-e`"+` must name one of the configured environments.
%s
**Usage**: `+"`schemabot %s -e <environment> [flags]`", availableLine, action))
}

// inlineCodeList renders each value as a code span, ready to join into a
// comma-separated list.
func inlineCodeList(values []string) []string {
	quoted := make([]string, len(values))
	for i, v := range values {
		quoted[i] = ui.CodeSpan(v)
	}
	return quoted
}

// RenderMissingEnv generates an error message when -e flag is missing.
func RenderMissingEnv(action string) string {
	return offerSupportChannel(fmt.Sprintf("## "+glyph.Failed+` Missing Argument

You'll need to specify which environment to target with the `+"`-e`"+` flag.

**Usage**: `+"`schemabot %s -e <environment>`"+`

**Example**:
`+"```"+`
schemabot %s -e staging
`+"```", action, action))
}

// RenderControlMissingEnv answers a control command that names an apply but
// omits -e. The apply's own environment is known, so the reply gives the
// exact command to run rather than a placeholder.
func RenderControlMissingEnv(action, applyID, environment string) string {
	return offerSupportChannel(fmt.Sprintf("## "+glyph.Failed+` Missing Argument

`+"`schemabot %s`"+` needs the environment of the apply it controls. Apply `+"`%s`"+` runs in `+"`%s`"+`, so comment:
`+"```"+`
schemabot %s %s -e %s
`+"```", action, applyID, environment, action, applyID, environment))
}

func renderTemplate(tmpl *template.Template, data SchemaErrorData) string {
	var sb strings.Builder
	if err := tmpl.Execute(&sb, data); err != nil {
		return fmt.Sprintf("Error rendering template: %v", err)
	}
	return sb.String()
}

// MemberPlanBlockedDetail is the error line for an apply whose creation refused
// one rollout target's own plan for a change its engine refuses. It is built
// from the target's name and the table rather than from the refusal's error
// text, and it names the target so the operator looks for the change under
// that target's plan instead of in the primary plan.
func MemberPlanBlockedDetail(target, table string) string {
	return fmt.Sprintf("Target %s has a change on table %s that its engine refuses to execute, so nothing was applied. Fix what that target's plan names as the reason, then run the command again.",
		ui.CodeSpan(target), ui.CodeSpan(table))
}

// MemberPlanUnsafeWithoutOptInDetail is the error line for an apply whose
// creation refused one rollout target's own plan for an unsafe change, on an
// apply created without `--allow-unsafe`. Like MemberPlanBlockedDetail, it is
// built from names SchemaBot controls; table is empty for a VSchema change in
// namespace.
func MemberPlanUnsafeWithoutOptInDetail(target, table, namespace string) string {
	subject := "table " + ui.CodeSpan(table)
	if table == "" {
		subject = "the VSchema of namespace " + ui.CodeSpan(namespace)
	}
	return fmt.Sprintf("Target %s has an unsafe change on %s, so nothing was applied. Run the command again with `--allow-unsafe` to apply it.",
		ui.CodeSpan(target), subject)
}

// MemberPlanUndisclosedUnsafeDetail is the error line for an apply whose
// creation refused one rollout target's own plan for an unsafe change the
// comment behind the apply did not show: it showed one plan, which does not
// carry the change. No `--allow-unsafe` covers a change the comment never
// disclosed, so the line points at a fresh apply, whose comment shows each
// target's own plan, and says that is what lets `--allow-unsafe` consent to the
// change. Like
// MemberPlanBlockedDetail, it is built from names SchemaBot controls; table is
// empty for a VSchema change in namespace.
func MemberPlanUndisclosedUnsafeDetail(target, table, namespace string) string {
	subject := "table " + ui.CodeSpan(table)
	if table == "" {
		subject = "the VSchema of namespace " + ui.CodeSpan(namespace)
	}
	return fmt.Sprintf("Target %s has an unsafe change on %s that the plan comment never showed, so nothing was applied. Run apply again for this environment: its comment shows each target's own plan, and `--allow-unsafe` can then consent to this change.",
		ui.CodeSpan(target), subject)
}

// The plan refusal details below answer a dispatch whose stored plan cannot be
// applied as it stands. Each is built from the plan identifier and the names
// SchemaBot stored with the plan rather than from the refusal's error text,
// and ends in replan: the command that creates a plan the dispatch can run.

// PlanNotFoundDetail is the error line for a dispatch whose stored plan no
// longer exists.
func PlanNotFoundDetail(planID, replan string) string {
	return fmt.Sprintf("Plan %s no longer exists, so nothing was applied. %s", ui.CodeSpan(planID), replan)
}

// PlanEnvironmentMismatchDetail is the error line for a dispatch whose stored
// plan was created for a different environment than the command targets.
func PlanEnvironmentMismatchDetail(planID, planEnvironment, requestedEnvironment, replan string) string {
	return fmt.Sprintf("Plan %s was created for %s, not %s, so nothing was applied. %s",
		ui.CodeSpan(planID), ui.CodeSpan(planEnvironment), ui.CodeSpan(requestedEnvironment), replan)
}

// PlanRoutingMetadataDetail is the error line for a dispatch whose stored plan
// lacks a routing field (deployment or target), so SchemaBot cannot tell where
// to run it.
func PlanRoutingMetadataDetail(planID, field, replan string) string {
	return fmt.Sprintf("Plan %s was stored without its %s, so SchemaBot cannot route it and nothing was applied. %s",
		ui.CodeSpan(planID), ui.CodeSpan(field), replan)
}

package ui

import "strings"

// DocsBaseURL is the prefix SchemaBot builds every documentation link it
// renders from. It is deliberately the project's canonical public home rather
// than a value derived from the configured GitHub host: that host serves
// users' schema repositories, which do not carry this project's docs, so a
// host-derived link would always be broken.
const DocsBaseURL = "https://github.com/block/schemabot/blob/main/docs/"

// Documentation links rendered on user- and operator-facing surfaces. Each
// names the one page that answers the question its surface raises, so a reader
// who has only the rendered comment in front of them still has somewhere to go
// (UX-4). Every link here is checked against the docs tree, so a page that
// moves or a heading that is reworded fails a test rather than shipping a
// comment that sends a first-time user to a 404.
const (
	// SchemaConfigDocURL documents the repository-side schemabot.yaml: which
	// fields it takes, where in the repository it belongs, and the schema
	// directory that sits beside it.
	SchemaConfigDocURL = DocsBaseURL + "github-app-setup.md#6-add-schemabotyaml-config-to-your-repository"

	// MySQLThrottleDocURL explains each Spirit throttle signal and how to
	// remediate it. Throttle tips cover only Spirit signals, so the link goes to
	// the MySQL guide; another engine documents its own signals on its page.
	// Rendered next to a throttle tip so an operator can jump from the
	// one-line tip to the full prose.
	MySQLThrottleDocURL = DocsBaseURL + "mysql.md#throttling"

	// DirectExecutionDocURL documents how a direct statement takes its
	// table's metadata lock: the wait, the kill, its attempts, and the
	// blockers it spares. Rendered in the direct-execution disclosure, which
	// names those limits without printing the values the policy and the
	// engine own.
	DirectExecutionDocURL = DocsBaseURL + "direct-execution.md"

	// PrimaryKeyDocURL explains how to choose a primary key for a MySQL table.
	// Rendered as related guidance under a plan whose lint findings include a
	// table without a suitable primary key.
	PrimaryKeyDocURL = DocsBaseURL + "mysql.md#choosing-a-primary-key"

	// RenameDocURL explains how to rename a column or table without breaking
	// the application that reads it. Rendered as related guidance under a plan
	// whose lint findings include a rename.
	RenameDocURL = DocsBaseURL + "pre-merge-workflow.md#renaming-a-column-or-table"

	// PostgresSchemaFileDocURL lists what a PostgreSQL schema file may hold
	// and the fix for each statement it may not. Rendered under a plan that
	// refuses statements in PostgreSQL schema files.
	PostgresSchemaFileDocURL = DocsBaseURL + "postgresql.md#what-a-schema-file-holds"

	// AWSRunForRealDocURL is how to run SchemaBot on AWS for real once
	// someone has tried it: their own network, storage, databases and GitHub
	// App. Rendered at the end of aws create, next to export and destroy.
	AWSRunForRealDocURL = DocsBaseURL + "aws.md#run-it-for-real"

	// ResumeWindowDocURL explains a stopped MySQL schema change's checkpoint:
	// what sets the deadline to resume it and how to keep it longer. Linked
	// from the checkpoint named in a stopped change's deadline to resume.
	ResumeWindowDocURL = DocsBaseURL + "mysql.md#checkpointing-and-resuming-a-change"
)

// DocLinks is every documentation link rendered on a user-facing surface. The
// link-validity test walks this set, so a new link is covered by adding it
// here rather than by remembering to extend a test.
var DocLinks = []string{
	SchemaConfigDocURL,
	MySQLThrottleDocURL,
	DirectExecutionDocURL,
	PrimaryKeyDocURL,
	RenameDocURL,
	PostgresSchemaFileDocURL,
	AWSRunForRealDocURL,
	ResumeWindowDocURL,
}

// DocRef is the short form a documentation link is displayed as on a terminal:
// the page's path inside the repository, such as "docs/mysql.md", the way a
// PR is displayed as "owner/repo#pr". It identifies the page on its own when a
// terminal drops the hyperlink escape, and stays short enough to sit on one
// line beside a label. A section anchor stays on the link target but is left
// off the display, since the page is what the reader recognizes. A URL outside
// the docs tree has no shorter form and is returned whole.
func DocRef(url string) string {
	path, ok := strings.CutPrefix(url, DocsBaseURL)
	if !ok {
		return url
	}
	if page, _, hasAnchor := strings.Cut(path, "#"); hasAnchor {
		path = page
	}
	return "docs/" + path
}

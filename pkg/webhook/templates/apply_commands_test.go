package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
)

// The rejection lists the teams and users allowed to run the command, so a
// blocked user knows who to ask instead of guessing at the access model. The
// database's own operators lead in their own section — mirroring the
// review-required comment — with the broader admins as an explicit fallback.
// Principals render as @-mentions, the same as the review-required comment's
// reviewer list.
func TestRenderPRCommandNotAuthorizedListsPrincipals(t *testing.T) {
	out := RenderPRCommandNotAuthorized(ActorAuthorizationCommentData{
		RequestedBy: "dave", CommandName: "apply", Database: "orders", Environment: "production",
		OperatorPrincipals: []string{"octocat/orders-operators", "lee"},
		OtherPrincipals:    []string{"octocat/db-admins", "kara"},
	})
	require.Contains(t, out, "@dave is not authorized")
	require.Contains(t, out, "**Operators of `orders`**")
	require.Contains(t, out, "**Other authorized teams and users**")
	require.Contains(t, out, "- @octocat/orders-operators")
	require.Contains(t, out, "- @lee")
	require.Contains(t, out, "- @octocat/db-admins")
	require.Contains(t, out, "- @kara")
	operatorsIdx := strings.Index(out, "- @octocat/orders-operators")
	othersIdx := strings.Index(out, "- @octocat/db-admins")
	require.Less(t, operatorsIdx, othersIdx, "the database's operators lead the list")
	require.Contains(t, out, "request membership in one of the teams above", "teams are listed, so joining one is offered")

	noOperators := RenderPRCommandNotAuthorized(ActorAuthorizationCommentData{
		RequestedBy: "dave", CommandName: "apply", Database: "orders", Environment: "production",
		OtherPrincipals: []string{"octocat/db-admins", "kara"},
	})
	require.Contains(t, noOperators, "**Who can run this command**")
	require.Contains(t, noOperators, "- @octocat/db-admins")
	require.NotContains(t, noOperators, "Operators of", "a database with no operators renders one flat list")

	usersOnly := RenderPRCommandNotAuthorized(ActorAuthorizationCommentData{
		RequestedBy: "dave", CommandName: "apply", Database: "orders", Environment: "production",
		OperatorPrincipals: []string{"kara"},
		OtherPrincipals:    []string{"lee"},
	})
	require.Contains(t, usersOnly, "Ask one of them to run it.")
	require.NotContains(t, usersOnly, "request membership", "no teams are listed, so there is no team to join")

	fallback := RenderPRCommandNotAuthorized(ActorAuthorizationCommentData{
		RequestedBy: "dave", CommandName: "apply", Database: "orders", Environment: "production",
	})
	require.Contains(t, fallback, "A configured SchemaBot admin/database operator must run this command.")
	require.NotContains(t, fallback, "Who can run this command")

	otherOrg := RenderPRCommandNotAuthorized(ActorAuthorizationCommentData{
		RequestedBy: "dave", CommandName: "apply", Database: "orders", Environment: "production",
		RepoOrgWithoutTeams: "octocat",
	})
	require.Contains(t, otherOrg, "Every team allowed to run this command belongs to another GitHub organization, and only teams of `octocat` can act on this repository's PRs.")
	require.NotContains(t, otherOrg, "A configured SchemaBot admin/database operator must run this command.")
}

func TestRenderBaseSchemaFreshnessRejection(t *testing.T) {
	t.Run("stale schema path", func(t *testing.T) {
		out := RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
			RequestedBy: "alice",
			Database:    "orders",
			Environment: "production",
			SchemaPath:  "schema/orders",
		})

		require.Contains(t, out, "Apply rejected — base schema is newer")
		require.Contains(t, out, "`schema/orders`")
		require.Contains(t, out, "newer changes")
		require.Contains(t, out, "not included in this PR")
		require.Contains(t, out, "could revert those changes")
		require.Contains(t, out, "Merge or rebase")
		require.Contains(t, out, "@alice")
	})

	t.Run("a database sharing the schema changed", func(t *testing.T) {
		out := RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
			Database:         "shop_sharded",
			Environment:      "production",
			SchemaPath:       "schema/shop",
			SharedSchemaPeer: "shop",
		})

		require.Contains(t, out, "newer changes to `schema/shop`, the schema of `shop`, which shares a schema with this database")
		require.Contains(t, out, "compared with the older version")
		require.Contains(t, out, "Merge or rebase")
		require.NotContains(t, out, "schema directory")
	})

	t.Run("the change is under a symlink target the schema directory reads", func(t *testing.T) {
		out := RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
			Database:    "orders",
			Environment: "staging",
			SchemaPath:  "db/staging",
			LinkTarget:  "shared/orders",
		})

		require.Contains(t, out, "The base branch contains newer changes to `shared/orders` that are not included in this PR. The schema directory `db/staging` reads those files through a symlink, so applying this branch could revert those changes.")
		require.Contains(t, out, "could revert those changes")
		require.Contains(t, out, "Merge or rebase")
		require.NotContains(t, out, "newer changes to the schema directory")
	})

	t.Run("a database sharing the schema changed under a symlink target", func(t *testing.T) {
		out := RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
			Database:         "shop_sharded",
			Environment:      "production",
			SchemaPath:       "schema/shop",
			LinkTarget:       "shared/shop",
			SharedSchemaPeer: "shop",
		})

		require.Contains(t, out, "newer changes to `shared/shop`, which `schema/shop`, the schema of `shop`, reads through a symlink")
		require.Contains(t, out, "shares a schema with this one")
		require.Contains(t, out, "compared with the older version")
		require.Contains(t, out, "Merge or rebase")
	})

	// A link target is a path the repository chose, so it stays inside one code
	// span: no backtick closes it early, no newline starts a new block, and a
	// mention or HTML tag in it renders as text.
	t.Run("a hostile link target stays in one code span", func(t *testing.T) {
		out := RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
			Database:    "orders",
			Environment: "staging",
			SchemaPath:  "db/staging",
			LinkTarget:  "a`b\n@octocat <img src=x> |x",
		})

		require.Contains(t, out, "newer changes to `` a`b @octocat <img src=x> |x `` that are not included in this PR")
		require.NotContains(t, out, "\n@octocat")
	})

	t.Run("a change to the schema directory itself names no link target", func(t *testing.T) {
		out := RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
			Database:    "orders",
			Environment: "staging",
			SchemaPath:  "db/staging",
		})

		require.Contains(t, out, "newer changes to the schema directory `db/staging`")
		require.NotContains(t, out, "symlink")
	})

	t.Run("verification failure is sanitized", func(t *testing.T) {
		out := RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
			Database:          "orders",
			Environment:       "production",
			SchemaPath:        "schema/orders",
			VerificationError: true,
		})

		require.Contains(t, out, "could not verify")
		require.Contains(t, out, "apply was rejected")
		require.NotContains(t, out, "schema/orders")
	})
}

// An apply SchemaBot has accepted but not yet started reads as queued from the
// first comment, so a wait for capacity never looks like a hung apply. Once the
// apply is running, the same comment says the schema changes are being applied.
func TestRenderApplyStartedReflectsWhetherTheApplyHasStarted(t *testing.T) {
	data := ApplyStatusCommentData{
		Database: "orders", Environment: "staging", RequestedBy: "dave", ApplyID: "apply-1",
	}

	data.State = state.Apply.Pending
	queued := RenderApplyStarted(data)
	assert.Contains(t, queued, "**Status**: Queued")
	assert.Contains(t, queued, "This schema change starts automatically, and this comment updates once it does.")
	assert.NotContains(t, queued, "being applied")

	data.State = state.Apply.Running
	running := RenderApplyStarted(data)
	assert.Contains(t, running, "Schema changes are being applied. This comment will be updated with progress.")
	assert.NotContains(t, running, "Queued")
}

// An apply commented while this PR's own apply is still active names the step
// that state is waiting on, when it waits on an operator, and always ends with
// the apply to paste once the active one finishes.
func TestRenderApplyInProgressNamesTheNextStep(t *testing.T) {
	base := ApplyLockConflictData{
		Database:          "orders",
		Environment:       "staging",
		RequestedBy:       "alice",
		ApplyID:           "apply-abc123",
		Tenant:            "payments",
		ApplyAgainCommand: "schemabot apply -e staging --tenant payments",
	}
	applyAgain := "apply again:\n```\nschemabot apply -e staging --tenant payments\n```\n"

	t.Run("a running apply is waited on, then applied again", func(t *testing.T) {
		data := base
		data.ApplyState = state.Apply.Running
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "This PR's apply `apply-abc123` is still running (state: `running`), so a second apply cannot start.")
		assert.Contains(t, out, "Once it finishes, "+applyAgain)
		assert.NotContains(t, out, "schemabot cutover")
		assert.NotContains(t, out, "schemabot skip-revert")
	})

	t.Run("a deferred cutover names the cutover command first", func(t *testing.T) {
		data := base
		data.ApplyState = state.Apply.WaitingForCutover
		data.DeferCutover = true
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "This PR's apply `apply-abc123` is waiting for cutover, so a second apply cannot start.")
		assert.Contains(t, out, "To run the cutover:\n```\nschemabot cutover apply-abc123 -e staging --tenant payments\n```\n")
		assert.Contains(t, out, "Once it completes, "+applyAgain)
		assert.Less(t, strings.Index(out, "schemabot cutover"), strings.Index(out, "schemabot apply"))
	})

	t.Run("a cutover SchemaBot triggers itself is only waited on", func(t *testing.T) {
		data := base
		data.ApplyState = state.Apply.WaitingForCutover
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "is still running (state: `waiting_for_cutover`)")
		assert.NotContains(t, out, "schemabot cutover")
		assert.Contains(t, out, "Once it finishes, "+applyAgain)
	})

	t.Run("a deploy request waiting to deploy names the cutover command", func(t *testing.T) {
		data := base
		data.ApplyState = state.Apply.WaitingForDeploy
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "To run the cutover:\n```\nschemabot cutover apply-abc123 -e staging --tenant payments\n```\n")
	})

	t.Run("an open revert window names skip-revert", func(t *testing.T) {
		data := base
		data.ApplyState = state.Apply.RevertWindow
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "This PR's apply `apply-abc123` is in its revert window, so a second apply cannot start.")
		assert.Contains(t, out, "To keep its changes and close the window:\n```\nschemabot skip-revert apply-abc123 -e staging --tenant payments\n```\n")
		assert.Contains(t, out, "Once it completes, "+applyAgain)
	})

	t.Run("an apply of the latest commit points at its own progress", func(t *testing.T) {
		const followProgress = "It is already applying this PR's latest commit. Follow its progress comment for the outcome and next steps.\n"
		data := base
		data.AppliesLatestCommit = true
		data.ApplyState = state.Apply.Running
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "is still running (state: `running`), so a second apply cannot start.\n\n"+followProgress)
		assert.NotContains(t, out, "schemabot apply")

		data.ApplyState = state.Apply.WaitingForCutover
		data.DeferCutover = true
		out = RenderApplyInProgress(data)
		assert.Contains(t, out, "To run the cutover:\n```\nschemabot cutover apply-abc123 -e staging --tenant payments\n```\n\n"+followProgress,
			"the command that moves the running apply on is still offered")
		assert.NotContains(t, out, "schemabot apply")
	})

	t.Run("an apply in another environment is named by it and addressed there", func(t *testing.T) {
		data := base
		data.ApplyEnvironment = "production"
		data.ApplyState = state.Apply.WaitingForCutover
		data.DeferCutover = true
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "This PR's production apply `apply-abc123` is waiting for cutover, so a second apply cannot start.")
		assert.Contains(t, out, "To run the cutover:\n```\nschemabot cutover apply-abc123 -e production --tenant payments\n```\n")
		assert.Contains(t, out, "Once it completes, "+applyAgain, "the apply to run again stays in the requested environment")

		data.ApplyState = state.Apply.RevertWindow
		assert.Contains(t, RenderApplyInProgress(data), "```\nschemabot skip-revert apply-abc123 -e production --tenant payments\n```\n")
	})

	t.Run("without a rendered apply command the plain apply is offered", func(t *testing.T) {
		data := base
		data.ApplyState = state.Apply.Running
		data.ApplyAgainCommand = ""
		out := RenderApplyInProgress(data)
		assert.Contains(t, out, "apply again:\n```\nschemabot apply -e staging --tenant payments\n```\n")
	})
}

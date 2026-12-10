// Package templates provides markdown templates for GitHub PR comments.
package templates

// commandReference returns the compact command table used by help and error messages.
func commandReference() string {
	return `| Command | Description |
|---------|-------------|
| ` + "`schemabot plan [-e <env>]`" + ` | Preview schema changes |
| ` + "`schemabot apply -e <env>`" + ` | Plan, lock, and apply after safety rechecks |
| ` + "`schemabot apply-confirm -e <env>`" + ` | Confirm a downgraded locked plan |
| ` + "`schemabot unlock`" + ` | Release lock and discard plan |
| ` + "`schemabot stop <apply-id> -e <env>`" + ` | Stop an in-progress deployment |
| ` + "`schemabot cancel <apply-id> -e <env>`" + ` | Permanently cancel an in-progress deployment |
| ` + "`schemabot start <apply-id> -e <env>`" + ` | Resume a stopped deployment |
| ` + "`schemabot release <apply-id> -e <env>`" + ` | Release a paused rollout to proceed |
| ` + "`schemabot cutover <apply-id> -e <env>`" + ` | Complete a deferred cutover |
| ` + "`schemabot rollback <apply-id> -e <env> [-t <tenant>]`" + ` | Generate a rollback plan |
| ` + "`schemabot rollback-confirm -e <env> [-t <tenant>]`" + ` | Execute a rollback |
| ` + "`schemabot freeze approve <ovr-id>`" + ` | Approve a freeze override request asked for on this PR |

**Options**: ` + "`-e <env>`" + ` environment, ` + "`-d <db>`" + ` database, ` + "`-t, --tenant <name>`" + ` deployment routing, ` + "`--defer-cutover`" + `, ` + "`--allow-unsafe`" + `, ` + "`--skip-revert`" + ` (Vitess), ` + "`--target <target>`" + ` one target of the rollout (plan and apply), ` + "`--shard=<shards>`" + ` some shards of the target, as a comma-separated list (plan and apply), ` + "`--drop-hidden-tables <names>`" + ` one-time MySQL cleanup (plan and apply with ` + "`-d`" + ` and ` + "`-e`" + `), ` + "`--override \"<reason>\"`" + ` override a freeze with a reason (apply, apply-confirm, start and cutover)

**Quick start**: ` + "`plan`" + ` → ` + "`apply`" + `
`
}

// RenderHelpComment generates the help message listing all available commands.
func RenderHelpComment() string {
	return offerSupportChannel("## 📚 SchemaBot Help\n\n" + commandReference())
}

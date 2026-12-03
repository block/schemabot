package templates

import (
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/stretchr/testify/assert"
)

func TestWriteEngineReasonItem(t *testing.T) {
	single := "planner refused the statement; rewrite the column type"
	var sb strings.Builder
	writeEngineReasonItem(&sb, "`users`", single)
	assert.Equal(t, "- `users`: "+single+"\n", sb.String())

	multiple := engine.JoinBlockedCauses([]string{single, "table exceeds the native-safe size ceiling; use an online path"})
	sb.Reset()
	writeEngineReasonItem(&sb, "`users`", multiple)
	assert.Equal(t, "- `users`: "+single+"\n  - table exceeds the native-safe size ceiling; use an online path\n", sb.String())

	// A reason made only of characters the sanitizer strips is empty for
	// rendering purposes: the table line stands alone rather than ending in a
	// colon with nothing after it.
	sb.Reset()
	writeEngineReasonItem(&sb, "`users`", "\u200b\u202e")
	assert.Equal(t, "- `users`\n", sb.String())

	// The same applies per cause: a stripped-to-empty second cause is dropped
	// rather than rendered as an empty nested bullet.
	sb.Reset()
	writeEngineReasonItem(&sb, "`users`", engine.JoinBlockedCauses([]string{single, "\u200b"}))
	assert.Equal(t, "- `users`: "+single+"\n", sb.String())

	// A cause reads as the text it is: a mention in it is written as code, so
	// GitHub notifies nobody, and a character reference cannot spell one.
	sb.Reset()
	writeEngineReasonItem(&sb, "`users`", engine.JoinBlockedCauses([]string{"ask @octocat@hubot first", "or &#64;hubot"}))
	assert.Equal(t, "- `users`: ask `@octocat@hubot` first\n  - or \\&#64;hubot\n", sb.String())

	// A cause with a recipe lists its steps as a numbered list under the
	// line that names what blocks the change; a second cause's steps nest
	// under its own bullet.
	sb.Reset()
	writeEngineReasonItem(&sb, "`users`", engine.JoinBlockedCauses([]string{
		engine.BlockedCauseWithSteps("a view reads the column; outside SchemaBot, in one transaction:", []string{"Drop the view.", "Change the column."}),
		engine.BlockedCauseWithSteps("a trigger reads the column; outside SchemaBot:", []string{"Change the trigger *first*."}),
	}))
	assert.Equal(t, "- `users`: a view reads the column; outside SchemaBot, in one transaction:\n"+
		"  1. Drop the view.\n"+
		"  2. Change the column.\n"+
		"  - a trigger reads the column; outside SchemaBot:\n"+
		"    1. Change the trigger \\*first\\*.\n", sb.String())
}

// A statement the engine refuses is disclosed in its own ⛔ section, naming the
// table and the engine's reason verbatim, separate from unsafe warnings. Unlike
// unsafe changes it cannot be acknowledged away, so the section also renders on
// the locked apply comment — the operator must see the guaranteed failure
// before confirming.
func TestRenderPlanComment_BlockedShownOnPlanAndApply(t *testing.T) {
	data := PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true,
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)"},
		}},
		BlockedChanges: []BlockedChangeData{
			{Table: "users", Reason: "dropping primary key is not supported"},
		},
	}

	plan := RenderPlanComment(data)
	assert.Contains(t, plan, "⛔ **Cannot apply**: 1 change the engine refuses to execute")
	assert.Contains(t, plan, "`users`: dropping primary key is not supported")
	assert.Contains(t, plan, "An apply will fail on these statements.")

	data.IsLocked = true
	apply := RenderPlanComment(data)
	assert.Contains(t, apply, "⛔ **Cannot apply**", "the locked apply comment keeps the blocked disclosure")
	assert.Contains(t, apply, "dropping primary key is not supported")
}

func TestRenderPlanComment_BlockedEscapesReasonMarkdown(t *testing.T) {
	out := RenderPlanComment(PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true,
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `user_events_v2` DROP PRIMARY KEY"},
		}},
		BlockedChanges: []BlockedChangeData{
			{Table: "user_events_v2", Reason: "table user_events_v2 | column *event_id* is unsupported"},
		},
	})

	assert.Contains(t, out, "table user_events_v2 \\| column \\*event_id\\* is unsupported")
}

func TestRenderPlanComment_BlockedSanitizesReason(t *testing.T) {
	reason := "refused by db-primary.internal:3306\n\n## Injected heading\n- fake item"
	out := RenderPlanComment(PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true,
		Changes: []KeyspaceChangeData{{
			Keyspace: "testapp", Statements: []string{"ALTER TABLE `users` DROP PRIMARY KEY"},
		}},
		BlockedChanges: []BlockedChangeData{{Table: "users", Reason: reason}},
	})

	assert.NotContains(t, out, "\n## Injected heading")
	assert.NotContains(t, out, "db-primary.internal:3306")
	assert.Contains(t, out, "- `users`: refused by \\[endpoint redacted\\] ## Injected heading - fake item\n")
}

// A plan adding a foreign key — the most common statement the engine refuses —
// discloses the refusal with the engine's foreign-key reason, alongside any
// other blocked changes in the same section.
func TestRenderPlanComment_BlockedForeignKey(t *testing.T) {
	out := RenderPlanComment(PlanCommentData{
		Database: "testapp", Environment: "staging", IsMySQL: true,
		Changes: []KeyspaceChangeData{{
			Keyspace: "testapp",
			Statements: []string{
				"ALTER TABLE `orders` ADD CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`)",
			},
		}},
		BlockedChanges: []BlockedChangeData{
			{Table: "orders", Reason: "adding foreign key constraints is not supported"},
		},
	})

	assert.Contains(t, out, "⛔ **Cannot apply**: 1 change the engine refuses to execute")
	assert.Contains(t, out, "`orders`: adding foreign key constraints is not supported")
	assert.Contains(t, out, "An apply will fail on these statements.")
}

// A blocked change confined to specific shards names them, matching the unsafe
// section's shard scoping.
func TestRenderPlanComment_BlockedNamesShards(t *testing.T) {
	out := RenderPlanComment(PlanCommentData{
		Database: "testapp", Environment: "staging", DatabaseType: "strata",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp_sharded",
			Statements: []string{"ALTER TABLE `users` DROP PRIMARY KEY"},
		}},
		BlockedChanges: []BlockedChangeData{
			{Table: "users", Reason: "dropping primary key is not supported", Shards: []string{"-40", "40-80"}},
		},
	})

	assert.Contains(t, out, "`users` (shards `-40`, `40-80`): dropping primary key is not supported")
}

// A multi-environment plan renders each environment's own blocked section, so
// an environment whose plan carries a refused statement discloses it in place.
func TestRenderMultiEnvPlanComment_BlockedPerEnvironment(t *testing.T) {
	stagingPlan := &PlanCommentData{
		Environment: "staging", IsMySQL: true,
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` ADD COLUMN `email` varchar(255)"},
		}},
	}
	productionPlan := &PlanCommentData{
		Environment: "production", IsMySQL: true,
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` DROP PRIMARY KEY"},
		}},
		BlockedChanges: []BlockedChangeData{
			{Table: "users", Reason: "dropping primary key is not supported"},
		},
	}

	out := RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database: "testapp", DatabaseType: "mysql", IsMySQL: true,
		Environments: []string{"staging", "production"},
		Plans:        map[string]*PlanCommentData{"staging": stagingPlan, "production": productionPlan},
	})

	assert.Contains(t, out, "⛔ **Cannot apply**")
	assert.Contains(t, out, "dropping primary key is not supported")
}

// A table that plans several statements, of which one is refused, names the
// refused statement beside the table and says the others are not refused, so
// the reader neither hunts for it nor takes the whole table for refused.
func TestRenderPlanCommentNamesTheOneRefusedStatement(t *testing.T) {
	rendered := PreviewCommentPlanBlockedOneOfSeveral()
	assert.Contains(t, rendered, "⛔ **Cannot apply**: 1 change the engine refuses to execute\n"+
		"- `posts` (`ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()`): the change needs a full copy of the table")
	assert.Contains(t, rendered, "\n  - The other 2 statements on `posts` are not refused.\n")
	assert.NotContains(t, rendered, "apply once", "the plan's other refusals and unsafe changes still decide whether anything applies")
}

// A plan that refuses one of three statements on `posts` and the only
// statement on `users` says only that the other two `posts` statements are not
// refused. It promises nothing about them applying, since `users` still blocks
// the apply, and the remedy tells the reader to fix each refusal and plan
// again.
func TestBlockedChangeOthersUnrefusedPromisesNoApplyWhileAnotherTableIsBlocked(t *testing.T) {
	refused := previewBlockedChange("posts", "the change needs a full copy of the table")
	refused.DDL = "ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()"
	users := previewBlockedChange("users", "retyping the key rewrites the table")
	users.DDL = "ALTER TABLE public.users ALTER COLUMN id TYPE bigint"
	others := []*apitypes.TableChangeResponse{
		{TableName: "posts", DDL: "ALTER TABLE public.posts ADD COLUMN extra hstore"},
		{TableName: "posts", DDL: "CREATE INDEX posts_title_trgm ON public.posts USING gin (title gin_trgm_ops)"},
	}
	var sb strings.Builder
	writeBlockedChanges(&sb, previewBlockedChanges(others[0], refused, others[1], users), nil)
	assert.Equal(t, "⛔ **Cannot apply**: 2 changes the engine refuses to execute\n"+
		"- `posts` (`ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()`): the change needs a full copy of the table\n"+
		"  - The other 2 statements on `posts` are not refused.\n"+
		"- `users`: retyping the key rewrites the table\n\n"+
		presentation.BlockedChangesRemedy+"\n\n", sb.String())
}

// A table whose only statement is refused keeps the plain table label. Two
// statements refused for one reason are listed under it, one per line, and
// two refused for different reasons are each named beside their own. With
// more than one refused, the line about the rest says only that they are not
// refused, since taking one out still leaves the table refused.
func TestBlockedChangeNamesEveryRefusedStatement(t *testing.T) {
	alone := previewBlockedChange("posts", "refused")
	alone.DDL = "ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()"
	var sb strings.Builder
	writeBlockedChanges(&sb, previewBlockedChanges(alone), nil)
	assert.Contains(t, sb.String(), "- `posts`: refused\n")
	assert.NotContains(t, sb.String(), "ext_id")
	assert.NotContains(t, sb.String(), "other statement")

	trigram := &apitypes.TableChangeResponse{TableName: "posts", DDL: "CREATE INDEX posts_title_trgm ON public.posts USING gin (title gin_trgm_ops)"}
	first, second := previewBlockedChange("posts", "refused"), previewBlockedChange("posts", "refused")
	first.DDL, second.DDL = "ALTER TABLE public.posts ADD COLUMN a uuid DEFAULT uuid_generate_v4()", "ALTER TABLE public.posts ADD COLUMN b uuid DEFAULT uuid_generate_v4()"
	sb.Reset()
	writeBlockedChanges(&sb, previewBlockedChanges(first, second, trigram), nil)
	assert.Contains(t, sb.String(), "- `posts` (2 steps): refused\n"+
		"  - `ALTER TABLE public.posts ADD COLUMN a uuid DEFAULT uuid_generate_v4()`\n"+
		"  - `ALTER TABLE public.posts ADD COLUMN b uuid DEFAULT uuid_generate_v4()`\n"+
		"  - The other statement on `posts` is not refused.\n", sb.String())

	retype := previewBlockedChange("posts", "retyping the key rewrites the table")
	retype.DDL = "ALTER TABLE public.posts ALTER COLUMN id TYPE bigint"
	sb.Reset()
	writeBlockedChanges(&sb, previewBlockedChanges(first, retype, trigram), nil)
	assert.Contains(t, sb.String(), "- `posts` (`ALTER TABLE public.posts ADD COLUMN a uuid DEFAULT uuid_generate_v4()`): refused\n"+
		"- `posts` (`ALTER TABLE public.posts ALTER COLUMN id TYPE bigint`): retyping the key rewrites the table\n"+
		"  - The other statement on `posts` is not refused.\n", sb.String())
}

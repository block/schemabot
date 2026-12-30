package sqlstore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMySQLDialectExcludedValue(t *testing.T) {
	assert.Equal(t, "VALUES(setting_value)", MySQLDialect{}.ExcludedValue("setting_value"))
}

func TestMySQLDialectInsertIfAbsent(t *testing.T) {
	assert.Equal(t, InsertIfAbsentSyntax{Modifier: " IGNORE"}, MySQLDialect{}.InsertIfAbsent([]string{"apply_id", "comment_state"}))
}

func TestMySQLDialectJSONBooleanIsTrue(t *testing.T) {
	assert.Equal(t,
		`(JSON_EXTRACT(a.options, '$."defer_cutover"') <=> CAST('true' AS JSON))`,
		MySQLDialect{}.JSONBooleanIsTrue("a.options", []string{"defer_cutover"}),
	)
}

func TestMySQLDialectJSONBooleanIsTrueRejectsNonIdentifierKey(t *testing.T) {
	require.PanicsWithValue(t,
		`sqlstore: JSON path key "defer-cutover" is not a plain identifier`,
		func() { MySQLDialect{}.JSONBooleanIsTrue("a.options", []string{"defer-cutover"}) },
	)
}

func TestMySQLDialectIndexHint(t *testing.T) {
	assert.Equal(t, " FORCE INDEX (`idx_database_env_deployment`)", MySQLDialect{}.IndexHint("idx_database_env_deployment"))
}

func TestMySQLDialectOrderIndexHint(t *testing.T) {
	assert.Equal(t, " /*+ ORDER_INDEX(`merge_gate_requests` `idx_merge_gate_created_id`) */",
		MySQLDialect{}.OrderIndexHint("merge_gate_requests", "idx_merge_gate_created_id"))
}

func TestMySQLDialectBinaryEquals(t *testing.T) {
	assert.Equal(t, "owner COLLATE utf8mb4_0900_bin = ?", MySQLDialect{}.BinaryEquals("owner"))
	assert.Equal(t, "pending_plan_id COLLATE utf8mb4_0900_bin = ?", MySQLDialect{}.BinaryEquals("pending_plan_id"))
}

func TestMySQLDialectBinaryCollation(t *testing.T) {
	assert.Equal(t, "(LEFT(w.operation_key, 5)) COLLATE utf8mb4_0900_bin", MySQLDialect{}.BinaryCollation("LEFT(w.operation_key, 5)"))
}

func TestMySQLDialectBinarySortKey(t *testing.T) {
	assert.Equal(t, "(ao.target) COLLATE utf8mb4_0900_bin", MySQLDialect{}.BinarySortKey("ao.target"))
}

func TestMySQLDialectJoinedUpdate(t *testing.T) {
	assert.Equal(t,
		"UPDATE apply_comments c JOIN applies a ON a.id = c.apply_id SET c.edit_count = c.edit_count + 1, c.updated_at = NOW() WHERE c.apply_id = ? AND a.lease_token = ?",
		MySQLDialect{}.JoinedUpdate(
			"apply_comments", "c", "applies", "a", "a.id = c.apply_id",
			[]JoinedUpdateAssignment{
				{Column: "edit_count", Expr: "c.edit_count + 1"},
				{Column: "updated_at", Expr: "NOW()"},
			},
			"c.apply_id = ? AND a.lease_token = ?",
		),
	)
	// A placeholder assignment expression must render ahead of the predicate's
	// placeholders, pinning the interface's assignments-then-predicate argument
	// order at the rendering level.
	assert.Equal(t,
		"UPDATE apply_control_requests cr JOIN applies a ON a.id = cr.apply_id SET cr.status = ?, cr.completed_at = COALESCE(cr.completed_at, NOW()) WHERE cr.apply_id = ? AND a.lease_token = ?",
		MySQLDialect{}.JoinedUpdate(
			"apply_control_requests", "cr", "applies", "a", "a.id = cr.apply_id",
			[]JoinedUpdateAssignment{
				{Column: "status", Expr: "?"},
				{Column: "completed_at", Expr: "COALESCE(cr.completed_at, NOW())"},
			},
			"cr.apply_id = ? AND a.lease_token = ?",
		),
	)
}

func TestMySQLDialectJoinedUpdateRequiresAssignments(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedUpdate requires at least one assignment", func() {
		MySQLDialect{}.JoinedUpdate("apply_comments", "c", "applies", "a", "a.id = c.apply_id", nil, "c.apply_id = ?")
	})
}

// A placeholder in the join condition would bind its argument into a
// dialect-dependent position, silently shifting every subsequent binding, so
// the seam rejects it outright.
func TestMySQLDialectJoinedUpdateRejectsJoinConditionPlaceholders(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedUpdate joinCondition must not contain bind placeholders", func() {
		MySQLDialect{}.JoinedUpdate(
			"apply_comments", "c", "applies", "a", "a.id = c.apply_id AND a.state = ?",
			[]JoinedUpdateAssignment{{Column: "state", Expr: "?"}},
			"c.apply_id = ?",
		)
	})
}

// The dialect qualifies assignment columns with the target alias itself, so a
// pre-qualified column would render an invalid double-qualified reference and
// break on dialects with different assignment syntax.
func TestMySQLDialectJoinedUpdateRejectsQualifiedAssignmentColumns(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedUpdate assignment columns must be unqualified", func() {
		MySQLDialect{}.JoinedUpdate(
			"apply_comments", "c", "applies", "a", "a.id = c.apply_id",
			[]JoinedUpdateAssignment{{Column: "c.state", Expr: "?"}},
			"c.apply_id = ?",
		)
	})
}

// The MySQL joined DELETE names the target alias after DELETE so only the
// target table's rows are removed, never the joined lease rows.
func TestMySQLDialectJoinedDelete(t *testing.T) {
	assert.Equal(t,
		"DELETE ao FROM apply_operations ao JOIN applies a ON a.id = ao.apply_id WHERE ao.apply_id = ? AND a.lease_token = ?",
		MySQLDialect{}.JoinedDelete(
			"apply_operations", "ao", "applies", "a", "a.id = ao.apply_id",
			"ao.apply_id = ? AND a.lease_token = ?",
		),
	)
}

// A placeholder in the join condition would bind its argument into a
// dialect-dependent position, silently shifting every subsequent binding, so
// the seam rejects it outright.
func TestMySQLDialectJoinedDeleteRejectsJoinConditionPlaceholders(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedDelete joinCondition must not contain bind placeholders", func() {
		MySQLDialect{}.JoinedDelete(
			"apply_operations", "ao", "applies", "a", "a.id = ao.apply_id AND a.state = ?",
			"ao.apply_id = ?",
		)
	})
}

// UpsertClause must produce a MySQL ON DUPLICATE KEY UPDATE clause that matches
// the hand-written SQL the store used before the dialect seam, including the
// column set, ordering, defaulted excluded values, and custom expressions. The
// conflict columns are accepted but not rendered, since MySQL resolves the
// conflict against the table's unique keys.
func TestMySQLDialectUpsertClause(t *testing.T) {
	d := MySQLDialect{}

	tests := []struct {
		name        string
		conflict    []string
		assignments []UpsertAssignment
		want        string
	}{
		{
			name:        "single defaulted column",
			conflict:    []string{"setting_key"},
			assignments: []UpsertAssignment{{Column: "setting_value"}},
			want:        "ON DUPLICATE KEY UPDATE setting_value = VALUES(setting_value)",
		},
		{
			name:     "defaulted columns with a literal expression",
			conflict: []string{"apply_id", "comment_state"},
			assignments: []UpsertAssignment{
				{Column: "github_comment_id"},
				{Column: "posted_phase"},
				{Column: "pending_freeze_github_comment_id"},
				{Column: "superseded_at", Expr: "NULL"},
			},
			want: "ON DUPLICATE KEY UPDATE github_comment_id = VALUES(github_comment_id), " +
				"posted_phase = VALUES(posted_phase), " +
				"pending_freeze_github_comment_id = VALUES(pending_freeze_github_comment_id), " +
				"superseded_at = NULL",
		},
		{
			name:     "custom expression referencing the excluded value",
			conflict: []string{"repository", "pull_request", "environment", "database_type", "database_name"},
			assignments: []UpsertAssignment{
				{Column: "head_sha"},
				{Column: "change_summary", Expr: "COALESCE(NULLIF(" + d.ExcludedValue("change_summary") + ", ''), checks.change_summary)"},
			},
			want: "ON DUPLICATE KEY UPDATE head_sha = VALUES(head_sha), " +
				"change_summary = COALESCE(NULLIF(VALUES(change_summary), ''), checks.change_summary)",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, d.UpsertClause(tc.conflict, tc.assignments))
		})
	}
}

func TestMySQLDialectCurrentTimestamp(t *testing.T) {
	d := MySQLDialect{}
	assert.Equal(t, "NOW()", d.CurrentTimestamp(TimestampPrecisionDefault))
	assert.Equal(t, "NOW(6)", d.CurrentTimestamp(TimestampPrecisionMicrosecond))
	assert.Equal(t, "NOW(6)", d.StatementTimestamp(TimestampPrecisionMicrosecond), "NOW is already the statement's time")
}

// RelativeTime must render the exact MySQL expressions the store used before the
// dialect seam, including the DATE_ADD form for additions and a single "?"
// placeholder for parameterized magnitudes.
func TestMySQLDialectRelativeTime(t *testing.T) {
	d := MySQLDialect{}

	tests := []struct {
		name      string
		precision TimestampPrecision
		direction RelativeTimeDirection
		amount    IntervalAmount
		unit      IntervalUnit
		want      string
	}{
		{
			name:      "literal minute before",
			precision: TimestampPrecisionDefault,
			direction: BeforeCurrentTime,
			amount:    LiteralIntervalAmount(1),
			unit:      IntervalMinute,
			want:      "NOW() - INTERVAL 1 MINUTE",
		},
		{
			name:      "literal hour before",
			precision: TimestampPrecisionDefault,
			direction: BeforeCurrentTime,
			amount:    LiteralIntervalAmount(1),
			unit:      IntervalHour,
			want:      "NOW() - INTERVAL 1 HOUR",
		},
		{
			name:      "parameterized second before",
			precision: TimestampPrecisionDefault,
			direction: BeforeCurrentTime,
			amount:    ParameterIntervalAmount(),
			unit:      IntervalSecond,
			want:      "NOW() - INTERVAL ? SECOND",
		},
		{
			name:      "parameterized day before",
			precision: TimestampPrecisionDefault,
			direction: BeforeCurrentTime,
			amount:    ParameterIntervalAmount(),
			unit:      IntervalDay,
			want:      "NOW() - INTERVAL ? DAY",
		},
		{
			name:      "parameterized microsecond after at microsecond precision",
			precision: TimestampPrecisionMicrosecond,
			direction: AfterCurrentTime,
			amount:    ParameterIntervalAmount(),
			unit:      IntervalMicrosecond,
			want:      "DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := d.RelativeTime(tc.precision, tc.direction, tc.amount, tc.unit)
			assert.Equal(t, tc.want, got)
			if tc.amount.parameterized {
				assert.Equal(t, 1, countPlaceholders(got), "parameterized amount must emit exactly one ?")
			} else {
				assert.Equal(t, 0, countPlaceholders(got), "literal amount must emit no ?")
			}
		})
	}
}

func countPlaceholders(s string) int {
	n := 0
	for _, r := range s {
		if r == '?' {
			n++
		}
	}
	return n
}

func TestPostgresDialectRebind(t *testing.T) {
	d := PostgresDialect{}
	assert.Equal(t, "SELECT $1, '$2?', 'it''s ?', \"why?\", $$body ?$$, $tag$also ?$tag$ -- ?\nWHERE id = $2",
		d.Rebind("SELECT ?, '$2?', 'it''s ?', \"why?\", $$body ?$$, $tag$also ?$tag$ -- ?\nWHERE id = ?"))
	// Question marks inside block comments (including nested ones) are prose,
	// not placeholders, so they must not consume ordinals.
	assert.Equal(t, "SELECT 1 /* why? /* nested? */ still? */ WHERE id = $1",
		d.Rebind("SELECT 1 /* why? /* nested? */ still? */ WHERE id = ?"))
	// An unterminated block comment consumes the rest of the query, matching
	// the server's tokenization.
	assert.Equal(t, "SELECT 1 /* dangling ? WHERE id = ?",
		d.Rebind("SELECT 1 /* dangling ? WHERE id = ?"))
	// A dollar sign continuing an identifier does not open a dollar-quoted
	// string, so later placeholders still rebind.
	assert.Equal(t, "SELECT abc$x$ FROM t WHERE id = $1",
		d.Rebind("SELECT abc$x$ FROM t WHERE id = ?"))
	// A digit-leading tag is not a dollar-quote delimiter — the server lexes
	// $1 as a parameter placeholder — so a question mark between $1$ pairs is
	// a real placeholder, while underscore-leading tags still quote.
	assert.Equal(t, "SELECT $1$body$1$1$ WHERE id = $2",
		d.Rebind("SELECT $1$body?$1$ WHERE id = ?"))
	assert.Equal(t, "SELECT $_1$body ?$_1$ WHERE id = $1",
		d.Rebind("SELECT $_1$body ?$_1$ WHERE id = ?"))
}

func TestPostgresDialect(t *testing.T) {
	d := PostgresDialect{}
	assert.Equal(t, "EXCLUDED.setting_value", d.ExcludedValue("setting_value"))
	assert.Equal(t, "ON CONFLICT (setting_key) DO UPDATE SET setting_value = EXCLUDED.setting_value",
		d.UpsertClause([]string{"setting_key"}, []UpsertAssignment{{Column: "setting_value"}}))
	assert.Equal(t, "now()", d.CurrentTimestamp(TimestampPrecisionDefault))
	assert.Equal(t, "now()", d.CurrentTimestamp(TimestampPrecisionMicrosecond))
	assert.Equal(t, "clock_timestamp()", d.StatementTimestamp(TimestampPrecisionMicrosecond), "now() is the transaction's start")
	assert.Equal(t, "now() - ? * interval '1 second'",
		d.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, ParameterIntervalAmount(), IntervalSecond))
	assert.Equal(t, "now() + 2 * interval '1 day'",
		d.RelativeTime(TimestampPrecisionDefault, AfterCurrentTime, LiteralIntervalAmount(2), IntervalDay))
}

// A deadline a row's own columns set adds the seconds column to the time
// column in each dialect's interval arithmetic.
func TestDialectAddSeconds(t *testing.T) {
	assert.Equal(t, "DATE_ADD(pt.quarantined_at, INTERVAL pt.retention_seconds SECOND)",
		MySQLDialect{}.AddSeconds("pt.quarantined_at", "pt.retention_seconds"))
	assert.Equal(t, "(pt.quarantined_at + pt.retention_seconds * interval '1 second')",
		PostgresDialect{}.AddSeconds("pt.quarantined_at", "pt.retention_seconds"))
}

func TestPostgresDialectBinaryEquals(t *testing.T) {
	assert.Equal(t, "owner = ?", PostgresDialect{}.BinaryEquals("owner"))
	assert.Equal(t, "pending_plan_id = ?", PostgresDialect{}.BinaryEquals("pending_plan_id"))
}

func TestPostgresDialectBinaryCollation(t *testing.T) {
	assert.Equal(t, "LEFT(w.operation_key, 5)", PostgresDialect{}.BinaryCollation("LEFT(w.operation_key, 5)"))
}

func TestPostgresDialectBinarySortKey(t *testing.T) {
	assert.Equal(t, `(ao.target) COLLATE "C"`, PostgresDialect{}.BinarySortKey("ao.target"))
}

func TestPostgresDialectInsertIfAbsent(t *testing.T) {
	assert.Equal(t,
		InsertIfAbsentSyntax{Suffix: " ON CONFLICT (apply_id, comment_state) DO NOTHING"},
		PostgresDialect{}.InsertIfAbsent([]string{"apply_id", "comment_state"}),
	)
}

func TestPostgresDialectJSONBooleanIsTrue(t *testing.T) {
	assert.Equal(t,
		`(jsonb_extract_path(a.options, 'defer_cutover') IS NOT DISTINCT FROM 'true'::jsonb)`,
		PostgresDialect{}.JSONBooleanIsTrue("a.options", []string{"defer_cutover"}),
	)
	assert.Equal(t,
		`(jsonb_extract_path(a.options, 'outer', 'inner_key') IS NOT DISTINCT FROM 'true'::jsonb)`,
		PostgresDialect{}.JSONBooleanIsTrue("a.options", []string{"outer", "inner_key"}),
	)
}

func TestPostgresDialectJSONBooleanIsTrueRejectsNonIdentifierKey(t *testing.T) {
	require.PanicsWithValue(t,
		`sqlstore: JSON path key "it's" is not a plain identifier`,
		func() { PostgresDialect{}.JSONBooleanIsTrue("a.options", []string{"outer", "it's"}) },
	)
}

func TestPostgresDialectIndexHint(t *testing.T) {
	assert.Empty(t, PostgresDialect{}.IndexHint("idx_database_env_deployment"))
}

func TestPostgresDialectOrderIndexHint(t *testing.T) {
	assert.Empty(t, PostgresDialect{}.OrderIndexHint("merge_gate_requests", "idx_merge_gate_requests_created_id"))
}

// The PostgreSQL joined UPDATE moves the join condition into the WHERE clause
// (UPDATE … FROM has no ON clause) while keeping SET assignments before the
// predicate, so placeholder ordinals line up with the MySQL rendering's
// argument order.
func TestPostgresDialectJoinedUpdate(t *testing.T) {
	assert.Equal(t,
		"UPDATE apply_comments c SET edit_count = c.edit_count + 1, updated_at = NOW() FROM applies a WHERE (a.id = c.apply_id) AND (c.apply_id = ? AND a.lease_token = ?)",
		PostgresDialect{}.JoinedUpdate(
			"apply_comments", "c", "applies", "a", "a.id = c.apply_id",
			[]JoinedUpdateAssignment{
				{Column: "edit_count", Expr: "c.edit_count + 1"},
				{Column: "updated_at", Expr: "NOW()"},
			},
			"c.apply_id = ? AND a.lease_token = ?",
		),
	)
	// A placeholder assignment expression must render ahead of the predicate's
	// placeholders, pinning the interface's assignments-then-predicate argument
	// order at the rendering level.
	assert.Equal(t,
		"UPDATE apply_control_requests cr SET status = ?, completed_at = COALESCE(cr.completed_at, NOW()) FROM applies a WHERE (a.id = cr.apply_id) AND (cr.apply_id = ? AND a.lease_token = ?)",
		PostgresDialect{}.JoinedUpdate(
			"apply_control_requests", "cr", "applies", "a", "a.id = cr.apply_id",
			[]JoinedUpdateAssignment{
				{Column: "status", Expr: "?"},
				{Column: "completed_at", Expr: "COALESCE(cr.completed_at, NOW())"},
			},
			"cr.apply_id = ? AND a.lease_token = ?",
		),
	)
}

func TestPostgresDialectJoinedUpdateRequiresAssignments(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedUpdate requires at least one assignment", func() {
		PostgresDialect{}.JoinedUpdate("apply_comments", "c", "applies", "a", "a.id = c.apply_id", nil, "c.apply_id = ?")
	})
}

// A placeholder in the join condition would bind its argument into a
// dialect-dependent position, silently shifting every subsequent binding, so
// the seam rejects it outright.
func TestPostgresDialectJoinedUpdateRejectsJoinConditionPlaceholders(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedUpdate joinCondition must not contain bind placeholders", func() {
		PostgresDialect{}.JoinedUpdate(
			"apply_comments", "c", "applies", "a", "a.id = c.apply_id AND a.state = ?",
			[]JoinedUpdateAssignment{{Column: "state", Expr: "?"}},
			"c.apply_id = ?",
		)
	})
}

// PostgreSQL SET clauses reference target columns unqualified; a pre-qualified
// column would render an invalid alias-qualified assignment.
func TestPostgresDialectJoinedUpdateRejectsQualifiedAssignmentColumns(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedUpdate assignment columns must be unqualified", func() {
		PostgresDialect{}.JoinedUpdate(
			"apply_comments", "c", "applies", "a", "a.id = c.apply_id",
			[]JoinedUpdateAssignment{{Column: "c.state", Expr: "?"}},
			"c.apply_id = ?",
		)
	})
}

// The PostgreSQL joined DELETE uses DELETE … USING with the join condition in
// the WHERE clause (USING has no ON clause), keeping argument order aligned
// with the MySQL rendering.
func TestPostgresDialectJoinedDelete(t *testing.T) {
	assert.Equal(t,
		"DELETE FROM apply_operations ao USING applies a WHERE (a.id = ao.apply_id) AND (ao.apply_id = ? AND a.lease_token = ?)",
		PostgresDialect{}.JoinedDelete(
			"apply_operations", "ao", "applies", "a", "a.id = ao.apply_id",
			"ao.apply_id = ? AND a.lease_token = ?",
		),
	)
}

func TestPostgresDialectJoinedDeleteRejectsJoinConditionPlaceholders(t *testing.T) {
	require.PanicsWithValue(t, "sqlstore: JoinedDelete joinCondition must not contain bind placeholders", func() {
		PostgresDialect{}.JoinedDelete(
			"apply_operations", "ao", "applies", "a", "a.id = ao.apply_id AND a.state = ?",
			"ao.apply_id = ?",
		)
	})
}

// The fence consumes exactly one placeholder (the token) in both renderings,
// so a guarded statement's argument order is dialect-independent. MySQL's
// joined DML already record-locks the joined row, so a plain equality
// suffices; PostgreSQL must lock the row explicitly through the correlated
// FOR SHARE subquery.
func TestMySQLDialectLeaseTokenFence(t *testing.T) {
	assert.Equal(t, "a.lease_token = ?",
		MySQLDialect{}.LeaseTokenFence("applies", "a", "id", "lease_token"))
}

// The source fence guards an INSERT … SELECT, whose source rows MySQL reads
// without locks under READ COMMITTED, so MySQL locks the row through a
// correlated FOR SHARE subquery; PostgreSQL renders the same fence it uses for
// joined rows. Both consume the single token placeholder.
func TestMySQLDialectLeaseSourceFence(t *testing.T) {
	assert.Equal(t,
		"a.id = (SELECT fence.id FROM applies fence WHERE fence.id = a.id AND fence.lease_token = ? FOR SHARE)",
		MySQLDialect{}.LeaseSourceFence("applies", "a", "id", "lease_token"))
}

func TestPostgresDialectLeaseSourceFence(t *testing.T) {
	assert.Equal(t,
		PostgresDialect{}.LeaseTokenFence("applies", "a", "id", "lease_token"),
		PostgresDialect{}.LeaseSourceFence("applies", "a", "id", "lease_token"))
	assert.Equal(t,
		"a.id = (SELECT fence.id FROM applies fence WHERE fence.id = a.id AND fence.lease_token = ? FOR SHARE)",
		PostgresDialect{}.LeaseSourceFence("applies", "a", "id", "lease_token"))
}

// The state fence consumes exactly the placeholders it is given, in the same
// order in both renderings. MySQL's joined UPDATE already locks the joined row,
// so a plain state test suffices; PostgreSQL locks the row through the
// correlated FOR SHARE subquery.
func TestMySQLDialectJoinedStateFence(t *testing.T) {
	assert.Equal(t, "a.state IN (?,?)",
		MySQLDialect{}.JoinedStateFence("applies", "a", "state", "?,?"))
}

func TestPostgresDialectJoinedStateFence(t *testing.T) {
	assert.Equal(t,
		"a.id = (SELECT fence.id FROM applies fence WHERE fence.id = a.id AND fence.state IN (?,?) FOR SHARE)",
		PostgresDialect{}.JoinedStateFence("applies", "a", "state", "?,?"))
}

func TestPostgresDialectLeaseTokenFence(t *testing.T) {
	assert.Equal(t,
		"a.id = (SELECT fence.id FROM applies fence WHERE fence.id = a.id AND fence.lease_token = ? FOR SHARE)",
		PostgresDialect{}.LeaseTokenFence("applies", "a", "id", "lease_token"))
	assert.Equal(t,
		"owner_op.id = (SELECT fence.id FROM apply_operations fence WHERE fence.id = owner_op.id AND fence.lease_token = ? FOR SHARE)",
		PostgresDialect{}.LeaseTokenFence("apply_operations", "owner_op", "id", "lease_token"))
}

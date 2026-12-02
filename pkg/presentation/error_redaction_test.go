package presentation

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// An engine names the rows it was working on when it fails: the bounds of a
// key range, the key of a duplicate or missing row, or every column of a row
// that broke a constraint. Error text reaches public surfaces, so each of
// those values is replaced and the rest of the error stays readable.
func TestRedactRowValues(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "string bounds of a single-column key range",
			in:   "recopy chunk `account_token` >= \"tok_a3rb\" AND `account_token` < \"tok_a4bj\": failed to delete existing rows on target 0: context deadline exceeded",
			want: "recopy chunk `account_token` >= [value redacted] AND `account_token` < [value redacted]: failed to delete existing rows on target 0: context deadline exceeded",
		},
		{
			name: "numeric and string bounds of a composite key range",
			in:   "read chunk ((`tenant_id` > 42)\n OR (`tenant_id` = 42 AND `email` >= \"ada@example.com\")): timeout",
			want: "read chunk ((`tenant_id` > [value redacted])\n OR (`tenant_id` = [value redacted] AND `email` >= [value redacted])): timeout",
		},
		{
			name: "binary, charset-introduced, and hex literals",
			in:   "`a` >= _binary 0x3132 AND `b` < _latin1 0xe9 AND `c` <= _binary'12' AND `d` = 0xff AND `e` != -1.5e3",
			want: "`a` >= [value redacted] AND `b` < [value redacted] AND `c` <= [value redacted] AND `d` = [value redacted] AND `e` != [value redacted]",
		},
		{
			name: "escaped quotes stay inside the redacted literal",
			in:   "`name` < \"O\\\"Brien\" AND `note` >= 'it\\'s': failed",
			want: "`name` < [value redacted] AND `note` >= [value redacted]: failed",
		},
		{
			name: "NULL bound is kept, since it is not a row's value",
			in:   "`deleted_at` = NULL",
			want: "`deleted_at` = NULL",
		},
		{
			name: "MySQL duplicate key",
			in:   "Error 1062 (23000): Duplicate entry 'ada@example.com' for key 'users.email'",
			want: "Error 1062 (23000): Duplicate entry '[value redacted]' for key 'users.email'",
		},
		{
			name: "PostgreSQL unique violation detail",
			in:   "duplicate key value violates unique constraint \"users_email_key\" (SQLSTATE 23505) DETAIL: Key (email)=(ada@example.com) already exists.",
			want: "duplicate key value violates unique constraint \"users_email_key\" (SQLSTATE 23505) DETAIL: Key (email)=([value redacted]) already exists.",
		},
		{
			name: "PostgreSQL duplicate found while building a unique index",
			in:   "could not create unique index \"users_email_idx\" DETAIL: Key (lower(email))=(ada (work)) is duplicated.",
			want: "could not create unique index \"users_email_idx\" DETAIL: Key (lower(email))=([value redacted]) is duplicated.",
		},
		{
			name: "PostgreSQL missing parent detail",
			in:   "DETAIL: Key (org_id, team_id)=(7, 12) is not present in table \"teams\".",
			want: "DETAIL: Key (org_id, team_id)=([value redacted]) is not present in table \"teams\".",
		},
		{
			name: "PostgreSQL failing row",
			in:   "new row for relation \"users\" violates check constraint \"age_positive\" DETAIL: Failing row contains (7, Ada (admin), -1).",
			want: "new row for relation \"users\" violates check constraint \"age_positive\" DETAIL: Failing row contains ([value redacted]).",
		},
		{
			name: "PostgreSQL integer chunk interval",
			in:   "copy chunk [1000, 1999] of public.users into public._users_new: deadlock detected",
			want: "copy chunk [value redacted] of public.users into public._users_new: deadlock detected",
		},
		{
			name: "PostgreSQL chunk boundary and lowest pending key",
			in:   "cut chunk boundary on public.users from 4200: timeout; chunk [-5, 5] still has 3 pending keys after 4 attempts, the lowest 2: conflict",
			want: "cut chunk boundary on public.users from [value redacted]: timeout; chunk [value redacted] still has 3 pending keys after 4 attempts, the lowest [value redacted]: conflict",
		},
		{
			name: "chunk count without bounds is unchanged",
			in:   "commit repair of 3 chunks of public.users: timeout",
			want: "commit repair of 3 chunks of public.users: timeout",
		},
		{
			name: "MySQL value that failed to convert",
			in:   "Error 1366 (HY000): Incorrect integer value: 'ada\\'s' for column 'age' at row 7; Truncated incorrect DOUBLE value: 'abc'",
			want: "Error 1366 (HY000): Incorrect integer value: '[value redacted]' for column 'age' at row 7; Truncated incorrect DOUBLE value: '[value redacted]'",
		},
		{
			name: "PostgreSQL value that failed to parse",
			in:   "ERROR: invalid input syntax for type integer: \"ada\" (SQLSTATE 22P02); invalid input value for enum mood: \"sad\"",
			want: "ERROR: invalid input syntax for type integer: [value redacted] (SQLSTATE 22P02); invalid input value for enum mood: [value redacted]",
		},
		{
			name: "error without row values is unchanged",
			in:   "preflight enumReorder check failed: retained value 'NO_VERSION' moved from position 7 to 11",
			want: "preflight enumReorder check failed: retained value 'NO_VERSION' moved from position 7 to 11",
		},
		{
			name: "column named in prose without a comparison is unchanged",
			in:   "column `price` cannot be NOT NULL: 3 rows are NULL",
			want: "column `price` cannot be NOT NULL: 3 rows are NULL",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, RedactRowValues(tc.in))
		})
	}
}

// RedactError redacts row values before it clamps, and a clamp that cuts
// through a value marker drops the partial marker rather than leaving text
// that reads like part of a value.
func TestRedactErrorRedactsRowValuesAndNeverLeavesPartialMarker(t *testing.T) {
	assert.Equal(t, "recopy chunk `id` >= [value redacted] AND `id` < [value redacted]: timeout",
		RedactError("recopy chunk `id` >= 1000 AND `id` < 2000: timeout", MaxErrorLen))

	prefix := strings.Repeat("x", 20) + " `k` = "
	got := RedactError(prefix+"\"secret\"", len([]rune(prefix))+5)
	assert.NotContains(t, got, "secret")
	assert.NotContains(t, got, "[val")
	assert.True(t, strings.HasSuffix(got, "…"))
}

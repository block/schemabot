package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func backtick(s string) string { return "`" + s + "`" }

func alterRow(table string, done bool) RetryRow {
	return RetryRow{Table: table, ChangeType: "alter", Done: done}
}

// The retry guidance says what the failed apply changed and what a retry
// changes, in the shape the apply had.
func TestRetryScopeSaysWhatARetryChanges(t *testing.T) {
	cases := []struct {
		name string
		rows []RetryRow
		want string
	}{
		{"nothing finished", []RetryRow{alterRow("users", false), alterRow("orders", false)}, ""},
		{"one finished", []RetryRow{alterRow("orders", true), alterRow("users", false), alterRow("products", false)},
			"`orders` is already changed. A retry changes only `users` and `products`."},
		{"several finished", []RetryRow{alterRow("orders", true), alterRow("items", true), alterRow("users", false)},
			"`orders` and `items` are already changed. A retry changes only `users`."},
		{"too many to name", []RetryRow{alterRow("a", true), alterRow("b", true), alterRow("c", false), alterRow("d", false), alterRow("e", false), alterRow("f", false)},
			"2 tables are already changed. A retry changes only the other 4 tables."},
		{"one left of many", []RetryRow{alterRow("a", true), alterRow("b", true), alterRow("c", true), alterRow("d", true), alterRow("e", true), alterRow("f", false)},
			"5 tables are already changed. A retry changes only the other table."},
		{"statements, not tables", []RetryRow{alterRow("users", true), {Table: "users", ChangeType: "alter"}, {Table: "status", ChangeType: "create_type"}},
			"1 statement already ran. A retry runs only the other 2 statements."},
		{"several namespaces", []RetryRow{{Namespace: "eu", Table: "users", ChangeType: "alter", Done: true}, {Namespace: "us", Table: "users", ChangeType: "alter"}},
			"`eu.users` is already changed. A retry changes only `us.users`."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, RetryScope(tc.rows, backtick))
		})
	}
}

// The label leads with the scope when there is one, and gives the step alone
// when there is none.
func TestRetryLabelLeadsWithTheScope(t *testing.T) {
	assert.Equal(t, "After you fix the error above, retry with", RetryLabel(""))
	assert.Equal(t, "`orders` is already changed. A retry changes only `users`. After you fix the error above, retry with",
		RetryLabel("`orders` is already changed. A retry changes only `users`."))
}

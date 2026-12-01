package lint

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A cross-table finding carries the linter's structured facts with it, so a
// surface can recognize the findings of one tie without reading the message:
// each table's own collation, and the collations the column takes across the
// schema, the list joined with commas.
func TestLintSchemaCarriesTheLintersContext(t *testing.T) {
	results, err := New().LintSchema(map[string]string{
		"users.sql":  "CREATE TABLE `users` (`id` bigint unsigned NOT NULL, `email` varchar(255) COLLATE utf8mb4_bin NOT NULL, PRIMARY KEY (`id`), KEY `idx_email` (`email`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
		"orders.sql": "CREATE TABLE `orders` (`id` bigint unsigned NOT NULL, `email` varchar(255) COLLATE utf8mb4_general_ci NOT NULL, PRIMARY KEY (`id`), KEY `idx_email` (`email`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
	})
	require.NoError(t, err)

	contexts := map[string]map[string]string{}
	for _, r := range results {
		if r.Context["rule"] == "same_name_collation" {
			contexts[r.Table] = r.Context
		}
	}
	require.Len(t, contexts, 2, "the tie reports the column once per table: %+v", results)
	assert.Equal(t, "utf8mb4_bin", contexts["users"]["current_collation"])
	assert.Equal(t, "utf8mb4_general_ci", contexts["orders"]["current_collation"])
	assert.Equal(t, "utf8mb4_bin,utf8mb4_general_ci", contexts["users"]["conflicting_collations"])
}

// Every value a linter puts in a finding's context crosses the API as a
// string: a list joined with commas, anything else as Go prints it.
func TestFindingContextConvertsEveryValueToAString(t *testing.T) {
	assert.Equal(t, map[string]string{
		"rule":            "same_name_collation",
		"conflicting":     "a,b",
		"charset_differs": "true",
	}, FindingContext(map[string]any{
		"rule":            "same_name_collation",
		"conflicting":     []string{"a", "b"},
		"charset_differs": true,
	}))
	assert.Nil(t, FindingContext(nil))
}

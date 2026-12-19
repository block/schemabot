package ddl

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// UnsafeStatement delegates the unsafe vocabulary to Spirit's UnsafeLinter, so
// these cases pin the boundary SchemaBot relies on: operations that destroy
// data are unsafe, structural operations that lose nothing (DROP INDEX,
// renames) are safe, and the verdict cannot be relaxed by configuration.
func TestUnsafeStatement(t *testing.T) {
	unsafeCases := []struct {
		name     string
		stmt     string
		contains []string
	}{
		{name: "DROP TABLE", stmt: "DROP TABLE `users`", contains: []string{"DROP TABLE"}},
		{name: "ALTER TABLE DROP COLUMN names the column", stmt: "ALTER TABLE `users` DROP COLUMN `email`", contains: []string{"DROP COLUMN", "email"}},
		{name: "DROP COLUMN mixed with additive clauses", stmt: "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20), DROP COLUMN `fax`", contains: []string{"DROP COLUMN", "fax"}},
		{name: "DROP PARTITION", stmt: "ALTER TABLE `events` DROP PARTITION p2020", contains: []string{"DROP PARTITION"}},
	}
	for _, tt := range unsafeCases {
		t.Run(tt.name, func(t *testing.T) {
			unsafe, reason, err := UnsafeStatement(tt.stmt)
			require.NoError(t, err)
			assert.True(t, unsafe)
			for _, want := range tt.contains {
				assert.Contains(t, reason, want)
			}
		})
	}

	safeCases := []struct {
		name string
		stmt string
	}{
		{name: "additive ALTER TABLE", stmt: "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20)"},
		{name: "ALTER TABLE ADD INDEX", stmt: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)"},
		{name: "ALTER TABLE DROP INDEX loses no data", stmt: "ALTER TABLE `users` DROP INDEX `idx_email`"},
		{name: "CREATE TABLE", stmt: "CREATE TABLE `audit` (`id` BIGINT UNSIGNED AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"},
	}
	for _, tt := range safeCases {
		t.Run(tt.name, func(t *testing.T) {
			unsafe, reason, err := UnsafeStatement(tt.stmt)
			require.NoError(t, err)
			assert.False(t, unsafe)
			assert.Empty(t, reason)
		})
	}

	t.Run("an unparseable statement returns an error", func(t *testing.T) {
		_, _, err := UnsafeStatement("THIS IS NOT SQL")
		require.Error(t, err)
	})

	// Spirit's statement parser refuses statement types Spirit does not run,
	// so they surface as errors rather than verdicts — callers treat an error
	// as unsafe, which is the fail-closed direction.
	t.Run("a statement type Spirit does not run returns an error", func(t *testing.T) {
		_, _, err := UnsafeStatement("TRUNCATE TABLE `users`")
		require.Error(t, err)
	})
}

// UnsafeStatementBesidesColumnDrops judges every operation the way
// UnsafeStatement does except DROP COLUMN, so a statement is reported safe only
// when dropping columns is the only data it destroys. Any other unsafe clause,
// including one in the same ALTER TABLE as a column drop, is still unsafe.
func TestUnsafeStatementBesidesColumnDrops(t *testing.T) {
	unsafeCases := []struct {
		name     string
		stmt     string
		contains []string
	}{
		{name: "DROP TABLE", stmt: "DROP TABLE `users`", contains: []string{"DROP TABLE"}},
		{name: "DROP PARTITION", stmt: "ALTER TABLE `events` DROP PARTITION p2020", contains: []string{"DROP PARTITION"}},
		{name: "a column drop beside a primary key drop", stmt: "ALTER TABLE `users` DROP COLUMN `fax`, DROP PRIMARY KEY", contains: []string{"DROP PRIMARY KEY"}},
	}
	for _, tt := range unsafeCases {
		t.Run(tt.name, func(t *testing.T) {
			unsafe, reason, err := UnsafeStatementBesidesColumnDrops(tt.stmt)
			require.NoError(t, err)
			assert.True(t, unsafe)
			for _, want := range tt.contains {
				assert.Contains(t, reason, want)
			}
		})
	}

	safeCases := []struct {
		name string
		stmt string
	}{
		{name: "a column drop", stmt: "ALTER TABLE `users` DROP COLUMN `email`"},
		{name: "two column drops", stmt: "ALTER TABLE `users` DROP COLUMN `email`, DROP COLUMN `fax`"},
		{name: "a column drop beside an added column", stmt: "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20), DROP COLUMN `fax`"},
		{name: "additive ALTER TABLE", stmt: "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20)"},
	}
	for _, tt := range safeCases {
		t.Run(tt.name, func(t *testing.T) {
			unsafe, reason, err := UnsafeStatementBesidesColumnDrops(tt.stmt)
			require.NoError(t, err)
			assert.False(t, unsafe)
			assert.Empty(t, reason)
		})
	}

	t.Run("the plan gate still reads a column drop as unsafe", func(t *testing.T) {
		stmt := "ALTER TABLE `users` DROP COLUMN `email`"
		unsafe, _, err := UnsafeStatement(stmt)
		require.NoError(t, err)
		assert.True(t, unsafe, "only UnsafeStatementBesidesColumnDrops leaves column drops out")
	})

	t.Run("an unparseable statement returns an error", func(t *testing.T) {
		_, _, err := UnsafeStatementBesidesColumnDrops("THIS IS NOT SQL")
		require.Error(t, err)
	})
}

// TablesDroppingColumns names each table a statement drops columns from, and
// nothing for a statement that drops none.
func TestTablesDroppingColumns(t *testing.T) {
	tests := []struct {
		name string
		stmt string
		want []string
	}{
		{name: "a column drop", stmt: "ALTER TABLE `users` DROP COLUMN `email`", want: []string{"users"}},
		{name: "a column drop beside other clauses", stmt: "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20), DROP COLUMN `fax`", want: []string{"users"}},
		{name: "an additive change", stmt: "ALTER TABLE `users` ADD COLUMN `phone` VARCHAR(20)", want: nil},
		{name: "a table drop", stmt: "DROP TABLE `users`", want: nil},
		{name: "a primary key drop", stmt: "ALTER TABLE `users` DROP PRIMARY KEY", want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := TablesDroppingColumns(tt.stmt)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}

	_, err := TablesDroppingColumns("THIS IS NOT SQL")
	require.Error(t, err)
}

package awsdeploy

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The test repository starts with the tables the seed task creates, so the
// first plan in it shows no changes.
func TestSampleSchemaMatchesTheSeed(t *testing.T) {
	for engine, tables := range map[string][]string{
		"mysql":    {"customers.sql", "orders.sql"},
		"postgres": {"public/customers.sql", "public/orders.sql"},
	} {
		t.Run(engine, func(t *testing.T) {
			files, err := SampleSchema(engine)
			require.NoError(t, err)
			assert.Equal(t, "database: shop\ntype: "+engine+"\n", files["schemabot.yaml"])
			seed, err := os.ReadFile("root/seed-" + engine + ".sh")
			require.NoError(t, err)
			for _, table := range tables {
				require.Contains(t, files, table)
				name := strings.TrimSuffix(table[strings.LastIndex(table, "/")+1:], ".sql")
				assert.Contains(t, string(seed), "CREATE TABLE IF NOT EXISTS "+name, "the seed creates %s", name)
			}
			assert.Len(t, files, len(tables)+1)
		})
	}
}

func TestSampleChangeAddsANoteColumn(t *testing.T) {
	file, content, err := SampleChange("mysql")
	require.NoError(t, err)
	assert.Equal(t, "orders.sql", file)
	assert.Contains(t, content, "  `note` varchar(255) DEFAULT NULL,\n  PRIMARY KEY (`id`)")

	file, content, err = SampleChange("postgres")
	require.NoError(t, err)
	assert.Equal(t, "public/orders.sql", file)
	assert.Contains(t, content, "status varchar(32) NOT NULL DEFAULT 'pending',\n    note varchar(255)\n);")

	_, _, err = SampleChange("oracle")
	require.Error(t, err)
}

package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
)

// A Vitess plan changes `orders` in keyspace `commerce` and only the VSchema
// of keyspace `customer`. Both keyspaces have work, so a finding in
// `commerce` names its keyspace, as the CLI plan's line does.
func TestLintNamespaceTotal_CountsAVSchemaOnlyKeyspace(t *testing.T) {
	changes := []KeyspaceChangeData{
		{Keyspace: "commerce", Statements: []string{"ALTER TABLE `orders` ADD COLUMN `memo` varchar(255)"}},
		{Keyspace: "customer", VSchemaChanged: true},
	}
	lint := []LintViolationData{{Table: "orders", Message: "Column `memo` has no index", Namespace: "commerce"}}

	assert.Equal(t, 2, lintNamespaceTotal(changes, nil, lint))
}

// A finding holds in 12 of a Vitess plan's 32 keyspaces, too many to name on
// its line. The collapsed list beneath the line is titled for keyspaces.
func TestWriteLintLine_TitlesTheNameListWithThePlansNoun(t *testing.T) {
	var held []string
	for i := range 12 {
		held = append(held, fmt.Sprintf("ks_%02d", i))
	}
	w := LintViolationData{Table: "orders", Message: "Column `memo` has no index", Namespaces: held, TotalNamespaces: 32, namespaceNoun: presentation.KeyspaceNoun}
	var sb strings.Builder
	writeLintLine(&sb, &lintList{limit: 1}, "orders", w)

	assert.Contains(t, sb.String(), "`orders` in 12 of 32 keyspaces: Column `memo` has no index", "%s", sb.String())
	assert.Contains(t, sb.String(), "<summary>Keyspace names</summary>", "%s", sb.String())
}

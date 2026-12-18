package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

type namespacedItem struct{ namespace, work string }

// Items that differ only in their namespace fold into one that names each
// namespace, wherever they sit in the list, and the folds keep the order of
// their first item.
func TestFoldNamespaces(t *testing.T) {
	items := []namespacedItem{
		{"app_1", "add x"}, {"app_2", "add x"}, {"app_3", "add y"}, {"app_4", "add x"}, {"app_4", "add x"},
	}
	folds := FoldNamespaces(items,
		func(i namespacedItem) string { return i.namespace },
		func(i namespacedItem) string { return i.work })

	assert.Equal(t, []NamespaceFold[namespacedItem]{
		{Item: items[0], Namespaces: []string{"app_1", "app_2", "app_4"}},
		{Item: items[2], Namespaces: []string{"app_3"}},
	}, folds)
}

// The namespaces an item holds in read as "all" when it holds in every one,
// by name when few, and as coverage when too many to name.
func TestNamespacesPhrase(t *testing.T) {
	quote := func(s string) string { return "`" + s + "`" }
	many := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	for _, tc := range []struct {
		namespaces []string
		total      int
		want       string
	}{
		{namespaces: []string{"a", "b"}, total: 2, want: "both schemas"},
		{namespaces: []string{"a", "b", "c"}, total: 3, want: "all 3 schemas"},
		{namespaces: []string{"a"}, total: 3, want: "schema `a`"},
		{namespaces: []string{"a", "c"}, total: 3, want: "schemas `a`, `c`"},
		{namespaces: many, total: 32, want: "9 of 32 schemas"},
	} {
		assert.Equal(t, tc.want, NamespacesPhrase(SchemaNoun, tc.namespaces, tc.total, quote))
	}
}

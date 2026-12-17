package presentation

import "slices"

// ExcludedNamespaces is the list, in name order and each once, of the
// namespaces ignore_namespaces kept out of a plan. It joins the namespaces
// whose schema directory an entry removed with the namespaces each target
// reports as ones SchemaBot managed that still hold a table. An entry for a
// retired namespace whose directory is gone removes no directory, yet it keeps
// that namespace's live tables out of the plan, so the plan lists the
// namespace as excluded. The PR comment and the CLI both list exactly this.
func ExcludedNamespaces(directoryMatched []string, reported ...[]string) []string {
	excluded := slices.Concat(append([][]string{directoryMatched}, reported...)...)
	slices.Sort(excluded)
	return slices.Compact(excluded)
}

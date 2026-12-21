package presentation

import (
	"slices"
	"strings"
)

// TargetTableChange is one table change a target runs: the schema the table lives
// in, its name, and the DDL that changes it.
type TargetTableChange struct {
	Namespace string
	Table     string
	DDL       string
}

// TableChangeKeys keys each of one target's table changes for a rollup across
// targets, in the order given, so both surfaces put the same changes on the
// same line. A change is keyed by its table and DDL, so targets that keep the
// table in schemas of different names, as a database sharded one schema per
// target does, share one line. A target that runs the same table and DDL in
// more than one schema changes several tables, so each of those keeps its
// schema in the key and its own line.
func TableChangeKeys(changes []TargetTableChange) []string {
	schemas := make(map[string]int, len(changes))
	for _, c := range changes {
		schemas[changeKey("", c)]++
	}
	keys := make([]string, len(changes))
	for i, c := range changes {
		keys[i] = changeKey("", c)
		if schemas[keys[i]] > 1 {
			keys[i] = changeKey(c.Namespace, c)
		}
	}
	return keys
}

// TableChangeSignature keys everything one target changes from its
// TableChangeKeys, whatever order its tasks were listed in, so two targets
// that run the same changes have the same signature.
func TableChangeSignature(keys []string) string {
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	return strings.Join(sorted, "\x01")
}

func changeKey(namespace string, c TargetTableChange) string {
	return namespace + "\x00" + c.Table + "\x00" + c.DDL
}

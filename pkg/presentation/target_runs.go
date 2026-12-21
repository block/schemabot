package presentation

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// TargetSchemaRow is one row of a list of targets beside the schemas each
// runs a plan under. A row stands for a run of targets when the targets'
// names and their schemas' names count up together, such as targets
// `orders-075` through `orders-083` running `orders_0_sandbox` through
// `orders_8_sandbox`, which reads as `orders-075..083` and
// `orders_0..8_sandbox`.
type TargetSchemaRow struct {
	// Target is a target's name, or the range of names a run spans.
	Target string
	// Namespaces are the target's schemas, or the one range of schemas a run
	// spans.
	Namespaces []string
	// TargetsPerNamespace is how many targets of a run share each schema,
	// when more than one does. Zero for a single target or a single schema.
	TargetsPerNamespace int
}

// minTargetRun is the fewest targets a row folds into a range. Two targets
// read as plainly listed as folded.
const minTargetRun = 3

// FoldTargetSchemaRuns lists members beside the schemas each runs a plan
// under, namespaces[i] holding members[i]'s, with each run of targets whose
// names and schema names count up together folded into one row. Every other
// target keeps a row of its own, so a mapping with no pattern lists exactly
// as it did before.
func FoldTargetSchemaRuns(members []string, namespaces [][]string) []TargetSchemaRow {
	rows := make([]TargetSchemaRow, 0, len(members))
	for i := 0; i < len(members); {
		var before []string
		if i > 0 {
			before = namespaces[i-1]
		}
		run, perNamespace := targetSchemaRun(members[i:], namespaces[i:], before)
		if run < minTargetRun {
			rows = append(rows, TargetSchemaRow{Target: members[i], Namespaces: namespaces[i]})
			i++
			continue
		}
		rows = append(rows, foldedRow(members[i], namespaces[i][0], run, perNamespace))
		i += run
	}
	return rows
}

// targetSchemaRun is how many leading targets form one run, and how many of
// them share each schema. The targets' numbers go up by one, and each schema
// number by one every perNamespace targets. before holds the schemas of the
// target listed just above, if any. A run covers whole schemas, so a schema's
// targets are never split across rows: a run starts on a schema the target
// above does not run, and ends on one the target below does not run.
func targetSchemaRun(members []string, namespaces [][]string, before []string) (run, perNamespace int) {
	target, schema, ok := runStart(members[0], namespaces[0])
	if !ok || slices.Contains(before, namespaces[0][0]) {
		return 1, 0
	}
	run, perNamespace = growRun(target, schema, members, namespaces)
	return trimToWholeSchemas(namespaces, run, perNamespace)
}

// growRun extends a run while each target's name and schema keep the
// pattern. perNamespace stays zero while every target runs the first schema.
func growRun(target, schema numbered, members []string, namespaces [][]string) (run, perNamespace int) {
	run = 1
	for ; run < len(members) && len(namespaces[run]) == 1; run++ {
		if members[run] != target.at(target.n+run) {
			break
		}
		step, ok := schemaStep(schema, namespaces[run][0], run, perNamespace)
		if !ok {
			break
		}
		perNamespace = step
	}
	return run, perNamespace
}

// trimToWholeSchemas cuts a run back to the schemas it covers in full. It
// drops a part-covered last schema, and also the last whole one when the
// target after the run runs it too.
func trimToWholeSchemas(namespaces [][]string, run, perNamespace int) (int, int) {
	if perNamespace == 0 {
		perNamespace = run
	}
	run -= run % perNamespace
	if run < len(namespaces) && slices.Contains(namespaces[run], namespaces[run-1][0]) {
		run -= perNamespace
	}
	return run, perNamespace
}

// runStart splits a target's name and its one schema's name around their
// numbers. A target with several schemas, or a name with no number, starts no
// run.
func runStart(member string, namespaces []string) (target, schema numbered, ok bool) {
	if len(namespaces) != 1 {
		return numbered{}, numbered{}, false
	}
	target, targetOK := parseNumbered(member)
	schema, schemaOK := parseNumbered(namespaces[0])
	return target, schema, targetOK && schemaOK
}

// schemaStep checks the schema of the run's offset-th target against the
// run's pattern, and returns how many targets share each schema: still zero
// while every target so far runs the first schema.
func schemaStep(first numbered, name string, offset, perNamespace int) (int, bool) {
	if perNamespace == 0 {
		switch name {
		case first.at(first.n):
			return 0, true
		case first.at(first.n + 1):
			return offset, true
		default:
			return 0, false
		}
	}
	return perNamespace, name == first.at(first.n+offset/perNamespace)
}

func foldedRow(firstTarget, firstSchema string, run, perNamespace int) TargetSchemaRow {
	target, _ := parseNumbered(firstTarget)
	schema, _ := parseNumbered(firstSchema)
	row := TargetSchemaRow{Target: target.through(target.n + run - 1)}
	schemas := run / perNamespace
	if schemas == 1 {
		row.Namespaces = []string{firstSchema}
		return row
	}
	row.Namespaces = []string{schema.through(schema.n + schemas - 1)}
	if perNamespace > 1 {
		row.TargetsPerNamespace = perNamespace
	}
	return row
}

// numberedName matches a name's last run of digits.
var numberedName = regexp.MustCompile(`^(.*?)(\d+)(\D*)$`)

// numbered is a name split around its last number, so names that differ
// only in that number can be told apart from names that differ elsewhere.
type numbered struct {
	prefix, digits, suffix string
	n                      int
}

func parseNumbered(name string) (numbered, bool) {
	m := numberedName.FindStringSubmatch(name)
	if m == nil {
		return numbered{}, false
	}
	n, err := strconv.Atoi(m[2])
	if err != nil {
		return numbered{}, false
	}
	return numbered{prefix: m[1], digits: m[2], suffix: m[3], n: n}, true
}

// at is the name with its number replaced by n, zero-padded to the same
// width when the name's own number is.
func (a numbered) at(n int) string {
	return a.prefix + a.pad(n) + a.suffix
}

// through is the range from the name's own number to last, such as
// `orders_0..8_sandbox`.
func (a numbered) through(last int) string {
	return a.prefix + a.digits + ".." + a.pad(last) + a.suffix
}

func (a numbered) pad(n int) string {
	digits := strconv.Itoa(n)
	if a.zeroPadded() && len(digits) < len(a.digits) {
		digits = strings.Repeat("0", len(a.digits)-len(digits)) + digits
	}
	return digits
}

// zeroPadded reports whether the name writes its number with leading zeros,
// such as `075`, so every number in its range keeps the same width.
func (a numbered) zeroPadded() bool {
	return len(a.digits) > 1 && a.digits[0] == '0'
}

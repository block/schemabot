package tern

import (
	"log/slog"
	"strings"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
)

// recordTaskMovedCopies puts the copies a progress poll reports on the task
// whose statement moved them, so the task row records which tables in pending
// drops hold its data. A poll that reports none leaves the task's recorded
// copies alone: storage keeps them, and the engine reports the copies of the
// running attempt only.
//
// A sequential drive runs one statement per engine call, so every copy the
// poll reports is its task's. A grouped drive runs several, and each task takes
// the copies of its own table; see copiesOfTaskTable.
func recordTaskMovedCopies(logger *slog.Logger, task *storage.Task, copies []engine.MovedCopy, groupedPoll bool) {
	if len(copies) == 0 {
		return
	}
	if groupedPoll {
		copies = copiesOfTaskTable(logger, task, copies)
		if len(copies) == 0 {
			return
		}
	}
	task.MovedCopies = copies
}

// copiesOfTaskTable returns the copies whose source is the task's table.
// Copies of one table name moved from more than one schema are told apart by
// the task's namespace; when none of them comes from the task's namespace the
// task takes none, since giving it another schema's copy would record data
// SchemaBot holds against the wrong table.
func copiesOfTaskTable(logger *slog.Logger, task *storage.Task, copies []engine.MovedCopy) []engine.MovedCopy {
	var ofTable []engine.MovedCopy
	schemas := map[string]struct{}{}
	for _, c := range copies {
		if strings.EqualFold(c.SourceTable, task.TableName) {
			ofTable = append(ofTable, c)
			schemas[strings.ToLower(c.SourceSchema)] = struct{}{}
		}
	}
	if len(schemas) <= 1 {
		return ofTable
	}
	var ofNamespace []engine.MovedCopy
	for _, c := range ofTable {
		if strings.EqualFold(c.SourceSchema, task.Namespace) {
			ofNamespace = append(ofNamespace, c)
		}
	}
	if len(ofNamespace) == 0 {
		logger.Warn("engine reported copies of the task's table moved from several schemas and none from the task's namespace; the task records none of them",
			append(task.LogAttrs(), "copies_of_table", len(ofTable))...)
	}
	return ofNamespace
}

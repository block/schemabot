package webhook

import (
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/storage"
)

// RenderStoredProgressComment renders an active apply's progress comment from
// its stored apply, operations, and tasks: the rows the comment observer reads,
// through the formatter it uses. The CLI's progress for the same apply is
// served from those rows too, so a test that renders one set of stored rows
// through both surfaces holds each surface's reading of storage to the other's
// (UX-7). It exists for those tests, which live in other packages: production
// posts progress comments through the comment observer, never through this
// function.
func RenderStoredProgressComment(apply *storage.Apply, ops []*storage.ApplyOperation, tasks []*storage.Task) string {
	return formatApplyStatusComment(apply, ops, false, tasks, nil, nil, nil, "", cliname.DefaultName, nil, 0, 0)
}

package storage

import "cmp"

// CompareTasksInPlanOrder orders two tasks the way their apply's plan runs
// them: by creation time, then by id. Every task of one dispatch shares a
// creation time and is inserted in plan order, so the id decides the order
// within a dispatch. It matches the ORDER BY of TaskStore.GetByApplyID
// (created_at, id), which is the order the drive executes in, so code that
// re-sorts tasks it loaded another way reads them as the drive ran them.
func CompareTasksInPlanOrder(a, b *Task) int {
	if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
		return c
	}
	return cmp.Compare(a.ID, b.ID)
}

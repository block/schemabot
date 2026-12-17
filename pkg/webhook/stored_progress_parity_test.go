package webhook

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// The CLI's progress for an apply served from storage and the PR comment's
// progress both start from the same stored task, each through its own mapping
// to its own row type. Every field the two row types share has to come out of
// one stored task with the same value, so a progress fact the driver saved
// reaches both surfaces or neither: a field one mapping carries and the other
// drops makes the CLI and the PR comment disagree about one table (UX-7).
func TestStoredTaskReachesTheCLIAndThePRCommentAlike(t *testing.T) {
	task := filledTask()

	cliRow := reflect.ValueOf(*api.StoredTableProgress(task, nil))
	prRows := tableProgressFromTasks("fallback_db", []*storage.Task{task}, nil)
	require.Len(t, prRows, 1)
	prRow := reflect.ValueOf(prRows[0])

	shared := 0
	for i := range cliRow.NumField() {
		name := cliRow.Type().Field(i).Name
		prField := prRow.FieldByName(name)
		if !prField.IsValid() {
			continue
		}
		shared++
		assert.Equal(t, rowValue(cliRow.Field(i)), rowValue(prField), "field %s", name)
	}
	assert.Greater(t, shared, 10, "the two row types should share their progress fields")
}

// filledTask is a stored task whose every field holds a distinct non-zero
// value, so a field a mapping leaves out shows up as zero beside the other
// mapping's value.
func filledTask() *storage.Task {
	task := &storage.Task{}
	v := reflect.ValueOf(task).Elem()
	for i := range v.NumField() {
		fillField(v.Field(i), v.Type().Field(i).Name, int64(i+1))
	}
	// A stored task has no operation the rows can be attributed to here, and
	// its state has to be one both mappings show as it is.
	task.ApplyOperationID = nil
	task.State = state.Task.Running
	return task
}

func fillField(field reflect.Value, name string, n int64) {
	if !field.CanSet() {
		return
	}
	if field.Type() == reflect.TypeFor[time.Time]() {
		field.Set(reflect.ValueOf(time.Date(2026, 1, 2, 3, 4, int(n), 0, time.UTC)))
		return
	}
	switch field.Kind() {
	case reflect.String:
		field.SetString(name + "-value")
	case reflect.Bool:
		field.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		field.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		field.SetUint(uint64(n))
	case reflect.Pointer:
		elem := reflect.New(field.Type().Elem())
		fillField(elem.Elem(), name, n)
		field.Set(elem)
	}
}

// rowValue reduces a row field to a value both row types can be compared
// by: integers of any width as int64, and pointers by what they point at.
func rowValue(v reflect.Value) any {
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int()
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return rowValue(v.Elem())
	default:
		return fmt.Sprint(v.Interface())
	}
}

package webhook

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
)

// Every PR plan builds its request from the schema read from the PR, and the
// apply's confirm compares its re-plan against the plan the operator saw. This
// fills every field of the schema result with its own value and checks that
// each field the plan request shares by name arrives unchanged, so a field
// added to both types reaches every PR plan path or fails here.
func TestPRPlanRequestCarriesEverySchemaResultField(t *testing.T) {
	schemaResult := &ghclient.SchemaRequestResult{}
	fillDistinct(t, reflect.ValueOf(schemaResult).Elem())

	req := prPlanRequest(schemaResult.Repository, schemaResult.PullRequest, "staging", schemaResult)

	src := reflect.ValueOf(*schemaResult)
	dst := reflect.ValueOf(req)
	shared := 0
	for i := range src.NumField() {
		name := src.Type().Field(i).Name
		got := dst.FieldByName(name)
		if !got.IsValid() {
			continue
		}
		shared++
		assert.Equal(t, normalizedValue(src.Field(i)), normalizedValue(got), "plan request field %s", name)
	}
	assert.Equal(t, 11, shared, "fields the plan request shares by name with the schema result")

	assert.Equal(t, "staging", req.Environment)
	assert.True(t, req.SourceTrusted, "a PR's schema is read from the PR, so its source is trusted")
	assert.Empty(t, req.Target, "the rollout member is the caller's to set")
	assert.Empty(t, req.Shards, "the shards are the caller's to set")
	assert.False(t, req.GroupedExecution, "how the apply groups its work is the caller's to set")
}

// fillDistinct gives every field of a struct a non-zero value derived from the
// field's name, so two fields never compare equal by accident.
func fillDistinct(t *testing.T, v reflect.Value) {
	t.Helper()
	for i := range v.NumField() {
		field := v.Field(i)
		name := v.Type().Field(i).Name
		switch field.Kind() {
		case reflect.String:
			field.SetString("value-of-" + name)
		case reflect.Int:
			field.SetInt(int64(100 + i))
		case reflect.Slice:
			require.Equal(t, reflect.String, field.Type().Elem().Kind(), "fill slice field %s", name)
			field.Set(reflect.ValueOf([]string{"value-of-" + name}))
		case reflect.Map:
			m := reflect.MakeMap(field.Type())
			m.SetMapIndex(reflect.ValueOf("key-of-"+name), reflect.New(field.Type().Elem().Elem()))
			field.Set(m)
		default:
			require.Failf(t, "unsupported field kind", "fill %s of kind %s", name, field.Kind())
		}
	}
}

// normalizedValue dereferences pointers and widens integers so a field compares
// equal across the two types when only its Go representation differs.
func normalizedValue(v reflect.Value) any {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Int, reflect.Int32, reflect.Int64:
		return v.Int()
	default:
		return v.Interface()
	}
}

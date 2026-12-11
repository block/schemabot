package pendingdrops

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var schemaNameTime = time.Date(2026, 6, 10, 14, 30, 22, 123*int(time.Millisecond), time.UTC)

// schemaNamePrefix is QuarantineSchemaPrefix and the timestamp prefix for
// schemaNameTime: 15 + 18 = 33 bytes, leaving 30 of PostgreSQL's 63 for the
// table's name.
const schemaNamePrefix = "_pending_drops_20260610143022123_"

func TestQuarantineSchemaName(t *testing.T) {
	name := QuarantineSchemaName("app", "users", schemaNameTime, 0)
	assert.Equal(t, schemaNamePrefix+"users", name)

	parsed, ok := ParseQuarantineSchemaTimestamp(name)
	require.True(t, ok)
	assert.Equal(t, schemaNameTime, parsed)
}

// A table name of 30 bytes fills the 63-byte limit exactly and is kept
// whole; one more byte is shortened to 21 bytes of the name, an underscore,
// and 8 hex characters of the hash, again 63 bytes.
func TestQuarantineSchemaNameCapsAtPostgreSQLLimit(t *testing.T) {
	fits := strings.Repeat("a", 30)
	assert.Equal(t, schemaNamePrefix+fits, QuarantineSchemaName("app", fits, schemaNameTime, 0))

	long := QuarantineSchemaName("app", fits+"a", schemaNameTime, 0)
	assert.Len(t, long, 63)
	assert.True(t, strings.HasPrefix(long, schemaNamePrefix+strings.Repeat("a", 21)+"_"), long)
	parsed, ok := ParseQuarantineSchemaTimestamp(long)
	require.True(t, ok)
	assert.Equal(t, schemaNameTime, parsed)
}

// PostgreSQL counts bytes, not characters, and the shortened name never ends
// in half a character. "é" is 2 bytes, so 20 of them are 40 bytes, too many
// for the 30 left; 21 bytes remain once the 9-byte hash suffix is set aside,
// and 10 whole "é" fill 20 of them.
func TestQuarantineSchemaNameCountsBytesAndKeepsWholeCharacters(t *testing.T) {
	name := QuarantineSchemaName("app", strings.Repeat("é", 20), schemaNameTime, 0)

	assert.True(t, utf8.ValidString(name))
	assert.Len(t, name, 33+20+9)
	assert.True(t, strings.HasPrefix(name, schemaNamePrefix+strings.Repeat("é", 10)+"_"), name)
}

// A caller whose name is already taken, such as by a table of the same name
// in another schema quarantined in the same millisecond, asks for the next
// attempt. Every attempt is a different name within the limit, and the same
// inputs always give the same name.
func TestQuarantineSchemaNameAttemptsAreDistinctAndBounded(t *testing.T) {
	seen := map[string]struct{}{}
	for attempt := range 60 {
		name := QuarantineSchemaName("app", "users", schemaNameTime, attempt)
		assert.LessOrEqual(t, len(name), 63, "attempt %d", attempt)
		_, dup := seen[name]
		assert.False(t, dup, "attempt %d repeated %s", attempt, name)
		seen[name] = struct{}{}
		assert.Equal(t, name, QuarantineSchemaName("app", "users", schemaNameTime, attempt))
		parsed, ok := ParseQuarantineSchemaTimestamp(name)
		require.True(t, ok, name)
		assert.Equal(t, schemaNameTime, parsed)
	}
	assert.NotEqual(t,
		QuarantineSchemaName("app", "users", schemaNameTime, 1),
		QuarantineSchemaName("billing", "users", schemaNameTime, 1),
		"the hash covers the source schema")
}

// A negative attempt names the schema as attempt 0 does, rather than
// failing, so a caller's off-by-one cannot stop a drop's quarantine.
func TestQuarantineSchemaNameTreatsANegativeAttemptAsTheFirst(t *testing.T) {
	long := strings.Repeat("orders_by_customer_", 4)
	first := QuarantineSchemaName("app", long, schemaNameTime, 0)
	for _, attempt := range []int{-1, -9, -100} {
		assert.Equal(t, first, QuarantineSchemaName("app", long, schemaNameTime, attempt), "attempt %d", attempt)
	}
}

// Only a name in the quarantine form, prefix then a timestamp of 17 digits,
// carries a quarantine age. The MySQL quarantine database's own name, a MySQL
// quarantine table's name, a schema named after the prefix alone, and a
// timestamp whose milliseconds carry a sign carry none.
func TestParseQuarantineSchemaTimestampRejectsOtherNames(t *testing.T) {
	for _, name := range []string{
		"",
		"public",
		Database,
		"_pending_drops_",
		"_pending_drops_users",
		"20260610143022123_users",
		"_pending_drops_2026061014302212x_users",
		"_pending_drops_20260610143022+12_users",
		"_pending_drops_20260610143022-00_users",
	} {
		_, ok := ParseQuarantineSchemaTimestamp(name)
		assert.False(t, ok, "expected %q to be rejected", name)
	}
}

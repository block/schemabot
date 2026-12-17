// Package pendingdrops implements the pending drops quarantine for dropped
// tables.
//
// Instead of executing DROP TABLE, the Spirit engine renames a MySQL table
// into a _pending_drops database with a timestamp prefix. The table keeps its
// data and can be recovered with a manual RENAME TABLE until the control
// plane drops it after the retention period.
//
// A PostgreSQL table is quarantined in a schema of its own instead, named by
// QuarantineSchemaName, so it keeps its own name and the names of the indexes
// and sequences that move with it, and two quarantined tables of one name
// never collide.
package pendingdrops

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// Database is the MySQL database (schema) that holds quarantined tables.
	Database = "_pending_drops"

	// DefaultRetention is how long quarantined tables are kept before the
	// control plane drops them permanently.
	DefaultRetention = 7 * 24 * time.Hour

	// QuarantineSchemaPrefix starts the name of every PostgreSQL quarantine
	// schema, ahead of the timestamp prefix ParseQuarantineSchemaTimestamp
	// reads.
	QuarantineSchemaPrefix = "_pending_drops_"

	// timestampLen is the length of the timestamp prefix in quarantined table
	// names: "YYYYMMDDHHmmSSmmm_" = 18 characters.
	timestampLen = 18

	// timestampBaseFormat is the Go time format for the date+time portion of
	// the prefix (14 digits: YYYYMMDDHHmmSS). The trailing 3 digits are
	// milliseconds, parsed separately since Go's time.Parse cannot parse
	// concatenated millisecond digits without a separator.
	timestampBaseFormat = "20060102150405"

	// disambiguatorHashLen is the number of hex characters of the source
	// table's hash appended to a quarantine name that would otherwise be
	// truncated or collide with another name in the same move.
	disambiguatorHashLen = 8
)

// nameLimit is the longest name a database stores, and how it measures a
// name against it.
type nameLimit struct {
	max    int
	length func(string) int
}

var (
	// mysqlTableNameLimit is MySQL's maximum table name length, counted in
	// characters.
	mysqlTableNameLimit = nameLimit{max: 64, length: utf8.RuneCountInString}
	// postgresNameLimit is PostgreSQL's maximum identifier length
	// (NAMEDATALEN - 1), counted in bytes; the server truncates a longer
	// name without an error.
	postgresNameLimit = nameLimit{max: 63, length: func(s string) int { return len(s) }}
)

// TableName returns the quarantine table name for a dropped table, capped at
// MySQL's 64-character limit. The timestamp prefix is UTC and records when the
// table was quarantined so its age can be read from the name alone.
// ParseTimestamp reads the prefix back as UTC, so both sides agree on the
// instant regardless of the server's local time zone.
//
// A table name too long to fit after the prefix is shortened and ends in a
// hash of the source schema and full table name, so two long names that share
// their leading characters still get different quarantine names.
func TableName(schemaName, tableName string, now time.Time) string {
	prefix := timestampPrefix(now)
	if mysqlTableNameLimit.length(prefix+tableName) > mysqlTableNameLimit.max {
		return disambiguatedTableName(prefix, schemaName, tableName, 0)
	}
	return prefix + tableName
}

// QuarantineSchemaName returns the name of the schema a dropped PostgreSQL
// table is quarantined in: QuarantineSchemaPrefix, the UTC timestamp prefix
// TableName uses, and the table's name, capped at PostgreSQL's 63-byte
// identifier limit. ParseQuarantineSchemaTimestamp reads the time back.
//
// Attempt 0 is that name whenever it fits. A name too long to fit, and every
// later attempt, is shortened as TableName shortens a MySQL name and ends in
// a hash of the source schema and full table name, one more hash character
// per attempt, so a caller whose first name is already taken (the same table
// name in another schema, quarantined in the same millisecond) asks for the
// next attempt and gets a different name. Shortening never splits a
// multibyte character.
func QuarantineSchemaName(schemaName, tableName string, now time.Time, attempt int) string {
	prefix := QuarantineSchemaPrefix + timestampPrefix(now)
	if attempt == 0 && postgresNameLimit.length(prefix+tableName) <= postgresNameLimit.max {
		return prefix + tableName
	}
	return disambiguatedName(prefix, schemaName, tableName, attempt, postgresNameLimit)
}

// ParseQuarantineSchemaTimestamp extracts the quarantine time from a schema
// name produced by QuarantineSchemaName. It returns false for a name that
// does not start with QuarantineSchemaPrefix followed by a valid timestamp
// prefix; SchemaBot must never drop such a schema, since its age, and whose
// it is, are unknown. A name that parses is not proof on its own that
// SchemaBot made the schema: quarantine schemas sit among the target's own
// schemas, so a user schema can carry such a name. A schema is dropped only
// when SchemaBot's quarantine record also names it.
func ParseQuarantineSchemaTimestamp(name string) (time.Time, bool) {
	rest, ok := strings.CutPrefix(name, QuarantineSchemaPrefix)
	if !ok {
		return time.Time{}, false
	}
	return ParseTimestamp(rest)
}

// timestampPrefix is the "YYYYMMDDHHmmSSmmm_" prefix for now, in UTC.
func timestampPrefix(now time.Time) string {
	now = now.UTC()
	return fmt.Sprintf("%s%03d_", now.Format(timestampBaseFormat), now.Nanosecond()/int(time.Millisecond))
}

// disambiguatedTableName is disambiguatedName for a MySQL quarantine table
// name, capped at MySQL's 64-character limit.
func disambiguatedTableName(prefix, schemaName, tableName string, attempt int) string {
	return disambiguatedName(prefix, schemaName, tableName, attempt, mysqlTableNameLimit)
}

// disambiguatedName returns prefix, then as much of tableName as fits, then
// "_" and a hash of the source schema and full table name, capped at limit.
// Each later attempt consumes one more hex character of the hash until the
// prefix and hash alone fill the limit, after which attempts salt the hash
// instead, so every attempt yields a distinct name. The same table, prefix,
// and attempt always produce the same name, and the name still starts with
// prefix. tableName is cut at a character boundary. A negative attempt is
// attempt 0.
func disambiguatedName(prefix, schemaName, tableName string, attempt int, limit nameLimit) string {
	prefixLen := limit.length(prefix)
	maxHashLen := limit.max - prefixLen - len("_")
	hashInput := schemaName + "\x00" + tableName
	attempt = max(attempt, 0)
	hashLen := disambiguatorHashLen + attempt
	if hashLen > maxHashLen {
		hashInput += "\x00" + strconv.Itoa(attempt)
		hashLen = disambiguatorHashLen
	}
	sum := sha256.Sum256([]byte(hashInput))
	suffix := "_" + hex.EncodeToString(sum[:])[:hashLen]
	maxTableLen := limit.max - prefixLen - len(suffix)
	tableRunes := []rune(tableName)
	for limit.length(string(tableRunes)) > maxTableLen {
		tableRunes = tableRunes[:len(tableRunes)-1]
	}
	return prefix + string(tableRunes) + suffix
}

// ParseTimestamp extracts the quarantine time from a table name produced by
// TableName. It returns false for names that do not carry a valid timestamp
// prefix; SchemaBot must never drop those tables because their age is
// unknown.
func ParseTimestamp(name string) (time.Time, bool) {
	if len(name) < timestampLen {
		return time.Time{}, false
	}
	if name[timestampLen-1] != '_' {
		return time.Time{}, false
	}
	t, err := time.Parse(timestampBaseFormat, name[:14])
	if err != nil {
		return time.Time{}, false
	}
	msField := name[14 : timestampLen-1]
	if !allASCIIDigits(msField) {
		return time.Time{}, false
	}
	ms, err := strconv.Atoi(msField)
	if err != nil {
		return time.Time{}, false
	}
	return t.Add(time.Duration(ms) * time.Millisecond), true
}

// allASCIIDigits reports whether s is made only of the digits 0 to 9, which
// strconv.Atoi alone does not check: it also accepts a leading sign.
func allASCIIDigits(s string) bool {
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// serverLockName is the pending drops lock, one name for the whole server.
// The pending drops database belongs to the server, not to any one SchemaBot
// database, so every move, restore, drop, and prune on the server takes this
// one lock, as does the cleaner of a SchemaBot release that still runs one. A
// MySQL named lock is held across the whole server, so the name needs no
// server in it.
const serverLockName = "schemabot_pending_drops"

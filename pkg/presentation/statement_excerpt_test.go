package presentation

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStatementExcerpt(t *testing.T) {
	assert.Equal(t, "CREATE TRIGGER t BEFORE UPDATE ON orders …", StatementExcerpt("\n  CREATE TRIGGER t BEFORE UPDATE ON orders\n  FOR EACH ROW EXECUTE FUNCTION f()"))
	assert.Equal(t, "COMMENT ON TABLE t IS 'x'", StatementExcerpt("COMMENT ON TABLE t IS 'x'"))
	assert.Empty(t, StatementExcerpt("  \n "))

	long := "CREATE INDEX i ON t (" + strings.Repeat("c, ", 100) + "d)"
	excerpt := StatementExcerpt(long)
	assert.True(t, strings.HasSuffix(excerpt, " …"))
	assert.LessOrEqual(t, len([]rune(excerpt)), maxStatementExcerptRunes+2)
}

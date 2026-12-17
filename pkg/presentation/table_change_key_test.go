package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTableChangeKeys(t *testing.T) {
	const (
		addColumn = "ALTER TABLE `receipts` ADD COLUMN `fulfillment_uid` varchar(191) NULL"
		addIndex  = "ALTER TABLE `receipts` ADD INDEX `idx_uid` (`fulfillment_uid`)"
	)
	change := func(namespace, ddl string) TargetTableChange {
		return TargetTableChange{Namespace: namespace, Table: "receipts", DDL: ddl}
	}

	t.Run("one schema per target shares a key across targets", func(t *testing.T) {
		first := TableChangeKeys([]TargetTableChange{change("receipts_0", addColumn)})
		second := TableChangeKeys([]TargetTableChange{change("receipts_1", addColumn)})
		assert.Equal(t, first, second)
		assert.Equal(t, TableChangeSignature(first), TableChangeSignature(second))
	})

	t.Run("different DDL on the same table keeps its own key", func(t *testing.T) {
		keys := TableChangeKeys([]TargetTableChange{change("receipts_0", addColumn), change("receipts_0", addIndex)})
		assert.NotEqual(t, keys[0], keys[1])
		assert.NotEqual(t,
			TableChangeSignature(TableChangeKeys([]TargetTableChange{change("receipts_0", addColumn)})),
			TableChangeSignature(TableChangeKeys([]TargetTableChange{change("receipts_1", addIndex)})))
	})

	t.Run("several schemas on one target keep their own keys", func(t *testing.T) {
		keys := TableChangeKeys([]TargetTableChange{change("receipts_0", addColumn), change("receipts_1", addColumn)})
		assert.NotEqual(t, keys[0], keys[1])
		single := TableChangeKeys([]TargetTableChange{change("receipts_0", addColumn)})
		assert.NotContains(t, keys, single[0], "a target with one schema does not share a line with one of a target's several")
	})
}

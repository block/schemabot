// Package ternconv converts between the shared DDL vocabulary in pkg/ddl and
// the tern wire enums in ternv1. Every boundary that crosses between the two
// (API progress, API proto conversion, tern state conversion) shares these
// mappings, so a change kind added at one boundary cannot be misreported at
// another. Keeping the conversions here rather than in pkg/ddl leaves that
// package free of wire types and of the gRPC runtime they pull in.
package ternconv

import (
	"strings"

	"github.com/block/schemabot/pkg/ddl"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// OpVSchemaUpdate is the operation string for Vitess vschema updates, which
// have no SQL statement type and therefore sit outside the StatementType
// vocabulary. OpToChangeType and ChangeTypeToOp carry it alongside the shared
// mapping so no boundary has to special-case it.
const OpVSchemaUpdate = "vschema_update"

// OpToChangeType maps a lowercase operation string, as stored in task actions
// and table changes, to its proto change type. Matching ignores case, as
// ddl.OpToStatementType does, so every boundary applies one case rule.
// Operations outside the proto vocabulary are reported as other.
func OpToChangeType(op string) ternv1.ChangeType {
	if strings.EqualFold(op, OpVSchemaUpdate) {
		return ternv1.ChangeType_CHANGE_TYPE_VSCHEMA
	}
	return StatementTypeToChangeType(ddl.OpToStatementType(op))
}

// ChangeTypeToOp maps a proto change type to its lowercase operation string.
// Change types with no operation (other and undeclared values) are left to
// callers, which each have their own fallback.
func ChangeTypeToOp(ct ternv1.ChangeType) (string, bool) {
	if ct == ternv1.ChangeType_CHANGE_TYPE_VSCHEMA {
		return OpVSchemaUpdate, true
	}
	st, ok := ChangeTypeToStatementType(ct)
	if !ok {
		return "", false
	}
	return ddl.StatementTypeToOp(st), true
}

// ChangeTypeToStatementType maps proto change types represented by the shared
// DDL vocabulary. Change types outside that vocabulary are left to callers.
func ChangeTypeToStatementType(ct ternv1.ChangeType) (ddl.StatementType, bool) {
	switch ct {
	case ternv1.ChangeType_CHANGE_TYPE_CREATE:
		return ddl.StatementCreateTable, true
	case ternv1.ChangeType_CHANGE_TYPE_ALTER:
		return ddl.StatementAlterTable, true
	case ternv1.ChangeType_CHANGE_TYPE_DROP:
		return ddl.StatementDropTable, true
	case ternv1.ChangeType_CHANGE_TYPE_CREATE_INDEX:
		return ddl.StatementCreateIndex, true
	case ternv1.ChangeType_CHANGE_TYPE_DROP_INDEX:
		return ddl.StatementDropIndex, true
	case ternv1.ChangeType_CHANGE_TYPE_RENAME:
		return ddl.StatementRenameTable, true
	case ternv1.ChangeType_CHANGE_TYPE_TRUNCATE:
		return ddl.StatementTruncateTable, true
	case ternv1.ChangeType_CHANGE_TYPE_CREATE_VIEW:
		return ddl.StatementCreateView, true
	case ternv1.ChangeType_CHANGE_TYPE_ALTER_TYPE:
		return ddl.StatementAlterType, true
	case ternv1.ChangeType_CHANGE_TYPE_CREATE_TYPE:
		return ddl.StatementCreateType, true
	default:
		return ddl.StatementUnknown, false
	}
}

// StatementTypeToChangeType maps the shared DDL vocabulary to proto change
// types. Statements without a proto representation are reported as other.
func StatementTypeToChangeType(st ddl.StatementType) ternv1.ChangeType {
	switch st {
	case ddl.StatementCreateTable:
		return ternv1.ChangeType_CHANGE_TYPE_CREATE
	case ddl.StatementAlterTable:
		return ternv1.ChangeType_CHANGE_TYPE_ALTER
	case ddl.StatementDropTable:
		return ternv1.ChangeType_CHANGE_TYPE_DROP
	case ddl.StatementCreateIndex:
		return ternv1.ChangeType_CHANGE_TYPE_CREATE_INDEX
	case ddl.StatementDropIndex:
		return ternv1.ChangeType_CHANGE_TYPE_DROP_INDEX
	case ddl.StatementRenameTable:
		return ternv1.ChangeType_CHANGE_TYPE_RENAME
	case ddl.StatementTruncateTable:
		return ternv1.ChangeType_CHANGE_TYPE_TRUNCATE
	case ddl.StatementCreateView:
		return ternv1.ChangeType_CHANGE_TYPE_CREATE_VIEW
	case ddl.StatementAlterType:
		return ternv1.ChangeType_CHANGE_TYPE_ALTER_TYPE
	case ddl.StatementCreateType:
		return ternv1.ChangeType_CHANGE_TYPE_CREATE_TYPE
	default:
		return ternv1.ChangeType_CHANGE_TYPE_OTHER
	}
}

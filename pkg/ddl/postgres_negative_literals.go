package ddl

import (
	"math"
	"regexp"
	"strconv"

	pgproto "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// PostgreSQL prints a negative constant in a definition it reads back from the
// catalog as a quoted literal with a cast, so `CHECK (v >= -1)` comes back as
// `CHECK ((v >= '-1'::integer))`, and a plan built from that definition shows
// a cast the schema file never wrote. foldNegativeLiteralCasts writes such a
// constant back as the plain negative number wherever the two parse to the
// same constant.
//
// The fold is exact only where the plain number cannot re-associate with its
// neighbours: `'-1'::integer ^ 2` is (-1)^2, while `-1 ^ 2` is -(1^2). So it
// applies only to a direct operand of a comparison, a bound of a BETWEEN, an
// item of an IN list, and an element of the array a comparison with ANY or ALL
// reads, which is how the catalog stores an IN list. In each of these the
// comparison or the list binds looser than unary minus.
// It folds an integer cast whose value fits an integer, which reads back as
// the same integer, and a numeric cast with a decimal point and no type
// modifier, which reads back as the same numeric. Any other cast, such as a
// bigint or a numeric(10,2), keeps its spelling, since the plain number would
// read back as another type.

var (
	aExprDescriptor = (&pgproto.A_Expr{}).ProtoReflect().Descriptor()

	negativeIntegerText = regexp.MustCompile(`^-[0-9]+$`)
	negativeDecimalText = regexp.MustCompile(`^-[0-9]*\.[0-9]+$|^-[0-9]+\.[0-9]*$`)

	comparisonOperators = map[string]bool{"=": true, "<>": true, "!=": true, "<": true, "<=": true, ">": true, ">=": true}
)

// foldNegativeLiteralCasts rewrites, everywhere beneath m, each cast negative
// constant in a position where the plain number means the same.
func foldNegativeLiteralCasts(m protoreflect.Message) {
	if m.Descriptor().FullName() == aExprDescriptor.FullName() {
		if expr, ok := m.Interface().(*pgproto.A_Expr); ok {
			foldAExprOperands(expr)
		}
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					foldNegativeLiteralCasts(list.Get(i).Message())
				}
			}
		case fd.IsMap():
			// A map's values are not expressions.
		case fd.Kind() == protoreflect.MessageKind:
			foldNegativeLiteralCasts(v.Message())
		}
		return true
	})
}

// foldAExprOperands folds the operands of a comparison, the bounds or items of
// a BETWEEN or IN, and the array elements of a comparison with ANY or ALL.
func foldAExprOperands(expr *pgproto.A_Expr) {
	switch expr.GetKind() {
	case pgproto.A_Expr_Kind_AEXPR_OP:
		if !isComparisonOperator(expr.GetName()) {
			return
		}
		expr.Lexpr = foldedNegativeLiteral(expr.GetLexpr())
		expr.Rexpr = foldedNegativeLiteral(expr.GetRexpr())
	case pgproto.A_Expr_Kind_AEXPR_OP_ANY, pgproto.A_Expr_Kind_AEXPR_OP_ALL:
		if !isComparisonOperator(expr.GetName()) {
			return
		}
		expr.Lexpr = foldedNegativeLiteral(expr.GetLexpr())
		if array := expr.GetRexpr().GetAArrayExpr(); array != nil {
			for i, element := range array.GetElements() {
				array.Elements[i] = foldedNegativeLiteral(element)
			}
		}
	case pgproto.A_Expr_Kind_AEXPR_BETWEEN, pgproto.A_Expr_Kind_AEXPR_NOT_BETWEEN,
		pgproto.A_Expr_Kind_AEXPR_BETWEEN_SYM, pgproto.A_Expr_Kind_AEXPR_NOT_BETWEEN_SYM,
		pgproto.A_Expr_Kind_AEXPR_IN:
		expr.Lexpr = foldedNegativeLiteral(expr.GetLexpr())
		items := expr.GetRexpr().GetList().GetItems()
		for i, item := range items {
			items[i] = foldedNegativeLiteral(item)
		}
	}
}

// isComparisonOperator reports whether an operator name is an unqualified
// comparison.
func isComparisonOperator(name []*pgproto.Node) bool {
	return len(name) == 1 && comparisonOperators[name[0].GetString_().GetSval()]
}

// foldedNegativeLiteral returns the plain negative constant a cast negative
// literal means, or node unchanged when it is not one the fold covers.
func foldedNegativeLiteral(node *pgproto.Node) *pgproto.Node {
	cast := node.GetTypeCast()
	if cast == nil {
		return node
	}
	text := cast.GetArg().GetAConst().GetSval().GetSval()
	if text == "" {
		return node
	}
	typeName := cast.GetTypeName()
	if len(typeName.GetTypmods()) > 0 || len(typeName.GetArrayBounds()) > 0 || typeName.GetSetof() || typeName.GetPctType() {
		return node
	}
	location := cast.GetArg().GetAConst().GetLocation()
	switch builtinTypeName(typeName.GetNames()) {
	case "int4":
		if !negativeIntegerText.MatchString(text) {
			return node
		}
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil || value < math.MinInt32 {
			return node
		}
		return &pgproto.Node{Node: &pgproto.Node_AConst{AConst: &pgproto.A_Const{
			Val: &pgproto.A_Const_Ival{Ival: &pgproto.Integer{Ival: int32(value)}}, Location: location,
		}}}
	case "numeric":
		if !negativeDecimalText.MatchString(text) {
			return node
		}
		return &pgproto.Node{Node: &pgproto.Node_AConst{AConst: &pgproto.A_Const{
			Val: &pgproto.A_Const_Fval{Fval: &pgproto.Float{Fval: text}}, Location: location,
		}}}
	}
	return node
}

// builtinTypeName returns the name of a type in pg_catalog, as the parser
// records `integer` (pg_catalog.int4) and `numeric` (pg_catalog.numeric), or
// "" for any other type name.
func builtinTypeName(names []*pgproto.Node) string {
	if len(names) != 2 || names[0].GetString_().GetSval() != "pg_catalog" {
		return ""
	}
	return names[1].GetString_().GetSval()
}

#include "duckdb/planner/expression/list.hpp"
#include "duckdb/optimizer/rule/comparison_simplification.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/optimizer/expression_rewriter.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"

namespace duckdb {

static bool DateTimestampComparisonIsInvertible(ClientContext &context, BoundFunctionExpression &expr,
                                                BoundFunctionExpression &cast_expression, const Value &constant_value,
                                                Value &cast_constant, bool column_ref_left,
                                                unique_ptr<Expression> &replacement) {
	auto timestamp = constant_value.GetValue<timestamp_t>();
	if (!timestamp.IsFinite()) {
		return false;
	}
	if (Timestamp::GetTime(timestamp) == dtime_t(0)) {
		return true; // it's midnight: no replacement needed
	}
	auto op = expr.GetExpressionType();

	// Non-midnight TIMESTAMPs cannot equal DATE values.
	switch (op) {
	case ExpressionType::COMPARE_EQUAL:
		// d =  T   -> false, preserving NULL
		replacement = ExpressionRewriter::ConstantOrNull(
		    context, std::move(BoundCastExpression::ChildMutable(cast_expression)), Value::BOOLEAN(false));
		return true;
	case ExpressionType::COMPARE_NOTEQUAL:
		// d != T   -> true, preserving NULL
		replacement = ExpressionRewriter::ConstantOrNull(
		    context, std::move(BoundCastExpression::ChildMutable(cast_expression)), Value::BOOLEAN(true));
		return true;
	case ExpressionType::COMPARE_DISTINCT_FROM:
		// d IS DISTINCT FROM T     -> true
		replacement = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
		return true;
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		// d IS NOT DISTINCT FROM T -> false
		replacement = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
		return true;
	default:
		break;
	}

	// The examples describe the column-left form; column-right comparisons invert the day bump.
	bool add_one_day;
	switch (op) {
	case ExpressionType::COMPARE_LESSTHAN:
		// d <  T   -> d <  DATE '2024-06-16'  -- needs +1
		add_one_day = column_ref_left;
		break;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		// d >= T   -> d >= DATE '2024-06-16'  -- needs +1
		add_one_day = column_ref_left;
		break;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		// d <= T   -> d <= DATE '2024-06-15'  -- no +1
		add_one_day = !column_ref_left;
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
		// d >  T   -> d >  DATE '2024-06-15'  -- no +1
		add_one_day = !column_ref_left;
		break;
	default:
		return false;
	}
	if (add_one_day) {
		cast_constant = Value::DATE(date_t(cast_constant.GetValue<date_t>().days + 1));
	}
	return true;
}

//! For a constant c that lies between two adjacent values of x and is rounded to one of them, picks the range
//! comparison with the rounded constant that gives the same result: x < 3.4 -> x <= 3, x < 3.5 -> x < 4
static bool CompareWithRoundedConstant(BoundFunctionExpression &expr, bool column_ref_left, bool rounded_up) {
	// c op x behaves like x op c rounded the other way: 3.5 < x -> 4 <= x, like x < 3.4 -> x <= 3
	if (!column_ref_left) {
		rounded_up = !rounded_up;
	}
	ExpressionType comparison_type;
	switch (expr.GetExpressionType()) {
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		comparison_type = rounded_up ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::COMPARE_LESSTHANOREQUALTO;
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		comparison_type =
		    rounded_up ? ExpressionType::COMPARE_GREATERTHANOREQUALTO : ExpressionType::COMPARE_GREATERTHAN;
		break;
	default:
		return false;
	}
	BoundComparisonExpression::SetType(expr, comparison_type);
	return true;
}

static bool ConstantCastIsInvertible(ClientContext &context, BoundFunctionExpression &expr,
                                     BoundFunctionExpression &cast_expression, const Value &constant_value,
                                     Value &cast_constant, const LogicalType &target_type, bool column_ref_left,
                                     unique_ptr<Expression> &replacement) {
	auto &cast_type = cast_expression.GetReturnType();
	if (cast_constant.IsNull() || BoundCastExpression::CastIsInvertible(cast_type, target_type)) {
		return true;
	}
	if (cast_type.IsIntegral() && target_type.IsIntegral()) {
		return true;
	}
	if (BoundCastExpression::CastIsOrderPreserving(target_type, cast_type)) {
		auto roundtrip = cast_constant.TryCastAs(context, cast_type, nullptr, true);
		if (!roundtrip) {
			return false;
		}
		if (Value::NotDistinctFrom(*roundtrip, constant_value)) {
			return true;
		}
		// only numeric casts round a non-matching constant to an adjacent source value
		if (!target_type.IsNumeric() || !cast_type.IsNumeric()) {
			return false;
		}
		return CompareWithRoundedConstant(expr, column_ref_left, *roundtrip > constant_value);
	}
	if (target_type.id() != LogicalTypeId::DATE || cast_type.id() != LogicalTypeId::TIMESTAMP) {
		return false;
	}
	return DateTimestampComparisonIsInvertible(context, expr, cast_expression, constant_value, cast_constant,
	                                           column_ref_left, replacement);
}

//! Replaces CAST(x) <op> c with x <op> source_constant, keeping the side the cast was on
static void ReplaceCastWithChild(BoundFunctionExpression &expr, BoundFunctionExpression &cast_expression,
                                 Value source_constant, bool column_ref_left) {
	auto child_expression = std::move(BoundCastExpression::ChildMutable(cast_expression));
	auto new_constant_expr = make_uniq<BoundConstantExpression>(std::move(source_constant));
	auto &left = BoundComparisonExpression::LeftMutable(expr);
	auto &right = BoundComparisonExpression::RightMutable(expr);
	if (column_ref_left) {
		left = std::move(child_expression);
		right = std::move(new_constant_expr);
	} else {
		left = std::move(new_constant_expr);
		right = std::move(child_expression);
	}
}

static bool IsEqualityComparisonType(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return true;
	default:
		return false;
	}
}

//! Rewrites an (in)equality comparison of CAST(x) with a constant c, for a cast that is invertible for equality:
//! CAST(x) = c holds for exactly the source value CAST(c), if that value casts back to c, and for no value otherwise
static unique_ptr<Expression> SimplifyEqualityCastComparison(ClientContext &context, BoundFunctionExpression &expr,
                                                             BoundFunctionExpression &cast_expression,
                                                             const Value &constant_value, bool column_ref_left,
                                                             bool &changes_made) {
	D_ASSERT(!constant_value.IsNull());
	auto source_constant = BoundCastExpression::TryInvertConstant(BoundCastExpression::SourceType(cast_expression),
	                                                              cast_expression.GetReturnType(), constant_value);
	if (!source_constant) {
		auto &child = BoundCastExpression::ChildMutable(cast_expression);
		auto comparison_type = expr.GetExpressionType();
		switch (comparison_type) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
			return ExpressionRewriter::ConstantOrNull(
			    context, std::move(child), Value::BOOLEAN(comparison_type == ExpressionType::COMPARE_NOTEQUAL));
		default:
			// folding to a constant drops the child, which could throw or have side effects
			if (child->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return nullptr;
			}
			return make_uniq<BoundConstantExpression>(
			    Value::BOOLEAN(comparison_type == ExpressionType::COMPARE_DISTINCT_FROM));
		}
	}
	ReplaceCastWithChild(expr, cast_expression, std::move(*source_constant), column_ref_left);
	changes_made = true;
	return nullptr;
}

static unique_ptr<Expression> CreateNullCheckExpression(ExpressionType expression_type, unique_ptr<Expression> child) {
	D_ASSERT(expression_type == ExpressionType::OPERATOR_IS_NULL ||
	         expression_type == ExpressionType::OPERATOR_IS_NOT_NULL);
	auto result = make_uniq<BoundOperatorExpression>(expression_type, LogicalType::BOOLEAN, std::move(child));
	return std::move(result);
}

ComparisonSimplificationRule::ComparisonSimplificationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	// match on a ComparisonExpression that has a ConstantExpression as a check
	auto op = make_uniq<ComparisonExpressionMatcher>();
	op->matchers.push_back(make_uniq<FoldableConstantMatcher>());
	op->policy = SetMatcher::Policy::SOME;
	root = std::move(op);
}

//! If the given expression is a row constructor, possibly wrapped in one cast, return it and set effective_type to the
//! type the comparison is made in. A row returns an unnamed TUPLE, so that cast pairs the fields positionally; longer
//! chains are not followed, since a later cast can pair STRUCT fields by name or lose precision. Apply rejects volatile
//! and can-throw sides before extracting, so the cast that is followed cannot throw.
static optional_ptr<BoundFunctionExpression> UnwrapRowConstructor(ClientContext &context, Expression &expr,
                                                                  LogicalType &effective_type) {
	optional_ptr<BoundFunctionExpression> cast;
	auto *current = &expr;
	if (BoundCastExpression::IsCast(*current)) {
		auto &cast_expr = current->Cast<BoundFunctionExpression>();
		if (BoundCastExpression::IsTryCast(cast_expr)) {
			// a failing try_cast yields NULL instead of an error - we cannot replicate that in the decomposed filters
			return nullptr;
		}
		cast = &cast_expr;
		current = BoundCastExpression::ChildMutable(cast_expr).get();
	}
	if (current->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &function = current->Cast<BoundFunctionExpression>();
	if (function.Function().GetName() != "row") {
		return nullptr;
	}
	// a cast registered for the row's source -> target pair replaces the built-in positional cast, which the
	// per-field comparisons do not reproduce
	if (cast && CastFunctionSet::Get(context).HasRegisteredCast(BoundCastExpression::SourceType(*cast),
	                                                            cast->GetReturnType())) {
		return nullptr;
	}
	effective_type = expr.GetReturnType();
	return &function;
}

//! Classify one side of a row comparison: a row constructor (possibly wrapped in one cast), or a folded TUPLE/STRUCT
//! constant, e.g. row(42, 2) or {'y': 1, 'x': 2}. Does not modify the expression, so Apply can still reject the
//! rewrite, and returns no row constructor for a constant side.
static bool IsRowComparisonSide(ClientContext &context, Expression &expr, LogicalType &type, idx_t &field_count,
                                optional_ptr<BoundFunctionExpression> &row) {
	row = nullptr;
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		auto &constant = expr.Cast<BoundConstantExpression>();
		if (constant.GetValue().IsNull()) {
			// a NULL constant is not a row of NULL fields: ROW(a, b) = NULL is never true
			return false;
		}
		type = constant.GetValue().type();
		if (type.id() != LogicalTypeId::TUPLE && type.id() != LogicalTypeId::STRUCT) {
			return false;
		}
		field_count = StructValue::GetChildren(constant.GetValue()).size();
		return true;
	}
	row = UnwrapRowConstructor(context, expr, type);
	if (!row) {
		return false;
	}
	// only tuple/struct comparisons compare element-wise; other types compare the value as a whole
	if (type.id() != LogicalTypeId::TUPLE && type.id() != LogicalTypeId::STRUCT) {
		return false;
	}
	field_count = row->GetChildren().size();
	return true;
}

//! Move the fields out of a side that IsRowComparisonSide accepted - only called once the rewrite is certain
static void MoveRowComparisonSide(Expression &expr, optional_ptr<BoundFunctionExpression> row,
                                  vector<unique_ptr<Expression>> &children) {
	if (!row) {
		for (auto &child_value : StructValue::GetChildren(expr.Cast<BoundConstantExpression>().GetValue())) {
			children.push_back(make_uniq<BoundConstantExpression>(child_value));
		}
		return;
	}
	for (auto &child : row->GetChildrenMutable()) {
		children.push_back(std::move(child));
	}
}

BetweenNullSimplificationRule::BetweenNullSimplificationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	auto between = make_uniq<FunctionExpressionMatcher>();
	between->expr_type = make_uniq<SpecificExpressionTypeMatcher>(ExpressionType::COMPARE_BETWEEN);
	between->matchers.push_back(make_uniq<FoldableConstantMatcher>());
	between->matchers.push_back(make_uniq<ExpressionMatcher>());
	between->matchers.push_back(make_uniq<ExpressionMatcher>());
	between->policy = SetMatcher::Policy::ORDERED;
	root = std::move(between);
}

unique_ptr<Expression> BetweenNullSimplificationRule::Apply(LogicalOperator &op,
                                                            vector<reference<Expression>> &bindings, bool &changes_made,
                                                            bool is_root) {
	auto &between = bindings[0].get().Cast<BoundFunctionExpression>();
	if (!BoundBetweenExpression::HasValidBindData(between)) {
		return nullptr;
	}
	Value input_value;
	if (!ExpressionExecutor::TryEvaluateScalar(GetContext(), bindings[1].get(), input_value) || !input_value.IsNull()) {
		return nullptr;
	}
	// both bound comparisons are NULL whatever the bounds are, so they need not be evaluated
	return make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
}

RowComparisonSimplificationRule::RowComparisonSimplificationRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	// both equality and IS NOT DISTINCT FROM compare the fields of a row with IS NOT DISTINCT FROM
	vector<ExpressionType> types {ExpressionType::COMPARE_EQUAL, ExpressionType::COMPARE_NOT_DISTINCT_FROM};
	auto comparison = make_uniq<ComparisonExpressionMatcher>();
	comparison->expr_type = make_uniq<ManyExpressionTypeMatcher>(types);
	// at least one side is a row constructor (a function), the other is a row constructor or a folded constant
	comparison->matchers.push_back(make_uniq<ExpressionMatcher>(ExpressionClass::BOUND_FUNCTION));
	comparison->matchers.push_back(make_uniq<ExpressionMatcher>());
	comparison->policy = SetMatcher::Policy::SOME;
	root = std::move(comparison);
}

unique_ptr<Expression> RowComparisonSimplificationRule::Apply(LogicalOperator &op,
                                                              vector<reference<Expression>> &bindings,
                                                              bool &changes_made, bool is_root) {
	auto &left = bindings[1].get();
	auto &right = bindings[2].get();
	// the matcher accepts every comparison, so identify the row sides before the checks walk the expressions
	LogicalType left_type;
	LogicalType right_type;
	idx_t left_count = 0;
	idx_t right_count = 0;
	optional_ptr<BoundFunctionExpression> left_row;
	optional_ptr<BoundFunctionExpression> right_row;
	if (!IsRowComparisonSide(GetContext(), left, left_type, left_count, left_row) ||
	    !IsRowComparisonSide(GetContext(), right, right_type, right_count, right_row)) {
		return nullptr;
	}
	// an empty row has nothing to unpack, and a failing field skips the rest, so volatile or can-throw children must
	// keep their original evaluation
	if (left_count == 0 || left.IsVolatile() || right.IsVolatile() || left.CanThrow() || right.CanThrow()) {
		return nullptr;
	}
	if (left_type != right_type || left_count != right_count) {
		return nullptr;
	}
	auto &child_types = StructType::GetChildTypes(left_type);
	if (child_types.size() != left_count) {
		return nullptr;
	}
	// moving the fields out of the comparison is destructive, so it happens last
	vector<unique_ptr<Expression>> left_children;
	vector<unique_ptr<Expression>> right_children;
	MoveRowComparisonSide(left, left_row, left_children);
	MoveRowComparisonSide(right, right_row, right_children);
	// row comparisons compare fields with IS NOT DISTINCT FROM, which is equivalent in any context
	vector<unique_ptr<Expression>> comparisons;
	comparisons.reserve(left_children.size());
	for (idx_t child_idx = 0; child_idx < left_children.size(); child_idx++) {
		// the unwrapped children carry their original types - compare them in the aligned field type
		auto left_child = BoundCastExpression::AddCastToType(GetContext(), std::move(left_children[child_idx]),
		                                                     child_types[child_idx].second);
		auto right_child = BoundCastExpression::AddCastToType(GetContext(), std::move(right_children[child_idx]),
		                                                      child_types[child_idx].second);
		comparisons.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_NOT_DISTINCT_FROM,
		                                                        std::move(left_child), std::move(right_child)));
	}
	// a one-field row yields a single comparison, not a one-child conjunction
	return BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(comparisons));
}

unique_ptr<Expression> ComparisonSimplificationRule::Apply(LogicalOperator &op, vector<reference<Expression>> &bindings,
                                                           bool &changes_made, bool is_root) {
	auto &expr = bindings[0].get().Cast<BoundFunctionExpression>();
	auto &constant_expr = bindings[1].get();
	auto &left = BoundComparisonExpression::LeftMutable(expr);
	auto &right = BoundComparisonExpression::RightMutable(expr);
	bool column_ref_left = !RefersToSameObject(*left, constant_expr);
	auto &column_ref_expr = column_ref_left ? *left : *right;
	// the constant_expr is a scalar expression that we have to fold
	// use an ExpressionExecutor to execute the expression
	D_ASSERT(constant_expr.IsFoldable());
	Value constant_value;
	if (!ExpressionExecutor::TryEvaluateScalar(GetContext(), constant_expr, constant_value)) {
		return nullptr;
	}
	if (constant_value.IsNull() && column_ref_expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		if (expr.GetExpressionType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			return CreateNullCheckExpression(ExpressionType::OPERATOR_IS_NULL,
			                                 column_ref_left ? std::move(left) : std::move(right));
		}
		if (expr.GetExpressionType() == ExpressionType::COMPARE_DISTINCT_FROM) {
			return CreateNullCheckExpression(ExpressionType::OPERATOR_IS_NOT_NULL,
			                                 column_ref_left ? std::move(left) : std::move(right));
		}
	}
	if (constant_value.IsNull() && !(expr.GetExpressionType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
	                                 expr.GetExpressionType() == ExpressionType::COMPARE_DISTINCT_FROM)) {
		// comparison with constant NULL, return NULL
		return make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
	}
	if (BoundComparisonExpression::IsComparison(column_ref_expr) && !constant_value.IsNull() &&
	    constant_value.type().id() == LogicalTypeId::BOOLEAN) {
		if (expr.GetExpressionType() == ExpressionType::COMPARE_EQUAL ||
		    (expr.GetExpressionType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM && is_root &&
		     op.type == LogicalOperatorType::LOGICAL_FILTER)) {
			if (!BooleanValue::Get(constant_value)) {
				auto &comparison = column_ref_expr.Cast<BoundFunctionExpression>();
				auto negated_type = NegateComparisonExpression(comparison.GetExpressionType());
				BoundComparisonExpression::SetType(comparison, negated_type);
			}
			return column_ref_left ? std::move(left) : std::move(right);
		}
	}
	if (BoundCastExpression::IsCast(column_ref_expr)) {
		//! Here we check if we can apply the expression on the constant side
		//! We can do this if the cast itself is invertible and casting the constant is
		//! invertible in practice.
		auto &cast_expression = column_ref_expr.Cast<BoundFunctionExpression>();
		auto target_type = BoundCastExpression::SourceType(cast_expression);
		if (BoundCastExpression::IsTryCast(cast_expression) &&
		    BoundCastExpression::CastCanThrow(target_type, cast_expression.GetReturnType(), false)) {
			// a TRY_CAST turns failing values into NULL, which is lost when the cast is removed
			return nullptr;
		}
		auto &casts = CastFunctionSet::Get(GetContext());
		if (!constant_value.IsNull() && IsEqualityComparisonType(expr.GetExpressionType()) &&
		    BoundCastExpression::CastIsInvertibleForEquality(casts, target_type, cast_expression.GetReturnType())) {
			return SimplifyEqualityCastComparison(GetContext(), expr, cast_expression, constant_value, column_ref_left,
			                                      changes_made);
		}
		if ((!BoundCastExpression::CastIsInvertible(target_type, cast_expression.GetReturnType()) &&
		     !BoundCastExpression::CastIsOrderPreserving(target_type, cast_expression.GetReturnType())) ||
		    casts.CanOverrideDefaultCast(target_type, cast_expression.GetReturnType())) {
			return nullptr;
		}

		// Can we cast the constant at all?
		string error_message;
		auto new_constant = constant_value.TryCastAs(rewriter.context, target_type, &error_message, true);
		if (!new_constant) {
			return nullptr;
		}
		auto &cast_constant = *new_constant;

		// Is the constant cast invertible?
		unique_ptr<Expression> replacement;
		if (!ConstantCastIsInvertible(GetContext(), expr, cast_expression, constant_value, cast_constant, target_type,
		                              column_ref_left, replacement)) {
			return nullptr;
		}
		if (replacement) {
			return replacement;
		}

		//! We can cast, now we change our column_ref_expression from an operator cast to a column reference
		ReplaceCastWithChild(expr, cast_expression, std::move(cast_constant), column_ref_left);
		changes_made = true;
	}
	return nullptr;
}

} // namespace duckdb

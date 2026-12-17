#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/smaller_binary.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/function/scalar/comparison_functions.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"

namespace duckdb {

bool BoundComparisonExpression::EqualityPreservesValueRepresentation(const LogicalType &type) {
	return !TypeVisitor::Contains(type, [](const LogicalType &child) {
		return child.IsFloating() || child.id() == LogicalTypeId::INTERVAL || child.id() == LogicalTypeId::VARIANT;
	});
}

template <ExpressionType TYPE>
void ComparisonFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	(void)state;
	const auto &left = args.data[0];
	const auto &right = args.data[1];

	if constexpr (TYPE == ExpressionType::COMPARE_EQUAL) {
		VectorOperations::Equals(left, right, result);
	} else if constexpr (TYPE == ExpressionType::COMPARE_NOTEQUAL) {
		VectorOperations::NotEquals(left, right, result);
	} else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHAN) {
		VectorOperations::LessThan(left, right, result);
	} else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHAN) {
		VectorOperations::GreaterThan(left, right, result);
	} else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHANOREQUALTO) {
		VectorOperations::LessThanEquals(left, right, result);
	} else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
		VectorOperations::GreaterThanEquals(left, right, result);
	} else if constexpr (TYPE == ExpressionType::COMPARE_DISTINCT_FROM) {
		VectorOperations::DistinctFrom(left, right, result);
	} else if constexpr (TYPE == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		VectorOperations::NotDistinctFrom(left, right, result);
	} else {
		throw InternalException("Unknown comparison type!");
	}
}

#if !DUCKDB_SMALLER_BINARY(comparison_select)
template <ExpressionType TYPE>
idx_t ComparisonSelect(DataChunk &args, ExpressionState &state, optional_ptr<const SelectionVector> sel,
                       optional_ptr<SelectionVector> true_sel, optional_ptr<SelectionVector> false_sel) {
	(void)state;
	const auto &left = args.data[0];
	const auto &right = args.data[1];
	auto count = args.size();

	if constexpr (TYPE == ExpressionType::COMPARE_EQUAL) {
		return VectorOperations::Equals(left, right, sel, count, true_sel, false_sel);
	} else if constexpr (TYPE == ExpressionType::COMPARE_NOTEQUAL) {
		return VectorOperations::NotEquals(left, right, sel, count, true_sel, false_sel);
	} else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHAN) {
		return VectorOperations::LessThan(left, right, sel, count, true_sel, false_sel);
	} else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHAN) {
		return VectorOperations::GreaterThan(left, right, sel, count, true_sel, false_sel);
	} else if constexpr (TYPE == ExpressionType::COMPARE_LESSTHANOREQUALTO) {
		return VectorOperations::LessThanEquals(left, right, sel, count, true_sel, false_sel);
	} else if constexpr (TYPE == ExpressionType::COMPARE_GREATERTHANOREQUALTO) {
		return VectorOperations::GreaterThanEquals(left, right, sel, count, true_sel, false_sel);
	} else if constexpr (TYPE == ExpressionType::COMPARE_DISTINCT_FROM) {
		return VectorOperations::DistinctFrom(left, right, sel, count, true_sel, false_sel);
	} else if constexpr (TYPE == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return VectorOperations::NotDistinctFrom(left, right, sel, count, true_sel, false_sel);
	} else {
		throw InternalException("Unknown comparison type!");
	}
}
#endif

template <ExpressionType TYPE>
ExpressionType ComparisonGetExpressionType(FunctionToStringInput &input) {
	(void)input;
	return TYPE;
}

//! Comparing fixed-width numeric lanes is a branch-free loop that cannot error, so it may run densely
static bool IsAutoVectorizedComparison(ExpressionType type, const LogicalType &operand_type) {
	const auto physical = operand_type.InternalType();
	return type != ExpressionType::COMPARE_DISTINCT_FROM && type != ExpressionType::COMPARE_NOT_DISTINCT_FROM &&
	       TypeIsNumeric(physical) && GetTypeIdSize(physical) <= sizeof(int64_t);
}

//! Cast the arguments of a comparison to a common type - both for comparison operators and for "="(a, b)
template <ExpressionType TYPE>
static unique_ptr<FunctionData> ComparisonBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	auto left_type = ExpressionBinder::GetExpressionReturnType(*arguments[0]);
	auto right_type = ExpressionBinder::GetExpressionReturnType(*arguments[1]);
	LogicalType input_type;
	if (!BoundComparisonExpression::TryBindComparison(context, left_type, right_type, input_type, TYPE,
	                                                  input.GetDecimalWidthLimit())) {
		throw BinderException("Cannot compare values of type %s and type %s - an explicit cast is required",
		                      left_type.ToString(), right_type.ToString());
	}
	for (auto &argument : arguments) {
		argument = BoundCastExpression::AddCastToType(context, std::move(argument), input_type,
		                                              input_type.id() == LogicalTypeId::ENUM);
		ExpressionBinder::PushCollation(context, argument, input_type);
	}
	input.GetBoundFunction().SetAutoVectorized(IsAutoVectorizedComparison(TYPE, input_type));
	return nullptr;
}

//! The arguments of a deserialized comparison have already been cast - so it should not be bound again
static void ComparisonSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data,
                                const BoundScalarFunction &function) {
}

template <ExpressionType TYPE>
static unique_ptr<FunctionData> ComparisonDeserialize(Deserializer &deserializer, BoundScalarFunction &function) {
	auto &children = deserializer.Get<const const_expression_list_t &>();
	function.SetAutoVectorized(IsAutoVectorizedComparison(TYPE, children[0].get().GetReturnType()));
	return nullptr;
}

template <ExpressionType TYPE>
static ScalarFunction GetComparisonFunctionInternal(const string &name) {
	ScalarFunction comparison_fun(Identifier(name), {}, LogicalType::BOOLEAN, ComparisonFunction<TYPE>,
	                              ComparisonBind<TYPE>);
	comparison_fun.GetSignature().AddParameter("left", LogicalType::ANY).AddParameter("right", LogicalType::ANY);
	comparison_fun.SetGetExpressionTypeCallback(ComparisonGetExpressionType<TYPE>);
	comparison_fun.SetSerializeCallback(ComparisonSerialize);
	comparison_fun.SetDeserializeCallback(ComparisonDeserialize<TYPE>);
	if constexpr (TYPE == ExpressionType::COMPARE_DISTINCT_FROM || TYPE == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		comparison_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	}
#if !DUCKDB_SMALLER_BINARY(comparison_select)
	comparison_fun.SetSelectCallback(ComparisonSelect<TYPE>);
#endif
	return comparison_fun;
}

static ScalarFunction GetComparisonFunction(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return OperatorEqualFun::GetFunction();
	case ExpressionType::COMPARE_NOTEQUAL:
		return OperatorNotEqualFun::GetFunction();
	case ExpressionType::COMPARE_LESSTHAN:
		return OperatorLessThanFun::GetFunction();
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return OperatorLessThanEqualsFun::GetFunction();
	case ExpressionType::COMPARE_GREATERTHAN:
		return OperatorGreaterThanFun::GetFunction();
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return OperatorGreaterThanEqualsFun::GetFunction();
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return IsDistinctFromFun::GetFunction();
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return IsNotDistinctFromFun::GetFunction();
	default:
		throw InternalException("Unknown comparison type!");
	}
}

ScalarFunction OperatorEqualFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_EQUAL>(OperatorEqualFun::Name);
}

ScalarFunction OperatorNotEqualFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_NOTEQUAL>(OperatorNotEqualFun::Name);
}

ScalarFunction OperatorLessThanFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_LESSTHAN>(OperatorLessThanFun::Name);
}

ScalarFunction OperatorLessThanEqualsFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_LESSTHANOREQUALTO>(OperatorLessThanEqualsFun::Name);
}

ScalarFunction OperatorGreaterThanFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_GREATERTHAN>(OperatorGreaterThanFun::Name);
}

ScalarFunction OperatorGreaterThanEqualsFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_GREATERTHANOREQUALTO>(
	    OperatorGreaterThanEqualsFun::Name);
}

ScalarFunction IsDistinctFromFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_DISTINCT_FROM>(IsDistinctFromFun::Name);
}

ScalarFunction IsNotDistinctFromFun::GetFunction() {
	return GetComparisonFunctionInternal<ExpressionType::COMPARE_NOT_DISTINCT_FROM>(IsNotDistinctFromFun::Name);
}

//===--------------------------------------------------------------------===//
// BoundComparisonExpression
//===--------------------------------------------------------------------===//
unique_ptr<Expression> BoundComparisonExpression::CreateOnColumns(ClientContext &context, ExpressionType type,
                                                                  const LogicalType &left_type, idx_t left_idx,
                                                                  const LogicalType &right_type, idx_t right_idx) {
	(void)context;
	return Create(type, make_uniq<BoundReferenceExpression>(left_type, left_idx),
	              make_uniq<BoundReferenceExpression>(right_type, right_idx));
}

unique_ptr<Expression> BoundComparisonExpression::Create(ExpressionType type, unique_ptr<Expression> left,
                                                         unique_ptr<Expression> right) {
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(left));
	children.push_back(std::move(right));

	BoundScalarFunction function(GetComparisonFunction(type));
	function.SetAutoVectorized(IsAutoVectorizedComparison(type, children[0]->GetReturnType()));
	return make_uniq<BoundFunctionExpression>(std::move(function), std::move(children), nullptr, true);
}

unique_ptr<Expression> BoundComparisonExpression::Bind(ClientContext &context, ExpressionType type,
                                                       unique_ptr<Expression> left, unique_ptr<Expression> right,
                                                       optional_ptr<Binder> binder) {
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(left));
	children.push_back(std::move(right));

	BoundScalarFunction function(GetComparisonFunction(type));
	BindScalarFunctionInput input(context, function, children, binder);
	function.GetBindCallback()(input);
	return make_uniq<BoundFunctionExpression>(std::move(function), std::move(children), nullptr, true);
}

bool BoundComparisonExpression::IsComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
	case ExpressionType::COMPARE_DISTINCT_FROM:
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return true;
	default:
		return false;
	}
}

bool BoundComparisonExpression::IsComparison(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	return IsComparison(expr.GetExpressionType());
}

const Expression &BoundComparisonExpression::Left(const BoundFunctionExpression &comparison_expr) {
	return *comparison_expr.GetChildren()[0];
}

const Expression &BoundComparisonExpression::Right(const BoundFunctionExpression &comparison_expr) {
	return *comparison_expr.GetChildren()[1];
}

unique_ptr<Expression> &BoundComparisonExpression::LeftMutable(BoundFunctionExpression &comparison_expr) {
	return comparison_expr.GetChildrenMutable()[0];
}

unique_ptr<Expression> &BoundComparisonExpression::RightMutable(BoundFunctionExpression &comparison_expr) {
	return comparison_expr.GetChildrenMutable()[1];
}

void BoundComparisonExpression::SetType(BoundFunctionExpression &comparison_expr, ExpressionType new_type) {
	auto arguments = comparison_expr.Function().GetArguments();

	comparison_expr.SetExpressionTypeUnsafe(new_type);
	comparison_expr.FunctionMutable() = BoundScalarFunction(GetComparisonFunction(new_type));
	comparison_expr.FunctionMutable().GetArguments() = std::move(arguments);
	comparison_expr.FunctionMutable().SetAutoVectorized(
	    IsAutoVectorizedComparison(new_type, comparison_expr.GetChildren()[0]->GetReturnType()));
	comparison_expr.BindInfoMutable().reset();
	comparison_expr.IsOperatorMutable() = true;
}

void BoundComparisonExpression::FlipType(BoundFunctionExpression &comparison_expr) {
	SetType(comparison_expr, FlipComparisonExpression(comparison_expr.GetExpressionType()));
}

} // namespace duckdb

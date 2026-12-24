#include "duckdb/planner/sql_export/bound_expression_sql_exporter_internal.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/sql_export_helpers.hpp"

namespace duckdb {

bool BoundExpressionSQLExportState::RequiresConstantConstructor(const LogicalType &type) {
	return ConstantExpression::RequiresTypeWitness(type);
}

BoundExpressionSQLExportResult
BoundExpressionSQLExportState::CastToConstructedType(const LogicalType &type, unique_ptr<ParsedExpression> child,
                                                     const LogicalPlanVerificationPath &path) {
	vector<unique_ptr<ParsedExpression>> arguments;
	arguments.push_back(std::move(child));
	try {
		arguments.push_back(ConstantExpression::FromValue(Value(type)));
	} catch (const NotImplementedException &ex) {
		return BoundExpressionSQLExportResult::Failure(
		    {BoundExpressionSQLExportState::UnsupportedFeature(path, "constant_type", ErrorData(ex).RawMessage())});
	}
	return BoundExpressionSQLExportResult::Success(
	    SQLExportHelpers::SystemFunction("cast_to_type", std::move(arguments)));
}

BoundExpressionSQLExportResult
BoundExpressionSQLExportState::RestoreResultType(const LogicalType &type, unique_ptr<ParsedExpression> result,
                                                 const LogicalPlanVerificationPath &path) {
	if (RequiresConstantConstructor(type)) {
		return CastToConstructedType(type, std::move(result), path);
	}
	return BoundExpressionSQLExportResult::Success(BoundExpressionSQLExportState::SQLCast(type, std::move(result)));
}

//! Whether the value holds a value of a list registered under a name, not NULL, for which the predicate holds
static bool HoldsNamedListValue(const Value &value, const std::function<bool(const Value &)> &predicate) {
	auto &type = value.type();
	// an aggregate state is written through its own function, not through a constructor
	if (value.IsNull() || type.IsAggregateState()) {
		return false;
	}
	if (type.id() == LogicalTypeId::LIST && type.HasAlias() && predicate(value)) {
		return true;
	}
	optional_ptr<const vector<Value>> children;
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
		children = StructValue::GetChildren(value);
		break;
	case LogicalTypeId::LIST:
		children = ListValue::GetChildren(value);
		break;
	case LogicalTypeId::ARRAY:
		children = ArrayValue::GetChildren(value);
		break;
	case LogicalTypeId::MAP:
		children = MapValue::GetChildren(value);
		break;
	case LogicalTypeId::UNION:
		return HoldsNamedListValue(UnionValue::GetValue(value), predicate);
	default:
		return false;
	}
	for (auto &child : *children) {
		if (HoldsNamedListValue(child, predicate)) {
			return true;
		}
	}
	return false;
}

BoundExpressionSQLExportResult BoundExpressionSQLExportState::ExportConstant(const BoundConstantExpression &expression,
                                                                             const LogicalPlanVerificationPath &path) {
	D_ASSERT(expression.GetExpressionType() == ExpressionType::VALUE_CONSTANT);
	auto &return_type = expression.GetReturnType();
	auto &value = expression.GetValue();
	D_ASSERT(return_type == value.type());
	if (!SQLExportHelpers::IsSQLValueType(return_type)) {
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::InternalExpressionInvariant(
		    path, expression, "Bound constant has an unexportable type")});
	}
	// A value of a named list is written as an array cast to the name. A longer one has the list constructor alone,
	// and the binder elides the cast of that constructor to the name: the text binds to the list without its name.
	if (RequiresConstantConstructor(return_type) && HoldsNamedListValue(value, [](const Value &list) {
		    return ListValue::GetChildren(list).size() > ArrayType::MAX_ARRAY_SIZE;
	    })) {
		// a typed NULL of the type binds to the name, so the two would differ where the binder elides a cast
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::UnsupportedFeature(
		    path, "constant_value",
		    "A constant of a named list type longer than an array requires a SQL representation")});
	}
	// The plan holds the value and no cast. The binder runs the cast of the array, so a cast registered from the
	// array to the name would compute another value.
	if (HoldsNamedListValue(value, [&](const Value &list) {
		    auto size = ListValue::GetChildren(list).size();
		    if (size == 0 || size > ArrayType::MAX_ARRAY_SIZE) {
			    return false;
		    }
		    auto array_type = LogicalType::ARRAY(ListType::GetChildType(list.type()), size);
		    return !context.client_context ||
		           CastFunctionSet::Get(*context.client_context).CanOverrideDefaultCast(array_type, list.type());
	    })) {
		return BoundExpressionSQLExportResult::Failure({BoundExpressionSQLExportState::UnsupportedFeature(
		    path, "constant_value",
		    "A constant of a named list type with a custom cast from its array requires a SQL representation")});
	}
	unique_ptr<ParsedExpression> result;
	try {
		result = ConstantExpression::FromValue(value);
	} catch (const NotImplementedException &ex) {
		return BoundExpressionSQLExportResult::Failure(
		    {BoundExpressionSQLExportState::UnsupportedFeature(path, "constant_value", ErrorData(ex).RawMessage())});
	}
	if (RequiresConstantConstructor(return_type) || !SQLExportHelpers::IsSQLRepresentableType(return_type)) {
		return BoundExpressionSQLExportResult::Success(std::move(result));
	}
	if (return_type.id() != LogicalTypeId::SQLNULL) {
		const bool has_result_cast =
		    result->GetExpressionClass() == ExpressionClass::CAST &&
		    result->Cast<CastExpression>().TargetType().Equals(
		        *TypeExpression::FromLogicalType(BoundExpressionSQLExportState::SQLCastType(return_type)));
		if (!has_result_cast) {
			result = BoundExpressionSQLExportState::SQLCast(return_type, std::move(result));
		}
	}
	return BoundExpressionSQLExportResult::Success(std::move(result));
}

} // namespace duckdb

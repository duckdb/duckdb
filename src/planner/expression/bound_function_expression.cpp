#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/function/function_serialization.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression/bound_lambdaref_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

//! The body of the lambda that the function executes, which is not one of its children
static optional_ptr<const Expression> GetLambdaExpression(const BoundFunctionExpression &expr) {
	auto lambda = LambdaFunctions::GetLambda(expr);
	return lambda ? lambda->LambdaExpr().get() : nullptr;
}

BoundFunctionExpression::BoundFunctionExpression(BoundScalarFunction bound_function,
                                                 vector<unique_ptr<Expression>> arguments,
                                                 cow_ptr<FunctionData> bind_info_p, bool is_operator,
                                                 Identifier alias_p, QueryLocation location)
    : Expression(GetFunctionExpressionType(bound_function, arguments, bind_info_p.get()),
                 ExpressionClass::BOUND_FUNCTION, bound_function.GetReturnType()),
      function(std::move(bound_function)), children(std::move(arguments)), bind_info(std::move(bind_info_p)),
      is_operator(is_operator) {
	D_ASSERT(!function.GetName().empty());
	alias = std::move(alias_p);
	query_location = location;
}

ExpressionType BoundFunctionExpression::GetFunctionExpressionType(const BoundScalarFunction &bound_function,
                                                                  const vector<unique_ptr<Expression>> &arguments,
                                                                  optional_ptr<const FunctionData> bind_info_p) {
	FunctionToStringInput input(bound_function, bind_info_p.get(), arguments);
	return bound_function.GetExpressionType(input);
}

bool BoundFunctionExpression::RequiresOrderedExecution() const {
	if (function.RequiresOrderedExecution()) {
		return true;
	}
	bool has_value = false;
	ExpressionIterator::EnumerateChildren(*this, [&](const Expression &child) {
		ExpressionIterator::VisitExpression<BoundFunctionExpression>(
		    child, [&](const auto &child_function) { has_value |= child_function.RequiresOrderedExecution(); });
	});
	return has_value;
}

bool BoundFunctionExpression::IsVolatile() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.GetStability() == FunctionStability::VOLATILE || (lambda_expr && lambda_expr->IsVolatile()) ||
	       Expression::IsVolatile();
}

bool BoundFunctionExpression::IsConsistent() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.GetStability() != FunctionStability::VOLATILE && (!lambda_expr || lambda_expr->IsConsistent()) &&
	       Expression::IsConsistent();
}

bool BoundFunctionExpression::IsFoldable() const {
	// functions with side effects cannot be folded: they have to be executed once for every row
	auto lambda_expr = GetLambdaExpression(*this);
	if (lambda_expr && lambda_expr->IsVolatile()) {
		return false;
	}
	return function.GetStability() == FunctionStability::VOLATILE ? false : Expression::IsFoldable();
}

bool BoundFunctionExpression::CanThrow() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR ||
	       (lambda_expr && lambda_expr->CanThrow()) || Expression::CanThrow();
}

bool BoundFunctionExpression::RequiresRebind() const {
	auto lambda_expr = GetLambdaExpression(*this);
	return function.GetStability() == FunctionStability::CONSISTENT_WITHIN_QUERY ||
	       (lambda_expr && lambda_expr->RequiresRebind()) || Expression::RequiresRebind();
}

string BoundFunctionExpression::ToString() const {
	if (function.HasToStringCallback()) {
		FunctionToStringInput input(function, bind_info.get(), children);
		return function.FunctionToString(input);
	}
	auto &function_name = function.GetName().GetIdentifierName();

	if (is_operator) {
		// built-in operator
		if (children.size() == 1) {
			if (StringUtil::Contains(function_name, "__postfix")) {
				return "((" + children[0]->ToString() + ")" + StringUtil::Replace(function_name, "__postfix", "") + ")";
			}
			return function_name + "(" + children[0]->ToString() + ")";
		}
		if (children.size() == 2) {
			return StringUtil::Format("(%s %s %s)", children[0]->ToString(), function_name, children[1]->ToString());
		}
	}

	// standard function call
	string result;
	result += SQLIdentifier(function_name);
	result += "(";

	result += StringUtil::Join(children, children.size(), ", ",
	                           [&](const unique_ptr<Expression> &child) { return child->ToString(); });

	result += ")";
	return result;
}

bool BoundFunctionExpression::PropagatesNullValues() const {
	return function.GetNullHandling() == FunctionNullHandling::SPECIAL_HANDLING ? false
	                                                                            : Expression::PropagatesNullValues();
}

hash_t BoundFunctionExpression::Hash() const {
	hash_t result = Expression::Hash();
	return CombineHash(result, function.Hash());
}

bool BoundFunctionExpression::Equals(const BaseExpression &other_p) const {
	if (!Expression::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<BoundFunctionExpression>();
	if (other.function != function) {
		return false;
	}
	if (!Expression::ListEquals(children, other.children)) {
		return false;
	}
	if (!FunctionData::Equals(bind_info.get(), other.bind_info.get())) {
		return false;
	}
	return true;
}

unique_ptr<Expression> BoundFunctionExpression::Copy() const {
	vector<unique_ptr<Expression>> new_children;
	new_children.reserve(children.size());
	for (auto &child : children) {
		new_children.push_back(child->Copy());
	}
	unique_ptr<FunctionData> new_bind_info = bind_info ? bind_info->Copy() : nullptr;

	auto copy =
	    make_uniq<BoundFunctionExpression>(function, std::move(new_children), std::move(new_bind_info), is_operator);
	copy->CopyProperties(*this);
	return std::move(copy);
}

void BoundFunctionExpression::Verify() const {
	D_ASSERT(!function.GetName().empty());
	D_ASSERT(function.GetDefinition());
}

namespace {

//! Versions before v2.1.0 expect the captures of a lambda as the trailing children of its function
void WriteChildrenWithTrailingCaptures(Serializer &serializer, const vector<unique_ptr<Expression>> &children) {
	vector<const_reference<unique_ptr<Expression>>> legacy_children;
	for (auto &child : children) {
		legacy_children.push_back(child);
	}
	for (auto &child : children) {
		if (child->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
			continue;
		}
		for (auto &capture : child->Cast<BoundLambdaExpression>().Captures()) {
			legacy_children.push_back(capture);
		}
	}
	serializer.WriteList(201, "children", legacy_children.size(),
	                     [&](Serializer::List &list, idx_t i) { list.WriteElement(legacy_children[i].get()); });
}

} // namespace

void BoundFunctionExpression::Serialize(Serializer &serializer) const {
	if (!serializer.ShouldSerialize(StorageVersion::V2_0_0) && function.HasLegacySerializeCallback()) {
		// serialize legacy expression for backwards compatibility
		FunctionToStringInput input(function, bind_info.get(), children);
		auto legacy_expr = function.GetLegacySerializeCallback()(input);
		legacy_expr->SetReturnType(return_type);
		legacy_expr->SetAlias(alias);
		legacy_expr->SetQueryLocation(query_location);
		legacy_expr->Serialize(serializer);
		return;
	}

	Expression::Serialize(serializer);
	serializer.WriteProperty(200, "return_type", return_type);
	if (!serializer.ShouldSerialize(StorageVersion::V2_1_0) && function.HasBindLambdaCallback()) {
		WriteChildrenWithTrailingCaptures(serializer, children);
	} else {
		serializer.WriteProperty(201, "children", children);
	}
	// versions before v2.1.0 read the lambda from the bind data, so the serialize callback writes it there for them
	LegacyLambda legacy_lambda(serializer.GetSerializationData(), LambdaFunctions::GetLambda(*this));
	FunctionSerializer::Serialize(serializer, function, bind_info.get());
	serializer.WriteProperty(202, "is_operator", is_operator);
}

namespace {

//! Plans serialized for a version before v2.1.0 hold the lambda in the bind data. Before v2.0.0 that is the only
//! place, so it becomes the child that lines up with the arguments of the function. Later the children hold it as
//! well, but the body that those versions execute is the one in the bind data
void RestoreLegacyLambda(const BoundScalarFunction &function, unique_ptr<Expression> legacy_lambda,
                         vector<unique_ptr<Expression>> &children) {
	if (!legacy_lambda) {
		return;
	}
	auto &arguments = function.GetArguments();
	for (idx_t i = 0; i < arguments.size() && i <= children.size(); i++) {
		if (arguments[i].id() != LogicalTypeId::LAMBDA) {
			continue;
		}
		if (i < children.size() && children[i]->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
			auto &body = legacy_lambda->Cast<BoundLambdaExpression>().LambdaExprMutable();
			children[i]->Cast<BoundLambdaExpression>().LambdaExprMutable() = std::move(body);
		} else {
			children.insert(children.begin() + NumericCast<int64_t>(i), std::move(legacy_lambda));
		}
		return;
	}
}

//! Plans serialized for a version before v2.1.0 hold the captures of a lambda as the trailing children of its
//! function. Move them back into the lambda, so that the children line up with the function's arguments
void RestoreTrailingCaptures(const BoundScalarFunction &function, vector<unique_ptr<Expression>> &children) {
	const auto argument_count = function.GetArguments().size();
	if (!function.HasBindLambdaCallback() || children.size() <= argument_count) {
		return;
	}
	for (idx_t i = 0; i < argument_count; i++) {
		if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
			continue;
		}
		auto &captures = children[i]->Cast<BoundLambdaExpression>().CapturesMutable();
		for (idx_t capture_idx = argument_count; capture_idx < children.size(); capture_idx++) {
			captures.push_back(std::move(children[capture_idx]));
		}
		children.erase(children.begin() + NumericCast<int64_t>(argument_count), children.end());
		return;
	}
}

//! Plans serialized for a version before v2.1.0 refer to the parameters and captures of a lambda by their position in
//! the input chunk of its body. That includes the captures of the lambdas in that body, which the body evaluates
void RestoreLambdaReferences(unique_ptr<Expression> &expr, const idx_t parameter_count) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto &reference = expr->Cast<BoundReferenceExpression>();
		expr = BoundLambdaRefExpression::FromInputIndex(reference.GetAlias(), reference.GetReturnType(),
		                                                reference.Index(), parameter_count);
		return;
	}
	// this does not enumerate the bodies of the lambdas in the body, whose own functions have restored them
	ExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<Expression> &child) { RestoreLambdaReferences(child, parameter_count); });
}

void RestoreLambdaReferences(const BoundScalarFunction &function, vector<unique_ptr<Expression>> &children) {
	if (!function.HasBindLambdaCallback()) {
		return;
	}
	for (auto &child : children) {
		if (child->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
			continue;
		}
		auto &lambda = child->Cast<BoundLambdaExpression>();
		RestoreLambdaReferences(lambda.LambdaExprMutable(), lambda.ParameterCount());
	}
}

} // namespace

unique_ptr<Expression> BoundFunctionExpression::Deserialize(Deserializer &deserializer) {
	auto return_type = deserializer.ReadProperty<LogicalType>(200, "return_type");
	auto children = deserializer.ReadProperty<vector<unique_ptr<Expression>>>(201, "children");

	// the deserialize callback of a function leaves a lambda that it reads from the bind data here
	LegacyLambda legacy_lambda(deserializer.GetSerializationData());
	auto entry = FunctionSerializer::Deserialize<BoundScalarFunction, ScalarFunctionCatalogEntry>(
	    deserializer, CatalogType::SCALAR_FUNCTION_ENTRY, children, return_type);

	auto is_operator = deserializer.ReadProperty<bool>(202, "is_operator");

	RestoreLegacyLambda(entry.first, std::move(legacy_lambda.deserialized), children);
	RestoreTrailingCaptures(entry.first, children);
	RestoreLambdaReferences(entry.first, children);

	if (entry.first.HasBindExpressionCallback()) {
		// bind the function expression
		auto &context = deserializer.Get<ClientContext &>();
		auto bind_input = FunctionBindExpressionInput(context, entry.first, entry.second.get(), children);
		// replace the function expression with the bound expression
		auto bound_expression = entry.first.GetBindExpressionCallback()(bind_input);
		if (bound_expression) {
			if (bound_expression->GetReturnType() != return_type) {
				return BoundCastExpression::AddCastToType(context, std::move(bound_expression), return_type);
			}
			return Expression::PreserveReturnType(return_type, std::move(bound_expression));
		}
		// Otherwise, fall through and continue on normally
	}
	auto result =
	    make_uniq<BoundFunctionExpression>(std::move(entry.first), std::move(children), std::move(entry.second));
	result->is_operator = is_operator;
	if (result->return_type != return_type) {
		// return type mismatch - push a cast
		auto &context = deserializer.Get<ClientContext &>();
		return BoundCastExpression::AddCastToType(context, std::move(result), return_type);
	}
	return Expression::PreserveReturnType(return_type, std::move(result));
}

} // namespace duckdb

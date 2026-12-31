#include "duckdb/planner/expression/bound_lambda_expression.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/lambda_functions.hpp"

namespace duckdb {

BoundLambdaExpression::BoundLambdaExpression(ExpressionType type_p, LogicalType return_type_p,
                                             unique_ptr<Expression> lambda_expr_p, idx_t parameter_count_p)
    : Expression(type_p, ExpressionClass::BOUND_LAMBDA, std::move(return_type_p)),
      lambda_expr(std::move(lambda_expr_p)), parameter_count(parameter_count_p) {
}

LogicalType BoundLambdaExpression::GetCaptureType() const {
	auto capture_types = vector<LogicalType>::WithCapacity(captures.size());
	for (auto &capture : captures) {
		capture_types.push_back(capture->GetReturnType());
	}
	return LogicalType::TUPLE(std::move(capture_types));
}

idx_t BoundLambdaExpression::AddCapture(vector<unique_ptr<Expression>> &captures, unique_ptr<Expression> capture) {
	for (idx_t capture_idx = 0; capture_idx < captures.size(); capture_idx++) {
		if (Expression::Equals(*captures[capture_idx], *capture)) {
			return capture_idx;
		}
	}
	captures.push_back(std::move(capture));
	return captures.size() - 1;
}

string BoundLambdaExpression::ToString() const {
	if (parameter_names.empty()) {
		// we do not know the parameter names, e.g. for an internally synthesized lambda
		return lambda_expr->ToString();
	}
	auto parameters = StringUtil::Join(parameter_names, parameter_names.size(), ", ",
	                                   [](const Identifier &name) { return name.GetIdentifierName(); });
	return "lambda " + parameters + ": " + lambda_expr->ToString();
}

bool BoundLambdaExpression::Equals(const BaseExpression &other_p) const {
	if (!Expression::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<BoundLambdaExpression>();
	if (!Expression::Equals(*lambda_expr, *other.lambda_expr)) {
		return false;
	}
	if (!Expression::ListEquals(captures, other.captures)) {
		return false;
	}
	if (parameter_count != other.parameter_count) {
		return false;
	}
	return true;
}

unique_ptr<Expression> BoundLambdaExpression::Copy() const {
	auto copy = make_uniq<BoundLambdaExpression>(type, return_type, lambda_expr->Copy(), parameter_count);
	copy->parameter_names = parameter_names;
	for (auto &capture : captures) {
		copy->captures.push_back(capture->Copy());
	}
	return std::move(copy);
}

void BoundLambdaExpression::Serialize(Serializer &serializer) const {
	Expression::Serialize(serializer);
	serializer.WriteProperty<LogicalType>(200, "return_type", return_type);
	{
		// versions before v2.1.0 read the references of the body as positions in the input chunk of this lambda
		LegacyLambdaBody body(serializer.GetSerializationData(), parameter_count);
		serializer.WritePropertyWithDefault<unique_ptr<Expression>>(201, "lambda_expr", lambda_expr);
	}
	/* [Deleted] (vector<unique_ptr<Expression>>) "deprecated_captures" */
	serializer.WritePropertyWithDefault<idx_t>(203, "parameter_count", parameter_count);
	serializer.WritePropertyWithDefault<vector<Identifier>>(204, "parameter_names", parameter_names);
	if (serializer.ShouldSerialize(StorageVersion::V2_1_0)) {
		// always written, also when empty: a reader before v2.1.0 then rejects every v2.1.0 plan with a lambda
		// instead of looking for the body in the bind data
		serializer.WriteProperty<vector<unique_ptr<Expression>>>(205, "captures", captures);
	}
}

unique_ptr<Expression> BoundLambdaExpression::Deserialize(Deserializer &deserializer) {
	auto return_type = deserializer.ReadProperty<LogicalType>(200, "return_type");
	auto lambda_expr = deserializer.ReadPropertyWithDefault<unique_ptr<Expression>>(201, "lambda_expr");
	deserializer.ReadDeletedProperty<vector<unique_ptr<Expression>>>(202, "deprecated_captures");
	auto parameter_count = deserializer.ReadPropertyWithDefault<idx_t>(203, "parameter_count");
	auto result = make_uniq<BoundLambdaExpression>(deserializer.Get<ExpressionType>(), std::move(return_type),
	                                               std::move(lambda_expr), parameter_count);
	deserializer.ReadPropertyWithDefault<vector<Identifier>>(204, "parameter_names", result->parameter_names);
	deserializer.ReadPropertyWithExplicitDefault<vector<unique_ptr<Expression>>>(205, "captures", result->captures,
	                                                                             vector<unique_ptr<Expression>>());
	return std::move(result);
}

} // namespace duckdb

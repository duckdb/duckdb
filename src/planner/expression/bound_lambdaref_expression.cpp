#include "duckdb/planner/expression/bound_lambdaref_expression.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

BoundLambdaRefExpression::BoundLambdaRefExpression(Identifier alias_p, LogicalType type, LambdaRefKind kind,
                                                   idx_t index)
    : Expression(ExpressionType::BOUND_LAMBDA_REF, ExpressionClass::BOUND_LAMBDA_REF, std::move(type)), kind(kind),
      index(index) {
	this->alias = std::move(alias_p);
}

BoundLambdaRefExpression::BoundLambdaRefExpression(LogicalType type, LambdaRefKind kind, idx_t index)
    : BoundLambdaRefExpression(Identifier(), std::move(type), kind, index) {
}

idx_t BoundLambdaRefExpression::InputIndex(idx_t parameter_count) const {
	if (IsCapture()) {
		return parameter_count + index;
	}
	if (index >= parameter_count) {
		throw InternalException("Reference to parameter %llu of a lambda with %llu parameters", index, parameter_count);
	}
	return parameter_count - index - 1;
}

unique_ptr<Expression> BoundLambdaRefExpression::FromInputIndex(Identifier alias, LogicalType type, idx_t input_index,
                                                                idx_t parameter_count) {
	if (input_index >= parameter_count) {
		return make_uniq<BoundLambdaRefExpression>(std::move(alias), std::move(type), LambdaRefKind::CAPTURE,
		                                           input_index - parameter_count);
	}
	return make_uniq<BoundLambdaRefExpression>(std::move(alias), std::move(type), LambdaRefKind::PARAMETER,
	                                           parameter_count - input_index - 1);
}

unique_ptr<Expression> BoundLambdaRefExpression::Copy() const {
	auto result = make_uniq<BoundLambdaRefExpression>(alias, return_type, kind, index);
	result->query_location = query_location;
	return std::move(result);
}

hash_t BoundLambdaRefExpression::Hash() const {
	auto result = Expression::Hash();
	result = CombineHash(result, duckdb::Hash<uint8_t>(static_cast<uint8_t>(kind)));
	return CombineHash(result, duckdb::Hash<idx_t>(index));
}

bool BoundLambdaRefExpression::Equals(const BaseExpression &other_p) const {
	if (!Expression::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<BoundLambdaRefExpression>();
	return other.kind == kind && other.index == index;
}

string BoundLambdaRefExpression::ToString() const {
	auto reference = StringUtil::Format("#[%s.%llu]", IsParameter() ? "parameter" : "capture", index);
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return StringUtil::Format("%s (%s)", reference, return_type.ToString());
	}
#endif
	if (HasAlias()) {
		return alias.GetIdentifierName();
	}
	return reference;
}

void BoundLambdaRefExpression::Serialize(Serializer &serializer) const {
	if (!serializer.ShouldSerialize(StorageVersion::V2_1_0)) {
		// versions before v2.1.0 read a reference to a position in the input chunk of the lambda body
		auto &body = LegacyLambdaBody::Get(serializer.GetSerializationData());
		BoundReferenceExpression legacy_reference(alias, return_type, InputIndex(body.parameter_count));
		legacy_reference.Serialize(serializer);
		return;
	}
	Expression::Serialize(serializer);
	serializer.WriteProperty<LogicalType>(200, "return_type", return_type);
	// 201 to 203 are not reused: they held the binding, lambda index and depth of the placeholder that the binder
	// used to replace by a BoundReferenceExpression. No plan holds one, and it would not read as a reference here
	serializer.WriteProperty<LambdaRefKind>(204, "kind", kind);
	serializer.WriteProperty<idx_t>(205, "index", index);
}

unique_ptr<Expression> BoundLambdaRefExpression::Deserialize(Deserializer &deserializer) {
	auto return_type = deserializer.ReadProperty<LogicalType>(200, "return_type");
	auto kind = deserializer.ReadProperty<LambdaRefKind>(204, "kind");
	auto index = deserializer.ReadProperty<idx_t>(205, "index");
	return make_uniq<BoundLambdaRefExpression>(std::move(return_type), kind, index);
}

} // namespace duckdb

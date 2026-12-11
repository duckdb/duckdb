#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

#include <cmath>

namespace duckdb {

BoundConstantExpression::BoundConstantExpression(Value value_p)
    : Expression(ExpressionType::VALUE_CONSTANT, ExpressionClass::BOUND_CONSTANT, value_p.type()),
      value(std::move(value_p)) {
}

BoundConstantExpression::BoundConstantExpression(Value value_p, Identifier alias_p, QueryLocation location)
    : BoundConstantExpression(std::move(value_p)) {
	alias = std::move(alias_p);
	query_location = location;
}

unique_ptr<Expression> BoundConstantExpression::WithValue(Value new_value) const {
	return make_uniq<BoundConstantExpression>(std::move(new_value), alias, query_location);
}

void BoundConstantExpression::SetReturnType(LogicalType type) {
	D_ASSERT(value.type() == type);
	value = value.WithType(type);
	return_type = std::move(type);
}

string BoundConstantExpression::ToString() const {
	return value.ToSQLString();
}

//! Two constants are the same expression if their values have the same representation. VARIANT values compare by
//! meaning - 1::TINYINT and 1::INTEGER are equal - but as constants they are different: variant_typeof tells them
//! apart, and they hash differently. Vectors compare a VARIANT as the STRUCT it is stored as. INTERVALs that are
//! only not distinct after normalization (e.g. INTERVAL 1 MONTH vs INTERVAL 30 DAY) can have different effects in
//! expressions - DATE '2008-05-17' + INTERVAL 1 MONTH is 2008-06-17, but + INTERVAL 30 DAY is 2008-06-16 - so
//! they compare by their raw (months, days, micros) fields, not by normalized equality.
//! Floating point 0.0 and -0.0 are equal too, but signbit and 1 / x tell them apart, so they also need the sign.
template <class T>
static bool SameFloat(T left, T right) {
	if (Value::IsNan(left) || Value::IsNan(right)) {
		return Value::IsNan(left) == Value::IsNan(right);
	}
	return left == right && std::signbit(left) == std::signbit(right);
}

static bool SameFloatRepresentation(const Value &left, const Value &right) {
	if (left.IsNull() || right.IsNull()) {
		return left.IsNull() == right.IsNull();
	}
	const vector<Value> *left_children;
	const vector<Value> *right_children;
	switch (left.type().InternalType()) {
	case PhysicalType::FLOAT:
		return SameFloat(left.GetValueUnsafe<float>(), right.GetValueUnsafe<float>());
	case PhysicalType::DOUBLE:
		return SameFloat(left.GetValueUnsafe<double>(), right.GetValueUnsafe<double>());
	case PhysicalType::LIST:
		left_children = &ListValue::GetChildren(left);
		right_children = &ListValue::GetChildren(right);
		break;
	case PhysicalType::ARRAY:
		left_children = &ArrayValue::GetChildren(left);
		right_children = &ArrayValue::GetChildren(right);
		break;
	case PhysicalType::STRUCT:
		left_children = &StructValue::GetChildren(left);
		right_children = &StructValue::GetChildren(right);
		break;
	default:
		return !ValueOperations::DistinctFrom(left, right);
	}
	if (left_children->size() != right_children->size()) {
		return false;
	}
	for (idx_t i = 0; i < left_children->size(); i++) {
		if (!SameFloatRepresentation((*left_children)[i], (*right_children)[i])) {
			return false;
		}
	}
	return true;
}

static bool SameRepresentation(const Value &left, const Value &right) {
	if (left.type().id() == LogicalTypeId::INTERVAL) {
		if (left.IsNull() || right.IsNull()) {
			return left.IsNull() == right.IsNull();
		}
		return left.GetValueUnsafe<interval_t>().SameFields(right.GetValueUnsafe<interval_t>());
	}
	const bool has_variant = TypeVisitor::Contains(left.type(), LogicalTypeId::VARIANT);
	if (!has_variant && TypeVisitor::Contains(left.type(), [](const LogicalType &type) {
		    return type.id() == LogicalTypeId::FLOAT || type.id() == LogicalTypeId::DOUBLE;
	    })) {
		return SameFloatRepresentation(left, right);
	}
	if (!has_variant) {
		return !ValueOperations::DistinctFrom(left, right);
	}
	Vector left_vector(left, count_t(1));
	Vector right_vector(right, count_t(1));
	return VectorOperations::NotDistinctFrom(left_vector, right_vector, nullptr, 1, nullptr, nullptr) == 1;
}

bool BoundConstantExpression::Equals(const BaseExpression &other_p) const {
	if (!Expression::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<BoundConstantExpression>();
	if (value.type() != other.value.type()) {
		return false;
	}
	return SameRepresentation(value, other.value);
}

hash_t BoundConstantExpression::Hash() const {
	hash_t result = Expression::Hash();
	if (value.type().id() == LogicalTypeId::INTERVAL && !value.IsNull()) {
		// Hash by the raw (months, days, micros) fields: Value::Hash normalizes first, which would put intervals
		// that are only equal after normalization in the same bucket and make Equals the deciding factor
		auto interval = value.GetValueUnsafe<interval_t>();
		return CombineHash(duckdb::Hash(interval.months) ^ duckdb::Hash(interval.days) ^ duckdb::Hash(interval.micros),
		                   result);
	}
	return CombineHash(value.Hash(), result);
}

unique_ptr<Expression> BoundConstantExpression::Copy() const {
	auto copy = make_uniq<BoundConstantExpression>(value);
	copy->CopyProperties(*this);
	return std::move(copy);
}

} // namespace duckdb

#include "duckdb/function/variant/variant_value_convert.hpp"
#include "duckdb/common/types/variant/variant_builder.hpp"

namespace duckdb {

namespace {

//! Copies the stored value at 'values_idx' of 'row', and everything below it, into the builder
void EmitStoredValue(const UnifiedVariantVectorData &variant, idx_t row, uint32_t values_idx, idx_t depth,
                     VariantBuilder &builder) {
	auto type_id = variant.GetTypeId(row, values_idx);
	if (type_id != VariantLogicalType::OBJECT && type_id != VariantLogicalType::ARRAY) {
		auto value = VariantVisitor<ValueConverter>::Visit(variant, row, values_idx, depth);
		builder.EmitPrimitive(value, static_cast<uint32_t>(builder.blob.size()));
		return;
	}
	if (depth >= VariantVisitor<ValueConverter>::MAX_RECURSION_DEPTH) {
		throw InvalidInputException("VARIANT exceeds maximum recursion depth of %d",
		                            VariantVisitor<ValueConverter>::MAX_RECURSION_DEPTH);
	}
	auto nested_data = VariantUtils::DecodeNestedData(variant, row, values_idx);
	auto emit_child = [&](idx_t i) {
		auto child_idx = variant.GetValuesIndex(row, nested_data.children_idx + i);
		EmitStoredValue(variant, row, child_idx, depth + 1, builder);
	};
	if (type_id == VariantLogicalType::ARRAY) {
		builder.EmitArray(nested_data.child_count, emit_child);
		return;
	}
	auto key_fn = [&](idx_t i) -> string_t {
		return variant.GetKey(row, variant.GetKeysIndex(row, nested_data.children_idx + i));
	};
	builder.EmitObject(nested_data.child_count, key_fn, emit_child);
}

//! Emits the elements of a stored ARRAY as rows, a VARIANT null element as a NULL row
struct StoredArrayElementSource {
	bool Emit(idx_t i, VariantBuilder &builder) const {
		auto values_idx = variant.GetValuesIndex(row, array_data.children_idx + i);
		if (variant.GetTypeId(row, values_idx) == VariantLogicalType::VARIANT_NULL) {
			builder.EmitNull();
			return true;
		}
		EmitStoredValue(variant, row, values_idx, depth + 1, builder);
		return false;
	}

	const UnifiedVariantVectorData &variant;
	idx_t row;
	const VariantNestedData &array_data;
	idx_t depth;
};

} // namespace

Value ValueConverter::VisitArray(const UnifiedVariantVectorData &variant, idx_t row,
                                 const VariantNestedData &nested_data, idx_t depth) {
	auto array_items = VariantVisitor<ValueConverter>::VisitArrayItems(variant, row, nested_data, depth);
	if (array_items.empty()) {
		return Value::LIST(LogicalType::VARIANT(), std::move(array_items));
	}
	auto &child_type = array_items[0].type();
	bool same_type = true;
	for (idx_t i = 1; i < array_items.size(); i++) {
		if (child_type != array_items[i].type()) {
			same_type = false;
			break;
		}
	}
	if (same_type) {
		return Value::LIST(child_type, std::move(array_items));
	}
	//! casting the converted elements would lose e.g. the keys of OBJECTs that convert to a MAP
	Vector elements(LogicalType::VARIANT(), array_items.size());
	StoredArrayElementSource source {variant, row, nested_data, depth};
	BuildVariant(source, array_items.size(), elements);
	for (idx_t i = 0; i < array_items.size(); i++) {
		array_items[i] = elements.GetValue(i);
	}
	return Value::LIST(LogicalType::VARIANT(), std::move(array_items));
}

template <>
Value ValueConverter::VisitInteger<int8_t>(int8_t val) {
	return Value::TINYINT(val);
}

template <>
Value ValueConverter::VisitInteger<int16_t>(int16_t val) {
	return Value::SMALLINT(val);
}

template <>
Value ValueConverter::VisitInteger<int32_t>(int32_t val) {
	return Value::INTEGER(val);
}

template <>
Value ValueConverter::VisitInteger<int64_t>(int64_t val) {
	return Value::BIGINT(val);
}

template <>
Value ValueConverter::VisitInteger<hugeint_t>(hugeint_t val) {
	return Value::HUGEINT(val);
}

template <>
Value ValueConverter::VisitInteger<uint8_t>(uint8_t val) {
	return Value::UTINYINT(val);
}

template <>
Value ValueConverter::VisitInteger<uint16_t>(uint16_t val) {
	return Value::USMALLINT(val);
}

template <>
Value ValueConverter::VisitInteger<uint32_t>(uint32_t val) {
	return Value::UINTEGER(val);
}

template <>
Value ValueConverter::VisitInteger<uint64_t>(uint64_t val) {
	return Value::UBIGINT(val);
}

template <>
Value ValueConverter::VisitInteger<uhugeint_t>(uhugeint_t val) {
	return Value::UHUGEINT(val);
}

} // namespace duckdb

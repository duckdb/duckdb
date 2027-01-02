#include "duckdb/common/types/variant/variant_builder.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"
#include "duckdb/function/scalar/variant_functions.hpp"
#include "duckdb/common/serializer/varint.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/algorithm.hpp"

namespace duckdb {

static bool IsPrimitiveType(VariantLogicalType type) {
	return type != VariantLogicalType::OBJECT && type != VariantLogicalType::ARRAY;
}

static void FormatDecimalType(uint32_t width, uint32_t scale, string &type_str) {
	type_str = StringUtil::Format("DECIMAL(%d, %d)", width, scale);
}

//! Sorts the keys in place
static void FormatObjectType(vector<string_t> &object_keys, string &type_str) {
	std::sort(object_keys.begin(), object_keys.end());
	type_str = "OBJECT(";
	bool first = true;
	for (const auto &key : object_keys) {
		if (!first) {
			type_str += ", ";
		}
		first = false;
		type_str.append(key.GetData(), key.GetSize());
	}
	type_str += ")";
}

static void FormatArrayType(idx_t child_count, string &type_str) {
	type_str = StringUtil::Format("ARRAY(%d)", child_count);
}

static void TypeofUnshredded(const Vector &variant_vec, idx_t count, Vector &result) {
	RecursiveUnifiedVectorFormat source_format;
	Vector::RecursiveToUnifiedFormat(variant_vec, source_format);

	UnifiedVariantVectorData variant(source_format);

	auto result_data = FlatVector::Writer<string_t>(result, count);
	//! Reused across rows to avoid allocating per row
	string type_str;
	vector<string_t> object_keys;
	for (idx_t i = 0; i < count; i++) {
		if (!variant.RowIsValid(i)) {
			result_data.WriteValue(string_t("VARIANT_NULL"));
			continue;
		}

		auto type = variant.GetTypeId(i, 0);

		if (IsPrimitiveType(type)) {
			if (type != VariantLogicalType::DECIMAL) {
				type_str = EnumUtil::ToString(type);
			} else {
				auto decimal_data = VariantUtils::DecodeDecimalData(variant, i, 0);
				FormatDecimalType(decimal_data.width, decimal_data.scale, type_str);
			}
		} else if (type == VariantLogicalType::OBJECT) {
			auto nested_data = VariantUtils::DecodeNestedData(variant, i, 0);
			object_keys.clear();
			for (idx_t child_idx = 0; child_idx < nested_data.child_count; child_idx++) {
				auto key_index = variant.GetKeysIndex(i, nested_data.children_idx + child_idx);
				object_keys.push_back(variant.GetKey(i, key_index));
			}
			FormatObjectType(object_keys, type_str);
		} else {
			D_ASSERT(type == VariantLogicalType::ARRAY);
			auto nested_data = VariantUtils::DecodeNestedData(variant, i, 0);
			FormatArrayType(nested_data.child_count, type_str);
		}
		result_data.WriteValue(string_t(type_str.c_str()));
	}
}

static void TypeofShredded(const Vector &variant_vec, idx_t count, Vector &result) {
	auto variants = variant_vec.Values<VectorVariantType>();

	auto result_data = FlatVector::Writer<string_t>(result, count);
	//! Reused across rows to avoid allocating per row
	string type_str;
	vector<string_t> object_keys;
	for (idx_t i = 0; i < count; i++) {
		const auto root = variants[i];
		if (root.IsNull()) {
			result_data.WriteValue(string_t("VARIANT_NULL"));
			continue;
		}

		auto type = VariantNodeStorageAccess::GetStorageType(root);

		if (IsPrimitiveType(type)) {
			if (type != VariantLogicalType::DECIMAL) {
				type_str = EnumUtil::ToString(type);
			} else {
				auto decimal = root.GetDecimalProperties();
				FormatDecimalType(decimal.width, decimal.scale, type_str);
			}
		} else if (type == VariantLogicalType::OBJECT) {
			object_keys.clear();
			const auto children = root.GetObjectChildren();
			for (idx_t raw_pos = 0; raw_pos < children.GetRawCount(); raw_pos++) {
				if (raw_pos < children.GetTypedFieldCount() && children.TypedFieldValue(raw_pos).IsMissing()) {
					continue;
				}
				object_keys.push_back(children.RawKey(raw_pos));
			}
			FormatObjectType(object_keys, type_str);
		} else {
			D_ASSERT(type == VariantLogicalType::ARRAY);
			FormatArrayType(root.GetArrayChildren().size(), type_str);
		}
		result_data.WriteValue(string_t(type_str.c_str()));
	}
}

static void VariantTypeofFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto count = input.size();

	D_ASSERT(input.ColumnCount() == 1);
	const auto &variant_vec = input.data[0];
	D_ASSERT(variant_vec.GetType() == LogicalType::VARIANT());

	//! The iterator reads a shredded vector without unshredding it, but is slower on unshredded data
	if (variant_vec.GetVectorType() == VectorType::SHREDDED_VECTOR) {
		TypeofShredded(variant_vec, count, result);
		return;
	}
	TypeofUnshredded(variant_vec, count, result);
}

ScalarFunction VariantTypeofFun::GetFunction() {
	auto variant_type = LogicalType::VARIANT();
	auto res = ScalarFunction("variant_typeof", {}, LogicalType::VARCHAR, VariantTypeofFunction);
	res.GetSignature().AddParameter("input_variant", variant_type);
	res.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return res;
}

} // namespace duckdb

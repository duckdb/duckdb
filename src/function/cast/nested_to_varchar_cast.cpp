#include "duckdb/function/cast/nested_to_varchar_cast.hpp"

#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/union_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/cast/vector_cast_helpers.hpp"

namespace duckdb {

const bool NestedToVarcharCast::LOOKUP_TABLE[256] = {
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false,
    true, // "
    false, false, false, false,
    true, // '
    true, // (
    true, // )
    false, false,
    true, // ,
    false, false, false, false, false, false, false, false, false, false, false, false, false,
    true, // :
    false, false,
    true, // =
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    true, // [
    true, // backslash
    true, // ]
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    true, // {
    false,
    true, // }
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false, false, false, false, false, false,
    false, false, false, false, false, false, false, false, false, false};

namespace {

//! Marks the rows that are written as they are: NULL values, and nested values (a nested UNION member, or a VARIANT
//! OBJECT or ARRAY)
void GetUnquotedRows(const Vector &source, idx_t count, vector<bool> &is_unquoted) {
	is_unquoted.assign(count, true);
	auto &type = source.GetType();
	if (type.id() == LogicalTypeId::UNION) {
		vector<unique_ptr<VectorValidityIterator>> member_validity;
		for (idx_t member_idx = 0; member_idx < UnionType::GetMemberCount(type); member_idx++) {
			member_validity.push_back(make_uniq<VectorValidityIterator>(UnionVector::GetMember(source, member_idx)));
		}
		auto tags = UnionVector::GetTags(source).Values<union_tag_t>();
		for (idx_t i = 0; i < count; i++) {
			auto tag = tags[i];
			if (!tag.IsValid()) {
				continue;
			}
			auto member_idx = tag.GetValue();
			is_unquoted[i] =
			    UnionType::GetMemberType(type, member_idx).IsNested() || !member_validity[member_idx]->IsValid(i);
		}
		return;
	}
	D_ASSERT(type.id() == LogicalTypeId::VARIANT);
	VectorIterator<VectorVariantType> variants(source);
	for (idx_t i = 0; i < count; i++) {
		if (!variants.RowIsValid(i)) {
			continue;
		}
		auto value = variants[i];
		if (value.IsNull() || value.IsMissing()) {
			continue;
		}
		auto type_id = value.GetTypeId();
		is_unquoted[i] = type_id == LogicalTypeId::STRUCT || type_id == LogicalTypeId::LIST;
	}
}

bool QuotedChildCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	Vector varchar_values(LogicalType::VARCHAR, count);
	auto all_ok = parameters.CastChild(0, source, varchar_values, count);

	vector<bool> is_unquoted;
	GetUnquotedRows(source, count, is_unquoted);

	auto values = varchar_values.Values<string_t>();
	auto writer = FlatVector::Writer<string_t>(result, count);
	for (idx_t i = 0; i < count; i++) {
		auto entry = values[i];
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto &value = entry.GetValue();
		if (is_unquoted[i]) {
			writer.WriteValue(value);
			continue;
		}
		bool needs_quotes;
		auto length = VectorCastHelpers::CalculateEscapedStringLength<false>(value, needs_quotes);
		auto &result_str = writer.WriteEmptyString(length);
		VectorCastHelpers::WriteEscapedString<false>(result_str.GetDataWriteable(), value, needs_quotes);
		result_str.Finalize();
	}
	return all_ok;
}

} // namespace

void NestedToVarcharCast::WrapChildCast(BoundCastInfo &child_cast, const LogicalType &child_type) {
	if (child_type.id() != LogicalTypeId::UNION && child_type.id() != LogicalTypeId::VARIANT) {
		return;
	}
	// the wrapper casts the values with the original child cast, and then quotes them
	auto stability = child_cast.GetStability();
	BoundCastInfo quoted_cast(QuotedChildCast);
	quoted_cast.AddChildCast(std::move(child_cast));
	quoted_cast.SetStability(stability);
	child_cast = std::move(quoted_cast);
}

} // namespace duckdb

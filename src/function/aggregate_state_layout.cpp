#include "duckdb/function/aggregate_state_layout_decl.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/type_util.hpp"
#include "duckdb/common/types/string_type.hpp"

namespace duckdb {

idx_t AggregateStateField::GetAlignment() const {
	if (kind == AggregateFieldKind::OPTIONAL_VALUE) {
		D_ASSERT(children.size() == 1);
		return children[0].GetAlignment();
	}
	if (field_alignment != 0) {
		return field_alignment;
	}
	return MinValue<idx_t>(field_size, 8);
}

void AggregateStateField::ShiftBase(idx_t offset) {
	field_offset += offset;
	if (kind == AggregateFieldKind::OPTIONAL_VALUE) {
		D_ASSERT(children.size() == 1);
		children[0].ShiftBase(offset);
	}
}

void AggregateStateField::PopulateListFunctions(const LogicalType &type, AggregateStateField &field) {
	switch (field.kind) {
	case AggregateFieldKind::LIST: {
		D_ASSERT(type.id() == LogicalTypeId::LIST);
		D_ASSERT(field.children.size() == 1);
		// sort-key elements are physically stored as BLOB, all other elements as their logical child type
		const auto child_type = ListType::GetChildType(type);
		const auto stored_type =
		    field.children[0].kind == AggregateFieldKind::SORT_KEY ? LogicalType::BLOB : child_type;
		GetSegmentDataFunctions(field.list_functions, stored_type);
		PopulateListFunctions(child_type, field.children[0]);
		break;
	}
	case AggregateFieldKind::OPTIONAL_VALUE:
		D_ASSERT(field.children.size() == 1);
		PopulateListFunctions(type, field.children[0]);
		break;
	case AggregateFieldKind::STRUCT: {
		const auto &child_types = StructType::GetChildTypes(type);
		D_ASSERT(child_types.size() == field.children.size());
		for (idx_t child_idx = 0; child_idx < field.children.size(); child_idx++) {
			PopulateListFunctions(child_types[child_idx].second, field.children[child_idx]);
		}
		break;
	}
	default:
		break;
	}
}

idx_t AggregateStateField::GetPhysicalSize(const LogicalType &type) {
	if (type.id() != LogicalTypeId::STRUCT) {
		return GetTypeIdSize(type.InternalType());
	}
	idx_t size = 0;
	for (const auto &child : StructType::GetChildTypes(type)) {
		size = AlignValue(size, GetPhysicalAlignment(child.second));
		size += GetPhysicalSize(child.second);
	}
	return size;
}

idx_t AggregateStateField::GetPhysicalAlignment(const LogicalType &type) {
	if (type.id() == LogicalTypeId::STRUCT) {
		idx_t alignment = 1;
		for (const auto &child : StructType::GetChildTypes(type)) {
			alignment = MaxValue<idx_t>(alignment, GetPhysicalAlignment(child.second));
		}
		return alignment;
	}
	switch (type.InternalType()) {
	case PhysicalType::VARCHAR:
		return alignof(string_t);
	case PhysicalType::INT64:
	case PhysicalType::UINT64:
		return alignof(int64_t);
	case PhysicalType::DOUBLE:
		return alignof(double);
	case PhysicalType::INT128:
		return alignof(hugeint_t);
	case PhysicalType::UINT128:
		return alignof(uhugeint_t);
	case PhysicalType::INTERVAL:
		return alignof(interval_t);
	case PhysicalType::LIST:
		return alignof(list_entry_t);
	default:
		// the remaining primitive types are at most 4 bytes - their alignment equals their size
		return MinValue<idx_t>(GetTypeIdSize(type.InternalType()), 8);
	}
}

void AggregateStateField::PopulateChildren(const LogicalType &type, AggregateStateField &field) {
	if (type.id() != LogicalTypeId::STRUCT) {
		return;
	}
	D_ASSERT(field.children.empty());
	idx_t offset = 0;
	for (auto &[name, child_type] : StructType::GetChildTypes(type)) {
		idx_t child_size = GetPhysicalSize(child_type);
		offset = AlignValue(offset, GetPhysicalAlignment(child_type));
		AggregateStateField child_field;
		child_field.field_offset = offset;
		child_field.field_size = child_size;
		child_field.field_alignment = GetPhysicalAlignment(child_type);
		child_field.kind =
		    (child_type.id() == LogicalTypeId::STRUCT) ? AggregateFieldKind::STRUCT : AggregateFieldKind::PRIMITIVE;
		PopulateChildren(child_type, child_field);
		field.children.push_back(std::move(child_field));
		offset += child_size;
	}
}

AggregateStateLayout::AggregateStateLayout(LogicalType type_p, idx_t total_state_size_p, bool is_optional)
    : type(std::move(type_p)), total_state_size(total_state_size_p) {
	if (is_optional) {
		field.kind = AggregateFieldKind::OPTIONAL_VALUE;
		field.field_offset = AggregateStateField::GetPhysicalSize(type); // is_set after the value
		field.field_size = field.field_offset + sizeof(bool);
		AggregateStateField value_child;
		value_child.field_offset = 0;
		value_child.field_size = field.field_offset;
		value_child.kind =
		    (type.id() == LogicalTypeId::STRUCT) ? AggregateFieldKind::STRUCT : AggregateFieldKind::PRIMITIVE;
		AggregateStateField::PopulateChildren(type, value_child);
		field.children.push_back(std::move(value_child));
	} else if (type.id() == LogicalTypeId::STRUCT) {
		field.kind = AggregateFieldKind::STRUCT;
		AggregateStateField::PopulateChildren(type, field);
		field.field_size = AggregateStateField::GetPhysicalSize(type);
	} else {
		field.field_size = AggregateStateField::GetPhysicalSize(type);
	}
	// else: field.kind = PRIMITIVE (default), field.children empty
}

} // namespace duckdb

#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/vector/shredded_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/serializer/varint.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"

#include <algorithm>

namespace duckdb {

//! Indices into the shredded "STRUCT(typed_value, untyped_value_index)" wrapper
static constexpr idx_t TYPED_VALUE_INDEX = 0;
static constexpr idx_t UNTYPED_VALUE_INDEX = 1;

namespace {

//! Decode the (length-prefixed) string payload of a value at the given byte offset in the blob
string_t DecodeStringData(const string_t &blob, uint32_t byte_offset) {
	auto blob_size = blob.GetSize();
	VariantUtils::Available(blob_size, byte_offset, 1);
	auto data = const_data_ptr_cast(blob.GetData());
	auto ptr = data + byte_offset;
	auto length = VarintDecode<uint32_t>(ptr);
	VariantUtils::Available(blob_size, NumericCast<idx_t>(ptr - data), length);
	return string_t(reinterpret_cast<const char *>(ptr), length);
}

//! Decode the (width, scale, value pointer) of a DECIMAL value at the given byte offset
VariantDecimalData DecodeDecimalData(const string_t &blob, uint32_t byte_offset) {
	auto blob_size = blob.GetSize();
	VariantUtils::Available(blob_size, byte_offset, 1);
	auto data = const_data_ptr_cast(blob.GetData());
	auto ptr = data + byte_offset;
	auto width = VarintDecode<uint32_t>(ptr);
	auto scale = VarintDecode<uint32_t>(ptr);
	VariantUtils::VerifyDecimalType(width, scale);
	VariantUtils::Available(blob_size, NumericCast<idx_t>(ptr - data), 0);
	return VariantDecimalData(width, scale, ptr);
}

//! Decode the (child_count, children_idx) of an OBJECT/ARRAY value at the given byte offset
VariantNestedData DecodeNestedData(const string_t &blob, uint32_t byte_offset) {
	auto blob_size = blob.GetSize();
	VariantUtils::Available(blob_size, byte_offset, 1);
	auto data = const_data_ptr_cast(blob.GetData());
	auto ptr = data + byte_offset;
	VariantNestedData result;
	result.child_count = VarintDecode<uint32_t>(ptr);
	if (result.child_count) {
		VariantUtils::Available(blob_size, NumericCast<idx_t>(ptr - data), 1);
		result.children_idx = VarintDecode<uint32_t>(ptr);
	} else {
		result.children_idx = 0;
	}
	return result;
}

//! Reads the untyped_value_index of a wrapper at 'index': 0 is a missing value, and n is the 1-based index of a value
//! in the unshredded component. Returns false if it is NULL, which is a VARIANT null.
bool TryGetUntypedValueIndex(const ShreddedVariantIterator &wrapper, idx_t index, uint32_t &result) {
	auto &untyped = wrapper.GetChild(UNTYPED_VALUE_INDEX).unified;
	const auto untyped_idx = untyped.sel->get_index(index);
	if (!untyped.validity.RowIsValid(untyped_idx)) {
		return false;
	}
	result = untyped.GetData<uint32_t>()[untyped_idx];
	return true;
}

//! A VariantNode stores its row and its index into a shredded layer in 32 bits
void CheckIndexWidth(const Vector &vec) {
	if (vec.size() > NumericLimits<uint32_t>::Maximum()) {
		throw NotImplementedException("Reading a VARIANT vector with more than 2^32 - 1 values is not supported");
	}
}

//! Clears the rows of 'rows' (sized 'count') in which a shredded layer is NULL
void CombineShreddedValidity(ValidityMask &rows, const ShreddedVariantIterator &layer, idx_t count) {
	auto &format = layer.unified;
	if (format.validity.CannotHaveNull()) {
		return;
	}
	if (!rows.IsMaskSet()) {
		rows.Initialize(count);
	}
	if (!format.sel->IsSet()) {
		auto rows_data = rows.GetData();
		auto layer_data = format.validity.GetData();
		for (idx_t entry_idx = 0; entry_idx < ValidityMask::EntryCount(count); entry_idx++) {
			rows_data[entry_idx] &= layer_data[entry_idx];
		}
		return;
	}
	for (idx_t row = 0; row < count; row++) {
		if (!format.validity.RowIsValid(format.sel->get_index(row))) {
			rows.SetInvalid(row);
		}
	}
}

//! Resolve the type_id of a shredded layer up-front - it is the same for every value of the layer,
//! except for BOOLEAN (which is BOOL_TRUE or BOOL_FALSE per value) and the layers that are never read
//! as a scalar value (LIST/ARRAY/STRUCT), which are handled structurally by the iterator.
VariantLogicalType ResolveShreddedTypeId(const LogicalType &type, bool &resolved) {
	//! BOOLEAN resolves to BOOL_TRUE / BOOL_FALSE per value
	auto variant_type = VariantLogicalType::VARIANT_NULL;
	resolved = type.id() != LogicalTypeId::BOOLEAN && type.id() != LogicalTypeId::SQLNULL &&
	           TryVariantTypeFromLogicalTypeId(type.id(), variant_type);
	return resolved ? variant_type : VariantLogicalType::VARIANT_NULL;
}

} // namespace

//===--------------------------------------------------------------------===//
// VariantIterator
//===--------------------------------------------------------------------===//
VariantIterator::VariantIterator(const Vector &variant)
    //! The unshredded ("core") source is the variant itself, or the unshredded component of a shredded vector
    : unshredded(variant.GetVectorType() == VectorType::SHREDDED_VECTOR ? ShreddedVector::GetUnshreddedVector(variant)
                                                                        : variant) {
	if (variant.GetVectorType() != VectorType::SHREDDED_VECTOR) {
		CheckIndexWidth(variant);
		return;
	}
	is_shredded = true;

	//! Build the (recursive) view of the shredded component. This does not reconstruct the unshredded
	//! representation (unlike flattening the SHREDDED_VECTOR itself) - it only normalizes the regular,
	//! typed vectors of the shredded tree so each layer can be navigated by index.
	auto &shredded_vec = ShreddedVector::GetShreddedVector(variant);
	shredded_format.Build(shredded_vec);
}

VariantIterator::VariantIterator(const Vector &unshredded_vec, const Vector &shredded) : unshredded(unshredded_vec) {
	is_shredded = true;
	shredded_format.Build(shredded);
}

//===--------------------------------------------------------------------===//
// ShreddedVariantIterator
//===--------------------------------------------------------------------===//
void ShreddedVariantIterator::Build(const Vector &vec, bool is_wrapper) {
	CheckIndexWidth(vec);
	source = vec;
	vec.ToUnifiedFormat(unified);
	logical_type = vec.GetType();
	type_size = GetTypeIdSize(unified.physical_type);
	type_id = ResolveShreddedTypeId(logical_type, has_fixed_type_id);
	kind = ShreddedLayerKind::VALUE;
	can_have_null = unified.validity.CanHaveNull();

	children.clear();
	sorted_fields.clear();
	fields_built = true;
	switch (vec.GetType().InternalType()) {
	case PhysicalType::LIST:
		children.resize(1);
		children[0].Build(ListVector::GetChild(vec));
		break;
	case PhysicalType::ARRAY:
		children.resize(1);
		children[0].Build(ArrayVector::GetChild(vec));
		break;
	case PhysicalType::STRUCT: {
		auto &fields = StructType::GetChildTypes(logical_type);
		children.resize(fields.size());
		field_names.resize(fields.size());
		for (idx_t i = 0; i < fields.size(); i++) {
			auto &name = fields[i].first;
			field_names[i] = string_t(name.c_str(), NumericCast<uint32_t>(name.size()));
		}
		if (is_wrapper) {
			//! typed_value and untyped_value_index are read for every value of the wrapper
			auto &entries = StructVector::GetEntries(vec);
			D_ASSERT(!entries.empty());
			for (idx_t i = 0; i < entries.size(); i++) {
				children[i].Build(entries[i], false);
			}
			if (children.size() == 1) {
				kind = ShreddedLayerKind::TYPED;
			} else if (children[TYPED_VALUE_INDEX].logical_type.id() == LogicalTypeId::STRUCT) {
				kind = ShreddedLayerKind::OBJECT_WITH_UNTYPED;
			} else {
				kind = ShreddedLayerKind::TYPED_WITH_UNTYPED;
			}
		} else {
			fields_built = children.empty();
		}
		break;
	}
	default:
		break;
	}
}

void ShreddedVariantIterator::BuildField(idx_t field_idx) const {
	D_ASSERT(source && source->GetType().InternalType() == PhysicalType::STRUCT);
	//! Every field of an object is a wrapper
	children[field_idx].Build(StructVector::GetEntries(*source)[field_idx]);
}

void ShreddedVariantIterator::BuildAllFields() const {
	for (idx_t field_idx = 0; field_idx < children.size(); field_idx++) {
		if (!children[field_idx].source) {
			BuildField(field_idx);
		}
	}
	fields_built = true;
}

void ShreddedVariantIterator::SortFields() const {
	sorted_fields.resize(field_names.size());
	for (idx_t i = 0; i < sorted_fields.size(); i++) {
		sorted_fields[i] = i;
	}
	std::sort(sorted_fields.begin(), sorted_fields.end(),
	          [&](idx_t a, idx_t b) { return field_names[a] < field_names[b]; });
}

//===--------------------------------------------------------------------===//
// UnshreddedVariantIterator
//===--------------------------------------------------------------------===//
UnshreddedVariantIterator::UnshreddedVariantIterator(const Vector &unshredded) : data(unshredded) {
}

bool UnshreddedVariantIterator::RowIsValid(idx_t row) const {
	return data[row].IsValid();
}

VariantLogicalType UnshreddedVariantIterator::GetTypeId(idx_t row, idx_t value_index) const {
	auto raw = data[row].GetChildValue<VALUES_INDEX>().GetChildValue(value_index).GetChildValue<TYPE_ID_INDEX>();
	return static_cast<VariantLogicalType>(raw.GetValueUnsafe());
}

uint32_t UnshreddedVariantIterator::GetByteOffset(idx_t row, idx_t value_index) const {
	return data[row]
	    .GetChildValue<VALUES_INDEX>()
	    .GetChildValue(value_index)
	    .GetChildValue<BYTE_OFFSET_INDEX>()
	    .GetValueUnsafe();
}

const string_t &UnshreddedVariantIterator::GetBlob(idx_t row) const {
	return data[row].GetChildValue<DATA_INDEX>().GetValueUnsafe();
}

//===--------------------------------------------------------------------===//
// Root / row validity
//===--------------------------------------------------------------------===//
VariantNode VariantIterator::Root(idx_t row) const {
	if (is_shredded) {
		//! The shredded component's top-level validity is the authoritative row validity (a SQL-NULL row
		//! has the whole shredded struct set to NULL). This must be checked separately because
		//! ResolveShredded only inspects the typed_value / untyped_value_index of a wrapper, never the
		//! wrapper's own struct validity.
		if (!shredded_format.IsValid(row)) {
			return VariantNode::MakeNull(*this);
		}
		auto root = VariantNode::ResolveShredded(*this, shredded_format, row, row);
		//! a root value is never "missing" - treat any such case as a SQL NULL
		return root.IsMissing() ? VariantNode::MakeNull(*this) : root;
	}
	if (!unshredded.RowIsValid(row)) {
		return VariantNode::MakeNull(*this);
	}
	//! The unshredded root value lives at values[0]
	return VariantNode::MakeUnshredded(*this, row, 0);
}

VariantTypedPath VariantIterator::ResolveTypedPath(const vector<VariantPathComponent> &path, idx_t count) const {
	VariantTypedPath result;
	if (!is_shredded || path.empty()) {
		return result;
	}
	result.typed_rows.Reset(count);
	//! A SQL NULL row is resolved from the root
	CombineShreddedValidity(result.typed_rows, shredded_format, count);
	bool aligned = true;
	reference<const ShreddedVariantIterator> layer(shredded_format);
	for (auto &component : path) {
		auto &object = layer.get();
		if (component.lookup_mode != VariantChildLookupMode::BY_KEY ||
		    object.logical_type.id() != LogicalTypeId::STRUCT || object.ChildCount() == 0) {
			return VariantTypedPath();
		}
		auto &typed_value = object.GetChild(TYPED_VALUE_INDEX);
		if (typed_value.logical_type.id() != LogicalTypeId::STRUCT) {
			return VariantTypedPath();
		}
		const string_t key(component.key.c_str(), NumericCast<uint32_t>(component.key.size()));
		const auto field = typed_value.FindField(key);
		if (!field.IsValid()) {
			return VariantTypedPath();
		}
		//! The fields of an object that is not typed in a row are in the unshredded component
		CombineShreddedValidity(result.typed_rows, typed_value, count);
		aligned = aligned && !object.unified.sel->IsSet() && !typed_value.unified.sel->IsSet();
		layer = typed_value.GetField(field.GetIndex());
	}
	auto &target = layer.get();
	result.target = target;
	result.aligned = aligned && (target.kind == ShreddedLayerKind::VALUE || !target.unified.sel->IsSet());
	return result;
}

VariantNode VariantIterator::GetTypedPathValue(const VariantTypedPath &path, idx_t row) const {
	D_ASSERT(path.IsTypedRow(row));
	//! Struct fields share the index of their parent, which is the row for the fields of the root
	return VariantNode::ResolveShredded(*this, *path.target, row, row);
}

bool VariantIterator::IsTypedPathMissing(const VariantTypedPath &path, idx_t row) const {
	D_ASSERT(path.IsTypedRow(row));
	//! Only a NULL typed_value with an untyped_value_index of 0 is missing, see ResolveShredded
	auto &target = *path.target;
	if (target.kind == ShreddedLayerKind::VALUE || target.kind == ShreddedLayerKind::TYPED ||
	    target.GetChild(TYPED_VALUE_INDEX).IsValid(row)) {
		return false;
	}
	uint32_t untyped_value_index;
	return TryGetUntypedValueIndex(target, row, untyped_value_index) && untyped_value_index == 0;
}

optional_ptr<const Vector> VariantIterator::GetTypedPathColumn(const VariantTypedPath &path, idx_t count) const {
	if (!path.target || !path.aligned) {
		return nullptr;
	}
	auto &target = *path.target;
	auto &typed_value = target.kind == ShreddedLayerKind::VALUE ? target : target.GetChild(TYPED_VALUE_INDEX);
	if (typed_value.logical_type.IsNested() ||
	    (!typed_value.has_fixed_type_id && typed_value.logical_type.id() != LogicalTypeId::BOOLEAN)) {
		return nullptr;
	}
	if (!typed_value.can_have_null && !path.typed_rows.IsMaskSet()) {
		return typed_value.GetVector();
	}
	const bool has_untyped = target.kind == ShreddedLayerKind::TYPED_WITH_UNTYPED;
	for (idx_t row = 0; row < count; row++) {
		const bool typed_row = path.typed_rows.RowIsValid(row);
		if (typed_value.IsValid(row)) {
			if (!typed_row) {
				//! The typed column is not NULL in a SQL NULL row
				return nullptr;
			}
			continue;
		}
		if (!typed_row) {
			if (shredded_format.IsValid(row)) {
				//! An object on the path is not typed in this row
				return nullptr;
			}
			continue;
		}
		//! A value that is not missing or a VARIANT null is in the unshredded component
		uint32_t untyped_value_index;
		if (has_untyped && TryGetUntypedValueIndex(target, row, untyped_value_index) && untyped_value_index != 0) {
			return nullptr;
		}
	}
	return typed_value.GetVector();
}

bool VariantIterator::RowIsValid(idx_t row) const {
	//! A VARIANT is never NULL at the root via a VARIANT_NULL value (that is reserved for nested values) -
	//! a root that resolves to NULL is a genuine SQL NULL. This matches the semantics of unshredding,
	//! where a shredded value whose typed leaf is NULL (with no unshredded leftover) becomes a SQL NULL.
	return !Root(row).IsNull();
}

//===--------------------------------------------------------------------===//
// VariantNode - factory helpers
//===--------------------------------------------------------------------===//
VariantNode VariantNode::MakeNull(const VariantIterator &state) {
	VariantNode result;
	result.state = &state;
	result.kind = Kind::NULL_VALUE;
	return result;
}

VariantNode VariantNode::MakeMissing(const VariantIterator &state) {
	VariantNode result;
	result.state = &state;
	result.kind = Kind::MISSING;
	return result;
}

VariantNode VariantNode::MakeShredded(const VariantIterator &state, const ShreddedVariantIterator &content, idx_t index,
                                      idx_t row, uint32_t overlay_value_index) {
	VariantNode result;
	result.state = &state;
	result.kind = Kind::SHREDDED;
	result.row = UnsafeNumericCast<uint32_t>(row);
	result.shredded_format = content;
	result.shredded_index = UnsafeNumericCast<uint32_t>(index);
	result.overlay_value_index = overlay_value_index;
	return result;
}

//===--------------------------------------------------------------------===//
// Shredded resolution
//===--------------------------------------------------------------------===//
VariantNode VariantNode::ResolveShredded(const VariantIterator &state, const ShreddedVariantIterator &node, idx_t index,
                                         idx_t row) {
	if (node.kind == ShreddedLayerKind::VALUE) {
		//! A flattened (fully-consistent) primitive - a NULL here represents a VARIANT_NULL value
		if (!node.IsValid(index)) {
			return MakeNull(state);
		}
		return MakeShredded(state, node, index, row, 0);
	}

	//! A "STRUCT(typed_value, [untyped_value_index])" wrapper
	auto &typed_value = node.GetChild(TYPED_VALUE_INDEX);

	if (typed_value.IsValid(index)) {
		//! The value is (at least partially) shredded. The untyped_value_index (overlay) is only relevant
		//! for OBJECTs (to merge leftover fields) - for primitives and ARRAYs we avoid reading it entirely,
		//! which is the hot path for fully-shredded values.
		if (node.kind != ShreddedLayerKind::OBJECT_WITH_UNTYPED) {
			return MakeShredded(state, typed_value, index, row, 0);
		}
		//! OBJECT: read the overlay - either NULL (fully shredded) or a 1-based index to the leftover object
		uint32_t overlay;
		if (!TryGetUntypedValueIndex(node, index, overlay)) {
			overlay = 0;
		}
		return MakeShredded(state, typed_value, index, row, overlay);
	}

	//! The typed value is absent - the value (if any) lives entirely in the unshredded component
	if (node.kind == ShreddedLayerKind::TYPED) {
		//! No unshredded value -> VARIANT_NULL
		return MakeNull(state);
	}
	uint32_t overlay_value_index;
	if (!TryGetUntypedValueIndex(node, index, overlay_value_index)) {
		//! NULL untyped value -> VARIANT_NULL
		return MakeNull(state);
	}
	if (overlay_value_index == 0) {
		//! 0 is reserved to indicate a missing value
		return MakeMissing(state);
	}
	//! The unshredded component stores 1-based value indices (0 == missing)
	return MakeUnshredded(state, row, overlay_value_index - 1);
}

//===--------------------------------------------------------------------===//
// Type resolution
//===--------------------------------------------------------------------===//
static VariantLogicalType ShreddedTypeId(const ShreddedVariantIterator &content, idx_t index) {
	if (!content.has_fixed_type_id) {
		// BOOLEAN is the only layer whose type_id depends on the value
		if (content.logical_type.id() == LogicalTypeId::BOOLEAN) {
			return content.unified.GetData<bool>()[content.unified.sel->get_index(index)]
			           ? VariantLogicalType::BOOL_TRUE
			           : VariantLogicalType::BOOL_FALSE;
		}
		throw NotImplementedException("Shredded VARIANT type '%s' is not supported by VariantNode",
		                              content.logical_type.ToString());
	}
	return content.type_id;
}

LogicalTypeId VariantNode::GetTypeId() const {
	return VariantTypeToLogicalTypeId(GetVariantType());
}

LogicalType VariantNode::GetType() const {
	auto type_id = GetTypeId();
	if (type_id == LogicalTypeId::DECIMAL) {
		auto properties = GetDecimalProperties();
		return LogicalType::DECIMAL(properties.width, properties.scale);
	}
	return VariantDefaultType(type_id);
}

bool VariantNode::GetBool() const {
	return GetVariantType() == VariantLogicalType::BOOL_TRUE;
}

VariantLogicalType VariantNode::GetVariantType() const {
	switch (kind) {
	case Kind::NULL_VALUE:
		return VariantLogicalType::VARIANT_NULL;
	case Kind::UNSHREDDED:
		return state->unshredded.GetTypeId(row, value_index);
	case Kind::SHREDDED:
		return ShreddedTypeId(*shredded_format, shredded_index);
	default:
		throw InternalException("VariantNode::GetTypeId called on a MISSING value");
	}
}

//===--------------------------------------------------------------------===//
// Primitive accessors
//===--------------------------------------------------------------------===//
const_data_ptr_t VariantNode::GetDataPointer() const {
	if (kind == Kind::UNSHREDDED) {
		auto &blob = state->unshredded.GetBlob(row);
		return const_data_ptr_cast(blob.GetData()) + state->unshredded.GetByteOffset(row, value_index);
	}
	D_ASSERT(kind == Kind::SHREDDED);
	auto &content = *shredded_format;
	return content.unified.data + content.unified.sel->get_index(shredded_index) * content.type_size;
}

string_t VariantNode::GetString() const {
	if (kind == Kind::UNSHREDDED) {
		return DecodeStringData(state->unshredded.GetBlob(row), state->unshredded.GetByteOffset(row, value_index));
	}
	D_ASSERT(kind == Kind::SHREDDED);
	auto &content = *shredded_format;
	return content.unified.GetData<string_t>()[content.unified.sel->get_index(shredded_index)];
}

string_t VariantNode::GetWideDecimal() const {
	if (kind == Kind::UNSHREDDED) {
		auto &blob = state->unshredded.GetBlob(row);
		auto decimal = DecodeDecimalData(blob, state->unshredded.GetByteOffset(row, value_index));
		D_ASSERT(decimal.GetPhysicalType() == PhysicalType::VARCHAR);
		auto data = const_data_ptr_cast(blob.GetData());
		return DecodeStringData(blob, NumericCast<uint32_t>(decimal.value_ptr - data));
	}
	D_ASSERT(kind == Kind::SHREDDED);
	return GetString();
}

VariantDecimalData VariantNode::GetDecimal() const {
	if (kind == Kind::UNSHREDDED) {
		return DecodeDecimalData(state->unshredded.GetBlob(row), state->unshredded.GetByteOffset(row, value_index));
	}
	D_ASSERT(kind == Kind::SHREDDED);
	auto &content = *shredded_format;
	auto &type = content.logical_type;
	auto width = DecimalType::GetWidth(type);
	auto scale = DecimalType::GetScale(type);
	auto value_ptr = content.unified.data + content.unified.sel->get_index(shredded_index) * content.type_size;
	return VariantDecimalData(width, scale, value_ptr);
}

//===--------------------------------------------------------------------===//
// Nested accessors
//===--------------------------------------------------------------------===//
VariantObjectIterator VariantNode::GetObjectChildren(VariantIterationOrder order) const {
	return VariantObjectIterator(*this, order);
}

VariantArrayIterator VariantNode::GetArrayChildren() const {
	return VariantArrayIterator(*this);
}

//===--------------------------------------------------------------------===//
// VariantArrayIterator
//===--------------------------------------------------------------------===//
VariantArrayIterator::VariantArrayIterator(const VariantNode &array)
    : state(*array.state), row(array.row), shredded(array.kind == VariantNode::Kind::SHREDDED) {
	if (!shredded) {
		auto &unshredded = state.get().unshredded;
		auto nested = DecodeNestedData(unshredded.GetBlob(row), unshredded.GetByteOffset(row, array.value_index));
		base = nested.children_idx;
		length = nested.child_count;
		return;
	}
	//! The array's elements live at flat positions (offset + i) in the list's child layer
	auto &content = *array.shredded_format;
	auto list_data = content.unified.GetData<list_entry_t>();
	auto &entry = list_data[content.unified.sel->get_index(array.shredded_index)];
	base = UnsafeNumericCast<uint32_t>(entry.offset);
	length = UnsafeNumericCast<uint32_t>(entry.length);
	element_node = content.GetChild(0);
}

VariantNode VariantArrayIterator::operator[](idx_t i) const {
	auto &state_ref = state.get();
	if (shredded) {
		return VariantNode::ResolveShredded(state_ref, *element_node, base + i, row);
	}
	return VariantNode::MakeUnshredded(state_ref, row, state_ref.unshredded.GetValuesIndex(row, base + i));
}

LogicalTypeId VariantArrayIterator::GetTypeId(idx_t i) const {
	auto &state_ref = state.get();
	if (shredded) {
		const auto element = (*this)[i];
		return element.IsNull() || element.IsMissing() ? LogicalTypeId::SQLNULL : element.GetTypeId();
	}
	auto &unshredded = state_ref.unshredded;
	return VariantTypeToLogicalTypeId(unshredded.GetTypeId(row, unshredded.GetValuesIndex(row, base + i)));
}

//===--------------------------------------------------------------------===//
// VariantObjectIterator
//===--------------------------------------------------------------------===//
VariantObjectIterator::VariantObjectIterator(const VariantNode &object, VariantIterationOrder order)
    : state(*object.state), row(object.row), order(order) {
	auto &unshredded = state.get().unshredded;
	const bool shredded = object.kind == VariantNode::Kind::SHREDDED;
	if (!shredded) {
		auto nested = DecodeNestedData(unshredded.GetBlob(row), unshredded.GetByteOffset(row, object.value_index));
		untyped_base = nested.children_idx;
		raw_count = nested.child_count;
	} else {
		//! Shredded object: the typed struct fields, followed by the leftover (overlay) object's fields
		content = object.shredded_format;
		shredded_index = object.shredded_index;
		content->BuildFields();
		typed_field_count = UnsafeNumericCast<uint32_t>(content->ChildCount());
		raw_count = typed_field_count;
		if (object.overlay_value_index != 0) {
			auto overlay_value_index = object.overlay_value_index - 1;
			auto nested = DecodeNestedData(unshredded.GetBlob(row), unshredded.GetByteOffset(row, overlay_value_index));
			untyped_base = nested.children_idx;
			raw_count += nested.child_count;
		}
	}

	if (order != VariantIterationOrder::LEXICOGRAPHIC) {
		return;
	}

	//! Materialize all (non-missing) entries sorted by key up-front
	const auto key_less = [](const VariantObjectEntry &a, const VariantObjectEntry &b) {
		return a.key < b.key;
	};
	ordered_entries.reserve(raw_count);
	idx_t untyped_from = 0;
	if (shredded) {
		//! The typed fields are sorted once per vector, so only the leftover fields are sorted per object
		for (const auto field : content->GetSortedFields()) {
			auto entry = RawEntry(field);
			if (!entry.value.IsMissing()) {
				ordered_entries.push_back(entry);
			}
		}
		untyped_from = ordered_entries.size();
	}
	for (idx_t raw_pos = typed_field_count; raw_pos < raw_count; raw_pos++) {
		ordered_entries.push_back(RawEntry(raw_pos));
	}
	const auto untyped = ordered_entries.begin() + NumericCast<int64_t>(untyped_from);
	if (untyped == ordered_entries.end()) {
		return;
	}
	std::sort(untyped, ordered_entries.end(), key_less);
	if (untyped != ordered_entries.begin()) {
		std::inplace_merge(ordered_entries.begin(), untyped, ordered_entries.end(), key_less);
	}
}

VariantObjectEntry VariantObjectIterator::RawEntry(idx_t raw_pos) const {
	//! Branches once: composing RawKey and RawValue costs more instructions
	if (IsTypedField(raw_pos)) {
		return VariantObjectEntry {content->field_names[raw_pos], TypedFieldValue(raw_pos)};
	}
	auto &state_ref = state.get();
	auto &unshredded = state_ref.unshredded;
	const auto child_idx = UntypedChildIndex(raw_pos);
	return VariantObjectEntry {unshredded.GetKey(row, unshredded.GetKeysIndex(row, child_idx)),
	                           VariantNode::MakeUnshredded(state_ref, row, unshredded.GetValuesIndex(row, child_idx))};
}

void VariantObjectIterator::Iterator::Load() {
	if (parent.order == VariantIterationOrder::LEXICOGRAPHIC) {
		//! Iterate the pre-sorted entries (missing fields were already filtered out)
		if (pos < parent.ordered_entries.size()) {
			current = parent.ordered_entries[pos];
		}
		return;
	}
	//! INTERNAL order: lazily materialize, skipping missing entries (only shredded typed fields can be
	//! "missing", i.e. absent for this row)
	while (pos < parent.raw_count) {
		current = parent.RawEntry(pos);
		if (!current.value.IsMissing()) {
			return;
		}
		++pos;
	}
}

} // namespace duckdb

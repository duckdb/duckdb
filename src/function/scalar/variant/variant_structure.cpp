#include "duckdb/function/variant/variant_structure.hpp"

#include "duckdb/common/array.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/variant/variant_builder.hpp"
#include "duckdb/function/scalar/variant_functions.hpp"

#include <algorithm>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Numeric domains
//===--------------------------------------------------------------------===//
namespace {

template <class T>
void Widen(T &current, T value) {
	current = MaxValue(current, value);
}

//! The number of decimal digits of the largest magnitude of a signed integer type
uint32_t SignedDigits(idx_t bits) {
	switch (bits) {
	case 0:
		return 0;
	case 8:
		return 3;
	case 16:
		return 5;
	case 32:
		return 10;
	case 64:
		return 19;
	default:
		return 39;
	}
}

//! The number of decimal digits of the largest magnitude of an unsigned integer type
uint32_t UnsignedDigits(idx_t bits) {
	return bits == 64 ? 20 : SignedDigits(bits);
}

VariantLogicalType SignedType(idx_t bits) {
	switch (bits) {
	case 8:
		return VariantLogicalType::INT8;
	case 16:
		return VariantLogicalType::INT16;
	case 32:
		return VariantLogicalType::INT32;
	case 64:
		return VariantLogicalType::INT64;
	default:
		D_ASSERT(bits == 128);
		return VariantLogicalType::INT128;
	}
}

VariantLogicalType UnsignedType(idx_t bits) {
	switch (bits) {
	case 8:
		return VariantLogicalType::UINT8;
	case 16:
		return VariantLogicalType::UINT16;
	case 32:
		return VariantLogicalType::UINT32;
	case 64:
		return VariantLogicalType::UINT64;
	default:
		D_ASSERT(bits == 128);
		return VariantLogicalType::UINT128;
	}
}

} // namespace

bool VariantNumericDomain::TryAdd(VariantLogicalType type, const VariantNode &value) {
	if (type != VariantLogicalType::DECIMAL) {
		return TryAddType(type);
	}
	const auto properties = value.GetDecimalProperties();
	D_ASSERT(properties.scale <= properties.width);
	has_decimal = true;
	Widen(decimal_digits, properties.width - properties.scale);
	Widen(decimal_scale, properties.scale);
	return true;
}

bool VariantNumericDomain::TryAddType(VariantLogicalType type) {
	switch (type) {
	case VariantLogicalType::INT8:
		Widen<uint8_t>(signed_bits, 8);
		return true;
	case VariantLogicalType::INT16:
		Widen<uint8_t>(signed_bits, 16);
		return true;
	case VariantLogicalType::INT32:
		Widen<uint8_t>(signed_bits, 32);
		return true;
	case VariantLogicalType::INT64:
		Widen<uint8_t>(signed_bits, 64);
		return true;
	case VariantLogicalType::INT128:
		Widen<uint8_t>(signed_bits, 128);
		return true;
	case VariantLogicalType::UINT8:
		Widen<uint8_t>(unsigned_bits, 8);
		return true;
	case VariantLogicalType::UINT16:
		Widen<uint8_t>(unsigned_bits, 16);
		return true;
	case VariantLogicalType::UINT32:
		Widen<uint8_t>(unsigned_bits, 32);
		return true;
	case VariantLogicalType::UINT64:
		Widen<uint8_t>(unsigned_bits, 64);
		return true;
	case VariantLogicalType::UINT128:
		Widen<uint8_t>(unsigned_bits, 128);
		return true;
	case VariantLogicalType::FLOAT:
		has_float = true;
		return true;
	case VariantLogicalType::DOUBLE:
		has_double = true;
		return true;
	default:
		return false;
	}
}

void VariantNumericDomain::Merge(const VariantNumericDomain &other) {
	Widen(signed_bits, other.signed_bits);
	Widen(unsigned_bits, other.unsigned_bits);
	Widen(decimal_digits, other.decimal_digits);
	Widen(decimal_scale, other.decimal_scale);
	has_decimal = has_decimal || other.has_decimal;
	has_float = has_float || other.has_float;
	has_double = has_double || other.has_double;
}

bool VariantNumericDomain::TryGetType(VariantLogicalType &type, uint32_t &width, uint32_t &scale) const {
	if (has_float || has_double) {
		// floating point types represent integers exactly up to 2^24 (FLOAT) and 2^53 (DOUBLE), but no fractions
		if (decimal_scale > 0) {
			return false;
		}
		if (!has_double && signed_bits <= 16 && unsigned_bits <= 16 && decimal_digits <= 7) {
			type = VariantLogicalType::FLOAT;
			return true;
		}
		if (signed_bits <= 32 && unsigned_bits <= 32 && decimal_digits <= 15) {
			type = VariantLogicalType::DOUBLE;
			return true;
		}
		return false;
	}
	const auto integer_digits = MaxValue(SignedDigits(signed_bits), UnsignedDigits(unsigned_bits));
	if (has_decimal) {
		const auto decimal_width = idx_t(MaxValue(decimal_digits, integer_digits)) + decimal_scale;
		if (decimal_width > NumericLimits<uint32_t>::Maximum()) {
			return false;
		}
		type = VariantLogicalType::DECIMAL;
		width = NumericCast<uint32_t>(decimal_width);
		scale = decimal_scale;
		return true;
	}
	if (signed_bits == 0) {
		D_ASSERT(unsigned_bits > 0);
		type = UnsignedType(unsigned_bits);
		return true;
	}
	// a signed type has to be twice as wide as an unsigned type to hold all of its values
	const auto bits = MaxValue<idx_t>(signed_bits, 2 * idx_t(unsigned_bits));
	if (bits > 128) {
		// a UINT128 and a signed integer, which only a DECIMAL holds
		type = VariantLogicalType::DECIMAL;
		width = integer_digits;
		scale = 0;
		return true;
	}
	type = SignedType(bits);
	return true;
}

//===--------------------------------------------------------------------===//
// Structure nodes
//===--------------------------------------------------------------------===//
namespace {

//! Fields are inserted in place, keeping them sorted, while the inserts moved at most this many fields per field
constexpr idx_t MAX_MOVES_PER_FIELD = 8;

} // namespace

void VariantStructure::StructureNode::Reset() {
	kind = VariantStructureKind::NULL_VALUE;
	type = VariantLogicalType::VARIANT_NULL;
	numeric = VariantNumericDomain();
	ResetChildren();
}

void VariantStructure::StructureNode::ResetChildren() {
	array_child = optional_idx();
	object_children.clear();
	fields_sorted = true;
	moved_fields = 0;
	if (field_map) {
		field_map->clear();
	}
}

void VariantStructure::StructureNode::MarkIncompatible() {
	kind = VariantStructureKind::INCOMPATIBLE;
	ResetChildren();
}

bool VariantStructure::StructureNode::MergeContainer(VariantStructureKind kind_p) {
	if (kind == VariantStructureKind::NULL_VALUE) {
		kind = kind_p;
		return true;
	}
	if (kind == kind_p) {
		return true;
	}
	MarkIncompatible();
	return false;
}

void VariantStructure::StructureNode::MergePrimitive(VariantLogicalType type_p, const VariantNode &value) {
	// one type is kept as is, numeric domains are only merged once different numeric types (or DECIMALs) meet
	if (kind == VariantStructureKind::NULL_VALUE && type_p != VariantLogicalType::DECIMAL) {
		kind = VariantStructureKind::PRIMITIVE;
		type = type_p;
		return;
	}
	if (kind == VariantStructureKind::PRIMITIVE && type == type_p) {
		return;
	}
	VariantNumericDomain domain;
	if (!domain.TryAdd(type_p, value)) {
		MarkIncompatible();
		return;
	}
	if (kind == VariantStructureKind::PRIMITIVE) {
		// a PRIMITIVE is never a DECIMAL, so its domain does not depend on its values
		if (!numeric.TryAddType(type)) {
			MarkIncompatible();
			return;
		}
		kind = VariantStructureKind::NUMERIC;
	} else if (kind == VariantStructureKind::NULL_VALUE) {
		kind = VariantStructureKind::NUMERIC;
	} else if (kind != VariantStructureKind::NUMERIC) {
		MarkIncompatible();
		return;
	}
	numeric.Merge(domain);
}

bool VariantStructure::StructureNode::FindField(const string_t &key, idx_t cursor, idx_t &pos) const {
	// the fields of an object are usually merged in the order they were added in
	if (cursor < object_children.size() && object_children[cursor].key == key) {
		pos = cursor;
		return true;
	}
	if (!fields_sorted) {
		const auto entry = field_map->find(key);
		pos = entry == field_map->end() ? object_children.size() : entry->second;
		return entry != field_map->end();
	}
	if ((cursor == object_children.size() || key < object_children[cursor].key) &&
	    (cursor == 0 || object_children[cursor - 1].key < key)) {
		pos = cursor;
		return false;
	}
	const auto entry = std::lower_bound(object_children.begin(), object_children.end(), key,
	                                    [](const StructureChild &child, const string_t &k) { return child.key < k; });
	pos = NumericCast<idx_t>(entry - object_children.begin());
	return entry != object_children.end() && entry->key == key;
}

idx_t VariantStructure::StructureNode::AddField(const string_t &key, idx_t node_idx, idx_t pos) {
	const auto moves = object_children.size() - pos;
	if (fields_sorted && moved_fields + moves <= MAX_MOVES_PER_FIELD * (object_children.size() + 1)) {
		moved_fields += moves;
		object_children.insert(object_children.begin() + NumericCast<int64_t>(pos), StructureChild {key, node_idx});
		return pos;
	}
	// appending keeps the cost of adding a field constant, the fields are sorted again when emitted
	if (fields_sorted) {
		if (!field_map) {
			field_map = make_uniq<string_map_t<idx_t>>();
		}
		for (idx_t i = 0; i < object_children.size(); i++) {
			field_map->emplace(object_children[i].key, i);
		}
		fields_sorted = false;
	}
	pos = object_children.size();
	object_children.push_back(StructureChild {key, node_idx});
	field_map->emplace(key, pos);
	return pos;
}

void VariantStructure::StructureNode::SortFields() {
	if (fields_sorted) {
		return;
	}
	std::sort(object_children.begin(), object_children.end(),
	          [](const StructureChild &a, const StructureChild &b) { return a.key < b.key; });
	field_map->clear();
	fields_sorted = true;
	moved_fields = 0;
}

void VariantStructure::MergeFrame::Initialize(const VariantNode &value, idx_t node_idx_p) {
	node_idx = node_idx_p;
	child_idx = 0;
	cursor = 0;
	object_children.clear();
	if (value.GetTypeId() == VariantLogicalType::OBJECT) {
		array_children.reset();
		for (const auto &entry : value.GetObjectChildren()) {
			object_children.push_back(entry);
		}
	} else {
		array_children.emplace(value.GetArrayChildren());
	}
}

//===--------------------------------------------------------------------===//
// Type names
//===--------------------------------------------------------------------===//
namespace {

const string_t &GetTypeName(VariantLogicalType type) {
	static const auto names = [] {
		array<string_t, static_cast<idx_t>(VariantLogicalType::ENUM_SIZE)> result;
		for (idx_t i = 0; i < result.size(); i++) {
			result[i] = string_t(EnumUtil::ToChars(static_cast<VariantLogicalType>(i)));
		}
		result[static_cast<idx_t>(VariantLogicalType::BOOL_TRUE)] = string_t("BOOLEAN");
		return result;
	}();
	return names[static_cast<idx_t>(type)];
}

const string_t &NullTypeName() {
	static const string_t name("NULL");
	return name;
}

const string_t &VariantTypeName() {
	static const string_t name("VARIANT");
	return name;
}

void AppendDigits(char *buffer, idx_t &length, uint32_t value) {
	char digits[10];
	idx_t count = 0;
	do {
		digits[count++] = static_cast<char>('0' + value % 10);
		value /= 10;
	} while (value > 0);
	while (count > 0) {
		buffer[length++] = digits[--count];
	}
}

void EmitDecimalTypeName(VariantBuilder &builder, uint32_t width, uint32_t scale) {
	static constexpr char PREFIX[] = "DECIMAL(";
	char buffer[sizeof("DECIMAL(4294967295,4294967295)")];
	idx_t length = sizeof(PREFIX) - 1;
	memcpy(buffer, PREFIX, length);
	AppendDigits(buffer, length, width);
	buffer[length++] = ',';
	AppendDigits(buffer, length, scale);
	buffer[length++] = ')';
	builder.EmitString(string_t(buffer, NumericCast<uint32_t>(length)));
}

} // namespace

//===--------------------------------------------------------------------===//
// Merging
//===--------------------------------------------------------------------===//
void VariantStructure::Reset() {
	node_count = 0;
	merge_depth = 0;
}

idx_t VariantStructure::CreateNode() {
	if (node_count == nodes.size()) {
		nodes.emplace_back();
	}
	nodes[node_count].Reset();
	return node_count++;
}

idx_t VariantStructure::GetOrCreateRoot() {
	if (IsEmpty()) {
		return CreateNode();
	}
	return 0;
}

idx_t VariantStructure::GetOrCreateArrayChild(idx_t node_idx) {
	// all elements share one structure node, which is "NULL" for an empty array
	if (!Node(node_idx).array_child.IsValid()) {
		const auto child_idx = CreateNode();
		Node(node_idx).array_child = child_idx;
	}
	return Node(node_idx).array_child.GetIndex();
}

idx_t VariantStructure::GetOrCreateField(MergeFrame &frame, const string_t &key) {
	idx_t pos;
	if (Node(frame.node_idx).FindField(key, frame.cursor, pos)) {
		frame.cursor = pos + 1;
		return Node(frame.node_idx).object_children[pos].node_idx;
	}
	const auto child_idx = CreateNode();
	frame.cursor = Node(frame.node_idx).AddField(key, child_idx, pos) + 1;
	return child_idx;
}

void VariantStructure::PushMergeFrame(const VariantNode &value, idx_t node_idx) {
	if (merge_depth == merge_stack.size()) {
		merge_stack.emplace_back();
	}
	merge_stack[merge_depth++].Initialize(value, node_idx);
}

//! Merges 'value' into the structure node, returns whether 'value' is a container that must be traversed
bool VariantStructure::MergeValue(idx_t node_idx, const VariantNode &value) {
	auto &node = Node(node_idx);
	if (node.kind == VariantStructureKind::INCOMPATIBLE || value.IsNull() || value.IsMissing()) {
		return false;
	}
	const auto type = value.GetTypeId();
	switch (type) {
	case VariantLogicalType::VARIANT_NULL:
		return false;
	case VariantLogicalType::OBJECT:
		return node.MergeContainer(VariantStructureKind::OBJECT);
	case VariantLogicalType::ARRAY:
		if (!node.MergeContainer(VariantStructureKind::ARRAY)) {
			return false;
		}
		GetOrCreateArrayChild(node_idx);
		return true;
	case VariantLogicalType::BOOL_FALSE:
		node.MergePrimitive(VariantLogicalType::BOOL_TRUE, value);
		return false;
	default:
		node.MergePrimitive(type, value);
		return false;
	}
}

//! Merges the children of the frame until one is found that must be traversed
bool VariantStructure::NextChild(MergeFrame &frame, VariantNode &child_value, idx_t &child_idx) {
	if (frame.array_children) {
		child_idx = Node(frame.node_idx).array_child.GetIndex();
		while (frame.child_idx < frame.array_children->size()) {
			if (Node(child_idx).kind == VariantStructureKind::INCOMPATIBLE) {
				return false;
			}
			child_value = (*frame.array_children)[frame.child_idx++];
			if (MergeValue(child_idx, child_value)) {
				return true;
			}
		}
		return false;
	}
	while (frame.child_idx < frame.object_children.size()) {
		const auto &entry = frame.object_children[frame.child_idx++];
		child_idx = GetOrCreateField(frame, entry.key);
		child_value = entry.value;
		if (MergeValue(child_idx, child_value)) {
			return true;
		}
	}
	return false;
}

void VariantStructure::Merge(const VariantNode &value) {
	merge_depth = 0;
	const auto root_idx = GetOrCreateRoot();
	if (MergeValue(root_idx, value)) {
		PushMergeFrame(value, root_idx);
	}
	while (merge_depth > 0) {
		VariantNode child_value;
		idx_t child_idx = 0;
		if (!NextChild(TopMergeFrame(), child_value, child_idx)) {
			PopMergeFrame();
			continue;
		}
		PushMergeFrame(child_value, child_idx);
	}
}

//===--------------------------------------------------------------------===//
// Emitting
//===--------------------------------------------------------------------===//
void VariantStructure::Emit(VariantBuilder &builder) {
	D_ASSERT(!IsEmpty());
	emit_stack.clear();
	EmitNode(0, builder);
	while (!emit_stack.empty()) {
		auto &frame = emit_stack.back();
		const auto &node = Node(frame.node_idx);
		const auto child_count = frame.is_array ? 1 : node.object_children.size();
		if (frame.child_idx >= child_count) {
			emit_stack.pop_back();
			continue;
		}
		const auto block = frame.block;
		const auto i = frame.child_idx++;
		idx_t child_idx;
		if (frame.is_array) {
			child_idx = node.array_child.GetIndex();
			builder.AssignArrayChild(block, i);
		} else {
			const auto &child = node.object_children[i];
			child_idx = child.node_idx;
			builder.AssignObjectChild(block, i, child.key);
		}
		// may push a frame, invalidating 'frame'
		EmitNode(child_idx, builder);
	}
}

void VariantStructure::EmitNode(idx_t node_idx, VariantBuilder &builder) {
	auto &node = Node(node_idx);
	switch (node.kind) {
	case VariantStructureKind::NULL_VALUE:
		builder.EmitString(NullTypeName());
		return;
	case VariantStructureKind::PRIMITIVE:
		builder.EmitString(GetTypeName(node.type));
		return;
	case VariantStructureKind::NUMERIC: {
		VariantLogicalType type;
		uint32_t width = 0;
		uint32_t scale = 0;
		if (!node.numeric.TryGetType(type, width, scale)) {
			builder.EmitString(VariantTypeName());
		} else if (type == VariantLogicalType::DECIMAL) {
			EmitDecimalTypeName(builder, width, scale);
		} else {
			builder.EmitString(GetTypeName(type));
		}
		return;
	}
	case VariantStructureKind::INCOMPATIBLE:
		builder.EmitString(VariantTypeName());
		return;
	case VariantStructureKind::OBJECT: {
		if (node.object_children.empty()) {
			builder.EmitString(VariantTypeName());
			return;
		}
		node.SortFields();
		const auto block = builder.BeginContainer(VariantLogicalType::OBJECT, node.object_children.size());
		emit_stack.push_back(EmitFrame {block.GetIndex(), 0, node_idx, false});
		return;
	}
	case VariantStructureKind::ARRAY: {
		const auto block = builder.BeginContainer(VariantLogicalType::ARRAY, 1);
		emit_stack.push_back(EmitFrame {block.GetIndex(), 0, node_idx, true});
		return;
	}
	}
}

//===--------------------------------------------------------------------===//
// variant_structure
//===--------------------------------------------------------------------===//
namespace {

class VariantStructureSource {
public:
	explicit VariantStructureSource(const Vector &input) : variants(input) {
	}

	//! Returns whether the row is a SQL NULL
	bool Emit(idx_t row, VariantBuilder &builder) {
		const auto root = variants[row];
		if (root.IsNull() || root.GetTypeId() == VariantLogicalType::VARIANT_NULL) {
			return true;
		}
		structure.Reset();
		structure.Merge(root);
		structure.Emit(builder);
		return false;
	}

private:
	const VectorIterator<VectorVariantType> variants;
	VariantStructure structure;
};

void VariantStructureFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	D_ASSERT(input.ColumnCount() == 1);
	VariantStructureSource source(input.data[0]);
	BuildVariant(source, input.size(), result);
}

} // namespace

ScalarFunction VariantStructureFun::GetFunction() {
	ScalarFunction function("variant_structure", {}, LogicalType::VARIANT(), VariantStructureFunction);
	function.GetSignature().AddParameter("input_variant", LogicalType::VARIANT());
	return function;
}

} // namespace duckdb

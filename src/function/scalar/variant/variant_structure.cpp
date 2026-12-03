#include "duckdb/common/array.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string_map_set.hpp"
#include "duckdb/common/types/variant/variant_builder.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/function/scalar/variant_functions.hpp"

#include <algorithm>

namespace duckdb {

namespace {
//! The union of the domains of the numeric types merged at one position of a structure
struct VariantNumericDomain {
	//! The widest signed and unsigned integer types, in bits (0 if there are none)
	uint8_t signed_bits = 0;
	uint8_t unsigned_bits = 0;
	//! The widest integral part (width - scale) and scale of the DECIMALs
	uint32_t decimal_digits = 0;
	uint32_t decimal_scale = 0;
	bool has_decimal = false;
	bool has_float = false;
	bool has_double = false;

	//! Adds the domain of a numeric type other than DECIMAL, returns false if the type is not one
	bool TryAddType(LogicalTypeId type);
	void AddDecimal(uint32_t width, uint32_t scale);
	void Merge(const VariantNumericDomain &other);
	//! Gets the narrowest type that represents the domain exactly, returns false if there is none
	bool TryGetType(LogicalTypeId &type, uint32_t &width, uint32_t &scale) const;
};

//! The kind of a position in a VariantStructure
enum class VariantStructureKind : uint8_t { NULL_VALUE, PRIMITIVE, NUMERIC, OBJECT, ARRAY, INCOMPATIBLE };

//! Accumulates the structure of VARIANT values, as returned by variant_structure.
//! Merging is commutative and associative, so the result does not depend on the order of the merged values. Both
//! merging and emitting use an explicit stack, so the nesting depth is not bounded by the thread stack.
class VariantStructure {
public:
	//! Clears the structure, keeping its allocations
	void Reset();
	//! Whether nothing has been merged since the last reset
	bool IsEmpty() const {
		return node_count == 0;
	}
	//! Merges the structure of 'value', its object keys must outlive the structure
	void Merge(const VariantNode &value);
	//! Emits the structure as a VARIANT value, the structure must not be empty
	void Emit(VariantBuilder &builder);

private:
	//! A field of an OBJECT structure node
	struct StructureChild {
		string_t key;
		idx_t node_idx;
	};

	//! A structure node represents a subtree of the structure
	struct StructureNode {
	public:
		VariantStructureKind kind = VariantStructureKind::NULL_VALUE;
		//! PRIMITIVE: the type (never DECIMAL)
		LogicalTypeId type = LogicalTypeId::SQLNULL;
		//! NUMERIC: the union of the merged numeric domains
		VariantNumericDomain numeric;
		//! ARRAY: the structure shared by all elements
		optional_idx array_child;
		//! OBJECT: the structure of each field
		vector<StructureChild> object_children;

	public:
		void Reset();
		//! Returns whether the children of the container must be merged
		bool MergeContainer(VariantStructureKind kind_p);
		//! Merges a non-container type other than DECIMAL, numeric types are widened to one that holds all values
		void MergePrimitive(LogicalTypeId type_p);
		void MergeDecimal(uint32_t width, uint32_t scale);
		//! Returns whether the field exists, 'pos' is set to its position or to where it must be added
		bool FindField(const string_t &key, idx_t cursor, idx_t &pos) const;
		//! Adds a field at the position found by FindField, returns its final position
		idx_t AddField(const string_t &key, idx_t node_idx, idx_t pos);
		void SortFields();

	private:
		void MergeNumeric(const VariantNumericDomain &domain);
		void MarkIncompatible();
		void ResetChildren();

	private:
		//! Whether 'object_children' is sorted by key, otherwise 'field_map' indexes it
		bool fields_sorted = true;
		//! The number of fields moved by inserting fields in place
		idx_t moved_fields = 0;
		//! Maps a key to its position in 'object_children', kept across resets to reuse its allocation
		unique_ptr<string_map_t<idx_t>> field_map;
	};

	//! Tracks one input container (OBJECT or ARRAY) whose children are merged into a structure node
	struct MergeFrame {
		void Initialize(const VariantNode &value, idx_t node_idx_p);

		idx_t node_idx = 0;
		idx_t child_idx = 0;
		//! OBJECT: the position in the children of the structure node after the last merged key
		idx_t cursor = 0;
		vector<VariantObjectEntry> object_children;
		optional<VariantArrayIterator> array_children;
	};
	//! Tracks one output container whose children are being emitted
	struct EmitFrame {
		idx_t block;
		idx_t child_idx;
		idx_t node_idx;
		bool is_array;
	};

private:
	//! The returned reference is invalidated by CreateNode
	StructureNode &Node(idx_t node_idx) {
		D_ASSERT(node_idx < node_count);
		return nodes[node_idx];
	}
	//! May reallocate 'nodes', invalidating references into it
	idx_t CreateNode();
	idx_t GetOrCreateRoot();
	idx_t GetOrCreateArrayChild(idx_t node_idx);
	//! Returns the structure node of 'key' in the object node of the frame
	idx_t GetOrCreateField(MergeFrame &frame, const string_t &key);
	MergeFrame &TopMergeFrame() {
		D_ASSERT(merge_depth > 0);
		return merge_stack[merge_depth - 1];
	}
	void PushMergeFrame(const VariantNode &value, idx_t node_idx);
	void PopMergeFrame() {
		D_ASSERT(merge_depth > 0);
		merge_depth--;
	}
	bool MergeValue(idx_t node_idx, const VariantNode &value);
	//! Merges a value of a known type, 'value' is only read for containers and DECIMALs
	bool MergeValue(idx_t node_idx, LogicalTypeId type, const VariantNode &value);
	bool NextChild(MergeFrame &frame, VariantNode &child_value, idx_t &child_idx);
	void EmitNode(idx_t node_idx, VariantBuilder &builder);

private:
	//! The nodes [0, node_count) hold the structure, the root is node 0
	vector<StructureNode> nodes;
	idx_t node_count = 0;
	//! The frames [0, merge_depth) are the containers being traversed
	vector<MergeFrame> merge_stack;
	idx_t merge_depth = 0;
	vector<EmitFrame> emit_stack;
};

} // namespace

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

LogicalTypeId SignedType(idx_t bits) {
	switch (bits) {
	case 8:
		return LogicalTypeId::TINYINT;
	case 16:
		return LogicalTypeId::SMALLINT;
	case 32:
		return LogicalTypeId::INTEGER;
	case 64:
		return LogicalTypeId::BIGINT;
	default:
		D_ASSERT(bits == 128);
		return LogicalTypeId::HUGEINT;
	}
}

LogicalTypeId UnsignedType(idx_t bits) {
	switch (bits) {
	case 8:
		return LogicalTypeId::UTINYINT;
	case 16:
		return LogicalTypeId::USMALLINT;
	case 32:
		return LogicalTypeId::UINTEGER;
	case 64:
		return LogicalTypeId::UBIGINT;
	default:
		D_ASSERT(bits == 128);
		return LogicalTypeId::UHUGEINT;
	}
}

} // namespace

void VariantNumericDomain::AddDecimal(uint32_t width, uint32_t scale) {
	D_ASSERT(scale <= width);
	has_decimal = true;
	Widen(decimal_digits, width - scale);
	Widen(decimal_scale, scale);
}

bool VariantNumericDomain::TryAddType(LogicalTypeId type) {
	switch (type) {
	case LogicalTypeId::TINYINT:
		Widen<uint8_t>(signed_bits, 8);
		return true;
	case LogicalTypeId::SMALLINT:
		Widen<uint8_t>(signed_bits, 16);
		return true;
	case LogicalTypeId::INTEGER:
		Widen<uint8_t>(signed_bits, 32);
		return true;
	case LogicalTypeId::BIGINT:
		Widen<uint8_t>(signed_bits, 64);
		return true;
	case LogicalTypeId::HUGEINT:
		Widen<uint8_t>(signed_bits, 128);
		return true;
	case LogicalTypeId::UTINYINT:
		Widen<uint8_t>(unsigned_bits, 8);
		return true;
	case LogicalTypeId::USMALLINT:
		Widen<uint8_t>(unsigned_bits, 16);
		return true;
	case LogicalTypeId::UINTEGER:
		Widen<uint8_t>(unsigned_bits, 32);
		return true;
	case LogicalTypeId::UBIGINT:
		Widen<uint8_t>(unsigned_bits, 64);
		return true;
	case LogicalTypeId::UHUGEINT:
		Widen<uint8_t>(unsigned_bits, 128);
		return true;
	case LogicalTypeId::FLOAT:
		has_float = true;
		return true;
	case LogicalTypeId::DOUBLE:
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

bool VariantNumericDomain::TryGetType(LogicalTypeId &type, uint32_t &width, uint32_t &scale) const {
	if (has_float || has_double) {
		// floating point types represent integers exactly up to 2^24 (FLOAT) and 2^53 (DOUBLE), but no fractions
		if (decimal_scale > 0) {
			return false;
		}
		if (!has_double && signed_bits <= 16 && unsigned_bits <= 16 && decimal_digits <= 7) {
			type = LogicalTypeId::FLOAT;
			return true;
		}
		if (signed_bits <= 32 && unsigned_bits <= 32 && decimal_digits <= 15) {
			type = LogicalTypeId::DOUBLE;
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
		type = LogicalTypeId::DECIMAL;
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
		type = LogicalTypeId::DECIMAL;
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
constexpr idx_t MAX_MOVES_PER_FIELD = 256;

} // namespace

void VariantStructure::StructureNode::Reset() {
	kind = VariantStructureKind::NULL_VALUE;
	type = LogicalTypeId::SQLNULL;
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

void VariantStructure::StructureNode::MergePrimitive(LogicalTypeId type_p) {
	D_ASSERT(type_p != LogicalTypeId::DECIMAL);
	// one type is kept as is, numeric domains are only merged once different numeric types (or DECIMALs) meet
	if (kind == VariantStructureKind::NULL_VALUE) {
		kind = VariantStructureKind::PRIMITIVE;
		type = type_p;
		return;
	}
	if (kind == VariantStructureKind::PRIMITIVE && type == type_p) {
		return;
	}
	VariantNumericDomain domain;
	if (!domain.TryAddType(type_p)) {
		MarkIncompatible();
		return;
	}
	MergeNumeric(domain);
}

void VariantStructure::StructureNode::MergeDecimal(uint32_t width, uint32_t scale) {
	VariantNumericDomain domain;
	domain.AddDecimal(width, scale);
	MergeNumeric(domain);
}

void VariantStructure::StructureNode::MergeNumeric(const VariantNumericDomain &domain) {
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
	if (value.GetTypeId() == LogicalTypeId::STRUCT) {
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

//! The name of the VARIANT encoding of a type, as returned by variant_typeof
const string_t &GetTypeName(LogicalTypeId type) {
	static const auto names = [] {
		array<string_t, static_cast<idx_t>(NumericLimits<uint8_t>::Maximum()) + 1> result;
		for (idx_t i = 0; i < result.size(); i++) {
			VariantLogicalType variant_type;
			if (TryVariantTypeFromLogicalTypeId(static_cast<LogicalTypeId>(i), variant_type)) {
				result[i] = string_t(EnumUtil::ToChars(variant_type));
			}
		}
		result[static_cast<idx_t>(LogicalTypeId::BOOLEAN)] = string_t("BOOLEAN");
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
	if (value.IsNull() || value.IsMissing()) {
		return false;
	}
	return MergeValue(node_idx, value.GetTypeId(), value);
}

bool VariantStructure::MergeValue(idx_t node_idx, LogicalTypeId type, const VariantNode &value) {
	auto &node = Node(node_idx);
	if (node.kind == VariantStructureKind::INCOMPATIBLE) {
		return false;
	}
	switch (type) {
	case LogicalTypeId::SQLNULL:
		return false;
	case LogicalTypeId::STRUCT:
		return node.MergeContainer(VariantStructureKind::OBJECT);
	case LogicalTypeId::LIST:
		if (!node.MergeContainer(VariantStructureKind::ARRAY)) {
			return false;
		}
		GetOrCreateArrayChild(node_idx);
		return true;
	case LogicalTypeId::DECIMAL: {
		const auto properties = value.GetDecimalProperties();
		node.MergeDecimal(properties.width, properties.scale);
		return false;
	}
	default:
		node.MergePrimitive(type);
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
			const auto i = frame.child_idx++;
			// only containers and DECIMALs need a cursor for the element
			const auto type = frame.array_children->GetTypeId(i);
			if (type == LogicalTypeId::SQLNULL) {
				continue;
			}
			if (type != LogicalTypeId::STRUCT && type != LogicalTypeId::LIST && type != LogicalTypeId::DECIMAL) {
				Node(child_idx).MergePrimitive(type);
				continue;
			}
			child_value = (*frame.array_children)[i];
			if (MergeValue(child_idx, type, child_value)) {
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
		LogicalTypeId type;
		uint32_t width = 0;
		uint32_t scale = 0;
		if (!node.numeric.TryGetType(type, width, scale)) {
			builder.EmitString(VariantTypeName());
		} else if (type == LogicalTypeId::DECIMAL) {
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
		if (root.IsNull() || root.GetTypeId() == LogicalTypeId::SQLNULL) {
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

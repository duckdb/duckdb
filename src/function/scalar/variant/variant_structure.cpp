#include "duckdb/common/array.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/variant/variant_builder.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/function/scalar/variant_functions.hpp"
#include "duckdb/function/variant/variant_structure.hpp"
#include "duckdb/storage/arena_allocator.hpp"

namespace duckdb {

//! Named, not anonymous, because the externally linked VariantStructure refers to StructureNode and StructureStacks
namespace variant_structure {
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

//! The kind of a position in a structure
enum class VariantStructureKind : uint8_t { NULL_VALUE, PRIMITIVE, NUMERIC, OBJECT, ARRAY, INCOMPATIBLE };

struct StructureNode;

//! A field of an OBJECT structure node
struct StructureField {
	string_t key;
	reference<StructureNode> node;
};

//! A structure node represents a subtree of the structure. Nodes and their fields are allocated in an arena, so they
//! are never destroyed.
struct StructureNode {
public:
	VariantStructureKind kind = VariantStructureKind::NULL_VALUE;
	//! PRIMITIVE: the type (never DECIMAL)
	LogicalTypeId type = LogicalTypeId::SQLNULL;
	//! OBJECT: the number of fields, and the number that fit in 'fields'
	uint32_t field_count = 0;
	uint32_t field_capacity = 0;
	//! OBJECT: the number of fields in 'field_index'
	uint32_t mapped_fields = 0;
	//! NUMERIC: the union of the merged numeric domains
	VariantNumericDomain numeric;
	//! ARRAY: the structure shared by all elements
	optional_ptr<StructureNode> array_child;
	//! OBJECT: the structure of each field, in the order the fields were first merged
	StructureField *fields = nullptr;
	//! OBJECT: a linear probing hash table of IndexCapacity() slots, which maps the keys of the first 'mapped_fields'
	//! fields to their position plus one (0 is an empty slot). It is only built once a field is looked up.
	uint32_t *field_index = nullptr;

public:
	//! Returns whether the children of the container must be merged
	bool MergeContainer(VariantStructureKind kind_p);
	//! Merges a non-container type other than DECIMAL, numeric types are widened to one that holds all values
	void MergePrimitive(LogicalTypeId type_p);
	void MergeDecimal(uint32_t width, uint32_t scale);
	//! Merges the kind and type of a node of another structure, returns whether the children must be merged
	bool Combine(const StructureNode &other);
	//! At most half of the slots of the field index are used
	idx_t IndexCapacity() const {
		return NextPowerOfTwo(2 * idx_t(field_capacity));
	}

private:
	void MergeNumeric(const VariantNumericDomain &domain);
	void MarkIncompatible();
};

//! Tracks one input container (OBJECT or ARRAY) whose children are merged into a structure node
struct MergeFrame {
	void Initialize(const VariantNode &value, StructureNode &node_p);

	optional_ptr<StructureNode> node;
	idx_t child_idx = 0;
	//! OBJECT: the position in the fields of the structure node after the last merged key
	idx_t cursor = 0;
	//! OBJECT: the number of fields the structure node had before this object
	idx_t known_fields = 0;
	optional<VariantObjectIterator> object_children;
	optional<VariantArrayIterator> array_children;
};

//! A node and the node of the other structure that Combine still has to merge into it
struct CombineFrame {
	reference<StructureNode> node;
	reference<const StructureNode> other_node;
};

//! Tracks one output container whose children are being emitted
struct EmitFrame {
	idx_t block;
	idx_t child_idx;
	reference<const StructureNode> node;
};

//! The stacks of the structure operations, which are explicit so the nesting depth is not bounded by the thread stack
struct StructureStacks {
	//! The frames [0, merge_depth) are the containers being traversed, the others are kept to reuse their iterators
	vector<MergeFrame> merge_stack;
	idx_t merge_depth = 0;
	vector<CombineFrame> combine_stack;
	vector<EmitFrame> emit_stack;
};

} // namespace variant_structure

using variant_structure::CombineFrame;
using variant_structure::EmitFrame;
using variant_structure::MergeFrame;
using variant_structure::StructureField;
using variant_structure::StructureNode;
using variant_structure::StructureStacks;
using variant_structure::VariantNumericDomain;
using variant_structure::VariantStructureKind;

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
void StructureNode::MarkIncompatible() {
	kind = VariantStructureKind::INCOMPATIBLE;
	array_child = nullptr;
	field_count = 0;
	mapped_fields = 0;
}

bool StructureNode::MergeContainer(VariantStructureKind kind_p) {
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

void StructureNode::MergePrimitive(LogicalTypeId type_p) {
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

void StructureNode::MergeDecimal(uint32_t width, uint32_t scale) {
	VariantNumericDomain domain;
	domain.AddDecimal(width, scale);
	MergeNumeric(domain);
}

void StructureNode::MergeNumeric(const VariantNumericDomain &domain) {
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

bool StructureNode::Combine(const StructureNode &other) {
	if (kind == VariantStructureKind::INCOMPATIBLE) {
		return false;
	}
	switch (other.kind) {
	case VariantStructureKind::NULL_VALUE:
		return false;
	case VariantStructureKind::PRIMITIVE:
		MergePrimitive(other.type);
		return false;
	case VariantStructureKind::NUMERIC:
		MergeNumeric(other.numeric);
		return false;
	case VariantStructureKind::INCOMPATIBLE:
		MarkIncompatible();
		return false;
	case VariantStructureKind::OBJECT:
	case VariantStructureKind::ARRAY:
		return MergeContainer(other.kind);
	}
	throw InternalException("Unexpected structure kind in StructureNode::Combine");
}

void MergeFrame::Initialize(const VariantNode &value, StructureNode &node_p) {
	node = node_p;
	child_idx = 0;
	cursor = 0;
	known_fields = node_p.field_count;
	if (value.GetTypeId() == LogicalTypeId::STRUCT) {
		array_children.reset();
		object_children.emplace(value.GetObjectChildren());
	} else {
		object_children.reset();
		array_children.emplace(value.GetArrayChildren());
	}
}

//===--------------------------------------------------------------------===//
// Type names
//===--------------------------------------------------------------------===//
namespace {

//! The SQL names of the non-nested types a VARIANT can hold, as returned by typeof
struct TypeNames {
	static constexpr idx_t COUNT = static_cast<idx_t>(NumericLimits<uint8_t>::Maximum()) + 1;

	TypeNames() {
		for (idx_t i = 0; i < COUNT; i++) {
			const auto type = static_cast<LogicalTypeId>(i);
			VariantLogicalType variant_type;
			if (type == LogicalTypeId::SQLNULL || type == LogicalTypeId::STRUCT || type == LogicalTypeId::LIST ||
			    type == LogicalTypeId::DECIMAL || !TryVariantTypeFromLogicalTypeId(type, variant_type)) {
				continue;
			}
			storage[i] = LogicalType(type).ToString();
			names[i] = string_t(storage[i]);
		}
	}

	array<string, COUNT> storage;
	array<string_t, COUNT> names;
};

const string_t &GetTypeName(LogicalTypeId type) {
	static const NoDestructor<TypeNames> type_names;
	D_ASSERT(type_names->names[static_cast<idx_t>(type)].GetSize() > 0);
	return type_names->names[static_cast<idx_t>(type)];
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
namespace {

//! Merges values and other structures into a structure, allocating its nodes, fields and keys in an arena
class StructureMerger {
public:
	StructureMerger(ArenaAllocator &allocator, StructureStacks &stacks, bool copy_keys)
	    : allocator(allocator), stacks(stacks), copy_keys(copy_keys) {
	}

public:
	StructureNode &CreateNode();
	void Merge(StructureNode &root, const VariantNode &value);
	void Combine(StructureNode &root, const StructureNode &other_root);

private:
	StructureNode &GetOrCreateArrayChild(StructureNode &node);
	//! Returns the structure node of 'key' in the object node. 'known_fields' is the number of fields the node had
	//! before the object that holds 'key', 'cursor' is the position after the last field of that object.
	StructureNode &GetOrCreateField(StructureNode &node, idx_t known_fields, idx_t &cursor, const string_t &key);
	//! Returns the position of the field in the fields of the node, if it exists
	optional_idx FindField(StructureNode &node, const string_t &key);
	//! Makes room for at least 'count' fields in the node
	void ReserveFields(StructureNode &node, idx_t count);
	string_t CopyKey(const string_t &key);
	void PushMergeFrame(const VariantNode &value, StructureNode &node);
	bool MergeValue(StructureNode &node, const VariantNode &value);
	//! Merges a value of a known type, 'value' is only read for containers and DECIMALs
	bool MergeValue(StructureNode &node, LogicalTypeId type, const VariantNode &value);
	//! Merges the children of the frame until one is found that must be traversed, and returns its structure node
	optional_ptr<StructureNode> NextChild(MergeFrame &frame, VariantNode &child_value);

private:
	ArenaAllocator &allocator;
	StructureStacks &stacks;
	//! Whether object keys are copied into 'allocator', otherwise they must outlive the structure
	bool copy_keys;
};

hash_t HashKey(const string_t &key) {
	return Hash(key.GetData(), key.GetSize());
}

StructureNode &StructureMerger::CreateNode() {
	static_assert(std::is_trivially_destructible<StructureNode>::value, "arena memory is not destroyed");
	return *new (allocator.AllocateAligned(sizeof(StructureNode))) StructureNode();
}

StructureNode &StructureMerger::GetOrCreateArrayChild(StructureNode &node) {
	// all elements share one structure node, which is "NULL" for an empty array
	if (!node.array_child) {
		node.array_child = CreateNode();
	}
	return *node.array_child;
}

string_t StructureMerger::CopyKey(const string_t &key) {
	if (!copy_keys || key.IsInlined()) {
		return key;
	}
	const auto size = key.GetSize();
	const auto data = allocator.Allocate(size);
	memcpy(data, key.GetData(), size);
	return string_t(char_ptr_cast(data), NumericCast<uint32_t>(size));
}

void StructureMerger::ReserveFields(StructureNode &node, idx_t count) {
	if (count <= node.field_capacity) {
		return;
	}
	const auto capacity = MaxValue<idx_t>(count, 2 * idx_t(node.field_capacity));
	if (capacity > NumericLimits<uint32_t>::Maximum()) {
		throw OutOfRangeException("The structure of a VARIANT object can have at most %llu fields",
		                          NumericLimits<uint32_t>::Maximum());
	}
	const auto size = capacity * sizeof(StructureField);
	if (!node.fields) {
		node.fields = reinterpret_cast<StructureField *>(allocator.AllocateAligned(size));
	} else {
		const auto old_size = node.field_capacity * sizeof(StructureField);
		node.fields =
		    reinterpret_cast<StructureField *>(allocator.ReallocateAligned(data_ptr_cast(node.fields), old_size, size));
	}
	node.field_capacity = NumericCast<uint32_t>(capacity);
	// the index is rebuilt for the new capacity once a field is looked up
	node.field_index = nullptr;
	node.mapped_fields = 0;
}

optional_idx StructureMerger::FindField(StructureNode &node, const string_t &key) {
	D_ASSERT(node.field_count > 0);
	const auto mask = node.IndexCapacity() - 1;
	if (!node.field_index) {
		const auto size = node.IndexCapacity() * sizeof(uint32_t);
		node.field_index = reinterpret_cast<uint32_t *>(allocator.AllocateAligned(size));
		memset(node.field_index, 0, size);
		node.mapped_fields = 0;
	}
	for (; node.mapped_fields < node.field_count; node.mapped_fields++) {
		auto slot = HashKey(node.fields[node.mapped_fields].key) & mask;
		while (node.field_index[slot] != 0) {
			slot = (slot + 1) & mask;
		}
		node.field_index[slot] = node.mapped_fields + 1;
	}
	for (auto slot = HashKey(key) & mask; node.field_index[slot] != 0; slot = (slot + 1) & mask) {
		const auto pos = node.field_index[slot] - 1;
		if (node.fields[pos].key == key) {
			return pos;
		}
	}
	return optional_idx();
}

StructureNode &StructureMerger::GetOrCreateField(StructureNode &node, idx_t known_fields, idx_t &cursor,
                                                 const string_t &key) {
	// objects with the same layout merge their keys in the same order
	if (cursor < node.field_count && node.fields[cursor].key == key) {
		return node.fields[cursor++].node;
	}
	// the keys of an object are unique, so only the fields from before this object can hold the key
	if (known_fields > 0) {
		const auto pos = FindField(node, key);
		if (pos.IsValid()) {
			cursor = pos.GetIndex() + 1;
			return node.fields[pos.GetIndex()].node;
		}
	}
	ReserveFields(node, idx_t(node.field_count) + 1);
	auto &child = CreateNode();
	new (node.fields + node.field_count) StructureField {CopyKey(key), child};
	node.field_count++;
	return child;
}

void StructureMerger::PushMergeFrame(const VariantNode &value, StructureNode &node) {
	auto &merge_stack = stacks.merge_stack;
	if (stacks.merge_depth == merge_stack.size()) {
		merge_stack.emplace_back();
	}
	auto &frame = merge_stack[stacks.merge_depth++];
	frame.Initialize(value, node);
	if (frame.object_children && node.field_count == 0) {
		// the first object of a structure node has all of its fields (a shredded object may miss some of them)
		ReserveFields(node, frame.object_children->GetRawCount());
	}
}

//! Merges 'value' into the structure node, returns whether 'value' is a container that must be traversed
bool StructureMerger::MergeValue(StructureNode &node, const VariantNode &value) {
	if (value.IsNull() || value.IsMissing()) {
		return false;
	}
	return MergeValue(node, value.GetTypeId(), value);
}

bool StructureMerger::MergeValue(StructureNode &node, LogicalTypeId type, const VariantNode &value) {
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
		GetOrCreateArrayChild(node);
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

optional_ptr<StructureNode> StructureMerger::NextChild(MergeFrame &frame, VariantNode &child_value) {
	if (frame.array_children) {
		auto &child = *frame.node->array_child;
		while (frame.child_idx < frame.array_children->size()) {
			if (child.kind == VariantStructureKind::INCOMPATIBLE) {
				return nullptr;
			}
			const auto i = frame.child_idx++;
			// only containers and DECIMALs need a cursor for the element
			const auto type = frame.array_children->GetTypeId(i);
			if (type == LogicalTypeId::SQLNULL) {
				continue;
			}
			if (type != LogicalTypeId::STRUCT && type != LogicalTypeId::LIST && type != LogicalTypeId::DECIMAL) {
				child.MergePrimitive(type);
				continue;
			}
			child_value = (*frame.array_children)[i];
			if (MergeValue(child, type, child_value)) {
				return child;
			}
		}
		return nullptr;
	}
	if (!frame.object_children) {
		return nullptr;
	}
	const auto &object_children = *frame.object_children;
	while (frame.child_idx < object_children.GetRawCount()) {
		const auto entry = object_children.RawEntry(frame.child_idx++);
		// a shredded field that is missing in this row is skipped, unlike a field that holds NULL
		if (entry.value.IsMissing()) {
			continue;
		}
		auto &child = GetOrCreateField(*frame.node, frame.known_fields, frame.cursor, entry.key);
		child_value = entry.value;
		if (MergeValue(child, child_value)) {
			return child;
		}
	}
	return nullptr;
}

void StructureMerger::Merge(StructureNode &root, const VariantNode &value) {
	stacks.merge_depth = 0;
	if (MergeValue(root, value)) {
		PushMergeFrame(value, root);
	}
	while (stacks.merge_depth > 0) {
		VariantNode child_value;
		auto child = NextChild(stacks.merge_stack[stacks.merge_depth - 1], child_value);
		if (!child) {
			stacks.merge_depth--;
			continue;
		}
		PushMergeFrame(child_value, *child);
	}
}

void StructureMerger::Combine(StructureNode &root, const StructureNode &other_root) {
	auto &combine_stack = stacks.combine_stack;
	combine_stack.clear();
	combine_stack.push_back(CombineFrame {root, other_root});
	while (!combine_stack.empty()) {
		auto &node = combine_stack.back().node.get();
		const auto &other_node = combine_stack.back().other_node.get();
		combine_stack.pop_back();
		if (!node.Combine(other_node)) {
			continue;
		}
		if (other_node.kind == VariantStructureKind::ARRAY) {
			combine_stack.push_back(CombineFrame {GetOrCreateArrayChild(node), *other_node.array_child});
			continue;
		}
		// the fields of a node have unique keys, like the keys of an object
		const auto known_fields = node.field_count;
		if (known_fields == 0) {
			ReserveFields(node, other_node.field_count);
		}
		idx_t cursor = 0;
		for (idx_t i = 0; i < other_node.field_count; i++) {
			const auto &other_field = other_node.fields[i];
			auto &child = GetOrCreateField(node, known_fields, cursor, other_field.key);
			combine_stack.push_back(CombineFrame {child, other_field.node});
		}
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// Emitting
//===--------------------------------------------------------------------===//
namespace {

void EmitNode(const StructureNode &node, VariantBuilder &builder, vector<EmitFrame> &emit_stack) {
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
		if (node.field_count == 0) {
			builder.EmitString(VariantTypeName());
			return;
		}
		const auto block = builder.BeginContainer(VariantLogicalType::OBJECT, node.field_count);
		emit_stack.push_back(EmitFrame {block.GetIndex(), 0, node});
		return;
	}
	case VariantStructureKind::ARRAY: {
		const auto block = builder.BeginContainer(VariantLogicalType::ARRAY, 1);
		emit_stack.push_back(EmitFrame {block.GetIndex(), 0, node});
		return;
	}
	}
}

void EmitStructure(const StructureNode &root, VariantBuilder &builder, vector<EmitFrame> &emit_stack) {
	emit_stack.clear();
	EmitNode(root, builder, emit_stack);
	while (!emit_stack.empty()) {
		auto &frame = emit_stack.back();
		const auto &node = frame.node.get();
		const auto is_array = node.kind == VariantStructureKind::ARRAY;
		const idx_t child_count = is_array ? 1 : node.field_count;
		if (frame.child_idx >= child_count) {
			emit_stack.pop_back();
			continue;
		}
		const auto i = frame.child_idx++;
		// EmitNode may push a frame, invalidating 'frame'
		if (is_array) {
			builder.AssignArrayChild(frame.block, i);
			EmitNode(*node.array_child, builder, emit_stack);
		} else {
			builder.AssignObjectChild(frame.block, i, node.fields[i].key);
			EmitNode(node.fields[i].node, builder, emit_stack);
		}
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// VariantStructure
//===--------------------------------------------------------------------===//
VariantStructureScratch::VariantStructureScratch() : stacks(make_uniq<StructureStacks>()) {
}

VariantStructureScratch::~VariantStructureScratch() = default;

void VariantStructure::Merge(const VariantNode &value, ArenaAllocator &allocator, VariantStructureScratch &scratch,
                             bool copy_keys) {
	StructureMerger merger(allocator, *scratch.stacks, copy_keys);
	if (!root) {
		root = merger.CreateNode();
	}
	merger.Merge(*root, value);
}

void VariantStructure::Combine(const VariantStructure &other, ArenaAllocator &allocator,
                               VariantStructureScratch &scratch) {
	D_ASSERT(&other != this);
	if (other.IsEmpty()) {
		return;
	}
	StructureMerger merger(allocator, *scratch.stacks, true);
	if (!root) {
		root = merger.CreateNode();
	}
	merger.Combine(*root, *other.root);
}

void VariantStructure::Emit(VariantBuilder &builder, VariantStructureScratch &scratch) const {
	D_ASSERT(!IsEmpty());
	EmitStructure(*root, builder, scratch.stacks->emit_stack);
}

//===--------------------------------------------------------------------===//
// variant_structure
//===--------------------------------------------------------------------===//
namespace {

class VariantStructureSource {
public:
	explicit VariantStructureSource(const Vector &input) : variants(input), allocator(Allocator::DefaultAllocator()) {
	}

	//! Returns whether the row is a SQL NULL
	bool Emit(idx_t row, VariantBuilder &builder) {
		const auto root = variants[row];
		const auto type = root.IsNull() ? LogicalTypeId::SQLNULL : root.GetTypeId();
		if (type == LogicalTypeId::SQLNULL) {
			return true;
		}
		// the structure of a non-container value is its type
		if (type == LogicalTypeId::DECIMAL) {
			const auto properties = root.GetDecimalProperties();
			EmitDecimalTypeName(builder, properties.width, properties.scale);
			return false;
		}
		if (type != LogicalTypeId::STRUCT && type != LogicalTypeId::LIST) {
			builder.EmitString(GetTypeName(type));
			return false;
		}
		// the structure of the previous row has been emitted
		allocator.Reset();
		VariantStructure structure;
		// the keys are in the input vector, which outlives the structure
		structure.Merge(root, allocator, scratch, false);
		structure.Emit(builder, scratch);
		return false;
	}

private:
	const VectorIterator<VectorVariantType> variants;
	ArenaAllocator allocator;
	VariantStructureScratch scratch;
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

//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/variant/variant_structure.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string_map_set.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/variant.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

struct VariantBuilder;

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

	//! Adds the domain of a numeric value, returns false if the value is not numeric
	bool TryAdd(VariantLogicalType type, const VariantNode &value);
	//! Adds the domain of a numeric type other than DECIMAL, returns false if the type is not one
	bool TryAddType(VariantLogicalType type);
	void Merge(const VariantNumericDomain &other);
	//! Gets the narrowest type that represents the domain exactly, returns false if there is none
	bool TryGetType(VariantLogicalType &type, uint32_t &width, uint32_t &scale) const;
};

//! The kind of a position in a VariantStructure
enum class VariantStructureKind : uint8_t { NULL_VALUE, PRIMITIVE, NUMERIC, OBJECT, ARRAY, INCOMPATIBLE };

//! Accumulates the structure of VARIANT values, as returned by variant_structure.
//! Merging is commutative and associative, so the result does not depend on the order of the merged values. Both
//! merging and emitting use an explicit stack, so the nesting depth is not bounded by the thread stack.
class VariantStructure {
public:
	//! Clears the structure, keeping its allocations
	DUCKDB_API void Reset();
	//! Whether nothing has been merged since the last reset
	bool IsEmpty() const {
		return node_count == 0;
	}
	//! Merges the structure of 'value', its object keys must outlive the structure
	DUCKDB_API void Merge(const VariantNode &value);
	//! Emits the structure as a VARIANT value, the structure must not be empty
	DUCKDB_API void Emit(VariantBuilder &builder);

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
		//! PRIMITIVE: the type (never DECIMAL), BOOL_TRUE for booleans
		VariantLogicalType type = VariantLogicalType::VARIANT_NULL;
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
		//! Merges a non-container value, numeric values are widened to a type that holds all of them
		void MergePrimitive(VariantLogicalType type_p, const VariantNode &value);
		//! Returns whether the field exists, 'pos' is set to its position or to where it must be added
		bool FindField(const string_t &key, idx_t cursor, idx_t &pos) const;
		//! Adds a field at the position found by FindField, returns its final position
		idx_t AddField(const string_t &key, idx_t node_idx, idx_t pos);
		void SortFields();

	private:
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

} // namespace duckdb

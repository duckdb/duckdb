//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/aggregate_state_layout_decl.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/common/types/list_segment_decl.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <cstring>

namespace duckdb {

class Vector;

//! Describes the kind of a single field within an aggregate state layout.
enum class AggregateFieldKind {
	//! Scalar value. field_offset = byte offset of the value.
	PRIMITIVE,
	//! Compound struct. field_offset = byte offset of the struct base.
	//! children = one entry per struct member (offsets relative to this field's base).
	STRUCT,
	//! Nullable wrapper. field_offset = byte offset of the bool is_set flag.
	//! children has exactly one entry: the value field (PRIMITIVE, STRUCT, SORT_KEY or LIST).
	//! The value field's field_offset is relative to the same parent base as this field.
	OPTIONAL_VALUE,
	//! Binary sort key (stored as string_t). field_offset = byte offset of the string_t.
	//! sort_key_order carries the ordering. Always appears as children[0] of an OPTIONAL_VALUE field.
	SORT_KEY,
	//! Linked list of values (stored as a LinkedList, see list_segment.hpp). field_offset = byte offset of the
	//! LinkedList. Exported as a LIST value; an empty linked list is exported as NULL.
	//! The segment functions used to read/write the linked list live in AggregateStateField::list_functions.
	LIST,
};

//! Per-field layout information within an aggregate state.
struct AggregateStateField {
	idx_t field_offset = 0;
	//! Physical byte size of the data described by this field (including nested struct members).
	//! For OPTIONAL_VALUE: includes is_set bool (field_offset + sizeof(bool)).
	idx_t field_size = 0;
	//! The C++ alignment (alignof) of the field's data - the offsets in the real state structs depend on it,
	//! and it is platform-dependent (e.g. string_t is 8-byte aligned on 64-bit platforms but 4-byte aligned on
	//! 32-bit Windows), so it must be recorded from the actual C++ types rather than derived from the field size
	idx_t field_alignment = 0;
	AggregateFieldKind kind = AggregateFieldKind::PRIMITIVE;
	OrderType sort_key_order = OrderType::ASCENDING; // only meaningful when kind == SORT_KEY
	//! For LIST: always holds a single element descriptor (children[0]). A SORT_KEY element means the linked list
	//! physically stores binary sort keys; any other kind means the elements are stored directly.
	vector<AggregateStateField> children;
	//! The segment functions used to read/write the linked list - only set when kind is LIST
	//! (populated by PopulateListFunctions, which requires the resolved logical type)
	ListSegmentFunctions list_functions;
	//! For LIST: whether the linked list cannot contain NULL elements - importing a NULL element is an error
	bool reject_null_elements = false;
	//! For LIST: whether an empty linked list is exported as a non-NULL empty list instead of NULL. Set for the
	//! sorted aggregate buffer so that an empty group exports a valid (non-NULL) state and finalize runs the wrapped
	//! aggregate's empty-group finalize (e.g. count -> 0) instead of short-circuiting to NULL on a NULL state.
	bool list_empty_as_empty = false;

	//! Whether the described native field consists entirely of fixed-size values.
	DUCKDB_API bool IsFixedSize(const LogicalType &type) const;

	//! The alignment of this field when placed as a struct member, mirroring the C++ struct layout rules.
	//! For OPTIONAL_VALUE the alignment is that of the wrapped value - the trailing is_set bool does not affect it.
	DUCKDB_API idx_t GetAlignment() const;

	//! Shift this field's offsets to place it at `offset` within its parent.
	//! The value child of an OPTIONAL_VALUE is relative to the same parent base as the optional itself, so it shifts
	//! along; STRUCT children are relative to the struct's own base and stay untouched.
	DUCKDB_API void ShiftBase(idx_t offset);

	//! Populate the segment functions of all LIST fields in the field tree, walking the (resolved) logical type
	//! alongside the fields. Called once when the layout is created.
	DUCKDB_API static void PopulateListFunctions(const LogicalType &type, AggregateStateField &field);

	DUCKDB_API static idx_t GetPhysicalSize(const LogicalType &type);

	//! The C++ alignment of a state member described by a logical type, mirroring alignof of the corresponding
	//! member in the actual state struct. The alignment is platform-dependent (e.g. string_t is 8-byte aligned on
	//! 64-bit platforms but only 4-byte aligned on 32-bit Windows), so it must come from the actual C++ types.
	DUCKDB_API static idx_t GetPhysicalAlignment(const LogicalType &type);

	DUCKDB_API static void PopulateChildren(const LogicalType &type, AggregateStateField &field);
};

//! Top-level description of an aggregate state for export/import purposes.
//! Returned by the aggregate_get_state_type_t callback registered via SetStructStateExport.
//!
//! - Primitive state (e.g. int64_t for count): field.kind=PRIMITIVE, field.field_offset=0, field.children empty.
//! - Optional primitive (e.g. OptionalStateType<double>): field.kind=OPTIONAL_VALUE,
//!   field.field_offset=sizeof(double) (is_set offset), field.children=[{kind=PRIMITIVE, field_offset=0}].
//! - Optional struct: field.kind=OPTIONAL_VALUE, field.field_offset=struct_size (is_set offset),
//!   field.children=[{kind=STRUCT, field_offset=0, children=[struct fields]}].
//! - Non-optional struct: field.kind=STRUCT, field.field_offset=0, field.children=[struct fields].
//! total_state_size is the aligned stride between consecutive states in a packed buffer.
//! Checks `count` imported states, `stride` bytes apart - throws if a state is invalid
typedef void (*aggregate_validate_state_t)(const_data_ptr_t states, idx_t count, idx_t stride);

struct AggregateStateLayout {
	AggregateStateLayout() = default;
	DUCKDB_API AggregateStateLayout(LogicalType type_p, idx_t total_state_size_p, bool is_optional = false);

	LogicalType type;
	AggregateStateField field;
	idx_t total_state_size = 0;
	//! Constant values for arguments that must be re-bound with a specific constant rather than only the type
	unordered_map<idx_t, Value> constant_parameters;
	//! Checks the imported states for invariants the fields cannot express (e.g. between fields)
	aggregate_validate_state_t validate_state = nullptr;
	//! Opts a layout whose fields do not show its arena memory (e.g. a heap behind export/import callbacks) into
	//! state spilling. Spilling exports the states of all aggregates of the hash table, not only this one
	bool spill_opaque_arena_memory = false;
};

struct AggregateFinalizeInputData;

//! The finalized value of a state whose layout is a constant-size value, possibly wrapped in optionals and
//! single-field structs: the value bytes at value_offset, NULL when any flag byte is zero. A function finalized
//! by this read (see AggregateFunction::UseStateLayoutFinalize) lets readers of frozen states perform it directly.
struct AggregateStateValueRead {
	static constexpr idx_t MAX_FLAGS = 2;
	//! The finalize performing the read, specialized for its width and flag count
	typedef void (*finalize_t)(Vector &states, AggregateFinalizeInputData &finalize_input_data, Vector &result,
	                           idx_t count, idx_t offset);

	idx_t value_offset = 0;
	//! Byte width of the value, zero when the layout has no such read
	idx_t value_width = 0;
	idx_t flag_count = 0;
	idx_t flag_offsets[MAX_FLAGS] = {};
	finalize_t finalize = nullptr;

	bool IsValid() const {
		return value_width != 0;
	}
	//! Derives the read of a state of state_size bytes from its layout; throws when the layout describes no single
	//! constant-size value or a value or flag outside the state.
	DUCKDB_API static AggregateStateValueRead FromField(const AggregateStateField &field, idx_t state_size);

	//! Copies the value of the state at state_ptr to target; returns false when the value is NULL
	template <idx_t WIDTH, idx_t FLAG_COUNT>
	inline bool Read(const_data_ptr_t state_ptr, data_ptr_t target) const {
		for (idx_t flag_idx = 0; flag_idx < FLAG_COUNT; flag_idx++) {
			if (state_ptr[flag_offsets[flag_idx]] == 0) {
				return false;
			}
		}
		memcpy(target, state_ptr + value_offset, WIDTH);
		return true;
	}
};

} // namespace duckdb

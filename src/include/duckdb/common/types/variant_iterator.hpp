//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/variant_iterator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/variant.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class Vector;
struct UnifiedVectorFormat;

//! The order in which the children of an OBJECT are iterated
enum class VariantIterationOrder {
	//! The order in which the children are physically stored (no sorting)
	INTERNAL,
	//! Sorted by object key
	LEXICOGRAPHIC
};

//===--------------------------------------------------------------------===//
// VariantIterator
//===--------------------------------------------------------------------===//
// VariantIterator iterates over the logical values of a VARIANT vector *without* unshredding it,
// handing out a VariantNode cursor per row (each cursor points at a single logical value/node).
//
// A VARIANT vector is either stored in its canonical "unshredded" layout:
//     STRUCT(
//         keys VARCHAR[],
//         children STRUCT(key_id UINTEGER, value_id UINTEGER)[],
//         values STRUCT(type_id UTINYINT, byte_offset UINTEGER)[],
//         data BLOB
//     )
// or as a SHREDDED_VECTOR which combines a typed ("shredded") representation with the leftover
// "unshredded" component for everything that did not fit the shredded schema.
//
// The unshredded component is read through plain VectorIterator<>s over the layout above (see
// UnshreddedVariantLayout) - no RecursiveUnifiedVectorFormat / UnifiedVariantVectorData is involved.
// For a shredded vector the iterator descends into the typed shredded tree directly and only falls
// back to these unshredded iterators for the leftover values, merging the two on the fly.

//! The VectorIterator<> layout of the canonical (unshredded) VARIANT representation

//! Reads the canonical (unshredded) VARIANT layout (see UnshreddedVariantLayout) through iterators
class UnshreddedVariantIterator {
	using UnshreddedVariantLayout =
	    VectorStructType<VectorListType<string_t>, VectorListType<VectorStructType<uint32_t, uint32_t>>,
	                     VectorListType<VectorStructType<uint8_t, uint32_t>>, string_t>;
	//! Child indices into the unshredded layout
	static constexpr idx_t KEYS_INDEX = 0;
	static constexpr idx_t CHILDREN_INDEX = 1;
	static constexpr idx_t VALUES_INDEX = 2;
	static constexpr idx_t DATA_INDEX = 3;
	//! Child indices within the children / values structs
	static constexpr idx_t KEY_ID_INDEX = 0;
	static constexpr idx_t VALUE_ID_INDEX = 1;
	static constexpr idx_t TYPE_ID_INDEX = 0;
	static constexpr idx_t BYTE_OFFSET_INDEX = 1;

public:
	explicit UnshreddedVariantIterator(const Vector &unshredded);

public:
	//! Whether the top-level row is valid (non-NULL)
	bool RowIsValid(idx_t row) const;
	//! The type_id of values[value_index]
	VariantLogicalType GetTypeId(idx_t row, idx_t value_index) const;
	//! The byte_offset of values[value_index]
	uint32_t GetByteOffset(idx_t row, idx_t value_index) const;
	//! The data BLOB of the row. Returned by reference: the inlined bytes of a returned string_t copy
	//! would otherwise dangle once the temporary is destroyed.
	const string_t &GetBlob(idx_t row) const;
	//! The key string of keys[key_index]
	string_t GetKey(idx_t row, idx_t key_index) const {
		return data[row].GetChildValue<KEYS_INDEX>().GetChildValue(key_index).GetValueUnsafe();
	}
	//! The key_id of children[child_index]
	uint32_t GetKeysIndex(idx_t row, idx_t child_index) const {
		return data[row]
		    .GetChildValue<CHILDREN_INDEX>()
		    .GetChildValue(child_index)
		    .GetChildValue<KEY_ID_INDEX>()
		    .GetValueUnsafe();
	}
	//! The value_id of children[child_index]
	uint32_t GetValuesIndex(idx_t row, idx_t child_index) const {
		return data[row]
		    .GetChildValue<CHILDREN_INDEX>()
		    .GetChildValue(child_index)
		    .GetChildValue<VALUE_ID_INDEX>()
		    .GetValueUnsafe();
	}

private:
	VectorIterator<UnshreddedVariantLayout> data;
};

//! How a value of a shredded layer is resolved, decided once per layer in ShreddedVariantIterator::Build
enum class ShreddedLayerKind : uint8_t {
	//! A typed value without a wrapper, e.g. a fully-consistent primitive
	VALUE,
	//! A wrapper with only a typed_value
	TYPED,
	//! A wrapper with a typed_value that is not an object, and an untyped_value_index
	TYPED_WITH_UNTYPED,
	//! A wrapper with a typed object, and an untyped_value_index that also holds its leftover fields
	OBJECT_WITH_UNTYPED
};

//! A recursive, self-similar view over the typed ("shredded") component of a variant
struct ShreddedVariantIterator {
public:
	//! Populates this layer from a shredded variant Vector. A wrapper (typed_value, untyped_value_index) and a
	//! LIST/ARRAY build their children up front, the fields of an object are built on first access.
	void Build(const Vector &vec, bool is_wrapper = true);
	//! The child of a wrapper, or the element of a LIST/ARRAY
	const ShreddedVariantIterator &GetChild(idx_t child_idx) const {
		D_ASSERT(children[child_idx].source);
		return children[child_idx];
	}
	//! The field of an object, built on first access
	const ShreddedVariantIterator &GetField(idx_t field_idx) const {
		auto &field = children[field_idx];
		if (!field.source) {
			BuildField(field_idx);
		}
		return field;
	}
	//! Builds every field of an object, after which GetChild returns them without a check
	void BuildFields() const {
		if (!fields_built) {
			BuildAllFields();
		}
	}
	idx_t ChildCount() const {
		return children.size();
	}
	//! STRUCT: the field indexes sorted by field name
	const vector<idx_t> &GetSortedFields() const {
		if (sorted_fields.size() != field_names.size()) {
			SortFields();
		}
		return sorted_fields;
	}
	//! STRUCT: the index of the field named 'key', if any
	optional_idx FindField(const string_t &key) const {
		for (idx_t field_idx = 0; field_idx < field_names.size(); field_idx++) {
			if (field_names[field_idx] == key) {
				return field_idx;
			}
		}
		return optional_idx();
	}
	//! Whether the value at logical position 'index' of this layer is not NULL
	bool IsValid(idx_t index) const {
		return !can_have_null || unified.validity.RowIsValidUnsafe(unified.sel->get_index(index));
	}
	//! The vector of this layer
	const Vector &GetVector() const {
		D_ASSERT(source);
		return *source;
	}

public:
	//! The unified format of this layer
	UnifiedVectorFormat unified;
	//! The logical type of this layer
	LogicalType logical_type;
	//! The type_id shared by all values of this layer, valid only if has_fixed_type_id is set
	VariantLogicalType type_id = VariantLogicalType::VARIANT_NULL;
	//! Whether type_id holds for every value of this layer (BOOLEAN resolves per value)
	bool has_fixed_type_id = false;
	//! How a value of this layer is resolved
	ShreddedLayerKind kind = ShreddedLayerKind::VALUE;
	//! Whether this layer has a validity mask
	bool can_have_null = true;
	//! The size of the physical payload of this layer
	idx_t type_size = 0;
	//! STRUCT: the field names
	vector<string_t> field_names;

private:
	void BuildField(idx_t field_idx) const;
	void BuildAllFields() const;
	void SortFields() const;

private:
	//! The vector of this layer, null until the layer is built
	optional_ptr<const Vector> source;
	//! The children layers (list/array element, or struct fields). Object fields are built on first access.
	mutable vector<ShreddedVariantIterator> children;
	//! STRUCT: the field indexes sorted by field name, sorted on first use
	mutable vector<idx_t> sorted_fields;
	//! Whether every child is built
	mutable bool fields_built = false;
};

class VariantNode;

//! A path of object keys resolved against the typed (shredded) schema of a vector, see
//! VariantIterator::ResolveTypedPath
class VariantTypedPath {
public:
	//! Whether the value of the path in this row is in the typed layer the path ends in
	bool IsTypedRow(idx_t row) const {
		return target && typed_rows.RowIsValid(row);
	}

private:
	//! The layer the path ends in, if every key of the path is a typed field
	optional_ptr<const ShreddedVariantIterator> target;
	//! The rows that are not NULL and have every object on the path typed
	ValidityMask typed_rows;
	//! Whether the rows of the target layer are the rows of the vector, i.e. no layer on the path has a selection
	bool aligned = false;

	friend class VariantIterator;
};

//! Shared state required to iterate a single VARIANT vector. Owns the vector iterators / flattened
//! vectors that the individual VariantNode cursors point into - so it must outlive any cursor.
class VariantIterator {
public:
	explicit VariantIterator(const Vector &variant);
	//! Build directly from the separate unshredded + shredded components (the STRUCT(unshredded, shredded)
	//! intermediate produced during unshredding, which is not itself a SHREDDED_VECTOR)
	VariantIterator(const Vector &unshredded, const Vector &shredded);

public:
	//! Whether the row is a (SQL) NULL variant
	bool RowIsValid(idx_t row) const;
	//! Returns a cursor pointing at the root value of the given row
	VariantNode Root(idx_t row) const;
	//! Resolves a path of object keys against the typed schema, and finds the rows whose value is in its typed layer.
	//! There are none if the vector is not shredded, or the path is empty, has an index or a key that is not typed.
	VariantTypedPath ResolveTypedPath(const vector<VariantPathComponent> &path, idx_t count) const;
	//! The value at a typed path in a typed row (MISSING if absent)
	VariantNode GetTypedPathValue(const VariantTypedPath &path, idx_t row) const;
	//! Whether the value at a typed path is missing in a typed row, read from the validity of the typed layers
	bool IsTypedPathMissing(const VariantTypedPath &path, idx_t row) const;
	//! The typed column of a typed path that ends in a primitive, if it holds the value of every row that has a value
	//! at the path other than a VARIANT null. The other rows are NULL in it.
	optional_ptr<const Vector> GetTypedPathColumn(const VariantTypedPath &path, idx_t count) const;

private:
	//! The "core": the unshredded component reader (plain vector iterators)
	UnshreddedVariantIterator unshredded;

	//! Whether the variant vector is shredded
	bool is_shredded = false;
	//! The shredded component - the (recursive) view of the root of the shredded tree
	ShreddedVariantIterator shredded_format;

	friend class VariantNode;
	friend class VariantArrayIterator;
	friend class VariantObjectIterator;
};

class VariantArrayIterator;
class VariantObjectIterator;
struct VariantNodeStorageAccess;

//! A lightweight cursor pointing at a single logical VARIANT value.
class VariantNode {
public:
	enum class Kind : uint8_t {
		NULL_VALUE, //! a (SQL/variant) NULL value
		MISSING,    //! an absent value (e.g. a missing object field)
		UNSHREDDED, //! a value living in the unshredded component
		SHREDDED    //! a value living in the shredded (typed) component
	};

public:
	VariantNode() : state(nullptr), kind(Kind::NULL_VALUE) {
	}

public:
	bool IsNull() const {
		return kind == Kind::NULL_VALUE;
	}
	bool IsMissing() const {
		return kind == Kind::MISSING;
	}

	//! The logical type of the value the cursor points at (see VariantDefaultType for OBJECT/ARRAY values)
	LogicalType GetType() const;
	//! The logical type id of the value the cursor points at (SQLNULL for a VARIANT NULL, STRUCT for an OBJECT,
	//! LIST for an ARRAY)
	LogicalTypeId GetTypeId() const;
	//! Returns the payload of a BOOLEAN value
	bool GetBool() const;

	//! Returns the fixed-width primitive payload loaded as T (e.g. GetData<int32_t>()). For a DECIMAL the
	//! payload follows the (width, scale) prefix, so T must match the physical type implied by the width.
	template <class T>
	T GetData() const {
		if (GetVariantType() == VariantLogicalType::DECIMAL) {
			return Load<T>(GetDecimal().value_ptr);
		}
		return Load<T>(GetDataPointer());
	}
	//! Returns the (variable-length) string payload of a VARCHAR/BLOB/BIGNUM/GEOMETRY/BITSTRING value
	string_t GetString() const;
	//! Returns the BIGNUM blob of a DECIMAL value wider than 38 digits
	string_t GetWideDecimal() const;
	//! Returns the (width, scale) of a DECIMAL value
	VariantDecimalProperties GetDecimalProperties() const {
		auto decimal = GetDecimal();
		return VariantDecimalProperties(decimal.width, decimal.scale);
	}

	//! Returns a pointer to the raw payload of a fixed-width primitive value
	const_data_ptr_t GetDataPointer() const;
	//! Returns the decimal payload of a DECIMAL value
	VariantDecimalData GetDecimal() const;

	//! Iterates the (key, value) children of an OBJECT value (merging shredded + unshredded) in the
	//! requested order. LEXICOGRAPHIC sorts by key (currently materialized + sorted up-front).
	VariantObjectIterator GetObjectChildren(VariantIterationOrder order = VariantIterationOrder::INTERNAL) const;
	//! Lazily iterates the element values of an ARRAY value
	VariantArrayIterator GetArrayChildren() const;

private:
	//! The storage-level type of the value the cursor points at
	VariantLogicalType GetVariantType() const;

	//! Resolve the shredded node (a "STRUCT(typed_value, [untyped_value_index])" wrapper, or a
	//! flattened primitive) at the given index into a concrete cursor
	static VariantNode ResolveShredded(const VariantIterator &state, const ShreddedVariantIterator &node, idx_t index,
	                                   idx_t row);

	static VariantNode MakeUnshredded(const VariantIterator &state, idx_t row, uint32_t value_index);
	static VariantNode MakeShredded(const VariantIterator &state, const ShreddedVariantIterator &content, idx_t index,
	                                idx_t row, uint32_t overlay_value_index);
	static VariantNode MakeNull(const VariantIterator &state);
	static VariantNode MakeMissing(const VariantIterator &state);

private:
	//! The owning iterator this value lives in (null only for a default-constructed cursor)
	optional_ptr<const VariantIterator> state;
	//! SHREDDED: the current layer in the shredded format tree (the resolved 'typed_value', i.e. the
	//! object struct, the array list, or the primitive)
	optional_ptr<const ShreddedVariantIterator> shredded_format;
	//! The row this value belongs to (used for the unshredded component / overlay lookups)
	uint32_t row = 0;
	union {
		//! UNSHREDDED: 0-based index into the 'values' array of the unshredded component
		uint32_t value_index = 0;
		//! SHREDDED: the (logical) index into shredded_format
		uint32_t shredded_index;
	};
	//! SHREDDED OBJECT: 1-based index into the unshredded component holding the leftover fields
	//! (0 means there is no leftover object to merge)
	uint32_t overlay_value_index = 0;
	Kind kind;

	friend class VariantIterator;
	friend class VariantArrayIterator;
	friend class VariantObjectIterator;
	friend struct VariantNodeStorageAccess;
};

inline VariantNode VariantNode::MakeUnshredded(const VariantIterator &state, idx_t row, uint32_t value_index) {
	VariantNode result;
	result.state = &state;
	result.kind = Kind::UNSHREDDED;
	result.row = UnsafeNumericCast<uint32_t>(row);
	result.value_index = value_index;
	return result;
}

//! Lazily iterates the element values of an ARRAY VariantNode. Random-access: no child cursor is
//! materialized until it is dereferenced.
class VariantArrayIterator {
public:
	explicit VariantArrayIterator(const VariantNode &array);

public:
	idx_t size() const {
		return length;
	}
	VariantNode operator[](idx_t i) const;
	//! The logical type id of element i (see VariantNode::GetTypeId), without materializing a cursor for it
	LogicalTypeId GetTypeId(idx_t i) const;

	class Iterator {
	public:
		Iterator(const VariantArrayIterator &parent, idx_t pos) : parent(parent), pos(pos) {
		}
		VariantNode operator*() const {
			return parent[pos];
		}
		Iterator &operator++() { // NOLINT: match stl API
			++pos;
			return *this;
		}
		bool operator!=(const Iterator &other) const {
			return pos != other.pos;
		}

	private:
		const VariantArrayIterator &parent;
		idx_t pos;
	};
	Iterator begin() const { // NOLINT: match stl API
		return Iterator(*this, 0);
	}
	Iterator end() const { // NOLINT: match stl API
		return Iterator(*this, length);
	}

private:
	//! The owning iterator this array's elements live in (always non-null for a real ARRAY node)
	reference<const VariantIterator> state;
	//! SHREDDED: the element layer of the array
	optional_ptr<const ShreddedVariantIterator> element_node;
	uint32_t row;
	uint32_t length;
	//! UNSHREDDED: the 'children' base index; SHREDDED: the list offset of the array's elements
	uint32_t base;
	bool shredded;
};

//! A single (key, value) entry of an OBJECT
struct VariantObjectEntry {
	string_t key;
	VariantNode value;
};

//! Iterates the (key, value) children of an OBJECT VariantNode, merging the shredded (typed)
//! fields with the leftover unshredded fields. There are two backing modes:
//!   - INTERNAL order: lazy forward iteration over the raw entries (skipping missing fields)
//!   - LEXICOGRAPHIC order: iterates the materialized + sorted 'ordered_entries'
class VariantObjectIterator {
public:
	VariantObjectIterator(const VariantNode &object, VariantIterationOrder order);

public:
	//! Forward iterator over the object entries. All modes are position-based, so the only difference is
	//! how an entry at a position is produced (see Load).
	class Iterator {
	public:
		Iterator(const VariantObjectIterator &parent, idx_t pos) : parent(parent), pos(pos) {
			Load();
		}
		const VariantObjectEntry &operator*() const {
			return current;
		}
		const VariantObjectEntry *operator->() const {
			return &current;
		}
		Iterator &operator++() { // NOLINT: match stl API
			++pos;
			Load();
			return *this;
		}
		bool operator!=(const Iterator &other) const {
			return pos != other.pos;
		}

	private:
		//! Loads the entry at the current position, skipping missing fields
		void Load();

	private:
		const VariantObjectIterator &parent;
		idx_t pos;
		VariantObjectEntry current;
	};
	Iterator begin() const { // NOLINT: match stl API
		return Iterator(*this, 0);
	}
	Iterator end() const { // NOLINT: match stl API
		return Iterator(*this, EndPos());
	}

	//! The entries sorted by key, only for LEXICOGRAPHIC order
	const vector<VariantObjectEntry> &GetOrderedEntries() const {
		D_ASSERT(order == VariantIterationOrder::LEXICOGRAPHIC);
		return ordered_entries;
	}

	//! The number of raw entries, including the fields missing in this row
	idx_t GetRawCount() const {
		return raw_count;
	}
	//! Materializes the entry at the given raw position (before missing-field skipping)
	VariantObjectEntry RawEntry(idx_t raw_pos) const;
	//! The key of the entry at the given raw position, without materializing its value
	string_t RawKey(idx_t raw_pos) const;
	//! The value of the entry at the given raw position, without reading its key
	VariantNode RawValue(idx_t raw_pos) const;
	//! The typed fields of a shredded object, the same for every row of a vector. Null for an unshredded object.
	optional_ptr<const ShreddedVariantIterator> GetTypedFields() const {
		return content;
	}
	//! The number of typed fields, which are the first raw entries
	idx_t GetTypedFieldCount() const {
		return typed_field_count;
	}
	//! The value of a typed field of a shredded object, MISSING if the field is absent in this row
	VariantNode TypedFieldValue(idx_t field) const;

private:
	//! The end position in the iteration space
	idx_t EndPos() const {
		return order == VariantIterationOrder::LEXICOGRAPHIC ? ordered_entries.size() : raw_count;
	}
	//! Whether the raw position is a typed field of a shredded object
	bool IsTypedField(idx_t raw_pos) const {
		return raw_pos < typed_field_count;
	}
	//! The 'children' index of an unshredded entry or of a leftover entry of a shredded object
	idx_t UntypedChildIndex(idx_t raw_pos) const {
		return untyped_base + (raw_pos - typed_field_count);
	}

private:
	//! The owning iterator this object's values live in (always non-null for a real OBJECT node)
	reference<const VariantIterator> state;
	//! SHREDDED: the object's typed struct layer
	optional_ptr<const ShreddedVariantIterator> content;
	//! LEXICOGRAPHIC: the entries materialized and sorted by key up-front
	vector<VariantObjectEntry> ordered_entries;
	uint32_t row;
	//! Total number of raw entries (typed fields + leftover fields), before missing-field skipping
	uint32_t raw_count;
	//! The number of typed fields, 0 for an unshredded object
	uint32_t typed_field_count = 0;
	//! The 'children' base index of the untyped entries: the unshredded object, or the leftover (overlay) object
	uint32_t untyped_base = 0;
	//! SHREDDED: the index of the object in its typed struct layer
	uint32_t shredded_index = 0;
	VariantIterationOrder order;

	friend class Iterator;
};

inline VariantNode VariantObjectIterator::TypedFieldValue(idx_t field) const {
	D_ASSERT(IsTypedField(field));
	//! Struct fields share the index of their parent
	return VariantNode::ResolveShredded(state.get(), content->GetChild(field), shredded_index, row);
}

inline string_t VariantObjectIterator::RawKey(idx_t raw_pos) const {
	if (IsTypedField(raw_pos)) {
		return content->field_names[raw_pos];
	}
	auto &unshredded = state.get().unshredded;
	return unshredded.GetKey(row, unshredded.GetKeysIndex(row, UntypedChildIndex(raw_pos)));
}

inline VariantNode VariantObjectIterator::RawValue(idx_t raw_pos) const {
	if (IsTypedField(raw_pos)) {
		return TypedFieldValue(raw_pos);
	}
	auto &state_ref = state.get();
	return VariantNode::MakeUnshredded(state_ref, row,
	                                   state_ref.unshredded.GetValuesIndex(row, UntypedChildIndex(raw_pos)));
}

//! Specialization of VectorIterator for VectorVariantType.
//! Iterates over a VARIANT vector, handing out a VariantNode cursor per row via operator[].
//! The cursors point back into the owned VariantIterator, so this iterator must outlive them.
template <>
class VectorIterator<VectorVariantType> {
public:
	explicit VectorIterator(const Vector &vector) : state(vector), count(vector.size()) {
	}

public:
	//! Returns a cursor pointing at the root VARIANT value of the given row
	VariantNode operator[](idx_t row) const {
		return state.Root(row);
	}
	//! Whether the row is a valid (non-NULL) variant
	bool RowIsValid(idx_t row) const {
		return state.RowIsValid(row);
	}
	//! See VariantIterator::ResolveTypedPath
	VariantTypedPath ResolveTypedPath(const vector<VariantPathComponent> &path, idx_t row_count) const {
		return state.ResolveTypedPath(path, row_count);
	}
	//! See VariantIterator::GetTypedPathValue
	VariantNode GetTypedPathValue(const VariantTypedPath &path, idx_t row) const {
		return state.GetTypedPathValue(path, row);
	}
	//! See VariantIterator::IsTypedPathMissing
	bool IsTypedPathMissing(const VariantTypedPath &path, idx_t row) const {
		return state.IsTypedPathMissing(path, row);
	}
	//! See VariantIterator::GetTypedPathColumn
	optional_ptr<const Vector> GetTypedPathColumn(const VariantTypedPath &path, idx_t row_count) const {
		return state.GetTypedPathColumn(path, row_count);
	}
	idx_t size() const {
		return count;
	}

	class Iterator {
	public:
		Iterator(const VectorIterator &parent, idx_t index) : parent(parent), index(index) {
		}
		VariantNode operator*() const {
			return parent[index];
		}
		Iterator &operator++() { // NOLINT: match stl API
			++index;
			return *this;
		}
		bool operator!=(const Iterator &other) const {
			return index != other.index;
		}

	private:
		const VectorIterator &parent;
		idx_t index;
	};
	Iterator begin() const { // NOLINT: match stl API
		return Iterator(*this, 0);
	}
	Iterator end() const { // NOLINT: match stl API
		return Iterator(*this, count);
	}

private:
	VariantIterator state;
	idx_t count;
};

} // namespace duckdb

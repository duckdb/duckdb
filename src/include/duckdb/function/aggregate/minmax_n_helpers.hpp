#pragma once

#include "duckdb/function/aggregate_function_input.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/enums/order_type.hpp"
#include "duckdb/function/aggregate_function_decl.hpp"
#include "duckdb/function/create_sort_key.hpp"
#include <new>

namespace duckdb {

//! The min/max/arg_min/arg_max "n" aggregates require the requested n to be strictly smaller than this value
static constexpr int64_t MIN_MAX_N_MAX_VALUE = 1000000;

// For basic types
template <class T>
struct HeapEntry {
	T value;

	void Assign(ArenaAllocator &allocator, const T &val) {
		value = val;
	}
};

// For strings that require arena allocation
template <>
struct HeapEntry<string_t> {
	string_t value;
	uint32_t capacity;
	data_ptr_t allocated_data;

	HeapEntry() : value(), capacity(0), allocated_data(nullptr) {
	}

	// Not copyable
	HeapEntry(const HeapEntry &other) = delete;
	HeapEntry &operator=(const HeapEntry &other) = delete;

	// But movable
	HeapEntry(HeapEntry &&other) noexcept {
		if (other.value.IsInlined()) {
			value = other.value;
			capacity = 0;
			allocated_data = nullptr;
		} else {
			capacity = other.capacity;
			allocated_data = other.allocated_data;
			value = string_t(const_char_ptr_cast(allocated_data), UnsafeNumericCast<uint32_t>(other.value.GetSize()));
			other.allocated_data = nullptr;
		}
	}

	HeapEntry &operator=(HeapEntry &&other) noexcept {
		if (other.value.IsInlined()) {
			value = other.value;
		} else {
			capacity = other.capacity;
			allocated_data = other.allocated_data;
			value = string_t(const_char_ptr_cast(allocated_data), UnsafeNumericCast<uint32_t>(other.value.GetSize()));
			other.allocated_data = nullptr;
		}
		return *this;
	}

	void Assign(ArenaAllocator &allocator, const string_t &new_val) {
		if (new_val.IsInlined()) {
			value = new_val;
			return;
		}

		// Short path for first assignment
		if (allocated_data == nullptr) {
			auto new_size = UnsafeNumericCast<uint32_t>(new_val.GetSize());
			auto new_capacity = NextPowerOfTwo(new_size);
			if (new_capacity > string_t::MAX_STRING_SIZE) {
				throw InvalidInputException("Resulting string/blob too large!");
			}
			capacity = UnsafeNumericCast<uint32_t>(new_capacity);
			allocated_data = allocator.Allocate(capacity);
			memcpy(allocated_data, new_val.GetData(), new_size);
			value = string_t(const_char_ptr_cast(allocated_data), new_size);
			return;
		}

		// double allocation until value fits
		if (capacity < new_val.GetSize()) {
			auto old_size = capacity;
			auto new_size = UnsafeNumericCast<uint32_t>(new_val.GetSize());
			auto new_capacity = NextPowerOfTwo(new_size);
			if (new_capacity > string_t::MAX_STRING_SIZE) {
				throw InvalidInputException("Resulting string/blob too large!");
			}
			do {
				capacity *= 2;
			} while (capacity < new_val.GetSize());
			allocated_data = allocator.Reallocate(allocated_data, old_size, capacity);
		}
		auto new_size = UnsafeNumericCast<uint32_t>(new_val.GetSize());
		memcpy(allocated_data, new_val.GetData(), new_size);
		value = string_t(const_char_ptr_cast(allocated_data), new_size);
	}
};

//! Grows a heap's slot array towards its capacity: doubling, then straight to the capacity once it exceeds
//! capacity / grow_to_capacity_divisor. A larger divisor abandons fewer arrays in heaps that fill up, but
//! over-allocates more in heaps that stay small.
template <class ENTRY>
ENTRY *GrowHeap(ArenaAllocator &allocator, ENTRY *heap, idx_t &allocated_capacity, const idx_t capacity,
                const idx_t required, const idx_t grow_to_capacity_divisor) {
	D_ASSERT(allocated_capacity < required && required <= capacity);
	const auto old_allocated_capacity = allocated_capacity;
	if (allocated_capacity == 0) {
		allocated_capacity = 1;
	} else if (allocated_capacity > capacity / grow_to_capacity_divisor) {
		allocated_capacity = capacity;
	} else {
		if (!TryMultiplyOperator::Operation(allocated_capacity, static_cast<idx_t>(2), allocated_capacity)) {
			throw OutOfRangeException("Overflow of 'allocated_capacity' in GrowHeap");
		}
	}
	allocated_capacity = MaxValue(allocated_capacity, required);

	const auto old_size = old_allocated_capacity * sizeof(ENTRY);
	idx_t new_size;
	if (!TryMultiplyOperator::Operation(allocated_capacity, static_cast<idx_t>(sizeof(ENTRY)), new_size)) {
		throw OutOfRangeException("Overflow of 'new_size' in GrowHeap");
	}
	auto ptr = heap ? allocator.ReallocateAligned(reinterpret_cast<data_ptr_t>(heap), old_size, new_size)
	                : allocator.AllocateAligned(new_size);
	memset(ptr + old_size, 0, new_size - old_size);
	return reinterpret_cast<ENTRY *>(ptr);
}

template <class T, class T_COMPARATOR>
class UnaryAggregateHeap {
public:
	UnaryAggregateHeap() = default;

	UnaryAggregateHeap(ArenaAllocator &allocator, idx_t capacity_p) {
		Initialize(allocator, capacity_p);
	}

	void Initialize(ArenaAllocator &allocator, const idx_t capacity_p) {
		capacity = capacity_p;
		allocated_capacity = 0;
		heap = nullptr;
		size = 0;
	}

	bool IsEmpty() const {
		return size == 0;
	}
	idx_t Size() const {
		return size;
	}
	idx_t Capacity() const {
		return capacity;
	}

	void Insert(ArenaAllocator &allocator, const T &value) {
		D_ASSERT(capacity != 0); // must be initialized

		// If the heap is not full, insert the value into a new slot
		if (size < capacity) {
			if (size == allocated_capacity) {
				heap = GrowHeap(allocator, heap, allocated_capacity, capacity, size + 1, GROW_TO_CAPACITY_DIVISOR);
			}
			heap[size++].Assign(allocator, value);
			std::push_heap(heap, heap + size, Compare);
		}
		// If the heap is full, check if the value is greater than the smallest value in the heap
		// If it is, assign the new value to the slot and re-heapify
		else if (T_COMPARATOR::Operation(value, heap[0].value)) {
			std::pop_heap(heap, heap + size, Compare);
			heap[size - 1].Assign(allocator, value);
			std::push_heap(heap, heap + size, Compare);
		}
		D_ASSERT(std::is_heap(heap, heap + size, Compare));
	}

	void Insert(ArenaAllocator &allocator, const UnaryAggregateHeap &other) {
		for (idx_t slot = 0; slot < other.Size(); slot++) {
			Insert(allocator, other.heap[slot].value);
		}
	}

	//! Appends a slot without restoring the heap order
	void AppendSlot(ArenaAllocator &allocator, const T &value) {
		D_ASSERT(size < capacity);
		if (size == allocated_capacity) {
			heap = GrowHeap(allocator, heap, allocated_capacity, capacity, size + 1, GROW_TO_CAPACITY_DIVISOR);
		}
		heap[size++].Assign(allocator, value);
	}

	//! Pre-allocates exactly n slots (the state import knows the final size up front)
	void Reserve(ArenaAllocator &allocator, idx_t n) {
		if (n > allocated_capacity) {
			heap = GrowHeap(allocator, heap, allocated_capacity, capacity, n, GROW_TO_CAPACITY_DIVISOR);
		}
	}

	//! Restores the heap order after AppendSlot - a valid heap keeps its slot order
	void RestoreHeap() {
		if (!std::is_heap(heap, heap + size, Compare)) {
			std::make_heap(heap, heap + size, Compare);
		}
	}

	//! Slot indexes in the order the heap would sort to, leaving the heap intact for later reads and inserts. The
	//! indexes in heap order form the same heap, so sorting them as a heap yields the same order, ties included.
	void SortedSlots(vector<idx_t> &order) const {
		order.resize(size);
		for (idx_t slot = 0; slot < size; slot++) {
			order[slot] = slot;
		}
		std::sort_heap(order.begin(), order.end(),
		               [this](idx_t left, idx_t right) { return Compare(heap[left], heap[right]); });
	}

	const HeapEntry<T> &GetSlot(idx_t slot) const {
		return heap[slot];
	}

	static const T &GetValue(const HeapEntry<T> &slot) {
		return slot.value;
	}

private:
	static bool Compare(const HeapEntry<T> &left, const HeapEntry<T> &right) {
		return T_COMPARATOR::Operation(left.value, right.value);
	}

	//! Take all n slots once the heap holds more than n / 32: fewer abandoned arrays in heaps that fill up
	static constexpr idx_t GROW_TO_CAPACITY_DIVISOR = 32;

	idx_t capacity = 0;
	idx_t allocated_capacity = 0;
	HeapEntry<T> *heap = nullptr;
	idx_t size = 0;
};

struct List {
	uint32_t capacity;
	uint32_t size;
	List *next;
};

template <class K, class V, class K_COMPARATOR>
class BinaryAggregateHeap {
	using STORAGE_TYPE = pair<HeapEntry<K>, HeapEntry<V>>;

public:
	BinaryAggregateHeap() = default;

	BinaryAggregateHeap(ArenaAllocator &allocator, idx_t capacity_p) {
		Initialize(allocator, capacity_p);
	}

	void Initialize(ArenaAllocator &allocator, const idx_t capacity_p) {
		capacity = capacity_p;
		allocated_capacity = 0;
		heap = nullptr;
		size = 0;
	}

	bool IsEmpty() const {
		return size == 0;
	}
	idx_t Size() const {
		return size;
	}
	idx_t Capacity() const {
		return capacity;
	}

	void Insert(ArenaAllocator &allocator, const K &key, const V &value) {
		D_ASSERT(capacity != 0); // must be initialized

		// If the heap is not full, insert the value into a new slot
		if (size < capacity) {
			if (size == allocated_capacity) {
				heap = GrowHeap(allocator, heap, allocated_capacity, capacity, size + 1, GROW_TO_CAPACITY_DIVISOR);
			}
			heap[size].first.Assign(allocator, key);
			heap[size].second.Assign(allocator, value);
			size++;
			std::push_heap(heap, heap + size, Compare);
		}
		// If the heap is full, check if the value is greater than the smallest value in the heap
		// If it is, assign the new value to the slot and re-heapify
		else if (K_COMPARATOR::Operation(key, heap[0].first.value)) {
			std::pop_heap(heap, heap + size, Compare);
			heap[size - 1].first.Assign(allocator, key);
			heap[size - 1].second.Assign(allocator, value);
			std::push_heap(heap, heap + size, Compare);
		}
		D_ASSERT(std::is_heap(heap, heap + size, Compare));
	}

	void Insert(ArenaAllocator &allocator, const BinaryAggregateHeap &other) {
		for (idx_t slot = 0; slot < other.Size(); slot++) {
			Insert(allocator, other.heap[slot].first.value, other.heap[slot].second.value);
		}
	}

	//! Appends a slot without restoring the heap order
	void AppendSlot(ArenaAllocator &allocator, const K &key, const V &value) {
		D_ASSERT(size < capacity);
		if (size == allocated_capacity) {
			heap = GrowHeap(allocator, heap, allocated_capacity, capacity, size + 1, GROW_TO_CAPACITY_DIVISOR);
		}
		heap[size].first.Assign(allocator, key);
		heap[size].second.Assign(allocator, value);
		size++;
	}

	//! Pre-allocates exactly n slots (the state import knows the final size up front)
	void Reserve(ArenaAllocator &allocator, idx_t n) {
		if (n > allocated_capacity) {
			heap = GrowHeap(allocator, heap, allocated_capacity, capacity, n, GROW_TO_CAPACITY_DIVISOR);
		}
	}

	//! Restores the heap order after AppendSlot - a valid heap keeps its slot order
	void RestoreHeap() {
		if (!std::is_heap(heap, heap + size, Compare)) {
			std::make_heap(heap, heap + size, Compare);
		}
	}

	//! Slot indexes in the order the heap would sort to, leaving the heap intact for later reads and inserts. The
	//! indexes in heap order form the same heap, so sorting them as a heap yields the same order, ties included.
	void SortedSlots(vector<idx_t> &order) const {
		order.resize(size);
		for (idx_t slot = 0; slot < size; slot++) {
			order[slot] = slot;
		}
		std::sort_heap(order.begin(), order.end(),
		               [this](idx_t left, idx_t right) { return Compare(heap[left], heap[right]); });
	}

	const STORAGE_TYPE &GetSlot(idx_t slot) const {
		return heap[slot];
	}

	static const V &GetValue(const STORAGE_TYPE &slot) {
		return slot.second.value;
	}

private:
	static bool Compare(const STORAGE_TYPE &left, const STORAGE_TYPE &right) {
		return K_COMPARATOR::Operation(left.first.value, right.first.value);
	}

	//! Take all n slots past n / 2; an earlier jump makes sparse arg_max heaps several times larger
	static constexpr idx_t GROW_TO_CAPACITY_DIVISOR = 2;

	idx_t capacity = 0;
	idx_t allocated_capacity = 0;
	STORAGE_TYPE *heap = nullptr;
	idx_t size = 0;
};

enum class ArgMinMaxNullHandling { IGNORE_ANY_NULL, HANDLE_ARG_NULL, HANDLE_ANY_NULL };

struct ArgMinMaxFunctionData : FunctionData {
	explicit ArgMinMaxFunctionData(ArgMinMaxNullHandling null_handling_p = ArgMinMaxNullHandling::IGNORE_ANY_NULL,
	                               bool nulls_last_p = true)
	    : null_handling(null_handling_p), nulls_last(nulls_last_p) {
	}

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<ArgMinMaxFunctionData>();
		copy->null_handling = null_handling;
		copy->nulls_last = nulls_last;
		return std::move(copy);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<ArgMinMaxFunctionData>();
		return other.null_handling == null_handling && other.nulls_last == nulls_last;
	}

	ArgMinMaxNullHandling null_handling;
	bool nulls_last;
};

//------------------------------------------------------------------------------
// Specializations for fixed size types, strings, and anything else (using sortkey)
//------------------------------------------------------------------------------
template <class T>
struct MinMaxFixedValue {
	using TYPE = T;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return UnifiedVectorFormat::GetData<T>(format)[idx];
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		FlatVector::GetDataMutable<T>(vector)[idx] = value;
	}

	// Nothing to do here
	static EXTRA_STATE CreateExtraState(idx_t count) {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &, UnifiedVectorFormat &format, const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

struct MinMaxStringValue {
	using TYPE = string_t;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return UnifiedVectorFormat::GetData<string_t>(format)[idx];
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		FlatVector::GetDataMutable<string_t>(vector)[idx] = StringVector::AddStringOrBlob(vector, value);
	}

	// Nothing to do here
	static EXTRA_STATE CreateExtraState(idx_t count) {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &, UnifiedVectorFormat &format, const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

// Use sort key to serialize/deserialize values
struct MinMaxFallbackValue {
	using TYPE = string_t;
	using EXTRA_STATE = Vector;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return UnifiedVectorFormat::GetData<string_t>(format)[idx];
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		auto order_by_null_type = nulls_last ? OrderByNullType::NULLS_LAST : OrderByNullType::NULLS_FIRST;
		OrderModifiers modifiers(OrderType::ASCENDING, order_by_null_type);
		CreateSortKeyHelpers::DecodeSortKey(value, vector, idx, modifiers);
	}

	static EXTRA_STATE CreateExtraState(idx_t count) {
		return Vector(LogicalType::BLOB, MaxValue<idx_t>(count, 1));
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &extra_state, UnifiedVectorFormat &format,
	                        const bool nulls_last) {
		auto order_by_null_type = nulls_last ? OrderByNullType::NULLS_LAST : OrderByNullType::NULLS_FIRST;
		const OrderModifiers modifiers(OrderType::ASCENDING, order_by_null_type);
		CreateSortKeyHelpers::CreateSortKeyWithValidity(input, extra_state, modifiers);
		extra_state.ToUnifiedFormat(format);
	}
};

template <class T, bool NULLS_LAST>
struct ValueOrNull {
	T value;
	bool is_valid;

	bool operator==(const ValueOrNull &other) const {
		return is_valid == other.is_valid && value == other.value;
	}

	bool operator>(const ValueOrNull &other) const {
		if (is_valid && other.is_valid) {
			return GreaterThan::Operation(value, other.value);
		}
		if (!is_valid && !other.is_valid) {
			return false;
		}

		return is_valid ^ NULLS_LAST;
	}
};

template <class T, bool NULLS_LAST>
struct MinMaxFixedValueOrNull {
	using TYPE = ValueOrNull<T, NULLS_LAST>;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return TYPE {UnifiedVectorFormat::GetData<T>(format)[idx], format.validity.RowIsValid(idx)};
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		FlatVector::ValidityMutable(vector).Set(idx, value.is_valid);
		FlatVector::GetDataMutable<T>(vector)[idx] = value.value;
	}

	static EXTRA_STATE CreateExtraState(idx_t count) {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &extra_state, UnifiedVectorFormat &format,
	                        const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

// Width-erased fixed-size payload for arg_min/arg_max (never compared, only stored and copied)
template <class T>
struct MinMaxFixedPayload {
	static_assert(std::is_trivially_copyable_v<T>, "MinMaxFixedPayload requires a trivially copyable type");
	using TYPE = T;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		D_ASSERT(TypeIsConstantSize(format.physical_type) && GetTypeIdSize(format.physical_type) == sizeof(T));
		TYPE result;
		memcpy(&result, format.data + idx * sizeof(T), sizeof(T));
		return result;
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		D_ASSERT(TypeIsConstantSize(vector.GetType().InternalType()) &&
		         GetTypeIdSize(vector.GetType().InternalType()) == sizeof(T));
		memcpy(FlatVector::GetDataMutable(vector) + idx * sizeof(T), &value, sizeof(T));
	}

	static EXTRA_STATE CreateExtraState(idx_t count) {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &, UnifiedVectorFormat &format, const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

template <class T>
struct PayloadOrNull {
	T value;
	bool is_valid;
};

template <class T>
struct MinMaxFixedPayloadOrNull {
	static_assert(std::is_trivially_copyable_v<T>, "MinMaxFixedPayloadOrNull requires a trivially copyable type");
	using TYPE = PayloadOrNull<T>;
	using EXTRA_STATE = bool;

	static TYPE Create(const UnifiedVectorFormat &format, const idx_t idx) {
		return TYPE {MinMaxFixedPayload<T>::Create(format, idx), format.validity.RowIsValid(idx)};
	}

	static void Assign(Vector &vector, const idx_t idx, const TYPE &value, const bool nulls_last) {
		FlatVector::ValidityMutable(vector).Set(idx, value.is_valid);
		if (value.is_valid) {
			MinMaxFixedPayload<T>::Assign(vector, idx, value.value, nulls_last);
		}
	}

	static EXTRA_STATE CreateExtraState(idx_t count) {
		return false;
	}

	static void PrepareData(const Vector &input, EXTRA_STATE &, UnifiedVectorFormat &format, const bool nulls_last) {
		input.ToUnifiedFormat(format);
	}
};

//------------------------------------------------------------------------------
// MinMaxN Operation (common for both ArgMinMaxN and MinMaxN)
//------------------------------------------------------------------------------
//! Per-state accessors for the shared (non-template) export driver
struct MinMaxNSharedOps {
	//! Number of entries in the state's heap; 0 when the state is uninitialized
	idx_t (*heap_size)(const_data_ptr_t state);
	//! Capacity (n) of the state's heap; only called on states with a non-empty heap
	idx_t (*heap_capacity)(const_data_ptr_t state);
	//! Exports the heap's slots in heap order into entries, advancing entry_idx
	void (*export_slots)(const_data_ptr_t state, Vector &entries, idx_t &entry_idx, bool nulls_last);
};

enum class MinMaxNImportError { NULL_N_OR_ENTRIES, INVALID_N, MORE_ENTRIES_THAN_N };

//! The shared part of a state import: the input rows, flattened, and their per-row validation
class MinMaxNImportInput {
public:
	explicit MinMaxNImportInput(AggregateImportInputData &input);

	//! Validates row i and returns its n and entry list. Returns false when the row imports as an empty state: a NULL
	//! row, or an empty entry list (an empty heap exports as NULL). The checks run per row and stay inline; only the
	//! throws are shared
	bool ValidateRow(idx_t i, idx_t &n, list_entry_t &list) const {
		const auto row = rows[i];
		if (!row.IsValid()) {
			return false;
		}
		const auto n_entry = row.GetChildValue<0>();
		const auto list_entry = row.GetChildValue<1>();
		if (!n_entry.IsValid() || !list_entry.IsValid()) {
			ThrowInvalidRow(MinMaxNImportError::NULL_N_OR_ENTRIES);
		}
		const auto n_value = n_entry.GetValue();
		if (n_value <= 0 || n_value >= MIN_MAX_N_MAX_VALUE) {
			ThrowInvalidRow(MinMaxNImportError::INVALID_N);
		}
		list = list_entry.GetValue();
		if (list.length > UnsafeNumericCast<idx_t>(n_value)) {
			ThrowInvalidRow(MinMaxNImportError::MORE_ENTRIES_THAN_N);
		}
		n = UnsafeNumericCast<idx_t>(n_value);
		// an empty heap exports as NULL, so it imports as an empty state too
		return list.length != 0;
	}

	//! The entries of all rows
	const Vector &Entries() const {
		return *entries;
	}
	idx_t EntryCount() const {
		return entry_count;
	}

public:
	//! Number of rows
	const idx_t count;
	bool nulls_last = true;
	bool reject_nulls = true;

private:
	[[noreturn]] static void ThrowInvalidRow(MinMaxNImportError error);

private:
	//! The input, flattened so the list children can be read by position
	Vector input_vec;
	//! Typed per-row access to the input's (n, entries) fields
	VectorIterator<VectorStructType<int64_t, list_entry_t>> rows;
	optional_ptr<const Vector> entries;
	idx_t entry_count = 0;
};

//! The shared part of a finalize: the result list, reserved for the new entries, and its writers. The per-row loops
//! stay with the heap type, so the slot reads inline
class MinMaxNFinalizeOutput {
public:
	MinMaxNFinalizeOutput(AggregateFinalizeInputData &input_data, Vector &result, idx_t count, idx_t offset,
	                      idx_t new_entries);

	//! Writes a NULL result for a state without entries
	void WriteNull() {
		result_data.WriteNull();
	}
	//! Writes the list entry of a state with heap_size entries, which the caller then appends to child_data
	void WriteList(idx_t heap_size) {
		result_data.WriteValue(list_entry_t(current_offset, heap_size));
	}
	//! Sets the list size once all entries are written
	void Finish(Vector &result);

public:
	const bool nulls_last;
	Vector &child_data;
	idx_t current_offset;
	vector<idx_t> sorted_slots;

private:
	const idx_t new_entries;
	const idx_t old_len;
	VectorWriter<list_entry_t> result_data;
};

//! Shared driver: every heap/entry type runs the same scaffolding, only the slot accessors differ
void MinMaxNExportStateShared(Vector &state_vector, AggregateFinalizeInputData &input_data, Vector &result, idx_t count,
                              idx_t offset, const MinMaxNSharedOps &ops);

struct MinMaxNOperation {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &aggr_input) {
		if (!source.is_initialized) {
			// source is empty, nothing to do
			return;
		}

		if (!target.is_initialized) {
			target.Initialize(aggr_input.allocator, source.heap.Capacity());
		} else if (source.heap.Capacity() != target.heap.Capacity()) {
			throw InvalidInputException("Mismatched n values in min/max/arg_min/arg_max");
		}

		// Merge the heaps
		target.heap.Insert(aggr_input.allocator, source.heap);
	}

	template <class STATE>
	static idx_t HeapSize(const STATE &state) {
		return state.is_initialized ? state.heap.Size() : 0;
	}

	template <class STATE>
	static void WriteSortedSlots(const STATE &state, Vector &child_data, idx_t &current_offset,
	                             vector<idx_t> &sorted_slots, bool nulls_last) {
		// Read the heap in sorted order without disturbing it: a state can be read again and updated afterwards
		state.heap.SortedSlots(sorted_slots);
		for (const auto slot : sorted_slots) {
			STATE::VAL_TYPE::Assign(child_data, current_offset++, state.heap.GetValue(state.heap.GetSlot(slot)),
			                        nulls_last);
		}
	}

	//! Callbacks for the shared export driver, the only place that recovers STATE from a byte pointer
	template <class STATE>
	static idx_t SharedHeapSize(const_data_ptr_t state_p) {
		return HeapSize(*reinterpret_cast<const STATE *>(state_p));
	}

	template <class STATE>
	static idx_t SharedHeapCapacity(const_data_ptr_t state_p) {
		return reinterpret_cast<const STATE *>(state_p)->heap.Capacity();
	}

	template <class STATE>
	static void SharedExportSlots(const_data_ptr_t state_p, Vector &entries, idx_t &entry_idx, bool nulls_last) {
		auto &state = *reinterpret_cast<const STATE *>(state_p);
		for (idx_t slot = 0; slot < state.heap.Size(); slot++) {
			state.ExportSlot(entries, entry_idx++, slot, nulls_last);
		}
	}

	template <class STATE>
	static const MinMaxNSharedOps &GetSharedOps() {
		static constexpr MinMaxNSharedOps OPS = {SharedHeapSize<STATE>, SharedHeapCapacity<STATE>,
		                                         SharedExportSlots<STATE>};
		return OPS;
	}

	template <class STATE>
	static void Finalize(Vector &state_vector, AggregateFinalizeInputData &input_data, Vector &result, idx_t count,
	                     idx_t offset) {
		auto states = state_vector.Values<STATE *>();

		// Count the number of new entries
		idx_t new_entries = 0;
		for (idx_t i = 0; i < count; i++) {
			new_entries += HeapSize(*states[i].GetValue());
		}

		MinMaxNFinalizeOutput output(input_data, result, count, offset, new_entries);
		for (idx_t i = 0; i < count; i++) {
			const auto &state = *states[i].GetValue();
			const auto heap_size = HeapSize(state);
			if (heap_size == 0) {
				output.WriteNull();
				continue;
			}
			output.WriteList(heap_size);
			WriteSortedSlots(state, output.child_data, output.current_offset, output.sorted_slots, output.nulls_last);
		}
		output.Finish(result);
	}

	static bool IgnoreNull() {
		return true;
	}

	//! Reads the n of a row and checks that it is in range
	static idx_t ReadN(const UnifiedVectorFormat &n_format, idx_t row, const char *fun_name) {
		const auto nidx = n_format.sel->get_index(row);
		if (!n_format.validity.RowIsValid(nidx)) {
			throw InvalidInputException("Invalid input for %s: n value cannot be NULL", string(fun_name));
		}
		const auto nval = UnifiedVectorFormat::GetData<int64_t>(n_format)[nidx];
		if (nval <= 0) {
			throw InvalidInputException("Invalid input for %s: n value must be > 0", string(fun_name));
		}
		if (nval >= MIN_MAX_N_MAX_VALUE) {
			throw InvalidInputException("Invalid input for %s: n value must be < %d", string(fun_name),
			                            MIN_MAX_N_MAX_VALUE);
		}
		return UnsafeNumericCast<idx_t>(nval);
	}

	//! Initializes the state with n, or checks that n matches the n it was initialized with
	template <class STATE>
	static void InitializeOrCheckN(STATE &state, ArenaAllocator &allocator, idx_t n) {
		if (!state.is_initialized) {
			state.Initialize(allocator, n);
		} else if (state.heap.Capacity() != n) {
			throw InvalidInputException("Mismatched n values in min/max/arg_min/arg_max");
		}
	}

	//! Exported state: STRUCT(n, entries LIST(entry)) - the heap slots in heap order, NULL if no value was added
	static AggregateStateLayout GetStateType(AggregateLayoutInput &input, const LogicalType &entry_type) {
		child_list_t<LogicalType> children;
		children.emplace_back("n", LogicalType::BIGINT);
		children.emplace_back("entries", LogicalType::LIST(entry_type));
		AggregateStateLayout layout;
		layout.type = LogicalType::STRUCT(std::move(children));
		layout.total_state_size = AlignValue(input.function.GetStateSize(input.bind_data.get()));
		layout.spill_opaque_arena_memory = true;
		return layout;
	}

	//! States with different n values cannot be combined, so a per-row n cannot export its states.
	//! A per-row n is also kept off the streaming window.
	static void BindPerRowN(BoundAggregateFunction &function) {
		function.GetCallbacks().get_state_type = nullptr;
		function.SetCanStream(false);
	}

	template <class STATE>
	static void ExportState(Vector &state_vector, AggregateFinalizeInputData &input_data, Vector &result, idx_t count,
	                        idx_t offset) {
		MinMaxNExportStateShared(state_vector, input_data, result, count, offset, GetSharedOps<STATE>());
	}

	template <class STATE>
	static void ImportState(AggregateImportInputData &input) {
		MinMaxNImportInput rows(input);
		typename STATE::ImportData entries(rows.Entries(), rows.EntryCount(), rows.nulls_last);
		for (idx_t i = 0; i < rows.count; i++) {
			idx_t n;
			list_entry_t list;
			if (!rows.ValidateRow(i, n, list)) {
				continue;
			}
			auto &state = *reinterpret_cast<STATE *>(input.dest_buffer + i * input.layout.total_state_size);
			state.Initialize(input.allocator, n);
			state.heap.Reserve(input.allocator, list.length);
			for (idx_t entry_idx = list.offset; entry_idx < list.offset + list.length; entry_idx++) {
				state.ImportSlot(input.allocator, entries, entry_idx, rows.reject_nulls);
			}
			state.heap.RestoreHeap();
		}
	}
};

} // namespace duckdb

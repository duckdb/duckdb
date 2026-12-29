#include "catch.hpp"
#include "vector_buffer_lifetime.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector_cache.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"

#include <atomic>
#include <thread>

using namespace duckdb; // NOLINT

TEST_CASE("StandardVectorBuffer validity capacity covers all entries", "[vector_buffer]") {
	const idx_t count = 2 * STANDARD_VECTOR_SIZE + 7;
	const idx_t type_size = sizeof(int64_t);

	SECTION("external data pointer") {
		auto storage = Allocator::DefaultAllocator().Allocate(count * type_size);
		StandardVectorBuffer buffer(storage.get(), count_t(count), type_size);
		REQUIRE(buffer.GetValidityMask().Capacity() >= count);
		// the covering capacity is metadata only: an all-valid mask must stay unallocated
		REQUIRE(buffer.GetValidityMask().CannotHaveNull());
		REQUIRE(buffer.GetValidityMask().GetAllocationSize() == 0);
		// on a fixed build this read passes the DEBUG capacity check in RowIsValid
		REQUIRE(buffer.GetValidityMask().RowIsValid(count - 1));
	}
	SECTION("owned allocation") {
		auto data = Allocator::DefaultAllocator().Allocate(count * type_size);
		StandardVectorBuffer buffer(std::move(data), count_t(count), type_size);
		REQUIRE(buffer.GetValidityMask().Capacity() >= buffer.Capacity());
		REQUIRE(buffer.GetValidityMask().CannotHaveNull());
		REQUIRE(buffer.GetValidityMask().GetAllocationSize() == 0);
		REQUIRE(buffer.GetValidityMask().RowIsValid(count - 1));
	}
	SECTION("owned allocation larger than the count") {
		// the mask must cover the allocation-derived capacity, not just the count
		const idx_t small_count = STANDARD_VECTOR_SIZE / 2;
		auto data = Allocator::DefaultAllocator().Allocate(count * type_size);
		StandardVectorBuffer buffer(std::move(data), count_t(small_count), type_size);
		REQUIRE(buffer.Capacity() == count);
		REQUIRE(buffer.GetValidityMask().Capacity() >= count);
		REQUIRE(buffer.GetValidityMask().CannotHaveNull());
		REQUIRE(buffer.GetValidityMask().GetAllocationSize() == 0);
		REQUIRE(buffer.GetValidityMask().RowIsValid(count - 1));
	}
}

TEST_CASE("Cached vectors reuse validity without changing retained slices", "[vector_buffer]") {
	VectorCache cache(Allocator::DefaultAllocator(), LogicalType::BIGINT, MaxValue<idx_t>(STANDARD_VECTOR_SIZE, 4));
	Vector data(cache);
	auto &mask = FlatVector::ValidityMutable(data);
	REQUIRE(mask.CannotHaveNull());
	REQUIRE(mask.GetAllocationSize() == 0);
	const auto all_valid_size = data.GetDataSize(4);
	mask.SetInvalid(1);
	auto first_bitmap = mask.GetData();
	// Reset releases this in-place prefix before the next write.
	FlatVector::SetSize(data, count_t(4));
	data.Slice(data, 0, 3);
	REQUIRE(FlatVector::Validity(data).GetData() == first_bitmap);
	data.ResetFromCache(cache);
	REQUIRE(mask.CannotHaveNull());
	REQUIRE(mask.GetAllocationSize() == ValidityMask::STANDARD_MASK_SIZE);
	REQUIRE(data.GetDataSize(4) == all_valid_size);
	ValidityMask all_valid_copy = mask;
	REQUIRE(all_valid_copy.GetAllocationSize() == 0);
	mask.SetInvalid(2);
	REQUIRE(mask.GetData() == first_bitmap);
	REQUIRE(mask.RowIsValid(1));

	FlatVector::SetSize(data, count_t(4));
	Vector prefix(data, 0, 3);
	data.ResetFromCache(cache);
	REQUIRE(mask.CannotHaveNull());
	mask.SetInvalid(1);
	REQUIRE(mask.RowIsValid(2));
	const auto &previous = FlatVector::Validity(prefix);
	REQUIRE(previous.RowIsValid(1));
	REQUIRE_FALSE(previous.RowIsValid(2));
}

TEST_CASE("Cache reset releases oversized validity and detaches borrowed masks", "[vector_buffer]") {
	ValidityMask oversize((ValidityMask::STANDARD_ENTRY_COUNT + 1) * ValidityMask::BITS_PER_VALUE);
	oversize.SetInvalid(STANDARD_VECTOR_SIZE);
	oversize.ResetForCache(STANDARD_VECTOR_SIZE);
	REQUIRE(oversize.GetAllocationSize() == 0);
	oversize.SetInvalid(0);
	REQUIRE(oversize.GetAllocationSize() == ValidityMask::STANDARD_MASK_SIZE);

	validity_t external = 0;
	ValidityMask borrowed(&external, ValidityMask::BITS_PER_VALUE);
	borrowed.ResetForCache(ValidityMask::BITS_PER_VALUE);
	borrowed.SetInvalid(0);
	REQUIRE(borrowed.RowIsValid(1));
	REQUIRE(external == 0);
}

TEST_CASE("Cached validity grows across batches", "[vector_buffer]") {
	const idx_t count = ValidityMask::BITS_PER_VALUE + 1;
	ValidityMask mask(1);
	mask.SetInvalid(0);

	SECTION("larger batch reactivates a small retained bitmap") {
		mask.ResetForCache(count);
		mask.SetInvalid(count - 1);
		REQUIRE(mask.RowIsValid(0));
		REQUIRE_FALSE(mask.RowIsValid(count - 1));
	}
	SECTION("resize an active reused bitmap") {
		mask.ResetForCache(1);
		mask.SetInvalid(0);
		mask.Resize(count);
		REQUIRE_FALSE(mask.RowIsValid(0));
		REQUIRE(mask.RowIsValid(count - 1));
	}
	REQUIRE(mask.GetAllocationSize() == ValidityMask::ValidityMaskSize(count));
	REQUIRE(mask.CountValid(count) == count - 1);
}

TEST_CASE("Cached STRUCT and ARRAY vectors reuse their parent validity", "[vector_buffer]") {
	for (const auto &type :
	     {LogicalType::STRUCT({{"v", LogicalType::BIGINT}}), LogicalType::ARRAY(LogicalType::BIGINT, 2)}) {
		INFO(type.ToString());
		VectorCache cache(Allocator::DefaultAllocator(), type, 2);
		Vector data(cache);
		auto &mask = FlatVector::ValidityMutable(data);
		mask.SetInvalid(0);
		auto bitmap = mask.GetData();
		data.ResetFromCache(cache);
		REQUIRE(mask.CannotHaveNull());
		REQUIRE(mask.GetAllocationSize() == sizeof(validity_t));
		mask.SetInvalid(1);
		REQUIRE(mask.GetData() == bitmap);
		REQUIRE(mask.RowIsValid(0));
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Cached validity can be reused after a slice is released on another thread", "[vector_buffer]") {
	ValidityMask mask(2);
	mask.SetInvalid(0);
	ValidityMask slice;
	slice.Slice(mask, 0, 2);
	mask.ResetForCache(2);

	std::atomic<bool> released {false};
	bool was_valid = true;
	std::thread reader([slice = std::move(slice), &was_valid, &released]() mutable {
		was_valid = slice.RowIsValid(0);
		slice.Reset();
		released.store(true, std::memory_order_relaxed);
	});
	// Let the bitmap's reference count synchronize the read with the subsequent write.
	while (!released.load(std::memory_order_relaxed)) {
		std::this_thread::yield();
	}
	mask.SetInvalid(1);
	reader.join();
	REQUIRE_FALSE(was_valid);
	REQUIRE(mask.RowIsValid(0));
	REQUIRE_FALSE(mask.RowIsValid(1));
}
#endif

TEST_CASE("Constant slices keep a single physical validity entry", "[vector_buffer]") {
	const idx_t count = 2 * STANDARD_VECTOR_SIZE + 7;
	// the mask of a constant covers one physical entry: at most the default capacity, never the logical count
	const idx_t max_capacity = STANDARD_VECTOR_SIZE;
	const idx_t max_allocation = ValidityMask::EntryCount(max_capacity) * sizeof(validity_t);

	SECTION("NULL constants allocate no logical-count bitmap") {
		const duckdb::vector<LogicalType> types {LogicalType::BIGINT, LogicalType::VARCHAR,
		                                         LogicalType::LIST(LogicalType::BIGINT)};
		for (auto &type : types) {
			Vector source(Value(type), count_t(1ULL));
			Vector sliced(source, 0, count);
			REQUIRE(sliced.GetVectorType() == VectorType::CONSTANT_VECTOR);
			REQUIRE(sliced.size() == count);
			auto &mask = sliced.Buffer().GetValidityMask();
			REQUIRE(mask.Capacity() <= max_capacity);
			REQUIRE(mask.GetAllocationSize() <= max_allocation);
			REQUIRE(ConstantVector::IsNull(sliced));
			REQUIRE(sliced.GetValue(count - 1).IsNull());
		}
	}
	SECTION("non-NULL constants select physical row zero at any logical row") {
		const duckdb::vector<Value> values {Value::BIGINT(42), Value("constant slice"),
		                                    Value::LIST(LogicalType::BIGINT, {Value::BIGINT(1), Value::BIGINT(2)})};
		for (auto &value : values) {
			Vector source(value, count_t(1ULL));
			Vector sliced(source, 0, count);
			REQUIRE(sliced.GetVectorType() == VectorType::CONSTANT_VECTOR);
			REQUIRE(sliced.size() == count);
			auto &mask = sliced.Buffer().GetValidityMask();
			REQUIRE(mask.Capacity() <= max_capacity);
			// a non-NULL constant keeps its mask unallocated
			REQUIRE(mask.GetAllocationSize() == 0);
			REQUIRE(sliced.GetValue(count - 1) == value);
		}
	}
}

TEST_CASE("Buffer slices retain their payload after the source is destroyed", "[vector_buffer][buffer_ptr]") {
	const duckdb::vector<Value> values {
	    Value::BIGINT(42), Value("a sliced string longer than the inline representation"),
	    Value::LIST(LogicalType::VARCHAR,
	                {Value("a nested string longer than the inline representation"), Value(LogicalType::VARCHAR)})};
	for (auto &value : values) {
		for (idx_t mode = 0; mode < 4; mode++) {
			INFO(value.type().ToString());
			INFO(mode);
			Vector result(value.type());
			duckdb::shared_ptr<bool> destroyed;
			{
				Vector source(value.type(), 3);
				source.Append(Value(value.type()));
				source.Append(value);
				source.Append(value);
				if (mode == 0) {
					source.Reference(value, count_t(1));
				}
				destroyed = ObserveVectorBufferDestruction(source);
				if (mode == 0) {
					result.Slice(source, 0, 7);
				} else if (mode == 1) {
					result.Slice(source, 1, 3);
				} else {
					SelectionVector selection(3);
					selection.set_index(0, 2);
					selection.set_index(1, 0);
					selection.set_index(2, 1);
					Vector dictionary(source, selection, 3);
					if (mode == 2) {
						result.Reference(dictionary);
					} else {
						result.Slice(dictionary, 1, 3);
					}
				}
			}
			REQUIRE_FALSE(*destroyed);
			REQUIRE(result.size() == (mode == 0 ? 7 : mode == 2 ? 3 : 2));
			for (idx_t row = 0; row < result.size(); row++) {
				const bool is_null = (mode == 2 && row == 1) || (mode == 3 && row == 0);
				REQUIRE(Value::NotDistinctFrom(result.GetValue(row), is_null ? Value(value.type()) : value));
			}
			Vector empty(value.type());
			result.Reference(empty);
			REQUIRE(*destroyed);
		}
	}
}

TEST_CASE("DropAllValidMasks drops only masks that mark every row valid", "[vector_buffer]") {
	auto has_mask = [](const Vector &vector) {
		return FlatVector::Validity(vector).CanHaveNull();
	};

	SECTION("flat vectors, including a ragged capacity") {
		for (idx_t capacity : {idx_t(STANDARD_VECTOR_SIZE), idx_t(100)}) {
			INFO(capacity);
			Vector all_valid(LogicalType::BIGINT, capacity);
			FlatVector::ValidityMutable(all_valid).EnsureWritable();
			FlatVector::DropAllValidMasks(all_valid);
			REQUIRE_FALSE(has_mask(all_valid));

			Vector last_null(LogicalType::BIGINT, capacity);
			FlatVector::ValidityMutable(last_null).SetInvalid(capacity - 1);
			FlatVector::DropAllValidMasks(last_null);
			REQUIRE(has_mask(last_null));
			REQUIRE_FALSE(FlatVector::Validity(last_null).RowIsValid(capacity - 1));
		}
	}
	SECTION("nested children") {
		Vector structs(LogicalType::STRUCT({{"a", LogicalType::BIGINT}, {"b", LogicalType::VARCHAR}}));
		FlatVector::ValidityMutable(structs).EnsureWritable();
		auto &children = StructVector::GetEntries(structs);
		FlatVector::ValidityMutable(children[0]).EnsureWritable();
		FlatVector::ValidityMutable(children[1]).SetInvalid(0);
		FlatVector::DropAllValidMasks(structs);
		REQUIRE_FALSE(has_mask(structs));
		REQUIRE_FALSE(has_mask(children[0]));
		REQUIRE(has_mask(children[1]));

		Vector lists(LogicalType::LIST(LogicalType::BIGINT));
		FlatVector::ValidityMutable(ListVector::GetChildMutable(lists)).EnsureWritable();
		FlatVector::DropAllValidMasks(lists);
		REQUIRE_FALSE(has_mask(ListVector::GetChild(lists)));

		Vector arrays(LogicalType::ARRAY(LogicalType::BIGINT, 2));
		FlatVector::ValidityMutable(ArrayVector::GetChildMutable(arrays)).EnsureWritable();
		FlatVector::DropAllValidMasks(arrays);
		REQUIRE_FALSE(has_mask(ArrayVector::GetChild(arrays)));
	}
	SECTION("non-flat vectors are left alone") {
		Vector source(LogicalType::BIGINT);
		FlatVector::ValidityMutable(source).EnsureWritable();
		SelectionVector selection(1);
		selection.set_index(0, 0);
		Vector dictionary(source, selection, 1);
		REQUIRE(dictionary.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		FlatVector::DropAllValidMasks(dictionary);
		REQUIRE(has_mask(source));
	}
}

TEST_CASE("Cached VARCHAR vectors reuse bounded exclusive string heaps", "[vector_buffer]") {
	const string first_str(32, 'a');
	const string second_str(32, 'b');

	SECTION("steady-state reset reuses the string heap without leaking it to empty or inline batches") {
		VectorCache cache(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 4);
		Vector data(cache);
		const auto empty_data_size = data.GetDataSize(4);
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t(first_str));
		}
		auto *first_heap = &StringVector::GetStringHeap(data);
		auto *first_head = StringVector::GetStringAllocator(data).GetHead();
		REQUIRE(first_head != nullptr);
		const auto retained_size = first_head->maximum_size;
		const auto base_alloc_size = data.GetAllocationSize() - retained_size;

		data.ResetFromCache(cache);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(data.GetDataSize() == 0);
		REQUIRE(data.GetDataSize(4) == empty_data_size);
		REQUIRE(data.GetAllocationSize() == base_alloc_size + retained_size);

		// An inline-only batch does not reactivate or share the spare heap.
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t("short"));
		}
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(data.GetDataSize(4) == empty_data_size);
		Vector inline_const(LogicalType::VARCHAR);
		ConstantVector::Reference(inline_const, count_t(4), data, 0, 1);
		Vector inline_heap_ref(LogicalType::VARCHAR, 1);
		StringVector::AddHeapReference(inline_heap_ref, data);
		REQUIRE(inline_const.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(inline_heap_ref.Buffer().GetAuxiliaryData() == nullptr);

		data.ResetFromCache(cache);
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t(second_str));
		}
		REQUIRE(&StringVector::GetStringHeap(data) == first_heap);
		REQUIRE(StringVector::GetStringAllocator(data).GetHead() == first_head);
		REQUIRE(first_head->current_position == second_str.size());
		REQUIRE(StringVector::GetStringHeap(data).AllocationSize() == retained_size);
		REQUIRE(data.GetValue(0) == Value(second_str));
		REQUIRE(inline_const.GetValue(0) == Value("short"));
	}

	SECTION("heap wrapper without allocated chunks is reused across resets") {
		VectorCache cache(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 4);
		Vector data(cache);
		auto *first_heap = &StringVector::GetStringHeap(data);
		REQUIRE(StringVector::GetStringAllocator(data).GetHead() == nullptr);

		data.ResetFromCache(cache);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(data.GetDataSize() == 0);
		REQUIRE(&StringVector::GetStringHeap(data) == first_heap);
	}

	SECTION("in-place constant reference releases its hold before cache reset") {
		VectorCache cache(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 4);
		Vector data(cache);
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t(first_str));
		}
		auto *first_heap = &StringVector::GetStringHeap(data);
		auto *first_head = StringVector::GetStringAllocator(data).GetHead();

		ConstantVector::Reference(data, count_t(4), data, 0, 1);
		data.ResetFromCache(cache);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(&StringVector::GetStringHeap(data) == first_heap);
		REQUIRE(StringVector::GetStringAllocator(data).GetHead() == first_head);
	}

	SECTION("retained heap is capped at MAX_RETAINED_HEAP_SIZE without thrashing") {
		VectorCache cache(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 4);
		Vector data(cache);
		// Grow through multiple chunks until the head chunk reaches MAX_RETAINED_HEAP_SIZE.
		const string medium_str(VectorStringBuffer::MAX_RETAINED_HEAP_SIZE / 2 + 1, 'm');
		{
			auto writer = FlatVector::Writer<string_t>(data, 2);
			writer.WriteValue(string_t(first_str));
			writer.WriteValue(string_t(medium_str));
		}
		auto *retained_head = StringVector::GetStringAllocator(data).GetHead();
		REQUIRE(retained_head != nullptr);
		REQUIRE(retained_head->maximum_size == VectorStringBuffer::MAX_RETAINED_HEAP_SIZE);
		REQUIRE(retained_head->next != nullptr);
		const auto base_alloc_size = data.GetAllocationSize() - StringVector::GetStringHeap(data).AllocationSize();

		data.ResetFromCache(cache);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(data.GetAllocationSize() == base_alloc_size + VectorStringBuffer::MAX_RETAINED_HEAP_SIZE);
		REQUIRE(StringVector::GetStringAllocator(data).GetHead() == retained_head);
		REQUIRE(retained_head->next == nullptr);
		REQUIRE(StringVector::GetStringHeap(data).AllocationSize() == VectorStringBuffer::MAX_RETAINED_HEAP_SIZE);

		// Oversized chunks are released rather than retained across resets.
		auto *oversized_heap = &StringVector::GetStringHeap(data);
		const string oversized_str(VectorStringBuffer::MAX_RETAINED_HEAP_SIZE + 1, 'x');
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t(oversized_str));
		}
		REQUIRE(StringVector::GetStringAllocator(data).GetHead()->maximum_size >
		        VectorStringBuffer::MAX_RETAINED_HEAP_SIZE);
		data.ResetFromCache(cache);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(data.GetAllocationSize() == base_alloc_size);
		REQUIRE(&StringVector::GetStringHeap(data) == oversized_heap);
		REQUIRE(StringVector::GetStringAllocator(data).GetHead() == nullptr);
	}

	SECTION("shared heaps and extra auxiliary holders are detached on reset") {
		VectorCache cache(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 4);
		Vector data(cache);
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t(first_str));
		}
		auto *first_heap = &StringVector::GetStringHeap(data);
		const auto base_alloc_size = data.GetAllocationSize() - first_heap->AllocationSize();

		Vector constant_ref(LogicalType::VARCHAR);
		ConstantVector::Reference(constant_ref, count_t(4), data, 0, 1);

		Vector heap_ref(LogicalType::VARCHAR, 1);
		FlatVector::GetDataMutable<string_t>(heap_ref)[0] = FlatVector::GetData<string_t>(data)[0];
		FlatVector::SetSize(heap_ref, 1);
		StringVector::AddHeapReference(heap_ref, data);

		data.ResetFromCache(cache);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(data.GetAllocationSize() == base_alloc_size);
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t(second_str));
		}
		REQUIRE(&StringVector::GetStringHeap(data) != first_heap);
		REQUIRE(constant_ref.GetValue(0) == Value(first_str));
		REQUIRE(heap_ref.GetValue(0) == Value(first_str));
		REQUIRE(data.GetValue(0) == Value(second_str));

		// Extra auxiliary holders (e.g. pinned buffers or markers) must be released on reset.
		auto destroyed = ObserveVectorBufferDestruction(data);
		data.ResetFromCache(cache);
		REQUIRE(*destroyed);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);
		REQUIRE(data.GetAllocationSize() == base_alloc_size);

		// A spare heap survives a batch that only attaches external auxiliary data.
		{
			auto writer = FlatVector::Writer<string_t>(data, 1);
			writer.WriteValue(string_t(first_str));
		}
		auto *spare_heap = &StringVector::GetStringHeap(data);
		auto *spare_head = StringVector::GetStringAllocator(data).GetHead();
		data.ResetFromCache(cache);
		auto external_only_destroyed = ObserveVectorBufferDestruction(data);
		data.ResetFromCache(cache);
		REQUIRE(*external_only_destroyed);
		REQUIRE(data.Buffer().GetAuxiliaryData() == nullptr);

		// A spare heap can also be reactivated when another auxiliary holder is attached first.
		auto extra_destroyed = ObserveVectorBufferDestruction(data);
		REQUIRE(&StringVector::GetStringHeap(data) == spare_heap);
		REQUIRE(StringVector::GetStringAllocator(data).GetHead() == spare_head);
		data.ResetFromCache(cache);
		REQUIRE(*extra_destroyed);
		REQUIRE(data.GetAllocationSize() == base_alloc_size);
	}

	SECTION("nested STRUCT, LIST, and ARRAY string children reuse their heaps") {
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(),
		                 {LogicalType::STRUCT({{"s", LogicalType::VARCHAR}}), LogicalType::LIST(LogicalType::VARCHAR),
		                  LogicalType::ARRAY(LogicalType::VARCHAR, 2)},
		                 4);
		auto &struct_child = StructVector::GetEntries(chunk.data[0])[0];
		auto &list_child = ListVector::GetChildMutable(chunk.data[1]);
		auto &array_child = ArrayVector::GetChildMutable(chunk.data[2]);
		FlatVector::GetDataMutable<string_t>(struct_child)[0] = StringVector::AddString(struct_child, first_str);
		FlatVector::GetDataMutable<string_t>(list_child)[0] = StringVector::AddString(list_child, first_str);
		FlatVector::GetDataMutable<string_t>(array_child)[0] = StringVector::AddString(array_child, first_str);
		auto *struct_head = StringVector::GetStringAllocator(struct_child).GetHead();
		auto *list_head = StringVector::GetStringAllocator(list_child).GetHead();
		auto *array_head = StringVector::GetStringAllocator(array_child).GetHead();

		chunk.Reset();
		REQUIRE(StringVector::GetStringAllocator(StructVector::GetEntries(chunk.data[0])[0]).GetHead() == struct_head);
		REQUIRE(StringVector::GetStringAllocator(ListVector::GetChildMutable(chunk.data[1])).GetHead() == list_head);
		REQUIRE(StringVector::GetStringAllocator(ArrayVector::GetChildMutable(chunk.data[2])).GetHead() == array_head);
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Cached string heap can be reused after a shared reference is released on another thread",
          "[vector_buffer]") {
	const string first_str(32, 'a');
	const string second_str(32, 'b');
	VectorCache cache(Allocator::DefaultAllocator(), LogicalType::VARCHAR, 2);
	Vector data(cache);
	{
		auto writer = FlatVector::Writer<string_t>(data, 1);
		writer.WriteValue(string_t(first_str));
	}
	auto *first_head = StringVector::GetStringAllocator(data).GetHead();
	Vector shared_ref(LogicalType::VARCHAR);
	ConstantVector::Reference(shared_ref, count_t(2), data, 0, 1);

	std::atomic<bool> released {false};
	string observed;
	std::thread reader([shared_ref = std::move(shared_ref), &observed, &released]() mutable {
		observed = shared_ref.GetValue(0).GetValue<string>();
		shared_ref.SetBuffer(nullptr);
		released.store(true, std::memory_order_relaxed);
	});
	while (!released.load(std::memory_order_relaxed)) {
		std::this_thread::yield();
	}
	data.ResetFromCache(cache);
	{
		auto writer = FlatVector::Writer<string_t>(data, 1);
		writer.WriteValue(string_t(second_str));
	}
	reader.join();
	REQUIRE(observed == first_str);
	REQUIRE(StringVector::GetStringAllocator(data).GetHead() == first_head);
	REQUIRE(data.GetValue(0) == Value(second_str));
}
#endif

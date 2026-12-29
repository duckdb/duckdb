#include "catch.hpp"
#include "vector_buffer_lifetime.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector_cache.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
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

TEST_CASE("ValidityMask::SetInvalidRange clears bit ranges without modifying neighbors", "[vector_buffer]") {
	SECTION("empty range leaves an all-valid mask unallocated") {
		ValidityMask mask(65);
		mask.SetInvalidRange(0, 0);
		mask.SetInvalidRange(65, 65);
		REQUIRE(mask.CannotHaveNull());
	}
	SECTION("single-word, cross-word, and multi-word ranges preserve surrounding bits") {
		constexpr idx_t CAPACITY = 200;
		const pair<idx_t, idx_t> ranges[] = {{0, 1},   {63, 64}, {0, 64},  {5, 10},   {63, 65},
		                                     {0, 128}, {1, 191}, {0, 192}, {64, 199}, {0, CAPACITY}};
		for (auto &range : ranges) {
			const idx_t start = range.first;
			const idx_t end = range.second;
			INFO(start);
			INFO(end);

			ValidityMask mask(CAPACITY);
			// Pre-mark an unrelated bit invalid to ensure SetInvalidRange preserves existing NULLs too.
			const idx_t existing_null = (start > 0) ? 0 : (CAPACITY - 1);
			mask.SetInvalid(existing_null);
			mask.SetInvalidRange(start, end);

			for (idx_t i = 0; i < CAPACITY; i++) {
				const bool expected_valid = (i != existing_null) && (i < start || i >= end);
				REQUIRE(mask.RowIsValid(i) == expected_valid);
			}
		}
	}
	SECTION("multi-word range on an unallocated all-valid mask") {
		constexpr idx_t CAPACITY = 200;
		ValidityMask mask(CAPACITY);
		mask.SetInvalidRange(1, 191);
		for (idx_t i = 0; i < CAPACITY; i++) {
			REQUIRE(mask.RowIsValid(i) == (i < 1 || i >= 191));
		}
	}
	SECTION("ragged tail bit within final word") {
		ValidityMask mask(65);
		mask.SetInvalidRange(64, 65);
		REQUIRE(mask.RowIsValid(63));
		REQUIRE_FALSE(mask.RowIsValid(64));
	}
}

TEST_CASE("FlatVector::SetNullRange propagates NULLs and allocates cached leaf buffers", "[vector_buffer]") {
	SECTION("empty range leaves an all-valid mask unallocated") {
		Vector vec(LogicalType::BIGINT, 4);
		FlatVector::SetNullRange(vec, 2, 2);
		REQUIRE(FlatVector::Validity(vec).CannotHaveNull());
	}
	SECTION("nested ARRAY of STRUCT allocates lazy VectorCache leaves and preserves adjacent rows") {
		const auto struct_type = LogicalType::STRUCT({{"x", LogicalType::BIGINT}, {"y", LogicalType::VARCHAR}});
		const auto array_type = LogicalType::ARRAY(struct_type, 3);
		VectorCache cache(Allocator::DefaultAllocator(), array_type, 4);
		Vector vec(cache);

		FlatVector::SetNullRange(vec, 1, 3);

		auto &child_struct = ArrayVector::GetChild(vec);
		auto &entries = StructVector::GetEntries(child_struct);
		REQUIRE(FlatVector::GetData(entries[0]) != nullptr);
		REQUIRE(FlatVector::GetData(entries[1]) != nullptr);
		for (idx_t row = 0; row < 4; row++) {
			const bool expected_valid = (row < 1 || row >= 3);
			REQUIRE(FlatVector::Validity(vec).RowIsValid(row) == expected_valid);
			for (idx_t elem = 0; elem < 3; elem++) {
				const idx_t child_idx = row * 3 + elem;
				REQUIRE(FlatVector::Validity(child_struct).RowIsValid(child_idx) == expected_valid);
				REQUIRE(FlatVector::Validity(entries[0]).RowIsValid(child_idx) == expected_valid);
				REQUIRE(FlatVector::Validity(entries[1]).RowIsValid(child_idx) == expected_valid);
			}
		}
	}
	SECTION("nested ARRAY of ARRAY propagates recursively across levels") {
		const auto nested_type = LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::BIGINT, 2), 3);
		VectorCache cache(Allocator::DefaultAllocator(), nested_type, 4);
		Vector vec(cache);

		FlatVector::SetNullRange(vec, 1, 3);

		auto &mid = ArrayVector::GetChild(vec);
		auto &leaf = ArrayVector::GetChild(mid);
		REQUIRE(FlatVector::GetData(leaf) != nullptr);
		for (idx_t i = 0; i < 4 * 6; i++) {
			const bool expected_valid = (i < 6 || i >= 18);
			REQUIRE(FlatVector::Validity(leaf).RowIsValid(i) == expected_valid);
		}
	}
	SECTION("ARRAY of LIST allocates cached list-entry buffer without touching list child") {
		const auto array_type = LogicalType::ARRAY(LogicalType::LIST(LogicalType::BIGINT), 3);
		VectorCache cache(Allocator::DefaultAllocator(), array_type, 4);
		Vector vec(cache);

		FlatVector::SetNullRange(vec, 1, 3);

		auto &child_list = ArrayVector::GetChild(vec);
		REQUIRE(FlatVector::GetData(child_list) != nullptr);
		REQUIRE(ListVector::GetListSize(child_list) == 0);
		for (idx_t i = 0; i < 12; i++) {
			const bool expected_valid = (i < 3 || i >= 9);
			REQUIRE(FlatVector::Validity(child_list).RowIsValid(i) == expected_valid);
		}
	}
	SECTION("all-NULL cached nested vectors pass Verify") {
		const vector<LogicalType> types = {
		    LogicalType::STRUCT({{"x", LogicalType::BIGINT}, {"y", LogicalType::VARCHAR}}),
		    LogicalType::ARRAY(LogicalType::VARCHAR, 3),
		    LogicalType::ARRAY(LogicalType::STRUCT({{"x", LogicalType::BIGINT}, {"y", LogicalType::VARCHAR}}), 3),
		    LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::BIGINT, 2), 3),
		    LogicalType::ARRAY(LogicalType::LIST(LogicalType::BIGINT), 3),
		};
		for (auto &type : types) {
			INFO(type.ToString());
			VectorCache cache(Allocator::DefaultAllocator(), type, 4);
			Vector vec(cache);
			FlatVector::SetNullRange(vec, 0, 4);
			FlatVector::SetSize(vec, 4);
			REQUIRE_NOTHROW(vec.Verify());
		}
	}
	SECTION("FlatVector::SetNull and SetNullRange preserve existing NULLs and valid neighbors") {
		const auto array_type = LogicalType::ARRAY(LogicalType::INTEGER, 70);
		Vector vec(array_type, 5);
		auto &child = ArrayVector::GetChildMutable(vec);

		// Mark an element NULL in row 0, then mark row 1 via SetNull and rows [3, 5) via SetNullRange.
		FlatVector::ValidityMutable(child).SetInvalid(5);
		FlatVector::SetNull(vec, 1, true);
		FlatVector::SetNullRange(vec, 3, 5);

		for (idx_t row = 0; row < 5; row++) {
			const bool parent_valid = (row == 0 || row == 2);
			REQUIRE(FlatVector::Validity(vec).RowIsValid(row) == parent_valid);
			for (idx_t elem = 0; elem < 70; elem++) {
				const idx_t child_idx = row * 70 + elem;
				const bool expected_valid = parent_valid && child_idx != 5;
				REQUIRE(FlatVector::Validity(child).RowIsValid(child_idx) == expected_valid);
			}
		}
	}
}

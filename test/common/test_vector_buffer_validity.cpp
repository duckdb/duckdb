#include "catch.hpp"
#include "vector_buffer_lifetime.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector_cache.hpp"
#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/fsst_vector.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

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

TEST_CASE("ValidityMask CheckAllValid and CheckAllInvalid handle word and ragged boundaries", "[vector_buffer]") {
	SECTION("count == 0") {
		ValidityMask unallocated(4);
		REQUIRE(unallocated.CheckAllValid(0));
		REQUIRE(unallocated.CheckAllInvalid(0));

		ValidityMask allocated(4);
		allocated.EnsureWritable();
		REQUIRE(allocated.CheckAllValid(0));
		REQUIRE(allocated.CheckAllInvalid(0));
	}
	SECTION("64-bit ValidityMask across word boundaries") {
		for (idx_t count : {idx_t(1), idx_t(63), idx_t(64), idx_t(65), idx_t(130)}) {
			INFO(count);
			ValidityMask mask(count + 1);
			REQUIRE(mask.CheckAllValid(count));
			REQUIRE_FALSE(mask.CheckAllInvalid(count));

			mask.EnsureWritable();
			// Set a NULL past count to ensure ragged tail checks ignore bits >= count.
			mask.SetInvalid(count);
			REQUIRE(mask.CheckAllValid(count));
			REQUIRE_FALSE(mask.CheckAllInvalid(count));

			for (idx_t pos : {idx_t(0), count / 2, count - 1}) {
				mask.SetInvalid(pos);
				REQUIRE_FALSE(mask.CheckAllValid(count));
				REQUIRE(mask.CheckAllInvalid(count) == (count == 1));
				mask.SetValid(pos);
			}

			mask.SetAllInvalid(count);
			mask.SetValid(count);
			REQUIRE_FALSE(mask.CheckAllValid(count));
			REQUIRE(mask.CheckAllInvalid(count));

			for (idx_t pos : {idx_t(0), count / 2, count - 1}) {
				mask.SetValid(pos);
				REQUIRE_FALSE(mask.CheckAllInvalid(count));
				REQUIRE(mask.CheckAllValid(count) == (count == 1));
				mask.SetInvalid(pos);
			}
		}
		ValidityMask exact_word(ValidityMask::BITS_PER_VALUE);
		exact_word.EnsureWritable();
		REQUIRE(exact_word.CheckAllValid(ValidityMask::BITS_PER_VALUE));
		REQUIRE_FALSE(exact_word.CheckAllInvalid(ValidityMask::BITS_PER_VALUE));
		exact_word.SetAllInvalid(ValidityMask::BITS_PER_VALUE);
		REQUIRE_FALSE(exact_word.CheckAllValid(ValidityMask::BITS_PER_VALUE));
		REQUIRE(exact_word.CheckAllInvalid(ValidityMask::BITS_PER_VALUE));
	}
	SECTION("8-bit TemplatedValidityMask across byte boundaries") {
		for (idx_t count : {idx_t(1), idx_t(7), idx_t(8), idx_t(9), idx_t(15)}) {
			INFO(count);
			TemplatedValidityMask<uint8_t> mask(count + 1);
			REQUIRE(mask.CheckAllValid(count));
			REQUIRE_FALSE(mask.CheckAllInvalid(count));

			mask.EnsureWritable();
			mask.SetInvalid(count);
			REQUIRE(mask.CheckAllValid(count));
			REQUIRE_FALSE(mask.CheckAllInvalid(count));

			mask.SetInvalid(count - 1);
			REQUIRE_FALSE(mask.CheckAllValid(count));
			REQUIRE(mask.CheckAllInvalid(count) == (count == 1));

			mask.SetAllInvalid(count);
			mask.SetValid(count);
			REQUIRE(mask.CheckAllInvalid(count));
			REQUIRE_FALSE(mask.CheckAllValid(count));

			mask.SetValid(count - 1);
			REQUIRE_FALSE(mask.CheckAllInvalid(count));
			REQUIRE(mask.CheckAllValid(count) == (count == 1));
		}
		TemplatedValidityMask<uint8_t> exact_byte(TemplatedValidityMask<uint8_t>::BITS_PER_VALUE);
		exact_byte.EnsureWritable();
		REQUIRE(exact_byte.CheckAllValid(TemplatedValidityMask<uint8_t>::BITS_PER_VALUE));
		REQUIRE_FALSE(exact_byte.CheckAllInvalid(TemplatedValidityMask<uint8_t>::BITS_PER_VALUE));
		exact_byte.SetAllInvalid(TemplatedValidityMask<uint8_t>::BITS_PER_VALUE);
		REQUIRE_FALSE(exact_byte.CheckAllValid(TemplatedValidityMask<uint8_t>::BITS_PER_VALUE));
		REQUIRE(exact_byte.CheckAllInvalid(TemplatedValidityMask<uint8_t>::BITS_PER_VALUE));
	}
}

TEST_CASE("VectorOperations NULL checks across vector types", "[vector_buffer]") {
	SECTION("empty vectors") {
		Vector empty_flat(LogicalType::BIGINT, idx_t(4));
		FlatVector::SetSize(empty_flat, 0);
		REQUIRE_FALSE(VectorOperations::HasNull(empty_flat));
		REQUIRE_FALSE(VectorOperations::HasNotNull(empty_flat));
		REQUIRE(VectorOperations::CountNotNull(empty_flat) == 0);

		Vector empty_no_buffer(LogicalType::BIGINT, data_ptr_t(nullptr), 0);
		REQUIRE_FALSE(VectorOperations::HasNull(empty_no_buffer));
		REQUIRE_FALSE(VectorOperations::HasNotNull(empty_no_buffer));
		REQUIRE(VectorOperations::CountNotNull(empty_no_buffer) == 0);

		Vector empty_null_const(Value(LogicalType::BIGINT), count_t(0));
		REQUIRE_FALSE(VectorOperations::HasNull(empty_null_const));
		REQUIRE_FALSE(VectorOperations::HasNotNull(empty_null_const));
		REQUIRE(VectorOperations::CountNotNull(empty_null_const) == 0);
	}
	SECTION("flat vectors") {
		for (idx_t count : {idx_t(1), idx_t(63), idx_t(64), idx_t(65), idx_t(130)}) {
			INFO(count);
			Vector vec(LogicalType::BIGINT, count + 1);
			FlatVector::SetSize(vec, count);
			REQUIRE_FALSE(VectorOperations::HasNull(vec));
			REQUIRE(VectorOperations::HasNotNull(vec));
			REQUIRE(VectorOperations::CountNotNull(vec) == count);

			auto &validity = FlatVector::ValidityMutable(vec);
			validity.EnsureWritable();
			validity.SetInvalid(count);
			REQUIRE_FALSE(VectorOperations::HasNull(vec));
			REQUIRE(VectorOperations::HasNotNull(vec));
			REQUIRE(VectorOperations::CountNotNull(vec) == count);

			validity.SetInvalid(count - 1);
			REQUIRE(VectorOperations::HasNull(vec));
			REQUIRE(VectorOperations::HasNotNull(vec) == (count > 1));
			REQUIRE(VectorOperations::CountNotNull(vec) == count - 1);

			validity.SetAllInvalid(count);
			validity.SetValid(count);
			REQUIRE(VectorOperations::HasNull(vec));
			REQUIRE_FALSE(VectorOperations::HasNotNull(vec));
			REQUIRE(VectorOperations::CountNotNull(vec) == 0);
		}
	}
	SECTION("constant vectors") {
		Vector non_null_const(Value::BIGINT(42), count_t(10));
		REQUIRE_FALSE(VectorOperations::HasNull(non_null_const));
		REQUIRE(VectorOperations::HasNotNull(non_null_const));
		REQUIRE(VectorOperations::CountNotNull(non_null_const) == 10);

		Vector null_const(Value(LogicalType::BIGINT), count_t(10));
		REQUIRE(VectorOperations::HasNull(null_const));
		REQUIRE_FALSE(VectorOperations::HasNotNull(null_const));
		REQUIRE(VectorOperations::CountNotNull(null_const) == 0);
	}
	SECTION("sequence vectors") {
		Vector seq(LogicalType::BIGINT);
		seq.Sequence(10, 2, 100);
		REQUIRE_FALSE(VectorOperations::HasNull(seq));
		REQUIRE(VectorOperations::HasNotNull(seq));
		REQUIRE(VectorOperations::CountNotNull(seq) == 100);
		REQUIRE(seq.GetVectorType() == VectorType::SEQUENCE_VECTOR);
	}
	SECTION("fsst vectors") {
		Vector fsst(LogicalType::VARCHAR, idx_t(65));
		buffer_ptr<void> dummy_decoder;
		FSSTVector::Create(fsst, dummy_decoder, 0, 65);
		FSSTVector::SetCount(fsst, 65);
		REQUIRE_FALSE(VectorOperations::HasNull(fsst));
		REQUIRE(VectorOperations::HasNotNull(fsst));
		REQUIRE(VectorOperations::CountNotNull(fsst) == 65);
		REQUIRE(fsst.GetVectorType() == VectorType::FSST_VECTOR);

		FSSTVector::Validity(fsst).SetInvalid(64);
		REQUIRE(VectorOperations::HasNull(fsst));
		REQUIRE(VectorOperations::HasNotNull(fsst));
		REQUIRE(VectorOperations::CountNotNull(fsst) == 64);
		REQUIRE(fsst.GetVectorType() == VectorType::FSST_VECTOR);

		FSSTVector::Validity(fsst).SetAllInvalid(65);
		REQUIRE(VectorOperations::HasNull(fsst));
		REQUIRE_FALSE(VectorOperations::HasNotNull(fsst));
		REQUIRE(VectorOperations::CountNotNull(fsst) == 0);
		REQUIRE(fsst.GetVectorType() == VectorType::FSST_VECTOR);
	}
	SECTION("dictionary vectors") {
		Vector all_valid_source(LogicalType::BIGINT, idx_t(3));
		FlatVector::SetSize(all_valid_source, 3);
		SelectionVector sel_all_valid(2);
		sel_all_valid.set_index(0, 0);
		sel_all_valid.set_index(1, 2);
		Vector dict_all_valid(all_valid_source, sel_all_valid, 2);
		REQUIRE(dict_all_valid.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		REQUIRE_FALSE(VectorOperations::HasNull(dict_all_valid));
		REQUIRE(VectorOperations::HasNotNull(dict_all_valid));
		REQUIRE(VectorOperations::CountNotNull(dict_all_valid) == 2);

		Vector source(LogicalType::BIGINT, idx_t(3));
		FlatVector::SetSize(source, 3);
		FlatVector::ValidityMutable(source).SetInvalid(1);

		SelectionVector sel_no_null(2);
		sel_no_null.set_index(0, 0);
		sel_no_null.set_index(1, 2);
		Vector dict_no_null(source, sel_no_null, 2);
		REQUIRE(dict_no_null.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		REQUIRE_FALSE(VectorOperations::HasNull(dict_no_null));
		REQUIRE(VectorOperations::HasNotNull(dict_no_null));
		REQUIRE(VectorOperations::CountNotNull(dict_no_null) == 2);

		SelectionVector sel_mixed(2);
		sel_mixed.set_index(0, 0);
		sel_mixed.set_index(1, 1);
		Vector dict_mixed(source, sel_mixed, 2);
		REQUIRE(dict_mixed.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		REQUIRE(VectorOperations::HasNull(dict_mixed));
		REQUIRE(VectorOperations::HasNotNull(dict_mixed));
		REQUIRE(VectorOperations::CountNotNull(dict_mixed) == 1);

		SelectionVector sel_all_null(2);
		sel_all_null.set_index(0, 1);
		sel_all_null.set_index(1, 1);
		Vector dict_all_null(source, sel_all_null, 2);
		REQUIRE(dict_all_null.GetVectorType() == VectorType::DICTIONARY_VECTOR);
		REQUIRE(VectorOperations::HasNull(dict_all_null));
		REQUIRE_FALSE(VectorOperations::HasNotNull(dict_all_null));
		REQUIRE(VectorOperations::CountNotNull(dict_all_null) == 0);
	}
}

TEST_CASE("SetNull handles ARRAY vectors with shared or constant elements", "[vector_buffer]") {
	SECTION("shared elements") {
		Vector source(Value::ARRAY(LogicalType::BIGINT, {Value::BIGINT(1), Value::BIGINT(2)}), count_t(3));
		Vector slice(source, 0, 1);
		ConstantVector::SetNull(slice, count_t(1));
		REQUIRE(ConstantVector::IsNull(slice));
		REQUIRE(source.GetValue(0).ToString() == "[1, 2]");
	}
	SECTION("constant elements") {
		Vector array(LogicalType::ARRAY(LogicalType::BIGINT, 2), idx_t(1));
		ConstantVector::Reference(ArrayVector::GetChildMutable(array), Value::BIGINT(7), count_t(2));
		FlatVector::SetSize(array, count_t(1));
		ConstantVector::SetNull(array, count_t(3));
		REQUIRE(ConstantVector::IsNull(array));
	}
	SECTION("STRUCT elements with a constant field") {
		Vector array(LogicalType::ARRAY(LogicalType::STRUCT({{"x", LogicalType::BIGINT}}), 2), idx_t(1));
		StructVector::GetEntries(ArrayVector::GetChildMutable(array))[0].SetVectorType(VectorType::CONSTANT_VECTOR);
		FlatVector::SetSize(array, count_t(1));
		ConstantVector::SetNull(array, count_t(3));
		REQUIRE(ConstantVector::IsNull(array));
		REQUIRE(StructVector::GetEntries(ArrayVector::GetChild(array))[0].GetVectorType() == VectorType::FLAT_VECTOR);
	}
}

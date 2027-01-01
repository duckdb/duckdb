#include "catch.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/column/column_data_collection_segment.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/common/types/column/column_data_allocator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "test_helpers.hpp"

namespace duckdb {

TEST_CASE("ColumnDataAllocator copy constructor preserves managed_result_set", "[column_data_allocator]") {
	DuckDB db(":memory:");
	auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);

	ColumnDataAllocator original(buffer_manager, ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES);
	REQUIRE(original.GetDatabase() != nullptr);

	ColumnDataAllocator copied(original);
	REQUIRE(copied.GetDatabase() != nullptr);
	REQUIRE(copied.GetType() == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Concurrent column scans repair relocated string heaps", "[column_data_allocator]") {
	auto config = GetTestConfig();
	config->SetOptionByName("temp_directory", TestCreatePath("column_data_relocation.tmp"));
	DuckDB db(nullptr, config.get());
	auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);
	const auto struct_type = LogicalType::STRUCT({{"s", LogicalType::VARCHAR}});
	ColumnDataCollection collection(buffer_manager, {LogicalType::VARCHAR, struct_type});
	DataChunk input;
	collection.InitializeScanChunk(input);
	const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 1024);
	const auto batch_size = MaxValue<idx_t>(1, count / 4);
	vector<Value> expected;
	vector<Value> expected_struct;
	ColumnDataAppendState append_state;
	collection.InitializeAppend(append_state);
	for (idx_t base = 0; base < count; base += batch_size) {
		const auto batch_count = MinValue<idx_t>(batch_size, count - base);
		input.Reset();
		{
			auto writer = FlatVector::Writer<string_t>(input.data[0], batch_count);
			auto struct_writer = FlatVector::Writer<VectorStructType<string_t>>(input.data[1], batch_count);
			for (idx_t offset = 0; offset < batch_count; offset++) {
				const auto i = base + offset;
				if (i % 13 == 0) {
					writer.WriteNull();
					expected.emplace_back(LogicalType::VARCHAR);
				} else {
					const auto value = i % 7 == 0 ? "short" : "long string payload for relocation " + to_string(i);
					writer.WriteValue(string_t(value));
					expected.emplace_back(value);
				}
				if (i % 17 == 0) {
					struct_writer.WriteNull();
					expected_struct.emplace_back(struct_type);
				} else if (i % 11 == 0) {
					struct_writer.WriteValue([](VectorWriter<string_t> &field_writer) { field_writer.WriteNull(); });
					expected_struct.push_back(Value::STRUCT(struct_type, {Value(LogicalType::VARCHAR)}));
				} else {
					const auto value = i % 5 == 0 ? "tiny" : "nested struct payload for relocation " + to_string(i);
					struct_writer.WriteValue(
					    [&](VectorWriter<string_t> &field_writer) { field_writer.WriteValue(string_t(value)); });
					expected_struct.push_back(Value::STRUCT(struct_type, {Value(value)}));
				}
			}
		}
		input.CheckCardinality(batch_count);
		collection.Append(append_state, input);
	}
	REQUIRE(collection.ChunkCount() == 1);
	if (count >= 4) {
		auto &seg = *collection.GetSegments()[0];
		REQUIRE(seg.GetVectorData(seg.chunk_data[0].vector_data[0]).swizzle_data.size() > 1);
	}
	vector<shared_ptr<BlockHandle>> handles;
	for (const auto &entry : append_state.current_chunk_state.handles) {
		handles.push_back(entry.second.GetBlockHandle());
	}
	REQUIRE(!handles.empty());
	append_state.current_chunk_state.handles.clear();

	for (idx_t round = 0; round < 3; round++) {
		vector<unique_ptr<FileBuffer>> old_buffers;
		vector<BufferHandle> pins;
		for (auto &handle : handles) {
			auto lock = handle->GetMemory().GetLock();
			REQUIRE(handle->GetMemory().CanUnload() == CanUnloadResult::CAN_UNLOAD);
			old_buffers.push_back(handle->GetMemory().UnloadAndTakeBlock(lock));
		}
		// Keep old allocations alive to force different addresses, and poison stale string pointers.
		for (idx_t i = 0; i < handles.size(); i++) {
			pins.push_back(buffer_manager.Pin(handles[i]));
			REQUIRE(pins.back().Ptr() != old_buffers[i]->GetData());
			old_buffers[i]->Clear();
		}

		// Copy first, repair shared data, then read it again without relocating.
		for (const auto properties :
		     {ColumnDataScanProperties::DISALLOW_ZERO_COPY, ColumnDataScanProperties::ALLOW_ZERO_COPY,
		      ColumnDataScanProperties::ALLOW_ZERO_COPY}) {
			atomic<idx_t> ready {0};
			atomic<bool> start {false};
			vector<string> errors(6);
			vector<thread> workers;
			for (idx_t worker = 0; worker < errors.size(); worker++) {
				workers.emplace_back([&, worker] {
					ready++;
					while (!start.load()) {
						std::this_thread::yield();
					}
					try {
						if (worker >= 4) {
							const idx_t col_order[2] = {worker == 4 ? idx_t(1) : idx_t(0),
							                            worker == 4 ? idx_t(0) : idx_t(1)};
							for (idx_t col : col_order) {
								const auto &expected_col = col == 0 ? expected : expected_struct;
								for (idx_t i = 0; i < expected_col.size(); i++) {
									const auto actual = collection.GetValue(col, i);
									if (!Value::NotDistinctFrom(actual, expected_col[i])) {
										errors[worker] =
										    "incorrect GetValue at col " + to_string(col) + ", row " + to_string(i);
										return;
									}
								}
							}
							return;
						}
						ColumnDataScanState scan;
						collection.InitializeScan(scan, properties);
						DataChunk result;
						collection.InitializeScanChunk(result);
						if (!collection.Scan(scan, result) || result.size() != expected.size()) {
							errors[worker] = "incorrect row count";
							return;
						}
						for (idx_t i = 0; i < expected.size(); i++) {
							if (!Value::NotDistinctFrom(result.GetValue(0, i), expected[i])) {
								errors[worker] = "incorrect string at row " + to_string(i);
								return;
							}
							if (!Value::NotDistinctFrom(result.GetValue(1, i), expected_struct[i])) {
								errors[worker] = "incorrect struct at row " + to_string(i);
								return;
							}
						}
					} catch (std::exception &ex) {
						errors[worker] = ex.what();
					}
				});
			}
			while (ready.load() != errors.size()) {
				std::this_thread::yield();
			}
			start = true;
			for (auto &worker : workers) {
				worker.join();
			}
			for (const auto &error : errors) {
				INFO(error);
				REQUIRE(error.empty());
			}
		}
	}
}
#endif

TEST_CASE("ColumnDataCollection::GetValue reads all representations and types directly", "[column_data_allocator]") {
	auto config = GetTestConfig();
	config->SetOptionByName("temp_directory", TestCreatePath("column_data_get_value_relocation.tmp"));
	DuckDB db(nullptr, config.get());
	Connection con(db);
	auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);

	// Flat scalars, strings (inlined & non-inlined), BLOB, wide DECIMAL, NULLs, SQLNULL, nested types, multi-chunk
	auto query_result = con.Query(R"(
SELECT
	CASE WHEN i % 5 = 0 THEN NULL ELSE i END AS id,
	CASE WHEN i % 7 = 0 THEN NULL WHEN i % 2 = 0 THEN 'short' ELSE repeat('x', 30) || i::VARCHAR END AS txt,
	CASE WHEN i % 6 = 0 THEN NULL ELSE (repeat('b', 30) || i::VARCHAR)::BLOB END AS bin,
	CASE WHEN i % 8 = 0 THEN NULL ELSE ('1234567890123456789012345678901234567890.' || (i % 100)::VARCHAR)::DECIMAL(50, 2) END AS wide_dec,
	NULL AS null_col,
	CASE WHEN i % 11 = 0 THEN NULL ELSE {'a': i, 'b': CASE WHEN i % 3 = 0 THEN NULL ELSE 'val_' || repeat('z', 20) || i::VARCHAR END} END AS st,
	CASE WHEN i % 9 = 0 THEN NULL ELSE [i, i + 1, i + 2] END AS lst,
	CASE WHEN i % 13 = 0 THEN NULL ELSE [i, i + 1]::BIGINT[2] END AS arr
FROM range(2500) t(i)
)");
	REQUIRE(!query_result->HasError());

	auto &source = query_result->Collection();
	auto rows = source.GetRows();
	REQUIRE(rows.size() == source.Count());
	for (idx_t row : {idx_t(0), idx_t(1), idx_t(5), idx_t(7), idx_t(9), idx_t(11), idx_t(13), idx_t(2047), idx_t(2048),
	                  idx_t(2499)}) {
		for (idx_t col = 0; col < source.ColumnCount(); col++) {
			REQUIRE(Value::NotDistinctFrom(source.GetValue(col, row), rows.GetValue(col, row)));
		}
	}

	// Single-row chunk with nested list children larger than chunk_meta.count (MAP, LIST(STRUCT), LIST(ARRAY))
	auto nested_result = con.Query(R"(
SELECT
	MAP {1: 'first_long_string_payload', 2: 'second_long_string_payload', 3: NULL} AS mp,
	[{'a': 1, 'b': 'one'}, {'a': 2, 'b': NULL}, {'a': 3, 'b': 'three'}] AS struct_list,
	[[1, 2]::BIGINT[2], [3, 4]::BIGINT[2], [5, 6]::BIGINT[2]] AS array_list
)");
	REQUIRE(!nested_result->HasError());
	auto &nested_source = nested_result->Collection();
	auto nested_rows = nested_source.GetRows();
	REQUIRE(nested_rows.size() == 1);
	for (idx_t col = 0; col < nested_source.ColumnCount(); col++) {
		REQUIRE(Value::NotDistinctFrom(nested_source.GetValue(col, 0), nested_rows.GetValue(col, 0)));
	}

	// Test IN_MEMORY, BUFFER_MANAGER, and HYBRID allocators + Combine with an empty leading segment
	for (const auto allocator_type :
	     {ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR,
	      ColumnDataAllocatorType::HYBRID}) {
		auto aliased_int = LogicalType(LogicalTypeId::INTEGER).WithAlias("my_int");
		vector<LogicalType> types = {aliased_int, LogicalType::VARCHAR};
		ColumnDataCollection combined(*con.context, types, allocator_type);
		ColumnDataAppendState empty_append;
		combined.InitializeAppend(empty_append);

		ColumnDataCollection part(*con.context, types, allocator_type);
		DataChunk chunk;
		part.InitializeScanChunk(chunk);
		auto append_row = [&](bool is_null, int32_t int_val, const string &str_val) {
			chunk.Reset();
			{
				auto int_writer = FlatVector::Writer<int32_t>(chunk.data[0], 1);
				auto str_writer = FlatVector::Writer<string_t>(chunk.data[1], 1);
				if (is_null) {
					int_writer.WriteNull();
					str_writer.WriteNull();
				} else {
					int_writer.WriteValue(int_val);
					str_writer.WriteValue(string_t(str_val));
				}
			}
			chunk.CheckCardinality(1);
			part.Append(chunk);
		};
		append_row(false, 10, "tiny");
		append_row(true, 0, "");
		append_row(false, 30, "a_long_non_inlined_string_payload_for_testing");
		append_row(false, 40, "second_long_non_inlined_string_payload_in_same_chunk");
		combined.Combine(part);

		auto v0 = combined.GetValue(0, 0);
		REQUIRE(v0.type() == aliased_int);
		REQUIRE(v0.GetValue<int32_t>() == 10);
		REQUIRE(combined.GetValue(0, 1).IsNull());
		REQUIRE(combined.GetValue(0, 1).type() == aliased_int);
		REQUIRE(combined.GetValue(1, 0) == Value("tiny"));
		REQUIRE(combined.GetValue(1, 1).IsNull());

		// Returned string Value must own its payload after collection is reset
		auto long_val = combined.GetValue(1, 2);
		auto second_long_val = combined.GetValue(1, 3);
		auto combined_rows = combined.GetRows();
		REQUIRE(combined_rows.size() == 4);
		REQUIRE(combined_rows.GetValue(1, 2) == Value("a_long_non_inlined_string_payload_for_testing"));
		REQUIRE(combined_rows.GetValue(1, 3) == Value("second_long_non_inlined_string_payload_in_same_chunk"));
		combined.Reset();
		REQUIRE(long_val == Value("a_long_non_inlined_string_payload_for_testing"));
		REQUIRE(second_long_val == Value("second_long_non_inlined_string_payload_in_same_chunk"));
	}

	// Test CONSTANT (NULL, scalar, 16-byte HUGEINT, non-inlined string) and DICTIONARY (non-inlined string + NULL)
	if (STANDARD_VECTOR_SIZE >= 1024) {
		const string const_payload = "constant_non_inlined_string_payload_for_get_value";
		const hugeint_t const_hugeint(123, 456);
		const idx_t dict_size = 16;
		auto dictionary = DictionaryVector::CreateReusableDictionary(LogicalType::VARCHAR, dict_size);
		{
			auto writer = FlatVector::Writer<string_t>(dictionary->data, dict_size);
			for (idx_t i = 0; i < dict_size; i++) {
				if (i == 3) {
					writer.WriteNull();
				} else {
					writer.WriteValue(string_t("dictionary_non_inlined_entry_" + to_string(i)));
				}
			}
		}

		ColumnDataCollection compact(buffer_manager, {LogicalType::BIGINT, LogicalType::HUGEINT, LogicalType::VARCHAR,
		                                              LogicalType::VARCHAR, LogicalType::VARCHAR});
		ColumnDataAppendState append_state;
		compact.InitializeAppend(append_state);

		DataChunk chunk;
		compact.InitializeScanChunk(chunk);
		SelectionVector sel(STANDARD_VECTOR_SIZE);
		for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
			sel.set_index(i, i % dict_size);
		}
		chunk.data[0].Reference(Value::BIGINT(42), count_t(STANDARD_VECTOR_SIZE));
		chunk.data[1].Reference(Value::HUGEINT(const_hugeint), count_t(STANDARD_VECTOR_SIZE));
		chunk.data[2].Reference(Value(LogicalType::VARCHAR), count_t(STANDARD_VECTOR_SIZE));
		chunk.data[3].Reference(Value(const_payload), count_t(STANDARD_VECTOR_SIZE));
		chunk.data[4].Dictionary(dictionary, sel, STANDARD_VECTOR_SIZE);
		chunk.CheckCardinality(STANDARD_VECTOR_SIZE);
		compact.Append(append_state, chunk);

		REQUIRE(compact.GetSegments().size() == 1);
		auto &compact_seg = *compact.GetSegments()[0];
		auto &compact_chunk = compact_seg.chunk_data[0];
		for (idx_t col = 0; col < 4; col++) {
			REQUIRE(compact_seg.GetVectorData(compact_chunk.vector_data[col]).representation ==
			        ColumnDataRepresentation::CONSTANT);
		}
		REQUIRE(compact_seg.GetVectorData(compact_chunk.vector_data[4]).representation ==
		        ColumnDataRepresentation::DICTIONARY);

		REQUIRE(compact.GetValue(0, 0) == Value::BIGINT(42));
		REQUIRE(compact.GetValue(0, STANDARD_VECTOR_SIZE - 1) == Value::BIGINT(42));
		REQUIRE(compact.GetValue(1, 0) == Value::HUGEINT(const_hugeint));
		REQUIRE(compact.GetValue(2, 0).IsNull());
		REQUIRE(compact.GetValue(3, 5) == Value(const_payload));
		REQUIRE(compact.GetValue(4, 5) == Value("dictionary_non_inlined_entry_5"));
		REQUIRE(compact.GetValue(4, 3).IsNull());

		// Relocate blocks and verify CONSTANT and DICTIONARY non-inlined string resolution
		vector<shared_ptr<BlockHandle>> handles;
		for (const auto &entry : append_state.current_chunk_state.handles) {
			handles.push_back(entry.second.GetBlockHandle());
		}
		REQUIRE(!handles.empty());
		append_state.current_chunk_state.handles.clear();

		vector<unique_ptr<FileBuffer>> old_buffers;
		vector<BufferHandle> pins;
		for (auto &handle : handles) {
			auto lock = handle->GetMemory().GetLock();
			REQUIRE(handle->GetMemory().CanUnload() == CanUnloadResult::CAN_UNLOAD);
			old_buffers.push_back(handle->GetMemory().UnloadAndTakeBlock(lock));
		}
		for (idx_t i = 0; i < handles.size(); i++) {
			pins.push_back(buffer_manager.Pin(handles[i]));
			REQUIRE(pins.back().Ptr() != old_buffers[i]->GetData());
			old_buffers[i]->Clear();
		}

		auto const_val = compact.GetValue(3, 5);
		auto dict_val = compact.GetValue(4, 5);
		REQUIRE(compact.GetValue(4, 3).IsNull());
		pins.clear();
		compact.Reset();
		REQUIRE(const_val == Value(const_payload));
		REQUIRE(dict_val == Value("dictionary_non_inlined_entry_5"));
	}

	// Test THROW_ERROR_AFTER_DATABASE_CLOSES lifetime
	unique_ptr<ColumnDataCollection> managed;
	{
		DuckDB temp_db(":memory:");
		auto &temp_bm = BufferManager::GetBufferManager(*temp_db.instance);
		managed = make_uniq<ColumnDataCollection>(temp_bm, vector<LogicalType> {LogicalType::INTEGER},
		                                          ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES);
		DataChunk chunk;
		managed->InitializeScanChunk(chunk);
		{
			auto writer = FlatVector::Writer<int32_t>(chunk.data[0], 1);
			writer.WriteValue(7);
		}
		chunk.CheckCardinality(1);
		managed->Append(chunk);
		REQUIRE(managed->GetValue(0, 0) == Value::INTEGER(7));
	}
	REQUIRE_THROWS_WITH(managed->GetValue(0, 0), Catch::Contains("closed"));
}

} // namespace duckdb

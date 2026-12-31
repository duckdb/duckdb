#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"
#include "duckdb/common/types/column/column_data_allocator.hpp"
#include "duckdb/common/types/column/column_data_collection_segment.hpp"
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

TEST_CASE("ColumnDataCollection lazy allocator lifecycle across Combine, Reset, and DB close",
          "[column_data_allocator]") {
	auto append_int_chunk = [](ColumnDataCollection &collection, int64_t start, idx_t count) {
		DataChunk input;
		collection.InitializeScanChunk(input);
		ColumnDataAppendState append_state;
		collection.InitializeAppend(append_state);
		idx_t offset = 0;
		while (offset < count) {
			const auto batch = MinValue<idx_t>(count - offset, STANDARD_VECTOR_SIZE);
			input.Reset();
			{
				auto writer = FlatVector::Writer<int64_t>(input.data[0], batch);
				for (idx_t i = 0; i < batch; i++) {
					writer.WriteValue(start + NumericCast<int64_t>(offset + i));
				}
			}
			input.CheckCardinality(batch);
			collection.Append(append_state, input);
			offset += batch;
		}
	};

	SECTION("Combine, ResetForReuse, Truncate, Swap, and SetPartitionIndex") {
		DuckDB db(":memory:");
		Connection con(db);
		auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);
		const vector<LogicalType> types {LogicalType::BIGINT};

		ColumnDataCollection global(buffer_manager, types);
		ColumnDataCollection local(buffer_manager, types);
		REQUIRE(global.GetAllocatorType() == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
		REQUIRE(&global.GetBufferManager() == &buffer_manager);

		append_int_chunk(local, 10, 5);
		global.Combine(local);
		REQUIRE(local.Count() == 0);
		REQUIRE(global.Count() == 5);
		REQUIRE(global.GetValue(0, 0) == Value::BIGINT(10));
		REQUIRE(global.GetValue(0, 4) == Value::BIGINT(14));

		// Appending to local after Combine lazily creates a fresh allocator without affecting global.
		append_int_chunk(local, 100, 3);
		REQUIRE(local.Count() == 3);
		REQUIRE(local.GetValue(0, 0) == Value::BIGINT(100));
		REQUIRE(global.Count() == 5);
		REQUIRE(global.GetValue(0, 0) == Value::BIGINT(10));

		// Truncate on a collection populated purely via Combine materializes its allocator on demand.
		global.Truncate(3);
		REQUIRE(global.Count() == 3);
		REQUIRE(global.GetValue(0, 2) == Value::BIGINT(12));

		// ResetForReuse on a collection populated purely via Combine reuses its segment cleanly.
		ColumnDataCollection combined_only(buffer_manager, types);
		combined_only.Combine(local);
		REQUIRE(combined_only.Count() == 3);
		combined_only.ResetForReuse();
		REQUIRE(combined_only.Count() == 0);
		append_int_chunk(combined_only, 50, 2);
		REQUIRE(combined_only.Count() == 2);
		REQUIRE(combined_only.GetValue(0, 1) == Value::BIGINT(51));

		// Swap preserves allocator config even when one collection has no materialized allocator.
		ColumnDataCollection in_memory(Allocator::DefaultAllocator(), types);
		ColumnDataCollection empty_bm(buffer_manager, types);
		append_int_chunk(in_memory, 7, 2);
		in_memory.Swap(empty_bm);
		REQUIRE(in_memory.GetAllocatorType() == ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
		REQUIRE(empty_bm.GetAllocatorType() == ColumnDataAllocatorType::IN_MEMORY_ALLOCATOR);
		REQUIRE(empty_bm.Count() == 2);
		REQUIRE(empty_bm.GetValue(0, 0) == Value::BIGINT(7));
		append_int_chunk(in_memory, 20, 1);
		REQUIRE(in_memory.GetValue(0, 0) == Value::BIGINT(20));

		// HYBRID allocator type is preserved across Reset.
		ColumnDataCollection hybrid(*con.context, {LogicalType::VARCHAR}, ColumnDataAllocatorType::HYBRID);
		REQUIRE(hybrid.GetAllocatorType() == ColumnDataAllocatorType::HYBRID);
		hybrid.Reset();
		REQUIRE(hybrid.GetAllocatorType() == ColumnDataAllocatorType::HYBRID);
		DataChunk str_chunk;
		hybrid.InitializeScanChunk(str_chunk);
		{
			auto writer = FlatVector::Writer<string_t>(str_chunk.data[0], 1);
			writer.WriteValue(string_t("hybrid string payload longer than inline"));
		}
		str_chunk.CheckCardinality(1);
		hybrid.Append(str_chunk);
		REQUIRE(hybrid.Count() == 1);
		REQUIRE(hybrid.GetValue(0, 0) == Value("hybrid string payload longer than inline"));

		// SetPartitionIndex works before first append and across Reset.
		ColumnDataCollection partitioned(buffer_manager, types);
		partitioned.SetPartitionIndex(2);
		append_int_chunk(partitioned, 1, 2);
		REQUIRE(partitioned.Count() == 2);
		partitioned.Reset();
		append_int_chunk(partitioned, 3, 2);
		REQUIRE(partitioned.Count() == 2);
		REQUIRE(partitioned.GetValue(0, 1) == Value::BIGINT(4));

		// Inheriting from an unmaterialized parent shares its allocator and preserves SetPartitionIndex.
		ColumnDataCollection parent(buffer_manager, types);
		parent.SetPartitionIndex(4);
		ColumnDataCollection child1(parent);
		ColumnDataCollection child2(parent);
		DataChunk single_row;
		child1.InitializeScanChunk(single_row);
		{
			auto writer = FlatVector::Writer<int64_t>(single_row.data[0], 1);
			writer.WriteValue(99);
		}
		single_row.CheckCardinality(1);
		ColumnDataAppendState child1_state;
		child1.InitializeAppend(child1_state);
		child1.Append(child1_state, single_row);
		REQUIRE(!child1_state.current_chunk_state.handles.empty());
		REQUIRE(child1_state.current_chunk_state.handles.begin()
		            ->second.GetBlockHandle()
		            ->GetMemory()
		            .GetEvictionQueueIndex() == RadixPartitioning::RadixBits(idx_t(4)));
		append_int_chunk(child2, 200, 1);
		REQUIRE(child1.GetSegments()[0]->allocator.get() == child2.GetSegments()[0]->allocator.get());
	}

	SECTION("THROW_ERROR_AFTER_DATABASE_CLOSES throws after DB close for empty and combined collections") {
		auto db = make_uniq<DuckDB>(nullptr);
		auto &buffer_manager = BufferManager::GetBufferManager(*db->instance);
		const vector<LogicalType> types {LogicalType::BIGINT};

		auto managed_allocator = make_shared_ptr<ColumnDataAllocator>(
		    buffer_manager, ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES);
		ColumnDataCollection empty_managed(buffer_manager, types,
		                                   ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES);
		ColumnDataCollection global_managed(buffer_manager, types,
		                                    ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES);
		ColumnDataCollection local_managed(buffer_manager, types,
		                                   ColumnDataCollectionLifetime::THROW_ERROR_AFTER_DATABASE_CLOSES);

		append_int_chunk(local_managed, 42, 2);
		global_managed.Combine(local_managed);
		REQUIRE(global_managed.Count() == 2);
		REQUIRE(global_managed.GetValue(0, 0) == Value::BIGINT(42));

		db.reset();

		// Wrapping an existing managed allocator does not throw during construction; scanning does.
		ColumnDataCollection wrapped_after_close(managed_allocator, types);

		ColumnDataScanState scan;
		REQUIRE_THROWS_WITH(empty_managed.InitializeScan(scan), Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(global_managed.InitializeScan(scan), Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(local_managed.InitializeScan(scan), Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(wrapped_after_close.InitializeScan(scan),
		                    Catch::Contains("database instance has been closed"));

		ColumnDataAppendState append_state;
		REQUIRE_THROWS_WITH(empty_managed.InitializeAppend(append_state),
		                    Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(wrapped_after_close.InitializeAppend(append_state),
		                    Catch::Contains("database instance has been closed"));

		DataChunk scan_chunk;
		REQUIRE_THROWS_WITH(empty_managed.InitializeScanChunk(scan_chunk),
		                    Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(wrapped_after_close.InitializeScanChunk(scan_chunk),
		                    Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(empty_managed.GetAllocator(), Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(wrapped_after_close.GetAllocator(), Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(empty_managed.GetBufferManager(), Catch::Contains("database instance has been closed"));
		REQUIRE_THROWS_WITH(wrapped_after_close.GetBufferManager(),
		                    Catch::Contains("database instance has been closed"));

		// Reset on a managed collection after DB close releases storage without touching the closed DB.
		global_managed.Reset();
		REQUIRE(global_managed.Count() == 0);
		REQUIRE_THROWS_WITH(global_managed.InitializeScan(scan), Catch::Contains("database instance has been closed"));
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Concurrent column scans repair relocated string heaps", "[column_data_allocator]") {
	auto config = GetTestConfig();
	config->SetOptionByName("temp_directory", TestCreatePath("column_data_relocation.tmp"));
	DuckDB db(nullptr, config.get());
	auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);
	ColumnDataCollection collection(buffer_manager, {LogicalType::VARCHAR});
	DataChunk input;
	collection.InitializeScanChunk(input);
	const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, 1024);
	vector<Value> expected;
	{
		auto writer = FlatVector::Writer<string_t>(input.data[0], count);
		for (idx_t i = 0; i < count; i++) {
			if (i % 13 == 0) {
				writer.WriteNull();
				expected.emplace_back(LogicalType::VARCHAR);
			} else {
				const auto value = i % 7 == 0 ? "short" : "long string payload for relocation " + to_string(i);
				writer.WriteValue(string_t(value));
				expected.emplace_back(value);
			}
		}
	}
	input.CheckCardinality(count);
	ColumnDataAppendState append_state;
	collection.InitializeAppend(append_state);
	collection.Append(append_state, input);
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
			vector<string> errors(4);
			vector<thread> workers;
			for (idx_t worker = 0; worker < errors.size(); worker++) {
				workers.emplace_back([&, worker] {
					ready++;
					while (!start.load()) {
						std::this_thread::yield();
					}
					try {
						ColumnDataScanState scan;
						collection.InitializeScan(scan, properties);
						DataChunk result;
						collection.InitializeScanChunk(result);
						if (!collection.Scan(scan, result) || result.size() != expected.size()) {
							errors[worker] = "incorrect row count";
							return;
						}
						for (idx_t i = 0; i < expected.size(); i++) {
							const auto actual = result.GetValue(0, i);
							if (actual.IsNull() != expected[i].IsNull() ||
							    (!actual.IsNull() && !Value::DefaultValuesAreEqual(actual, expected[i]))) {
								errors[worker] = "incorrect string at row " + to_string(i);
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

} // namespace duckdb

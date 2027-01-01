#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/parallel/pipeline_broadcast_exchange.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <thread>

namespace duckdb {

#ifndef DUCKDB_NO_THREADS
TEST_CASE("Completed broadcast spools support concurrent spilling scans", "[broadcast_spool]") {
	DuckDB db;
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=1"));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='64MB'"));
	REQUIRE_NO_FAIL(con.Query("SET temp_directory=" + Value(TestCreatePath("broadcast_spool_spill")).ToSQLString()));
	auto source =
	    con.Query("SELECT i, CASE WHEN i % 7 != 0 THEN repeat('abcdefghijklmnopqrstuvwxyz', 16) || i::VARCHAR "
	              "END s, [s, NULL, s] l FROM range(1, 998) t(i)");
	REQUIRE_NO_FAIL(*source);
	auto input = source->Fetch();
	REQUIRE(input);
	auto types = input->GetTypes();
	const auto expected_strings = input->data[1].Values<string_t>();
	vector<Value> expected_lists;
	for (idx_t row = 0; row < input->size(); row++) {
		expected_lists.push_back(input->GetValue(2, row));
	}
	auto &allocator = BufferAllocator::Get(*con.context);
	PipelineBroadcastExchange exchange(*con.context, types, PipelineBroadcastExchangeCompletionMode::RUN_TO_COMPLETION,
	                                   OrderPreservationType::NO_ORDER, false,
	                                   PipelineBroadcastExchangeBufferMode::BUFFER_ALL);
	const idx_t reader_count = 4;
	const idx_t chunk_count = (64000 + input->size() - 1) / input->size();
	for (idx_t i = 0; i < reader_count; i++) {
		exchange.SelectBufferedConsumer(exchange.RegisterConsumer(), PipelineBroadcastExchangeScanMode::CHUNK);
	}

	// Reuse the exchange, retaining each previous scan's pins until its output has been checked.
	for (idx_t epoch = 0; epoch < 2; epoch++) {
		exchange.Reset();
		auto local = exchange.GetLocalState(*con.context, 0);
		SourcePartitionInfo partition;
		InterruptState interrupt;
		for (idx_t i = 0; i < chunk_count; i++) {
			REQUIRE(exchange.Push(*input, *local, partition, interrupt) == SinkResultType::NEED_MORE_INPUT);
		}
		REQUIRE(BufferManager::GetBufferManager(*con.context).GetUsedSwap() > 0);
		exchange.Finish();

		vector<shared_ptr<PipelineBroadcastExchangeScanState>> states;
		vector<unique_ptr<DataChunk>> outputs;
		vector<string> errors(reader_count);
		vector<idx_t> counts(reader_count, 0);
		vector<std::thread> readers;
		for (idx_t i = 0; i < reader_count; i++) {
			states.push_back(exchange.GetScanState());
			auto output = make_uniq<DataChunk>();
			output->Initialize(allocator, types);
			outputs.push_back(std::move(output));
		}
		for (idx_t i = 0; i < reader_count; i++) {
			readers.emplace_back([&, i] {
				try {
					auto &output = *outputs[i];
					optional_idx batch;
					SourceBatchIndexState batch_state;
					while (exchange.Scan(i, output, *states[i], batch, batch_state, interrupt) !=
					       SourceResultType::FINISHED) {
						auto ids = output.data[0].Values<int64_t>();
						auto strings = output.data[1].Values<string_t>();
						for (idx_t row = 0; row < output.size(); row++) {
							auto input_row = counts[i]++ % input->size();
							auto id = ids[row];
							auto actual = strings[row];
							auto expected = expected_strings[input_row];
							bool strings_match = actual.IsValid() == expected.IsValid() &&
							                     (!actual.IsValid() || actual.GetValue() == expected.GetValue());
							if (!id.IsValid() || id.GetValue() != NumericCast<int64_t>(input_row + 1) ||
							    !strings_match ||
							    !Value::NotDistinctFrom(output.GetValue(2, row), expected_lists[input_row])) {
								throw InternalException("Incorrect broadcast spool value");
							}
						}
					}
				} catch (std::exception &ex) {
					errors[i] = ex.what();
				}
			});
		}
		for (auto &reader : readers) {
			reader.join();
		}
		for (idx_t i = 0; i < reader_count; i++) {
			INFO(errors[i]);
			REQUIRE(errors[i].empty());
			REQUIRE(counts[i] == chunk_count * input->size());
		}
		// All consumers have retired: returned vectors still borrow their local reader's pins.
		exchange.Cancel();
		for (auto &output : outputs) {
			REQUIRE(output->size() == input->size());
			for (idx_t col = 0; col < types.size(); col++) {
				REQUIRE(Value::NotDistinctFrom(output->GetValue(col, 0), input->GetValue(col, 0)));
				REQUIRE(Value::NotDistinctFrom(output->GetValue(col, input->size() - 1),
				                               input->GetValue(col, input->size() - 1)));
			}
		}
	}
}
#endif

TEST_CASE("Fresh broadcast exchange pools chunks without Reset", "[broadcast_spool]") {
	DuckDB db;
	Connection con(db);
	auto &buffer_manager = BufferManager::GetBufferManager(*con.context);
	vector<LogicalType> types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT};

	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), types);
	auto fill_input = [&](int64_t base) {
		input.Reset();
		for (idx_t col = 0; col < types.size(); col++) {
			input.data[col].Append(Value::BIGINT(base + NumericCast<int64_t>(col)));
		}
	};

	const auto baseline = buffer_manager.GetUsedMemory();

	{
		PipelineBroadcastExchange exchange(*con.context, types,
		                                   PipelineBroadcastExchangeCompletionMode::RUN_TO_COMPLETION,
		                                   OrderPreservationType::NO_ORDER, false);
		auto consumer_idx = exchange.RegisterConsumer();
		exchange.SelectBufferedConsumer(consumer_idx, PipelineBroadcastExchangeScanMode::CHUNK);

		auto local = exchange.GetLocalState(*con.context, 0);
		auto scan_state = exchange.GetScanState();
		SourcePartitionInfo partition;
		InterruptState interrupt;
		optional_idx batch;
		SourceBatchIndexState batch_state;
		DataChunk output;
		output.InitializeEmpty(types);

		fill_input(0);
		REQUIRE(exchange.Push(input, *local, partition, interrupt) == SinkResultType::NEED_MORE_INPUT);
		REQUIRE(exchange.Scan(consumer_idx, output, *scan_state, batch, batch_state, interrupt) ==
		        SourceResultType::HAVE_MORE_OUTPUT);
		const auto one_chunk_memory = buffer_manager.GetUsedMemory() - baseline;
		REQUIRE(one_chunk_memory > 0);

		// Subsequent pushes reuse the retired chunk rather than reallocating from BufferAllocator.
		for (int64_t step = 1; step <= 10; step++) {
			fill_input(step * 10);
			REQUIRE(exchange.Push(input, *local, partition, interrupt) == SinkResultType::NEED_MORE_INPUT);
			REQUIRE(exchange.Scan(consumer_idx, output, *scan_state, batch, batch_state, interrupt) ==
			        SourceResultType::HAVE_MORE_OUTPUT);
			REQUIRE(output.size() == 1);
			for (idx_t col = 0; col < types.size(); col++) {
				REQUIRE(output.GetValue(col, 0) == Value::BIGINT(step * 10 + NumericCast<int64_t>(col)));
			}
			REQUIRE(buffer_manager.GetUsedMemory() == baseline + 2 * one_chunk_memory);
		}

		// Finish releases cached chunks while keeping the consumer's current chunk alive.
		exchange.Finish();
		REQUIRE(buffer_manager.GetUsedMemory() == baseline + one_chunk_memory);

		output.Destroy();
		scan_state.reset();
		REQUIRE(buffer_manager.GetUsedMemory() == baseline);
	}

	// Destroying an exchange without Finish/Cancel also releases cached chunks.
	shared_ptr<PipelineBroadcastExchangeScanState> lingering_scan;
	DataChunk lingering_output;
	lingering_output.InitializeEmpty(types);
	idx_t one_chunk_memory = 0;
	{
		PipelineBroadcastExchange exchange(*con.context, types,
		                                   PipelineBroadcastExchangeCompletionMode::RUN_TO_COMPLETION,
		                                   OrderPreservationType::NO_ORDER, false);
		auto consumer_idx = exchange.RegisterConsumer();
		exchange.SelectBufferedConsumer(consumer_idx, PipelineBroadcastExchangeScanMode::CHUNK);

		auto local = exchange.GetLocalState(*con.context, 0);
		lingering_scan = exchange.GetScanState();
		SourcePartitionInfo partition;
		InterruptState interrupt;
		optional_idx batch;
		SourceBatchIndexState batch_state;

		fill_input(100);
		REQUIRE(exchange.Push(input, *local, partition, interrupt) == SinkResultType::NEED_MORE_INPUT);
		REQUIRE(exchange.Scan(consumer_idx, lingering_output, *lingering_scan, batch, batch_state, interrupt) ==
		        SourceResultType::HAVE_MORE_OUTPUT);
		one_chunk_memory = buffer_manager.GetUsedMemory() - baseline;
		REQUIRE(one_chunk_memory > 0);

		fill_input(200);
		REQUIRE(exchange.Push(input, *local, partition, interrupt) == SinkResultType::NEED_MORE_INPUT);
		REQUIRE(exchange.Scan(consumer_idx, lingering_output, *lingering_scan, batch, batch_state, interrupt) ==
		        SourceResultType::HAVE_MORE_OUTPUT);
		REQUIRE(buffer_manager.GetUsedMemory() == baseline + 2 * one_chunk_memory);
	}
	REQUIRE(buffer_manager.GetUsedMemory() == baseline + one_chunk_memory);
	lingering_output.Destroy();
	lingering_scan.reset();
	REQUIRE(buffer_manager.GetUsedMemory() == baseline);
}

} // namespace duckdb

#include "catch.hpp"
#include "result_wait_helpers.hpp"
#include "test_helpers.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parallel/pipeline_broadcast_exchange.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <chrono>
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

namespace {

struct WakeupCountTask : Task {
	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Reschedule() override {
		wakeups++;
	}

	idx_t wakeups = 0;
};

struct GrowingConsumer {
	explicit GrowingConsumer(ClientContext &context)
	    : exchange(context, {LogicalType::INTEGER}, PipelineBroadcastExchangeCompletionMode::RUN_TO_COMPLETION,
	               OrderPreservationType::NO_ORDER, false),
	      consumer_idx(exchange.RegisterConsumer()), launch_task(make_shared_ptr<WakeupCountTask>()) {
		exchange.SelectBufferedConsumer(consumer_idx, PipelineBroadcastExchangeScanMode::CHUNK);
		local_state = exchange.GetLocalState(context, 0);
		input.Initialize(context, {LogicalType::INTEGER});
		input.data[0].Append(Value::INTEGER(42));
		output.Initialize(context, {LogicalType::INTEGER});
	}

	void Push(idx_t chunk_count) {
		for (idx_t i = 0; i < chunk_count; i++) {
			auto result = exchange.Push(input, *local_state, SourcePartitionInfo(), InterruptState());
			REQUIRE(result == SinkResultType::NEED_MORE_INPUT);
		}
	}
	SourceResultType Scan(PipelineBroadcastExchangeScanState &scan_state) {
		optional_idx batch_index;
		auto batch_index_state = SourceBatchIndexState::UNCHANGED;
		return exchange.Scan(consumer_idx, output, scan_state, batch_index, batch_index_state,
		                     InterruptState(weak_ptr<Task>()));
	}
	SourceLaunchResultType GetAdditionalThreads(idx_t launched_threads, idx_t &additional_threads) {
		return exchange.GetAdditionalScanThreads(consumer_idx, launched_threads, additional_threads,
		                                         InterruptState(weak_ptr<Task>(launch_task)));
	}
	bool Blocks(idx_t launched_threads) {
		idx_t additional_threads = 0;
		return GetAdditionalThreads(launched_threads, additional_threads) == SourceLaunchResultType::BLOCKED;
	}
	bool Finishes(idx_t launched_threads) {
		idx_t additional_threads = 0;
		return GetAdditionalThreads(launched_threads, additional_threads) == SourceLaunchResultType::FINISHED;
	}
	bool Adds(idx_t launched_threads, idx_t expected_threads) {
		idx_t additional_threads = 0;
		auto result = GetAdditionalThreads(launched_threads, additional_threads);
		return result == SourceLaunchResultType::LAUNCH_THREADS && additional_threads == expected_threads;
	}

	PipelineBroadcastExchange exchange;
	idx_t consumer_idx;
	shared_ptr<WakeupCountTask> launch_task;
	unique_ptr<PipelineBroadcastExchangeLocalState> local_state;
	DataChunk input;
	DataChunk output;
};

struct TaskCountState : ClientContextState {
	void OnTaskStart(Context &) override {
		count++;
	}

	atomic<idx_t> count {0};
};

} // namespace

TEST_CASE("Broadcast exchange consumers get a thread for every chunk", "[broadcast_exchange]") {
	DuckDB db;
	Connection con(db);
	GrowingConsumer consumer(*con.context);
	auto &wakeups = consumer.launch_task->wakeups;

	REQUIRE(consumer.Blocks(1));
	consumer.Push(1);
	REQUIRE(wakeups == 0);
	SECTION("More chunks need more threads") {
		consumer.Push(1);
		REQUIRE(wakeups == 1);
		REQUIRE(consumer.Adds(1, 1));
		REQUIRE(consumer.Blocks(2));
		consumer.Push(3);
		REQUIRE(wakeups == 2);
		REQUIRE(consumer.Adds(2, 3));
	}
	SECTION("A thread that works on a chunk cannot take the next one") {
		auto scan_state = consumer.exchange.GetScanState();
		REQUIRE(consumer.Scan(*scan_state) == SourceResultType::HAVE_MORE_OUTPUT);
		REQUIRE(wakeups == 0);
		consumer.Push(1);
		REQUIRE(wakeups == 1);
		REQUIRE(consumer.Adds(1, 1));
		REQUIRE(consumer.Scan(*scan_state) == SourceResultType::HAVE_MORE_OUTPUT);
		REQUIRE(consumer.Blocks(1));
		REQUIRE(consumer.Scan(*scan_state) == SourceResultType::BLOCKED);
		consumer.Push(1);
		REQUIRE(wakeups == 1);
	}
	SECTION("The producer finishes") {
		consumer.exchange.Finish();
		REQUIRE(wakeups == 1);
		REQUIRE(consumer.Finishes(1));
	}
	SECTION("The producer finishes with chunks left") {
		consumer.Push(3);
		consumer.exchange.Finish();
		REQUIRE(wakeups == 1);
		REQUIRE(consumer.Adds(1, 3));
		REQUIRE(consumer.Finishes(4));
	}
	SECTION("The exchange is cancelled") {
		consumer.exchange.Cancel();
		REQUIRE(wakeups == 1);
		REQUIRE(consumer.Finishes(1));
	}
	SECTION("The consumer stops reading") {
		consumer.exchange.UnregisterConsumer(consumer.consumer_idx);
		REQUIRE(wakeups == 1);
		REQUIRE(consumer.Finishes(1));
	}
	SECTION("The exchange is used again and forgets the task of the previous query") {
		consumer.exchange.ResetConsumerRegistrations();
		consumer.exchange.SelectBufferedConsumer(consumer.consumer_idx, PipelineBroadcastExchangeScanMode::CHUNK);
		consumer.Push(2);
		REQUIRE(wakeups == 0);
		REQUIRE(consumer.Adds(1, 1));
	}
	SECTION("The exchange does not keep the task of a cancelled query alive") {
		weak_ptr<WakeupCountTask> weak_task(consumer.launch_task);
		consumer.launch_task.reset();
		REQUIRE(weak_task.expired());
		consumer.exchange.Finish();
	}
}

#ifndef DUCKDB_NO_THREADS
TEST_CASE("The actions of a small MERGE INTO do not start a task per thread", "[broadcast_exchange]") {
	DuckDB db;
	Connection con(db);
	const idx_t threads = 64;
	REQUIRE_NO_FAIL(con.Query("SET threads=" + to_string(threads)));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl AS SELECT 1 AS id, 1 AS v"));
	auto counter = con.context->GetContext().GetRegisteredState().GetOrCreate<TaskCountState>("task_count");
	DrainWatchdog watchdog(con);
	auto result = con.Query("MERGE INTO tbl USING (VALUES (1, 2), (2, 2)) src(id, v) USING (id) "
	                        "WHEN MATCHED THEN UPDATE SET v = src.v "
	                        "WHEN NOT MATCHED THEN INSERT VALUES (src.id, src.v)");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE(counter->count > 0);
	REQUIRE(counter->count < threads);
	result = con.Query("SELECT count(*), sum(v) FROM tbl");
	REQUIRE(CHECK_COLUMN(result, 0, {2}));
	REQUIRE(CHECK_COLUMN(result, 1, {4}));
}

TEST_CASE("The busy actions of a MERGE INTO get more threads", "[broadcast_exchange]") {
	DuckDB db;
	Connection con(db);
	const idx_t threads = 4;
	REQUIRE_NO_FAIL(con.Query("SET threads=" + to_string(threads)));

	atomic<idx_t> busy_threads {0};
	atomic<bool> all_busy {false};
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
	ScalarFunction function("wait_for_threads", {LogicalType::BIGINT}, LogicalType::BIGINT,
	                        [&](DataChunk &args, ExpressionState &, Vector &result) {
		                        if (++busy_threads == threads) {
			                        all_busy = true;
		                        }
		                        while (!all_busy && std::chrono::steady_clock::now() < deadline) {
			                        std::this_thread::sleep_for(std::chrono::microseconds(100));
		                        }
		                        busy_threads--;
		                        result.Reference(args.data[0]);
	                        });
	CreateScalarFunctionInfo info(std::move(function));
	con.context->RegisterFunction(info);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE tbl (id BIGINT, CHECK (wait_for_threads(id) >= 0))"));

	const auto row_count = NumericCast<int64_t>(2 * threads * STANDARD_VECTOR_SIZE);
	DrainWatchdog watchdog(con);
	auto result = con.Query("MERGE INTO tbl USING range(" + to_string(row_count) +
	                        ") src(id) USING (id) WHEN NOT MATCHED THEN INSERT VALUES (src.id)");
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(row_count)}));
	REQUIRE(all_busy);
}
#endif

} // namespace duckdb

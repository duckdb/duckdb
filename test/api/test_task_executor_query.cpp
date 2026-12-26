#include "catch.hpp"
#include "test_helpers.hpp"
#include "result_wait_helpers.hpp"

#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/main/buffered_data/buffered_data.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/parallel/task_executor.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <thread>

using namespace duckdb;

#ifndef DUCKDB_NO_THREADS

namespace {

class CallbackTask : public BaseExecutorTask {
public:
	CallbackTask(TaskExecutor &executor, std::function<void()> callback_p)
	    : BaseExecutorTask(executor), callback(std::move(callback_p)) {
	}

	void ExecuteTask() override {
		callback();
	}

private:
	std::function<void()> callback;
};

//! The executor a task of a fresh task executor sees itself running for, after running `inner` in that task
optional_ptr<Executor> SeenByTask(Context &context, const std::function<void()> &inner = nullptr) {
	optional_ptr<Executor> seen;
	TaskExecutor executor(context);
	executor.ScheduleTask(make_uniq<CallbackTask>(executor, [&]() {
		seen = Executor::GetCurrent();
		if (inner) {
			inner();
		}
	}));
	executor.WorkOnTasks();
	return seen;
}

void RegisterProbe(Connection &con, const string &name, std::function<void(ExpressionState &)> probe) {
	ScalarFunction function(Identifier(name), vector<LogicalType> {LogicalType::BIGINT}, LogicalType::BIGINT,
	                        [probe](DataChunk &args, ExpressionState &state, Vector &result) {
		                        probe(state);
		                        result.Reference(args.data[0]);
	                        });
	function.SetStability(FunctionStability::VOLATILE);
	CreateScalarFunctionInfo info(std::move(function));
	con.context->RegisterFunction(info);
}

} // namespace

TEST_CASE("Independent union scans can overlap under a hash aggregate", "[api][task_executor]") {
	std::mutex lock;
	std::condition_variable ready;
	idx_t arrivals = 0;
	bool timed_out = false;
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));

	// Each branch produces one row. Neither can finish until both have started.
	RegisterProbe(con, "meet_sibling", [&](ExpressionState &) {
		std::unique_lock<std::mutex> guard(lock);
		arrivals++;
		ready.notify_all();
		if (!ready.wait_for(guard, std::chrono::seconds(5), [&] { return arrivals >= 2; })) {
			timed_out = true;
		}
	});
	auto result = con.Query("SELECT count(*) FROM ("
	                        "SELECT meet_sibling(i) AS k FROM range(1) t(i) UNION ALL "
	                        "SELECT meet_sibling(i) AS k FROM range(1) t(i)) GROUP BY k::VARCHAR");
	REQUIRE_NO_FAIL(*result);
	REQUIRE_FALSE(timed_out);
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(2)}));
}

TEST_CASE("Union scans share the hash aggregate's worker limit", "[api][task_executor]") {
	struct ScanState : public FunctionLocalState {
		ScanState(std::atomic<idx_t> &live_p, std::atomic<bool> &exceeded) : live(live_p) {
			if (++live > 2) {
				exceeded = true;
			}
		}
		~ScanState() override {
			live--;
		}

		std::atomic<idx_t> &live;
	};

	std::atomic<idx_t> live {0};
	std::atomic<bool> exceeded {false};
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	REQUIRE_NO_FAIL(con.Query("SET scheduler_process_partial=true"));

	// The function state stays alive across yields, just like the task's local sink state.
	RegisterProbe(con, "track_scan", [&](ExpressionState &state) {
		auto &local = state.Cast<ExecuteFunctionState>().local_state;
		if (!local) {
			local = make_uniq<ScanState>(live, exceeded);
		}
	});
	string branch = "SELECT track_scan(i) AS k FROM range(300000) t(i)";
	const auto extra_dependency = GENERATE(false, true);
	CAPTURE(extra_dependency);
	if (extra_dependency) {
		branch += " WHERE i >= (SELECT min(j) FROM range(2) d(j))";
	}
	string scans = branch;
	for (idx_t i = 1; i < 6; i++) {
		scans += " UNION ALL " + branch;
	}
	auto result = con.Query("SELECT count(*) FROM (SELECT k FROM (" + scans + ") GROUP BY k HAVING count(*) = 6)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BIGINT(300000)}));
	REQUIRE(live.load() == 0);
	REQUIRE_FALSE(exceeded.load());
}

TEST_CASE("A task executor joins only the query whose task schedules on it", "[api][task_executor]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection other(db);
	auto &context = con.context->GetContext();

	SECTION("outside of a query") {
		optional_ptr<Executor> nested;
		REQUIRE(!SeenByTask(context, [&]() { nested = SeenByTask(context); }));
		REQUIRE(!nested);
	}
	SECTION("on the client thread while a query of the context runs") {
		auto handle = con.Submit("SELECT count(*) FROM range(10000000) t(i) WHERE i % 7 = 0");
		REQUIRE(!handle->HasError());
		REQUIRE(!SeenByTask(context));
		handle->Complete();
		REQUIRE(CHECK_COLUMN(handle, 0, {Value::BIGINT(1428572)}));
	}
	SECTION("in a task of a query") {
		optional_ptr<Executor> outer;
		optional_ptr<Executor> task;
		optional_ptr<Executor> nested;
		optional_ptr<Executor> other_context;
		RegisterProbe(con, "te_probe", [&](ExpressionState &state) {
			auto &probe_context = state.GetContext();
			outer = Executor::GetCurrent();
			task = SeenByTask(probe_context, [&]() { nested = SeenByTask(probe_context); });
			other_context = SeenByTask(other.context->GetContext());
		});
		auto result = con.Query("SELECT te_probe(i) FROM range(3) t(i)");
		REQUIRE(CHECK_COLUMN(result, 0, {0, 1, 2}));
		REQUIRE(outer);
		REQUIRE(task.get() == outer.get());
		REQUIRE(nested.get() == outer.get());
		REQUIRE(!other_context);
	}
	REQUIRE(!Executor::GetCurrent());
}

TEST_CASE("The client thread runs the tasks of a task executor of its query", "[api][task_executor]") {
	DuckDB db(nullptr);
	Connection con(db);
	// One worker: when it schedules and then waits in a task, only the client thread can run the other task
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	const auto client_thread = std::this_thread::get_id();
	std::atomic<bool> client_ran {false};
	std::atomic<bool> timed_out {false};
	RegisterProbe(con, "te_needs_client", [&](ExpressionState &state) {
		client_ran = false;
		TaskExecutor executor(state.GetContext());
		for (idx_t i = 0; i < 2; i++) {
			executor.ScheduleTask(make_uniq<CallbackTask>(executor, [&]() {
				if (std::this_thread::get_id() == client_thread) {
					client_ran = true;
					return;
				}
				Deadline deadline;
				while (!client_ran && !deadline.Passed()) {
					std::this_thread::sleep_for(std::chrono::microseconds(100));
				}
				if (!client_ran) {
					timed_out = true;
				}
			}));
		}
		executor.WorkOnTasks();
	});
	// Whether the worker or the client thread runs the query's task is a race, so repeat
	for (idx_t i = 0; i < 20 && !timed_out; i++) {
		auto result = con.Query("SELECT te_needs_client(i) FROM range(1) t(i)");
		REQUIRE(CHECK_COLUMN(result, 0, {0}));
	}
	REQUIRE(!timed_out);
}

TEST_CASE("A stream with a blocked result collector drains while task executors run", "[api][task_executor]") {
	const auto row_count = MinValue<idx_t>(500000, 4096 * STANDARD_VECTOR_SIZE);
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET threads=4"));
	REQUIRE_NO_FAIL(con.Query("SET max_streaming_buffer_size='16KB'"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t AS SELECT range i FROM range(" + std::to_string(row_count) + ")"));
	std::atomic<bool> lost_work {false};
	RegisterProbe(con, "te_work", [&](ExpressionState &state) {
		std::atomic<idx_t> work {0};
		TaskExecutor executor(state.GetContext());
		for (idx_t i = 0; i < 4; i++) {
			executor.ScheduleTask(make_uniq<CallbackTask>(executor, [&]() {
				std::this_thread::sleep_for(std::chrono::microseconds(200));
				work++;
			}));
		}
		executor.WorkOnTasks();
		if (work != 4) {
			lost_work = true;
		}
	});

	for (auto query :
	     {string("SELECT te_work(i) FROM t"), "SELECT te_work(i) FROM range(" + std::to_string(row_count) + ") t(i)"}) {
		auto stream = OpenStream(con, query);
		DrainWatchdog watchdog(con);
		// A producer parks on the full buffer before the consumer starts.
		Deadline deadline;
		while (!stream->GetBufferedData().HasBlockedSink() && !deadline.Passed()) {
			std::this_thread::sleep_for(std::chrono::milliseconds(1));
		}
		REQUIRE(stream->GetBufferedData().HasBlockedSink());
		int64_t expected = 0;
		idx_t chunks = 0;
		while (auto chunk = stream->Fetch()) {
			for (idx_t i = 0; i < chunk->size(); i++) {
				REQUIRE(chunk->GetValue(0, i).GetValue<int64_t>() == expected);
				expected++;
			}
			// A slow consumer leaves the producers parked on the full buffer
			if (++chunks % 16 == 0) {
				std::this_thread::sleep_for(std::chrono::milliseconds(2));
			}
		}
		INFO((stream->HasError() ? stream->GetError() : ""));
		REQUIRE(!stream->HasError());
		REQUIRE(expected == row_count);
	}
	REQUIRE(!lost_work);
}

#endif
